/* Read-only physical evidence for an uncompacted, quiescent ParWAL prefix.
 *
 * This deliberately supports a bounded subset: an immutable fileset, no
 * SMGR create/truncate history, and a completed full-image baseline with no
 * later changes except those covered by complete post-images, supported retail
 * heap/index inserts, and canonical
 * 2PC outcomes.
 * Unlogged side effects are not inferred. Historical block references are never erased
 * by a later FULL record: an unlogged physical truncation cannot hide behind
 * a newer, shorter baseline. Every present block must equal its logged image
 * and every referenced CLOG slot must equal the baseline's logged slot.
 *
 * This function does NOT authenticate the log. Its Raft caller must bind the
 * entire prefix to independently committed RDL bytes before using the proof.
 * It neither modifies pages nor removes warnings nor grants voting rights.
 */
#include "postgres.h"
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include "access/detoast.h"
#include "access/htup_details.h"
#include "access/heapam_xlog.h"
#include "access/nbtxlog.h"
#include "access/nbtree.h"
#include "access/relation.h"
#include "access/rmgr.h"
#include "access/xact.h"
#include "access/xlogreader.h"
#include "access/xlog_internal.h"
#include "catalog/pg_control.h"
#include "common/cryptohash.h"
#include "common/sha2.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "port/pg_crc32c.h"
#include "storage/bufmgr.h"
#include "storage/fd.h"
#include "storage/lmgr.h"
#include "storage/smgr.h"
#include "utils/builtins.h"
#include "utils/hsearch.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "partition_wal.h"
#include "partwal_conflict.h"
#include "shard_storage_guard.h"
#include "shard_durable_io.h"
#include "replica_fingerprint.h"
#include "shard_native_storage.h"
#include "shard_recovery_fence.h"
#include "replay_schema.h"
#include "shard_replay.h"
#include "shard_clog.h"
#include "shard_xid.h"
#include "dtx_record.h"
#include "global_mvcc.h"
#include "enhanced_clog.h"

typedef struct OwnAbortWindow
{
    const PartWALVerifyRecord *records;
    int count;
    bool *proven;
} OwnAbortWindow;

typedef struct ImageKey { uint32 relation, fork, block; } ImageKey;
typedef struct ImagePage
{
    ImageKey key;
    uint64 image_at, changed_at;
    int image_block;
    uint64 hot_plsn, hot_writer;
    TransactionId hot_xid;
    OffsetNumber hot_old, hot_new;
    Page scratch;
    unsigned char digest[PG_SHA256_DIGEST_LENGTH];
} ImagePage;
typedef struct ImageOutcome
{
    TransactionId xid;
    bool known;
    ShardClogSlot actual, expected;
    uint64 prepared_writer, prepared_sts;
    bool terminal_verified, unresolved_terminal;
} ImageOutcome;
typedef struct ImageProof
{
    Oid shard;
    ShardFileSet local;
    Relation relations[SHARD_FILESET_MAX_RELS];
    RelFileLocator remote[SHARD_FILESET_MAX_RELS];
    BlockNumber actual[SHARD_FILESET_MAX_RELS][MAX_FORKNUM+1];
    BlockNumber historical[SHARD_FILESET_MAX_RELS][MAX_FORKNUM+1];
    HTAB *pages, *outcomes;
    XLogReaderState *reader;
    bool mapped;
    uint64 base, end, selected_base, after_outcome, unsupported_effect, blocks, zero_holes, limit;
    uint8 unsupported_rmid, unsupported_info;
    uint64 scratch_count, insert_deltas, hot_deltas;
    OwnAbortWindow *own;
    uint64 local_window_start;
    uint64 checkpointed_hot_plsn;
    XLogRecPtr checkpointed_hot_lsn;
    GlobalTransactionId checkpointed_hot_writer;
    TransactionId checkpointed_hot_xid;
} ImageProof;

/* Segment names contain the original writer's PG WAL address. That address
 * can go backwards across leaders, and new records can append to an earlier
 * named segment. Only partition_lsn orders the replicated history. Build a
 * bounded location index, reject duplicates/gaps, and reread each exact header
 * before consuming its payload. Nothing here rewrites or repairs the log. */
typedef struct ImageHistoryEntry
{
    PartWALRecord header;
    off_t offset;
    int segment;
} ImageHistoryEntry;
typedef struct ImageHistory
{
    Oid shard;
    PartWALSegName *segments;
    ImageHistoryEntry *entries;
    int count, capacity;
} ImageHistory;

static int
image_history_cmp(const void *a,const void *b)
{
    uint64 x=((const ImageHistoryEntry *)a)->header.partition_lsn;
    uint64 y=((const ImageHistoryEntry *)b)->header.partition_lsn;
    return x<y?-1:x>y?1:0;
}

static void
image_history_order(ImageHistory *history)
{
    int i;
    if(history->count>1)
        qsort(history->entries,history->count,sizeof(ImageHistoryEntry),image_history_cmp);
    for(i=0;i<history->count;i++)
        if(history->entries[i].header.partition_lsn!=(uint64)i+1)
            ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),
                errmsg("physical image history has a missing or duplicate partition LSN"),
                errdetail("shard=%u expected_plsn=%llu found_plsn=%llu",history->shard,
                    (unsigned long long)i+1,
                    (unsigned long long)history->entries[i].header.partition_lsn)));
}

static ImageHistory *
image_history_index(Oid shard)
{
    ImageHistory *history=palloc0(sizeof(*history));
    int nsegments,i;
    int maximum=(int)(Min((uint64)MaxAllocSize,(uint64)work_mem*1024)/sizeof(ImageHistoryEntry));
    history->shard=shard;
    history->capacity=Min(1024,maximum);
    if(history->capacity<1)elog(ERROR,"insufficient memory for physical image history");
    history->entries=palloc(history->capacity*sizeof(ImageHistoryEntry));
    history->segments=PartWALListSegments(shard,&nsegments);
    for(i=0;i<nsegments;i++)
    {
        char path[MAXPGPATH];struct stat st;off_t offset=0;volatile int fd=-1;
        snprintf(path,sizeof(path),"%s/%s/%u/%s",DataDir,PARTITION_WAL_DIR,shard,history->segments[i]);
        fd=OpenTransientFile(path,O_RDONLY|PG_BINARY);
        if(fd<0)ereport(ERROR,(errcode_for_file_access(),errmsg("cannot open physical image history segment: %m")));
        PG_TRY();
        {
            if(fstat(fd,&st) || !S_ISREG(st.st_mode))elog(ERROR,"invalid physical image history segment");
            while(offset<st.st_size)
            {
                PartWALRecord h;
                CHECK_FOR_INTERRUPTS();
                if(pg_pread(fd,&h,sizeof(h),offset)!=sizeof(h) ||
                   h.magic!=PARTWAL_MAGIC || h.partition_id!=shard ||
                   h.version!=PARTWAL_RECORD_VERSION_3 || !h.partition_lsn ||
                   h.data_len>MaxAllocSize ||
                   (uint64)sizeof(h)+h.data_len>(uint64)(st.st_size-offset))
                    ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("physical image history contains an incomplete or incompatible record"),
                        errdetail("shard=%u segment=%s offset=%lld",shard,history->segments[i],(long long)offset)));
                if(history->count==history->capacity)
                {
                    if(history->count==maximum)
                        ereport(ERROR,(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                            errmsg("physical image history index exceeds work_mem"),
                            errhint("Retry this management proof with sufficient work_mem; preserve the original history and warning.")));
                    history->capacity=Min(maximum,history->capacity*2);
                    history->entries=repalloc(history->entries,history->capacity*sizeof(ImageHistoryEntry));
                }
                history->entries[history->count++]=(ImageHistoryEntry){h,offset,i};
                offset+=sizeof(h)+h.data_len;
            }
        }
        PG_FINALLY();{CloseTransientFile(fd);}PG_END_TRY();
    }
    image_history_order(history);
    return history;
}

static void
image_history_read(ImageHistory *history,const ImageHistoryEntry *entry,void *body,Size length)
{
    char path[MAXPGPATH];volatile int fd=-1;PartWALRecord h;
    if(length>entry->header.data_len)elog(ERROR,"short physical image control record");
    snprintf(path,sizeof(path),"%s/%s/%u/%s",DataDir,PARTITION_WAL_DIR,history->shard,history->segments[entry->segment]);
    fd=OpenTransientFile(path,O_RDONLY|PG_BINARY);
    if(fd<0)ereport(ERROR,(errcode_for_file_access(),errmsg("cannot reopen physical image history segment: %m")));
    PG_TRY();
    {
        if(pg_pread(fd,&h,sizeof(h),entry->offset)!=sizeof(h) ||
           memcmp(&h,&entry->header,sizeof(h)) ||
           (length && pg_pread(fd,body,length,entry->offset+sizeof(h))!=(ssize_t)length))
            ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),
                errmsg("physical image history changed while reading its indexed record"),
                errdetail("shard=%u partition_lsn=%llu",history->shard,(unsigned long long)entry->header.partition_lsn)));
    }
    PG_FINALLY();{CloseTransientFile(fd);}PG_END_TRY();
}

static void
image_history_free(ImageHistory *history)
{
    if(history->segments)pfree(history->segments);
    pfree(history->entries);pfree(history);
}

/* Cheap rejection is NOT recovery evidence. Concurrent change can only
 * reject this preflight; the real proof rebuilds the index under the physical
 * stream lock and still authenticates the complete prefix against Raft. */
static uint64
image_latest_baseline(ImageHistory *history)
{
    uint64 base=0,end=0,outcome=0;
    int i;
    for(i=0;i<history->count;i++)
    {
        ImageHistoryEntry *entry=&history->entries[i];PartWALRecord *h=&entry->header;
        if(PartWALRecordIsCtrl(h) && h->info==PARTWAL_CTRL_FILESET_UPDATE)
        {
            PartWALCtrlFilesetUpdate u;
            image_history_read(history,entry,&u,sizeof(u));
            if(u.flags==PARTWAL_FSUPD_FULL_BASELINE){base=h->partition_lsn;end=0;}
        }
        else if(PartWALRecordIsCtrl(h) && h->info==PARTWAL_CTRL_BASELINE_END)
        {
            PartWALCtrlBaselineEnd e;
            image_history_read(history,entry,&e,sizeof(e));
            if(h->data_len!=sizeof(e) || !base || end || e.base_plsn!=base)
                elog(ERROR,"invalid baseline END in image preflight");
            end=h->partition_lsn;
        }
        else if(PartWALRecordIsCtrl(h) && h->info==PARTWAL_CTRL_ABORT_METADATA)outcome=h->partition_lsn;
    }
    if(!base || end<=base || outcome>end)
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("logged-image history requires a different verified recovery proof"),
            errdetail("shard=%u baseline_full=%llu baseline_end=%llu last_outcome=%llu",
                history->shard,(unsigned long long)base,(unsigned long long)end,(unsigned long long)outcome),
            errhint("This preflight cannot authorize warning removal. Use a fully recovered clean follower or a verified baseline recovery; preserve the original warning.")));
    return base;
}

void
PartDistLogImagePreflight(Oid shard)
{
    ImageHistory *history=image_history_index(shard);
    (void)image_latest_baseline(history);
    image_history_free(history);
}

static void
image_hash(const void *bytes, size_t size, unsigned char *out)
{
    pg_cryptohash_ctx *hash=pg_cryptohash_create(PG_SHA256);
    if (!hash) elog(ERROR,"cannot initialize image evidence digest");
    if (pg_cryptohash_init(hash)<0 || pg_cryptohash_update(hash,bytes,size)<0 ||
        pg_cryptohash_final(hash,out,PG_SHA256_DIGEST_LENGTH)<0)
    { pg_cryptohash_free(hash);elog(ERROR,"cannot compute image evidence digest"); }
    pg_cryptohash_free(hash);
}

static void
image_outcomes(ImageProof *proof, Page page)
{
    OffsetNumber off;
    if (PageIsNew(page)) return;
    for (off=FirstOffsetNumber;off<=PageGetMaxOffsetNumber(page);off++)
    {
        ItemId item=PageGetItemId(page,off);
        HeapTupleHeader tuple;
        int which;
        if (!ItemIdIsNormal(item))continue;
        /* CanonicalHeap has already checked tuple/page geometry. */
        tuple=(HeapTupleHeader)PageGetItem(page,item);
        if (tuple->t_infomask & HEAP_XMAX_IS_MULTI)
            ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("logged-image recovery does not yet support MultiXact tuple outcomes")));
        for(which=0;which<2;which++)
        {
            TransactionId xid=which?HeapTupleHeaderGetRawXmax(tuple):HeapTupleHeaderGetRawXmin(tuple);
            int depth=0;
            while(TransactionIdIsNormal(xid))
            {
                ImageOutcome *entry;bool found;
                if(++depth>64)elog(ERROR,"invalid outcome parent chain in image evidence");
                entry=hash_search(proof->outcomes,&xid,HASH_ENTER,&found);
                if(!found)
                {
                    if(hash_get_num_entries(proof->outcomes)>proof->limit*2)
                        elog(ERROR,"logged-image outcome evidence exceeds maintenance memory bound");
                    memset((char *)entry+sizeof(entry->xid),0,sizeof(*entry)-sizeof(entry->xid));
                    (void)ShardClogReadSlotRaw(proof->shard,xid,&entry->actual);
                }
                xid=entry->actual.parent_xid;
            }
        }
    }
}

static int
image_role(ImageProof *proof, uint8 role, uint8 ord)
{
    int i;
    for(i=0;i<proof->local.nrels;i++)
        if(proof->local.rels[i].role==role && proof->local.rels[i].ord==ord)return i;
    elog(ERROR,"logged-image fileset role differs from immutable local schema");
    return -1;
}

/* A rollback before native PREPARE has no prepared writer in shard CLOG.
 * This comparison is limited to an already-checkpointed HOT followed directly
 * by its original ABORT. No part of that historical pair is dispatched. */
static bool
local_plain_abort(Oid shard, const PartWALVerifyRecord *hot, const PartWALVerifyRecord *end)
{
    const TxnMarkerPayload *m = (const TxnMarkerPayload *)end->data;
    EnhancedClogSlot global;
    ShardClogSlot slot = {0};
    TransactionId sxid;
    int stored;
    const EnhancedClogSlot empty = {0};

    if (end->flags != PARTWAL_FLAG_MARKER || end->rmid != RM_XACT_ID ||
        end->info != XLOG_XACT_ABORT || end->len < sizeof(*m) ||
        !m->start_ts || m->commit_ts || m->nsubxacts ||
        (m->flags & ~(PARTWAL_MARKER_HAS_ALLOC_WM | PARTWAL_MARKER_HAS_SHARD_XID |
                      PARTWAL_MARKER_STS_IS_TSO)) ||
        !(m->flags & PARTWAL_MARKER_HAS_SHARD_XID) || !(m->flags & PARTWAL_MARKER_STS_IS_TSO) ||
        end->len != TxnMarkerPayloadSizeEx(0, m->flags) ||
        !hot->gxid || end->gxid != hot->gxid || end->plsn != hot->plsn + 1 ||
        !hot->orig_lsn || end->orig_lsn != hot->orig_lsn)
        return false;
    sxid = *TxnMarkerShardXidPtr(m);
    slot.start_ts = m->start_ts;
    slot.status = TXN_ABORTED;
    if (!TransactionIdIsNormal(sxid) || !ShardClogVerifyAndSyncSlot(shard, sxid, &slot) ||
        !PartWALOriginalPlainAbort(shard, sxid, hot))
        return false;
    /* The local writer normally has no transport slot for its own native xid.
     * An existing conflicting transport outcome cannot authorize this marker. */
    stored = EnhancedClogProbeDurableSlot(hot->gxid, &global);
    return stored == 0 || (stored == 1 && (!memcmp(&global, &empty, sizeof(empty)) ||
            (global.status == TXN_ABORTED && global.start_ts == m->start_ts &&
             !global.commit_ts && !global.parent_xid)));
}

static bool
image_checkpointed_abort(ImageProof *proof, ImageOutcome *entry,
                         const PartWALRecord *header, const TxnMarkerPayload *m)
{
    GlobalTransactionId writer = PartWALRecordGxid(header);
    ShardClogSlot expected = {.start_ts = m->start_ts, .status = TXN_ABORTED};
    EnhancedClogSlot global;

    bool own = proof->own && header->partition_lsn >= proof->local_window_start &&
        header->partition_lsn - proof->local_window_start < (uint64) proof->own->count &&
        proof->own->proven[header->partition_lsn - proof->local_window_start];
    if (!proof->local_window_start || (!own && header->partition_lsn >= proof->local_window_start) ||
        header->partition_lsn <= proof->selected_base || !proof->checkpointed_hot_plsn ||
        proof->checkpointed_hot_plsn + 1 != header->partition_lsn ||
        proof->checkpointed_hot_writer != writer || proof->checkpointed_hot_xid != entry->xid ||
        !header->orig_lsn || header->orig_lsn != proof->checkpointed_hot_lsn ||
        header->flags != PARTWAL_FLAG_MARKER || header->rmid != RM_XACT_ID ||
        header->info != XLOG_XACT_ABORT || m->commit_ts ||
        (m->flags & PARTWAL_MARKER_CTS_IS_TSO) || entry->unresolved_terminal ||
        entry->prepared_writer || entry->terminal_verified ||
        (entry->known && (entry->expected.status != TXN_RUNNING || entry->expected.global_xid ||
         entry->expected.commit_ts || entry->expected.parent_xid ||
         (entry->expected.start_ts && entry->expected.start_ts != m->start_ts))) ||
        memcmp(&entry->actual, &expected, sizeof(expected)) ||
        (!own && (!EnhancedClogReadDurableSlot(writer, &global) || global.status != TXN_ABORTED ||
         global.start_ts != m->start_ts || global.commit_ts || global.parent_xid)))
        return false;
    entry->expected = expected;
    entry->known = true;
    return true;
}

static void
image_marker(ImageProof *proof,const PartWALRecord *header,const TxnMarkerPayload *m)
{
    ImageOutcome *entry;
    TransactionId sxid;
    uint8 op=header->info & XLOG_XACT_OPMASK;
    uint64 writer=PartWALRecordGxid(header);

    if(header->data_len<sizeof(*m) || (m->flags & ~PARTWAL_MARKER_KNOWN_FLAGS) ||
       m->nsubxacts>(MaxAllocSize-sizeof(*m)-8)/sizeof(TransactionId) ||
       header->data_len!=TxnMarkerPayloadSizeEx(m->nsubxacts,m->flags) ||
       (op!=XLOG_XACT_PREPARE && op!=XLOG_XACT_COMMIT && op!=XLOG_XACT_ABORT))
        elog(ERROR,"invalid transaction marker in logged-image evidence");
    if(!(m->flags & PARTWAL_MARKER_HAS_SHARD_XID) || !proof->end ||
       header->partition_lsn<=proof->selected_base)return;
    sxid=*TxnMarkerShardXidPtr(m);
    /* Native transaction completion also emits a watermark-only marker with
     * sxid=0. ApplyMarkerRecord does not change shard CLOG for it. In
     * particular, it CANNOT close a previously observed prepared shard xid,
     * even when its physical writer and CTS happen to match that branch. */
    if(sxid==InvalidTransactionId && m->nsubxacts==0)return;
    if(!TransactionIdIsNormal(sxid))elog(ERROR,"invalid shard xid in logged-image marker");
    entry=hash_search(proof->outcomes,&sxid,HASH_FIND,NULL);
    if(!entry)return; /* No current tuple or outcome parent references it. */
    if(!(m->flags & PARTWAL_MARKER_STS_IS_TSO) || !m->start_ts || !writer ||
       m->nsubxacts || (entry->known && entry->expected.parent_xid))
        ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("post-baseline image evidence requires a top-level TSO branch")));
    if(op==XLOG_XACT_PREPARE)
    {
        if(m->commit_ts || (entry->prepared_writer &&
           (entry->prepared_writer!=writer || entry->prepared_sts!=m->start_ts)))
            elog(ERROR,"post-baseline PREPARE changes its physical identity");
        if(entry->known && entry->expected.status!=TXN_RUNNING &&
           (entry->expected.global_xid!=writer || entry->expected.start_ts!=m->start_ts))
            elog(ERROR,"post-baseline PREPARE reuses a decided shard xid");
        entry->prepared_writer=writer;entry->prepared_sts=m->start_ts;
        if(!entry->terminal_verified)
        {
            memset(&entry->expected,0,sizeof(entry->expected));
            entry->expected.global_xid=writer;entry->expected.start_ts=m->start_ts;
            entry->expected.status=TXN_RUNNING;entry->known=true;
        }
        return;
    }
    if (!entry->prepared_writer && image_checkpointed_abort(proof, entry, header, m))
        return;
    if(!entry->prepared_writer || entry->prepared_sts!=m->start_ts)
        ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("post-baseline terminal marker lacks its original PREPARE")));
    /* An old malformed terminal can remain in immutable committed history.
     * It supplies no proof: require a LATER exact-original-writer terminal,
     * then independently compare that result with the coordinator decision.
     * A bad terminal after the correction invalidates the proof again. */
    entry->unresolved_terminal=true;
    if(writer!=entry->prepared_writer ||
       (op==XLOG_XACT_COMMIT && (!(m->flags & PARTWAL_MARKER_CTS_IS_TSO) || !m->commit_ts)) ||
       (op==XLOG_XACT_ABORT && m->commit_ts))return;
    entry->expected.status=op==XLOG_XACT_COMMIT?TXN_COMMITTED:TXN_ABORTED;
    entry->expected.commit_ts=op==XLOG_XACT_COMMIT?m->commit_ts:0;
    entry->terminal_verified=true;entry->unresolved_terminal=false;
}

/* These two insertion redo routines skip page modification after restoring
 * an APPLY image. Heap insertion can also clear a VM bit, so reject that
 * case (and speculative/frozen/unknown flags) rather than
 * inventing an image for an unreferenced VM page. Other rmgr operations
 * remain unsupported even when they happen to contain a backup image. */
static bool
image_supported_shape(XLogReaderState *reader, XLogRecord *record)
{
    uint8 info=record->xl_info & ~XLR_INFO_MASK;
    if(record->xl_rmid==RM_XLOG_ID)
        return info==XLOG_FPI || info==XLOG_FPI_FOR_HINT;
    if(reader->record->max_block_id!=0 || !reader->record->blocks[0].in_use ||
       reader->record->blocks[0].forknum!=MAIN_FORKNUM ||
       (reader->record->blocks[0].has_image && !reader->record->blocks[0].apply_image))return false;
    /* heap_xlog_update skips both tuple deltas after restoring block 0
     * from an APPLY image. HOT has no index or FSM action. Reject VM
     * changes, other blocks and logical tuple payloads. A delta requires a verified preimage. */
    if (record->xl_rmid==RM_HEAP_ID && info==XLOG_HEAP_HOT_UPDATE)
    {
        const DecodedBkpBlock *block=&reader->record->blocks[0];
        const xl_heap_update *update=(const xl_heap_update *)XLogRecGetData(reader);
        Size size=XLogRecGetDataLen(reader);
        TransactionId shard_xid;

        if ((block->has_image ? (!block->apply_image || block->has_data) : !block->has_data) ||
            (block->flags & BKPBLOCK_WILL_INIT) || size<SizeOfHeapUpdate ||
            !OffsetNumberIsValid(update->old_offnum) || !OffsetNumberIsValid(update->new_offnum) ||
            update->old_offnum==update->new_offnum ||
            (update->flags & ~(XLH_UPDATE_PREFIX_FROM_OLD | XLH_UPDATE_SUFFIX_FROM_OLD |
                               XLH_UPDATE_SHARD_XID)))
            return false;
        if (!(update->flags & XLH_UPDATE_SHARD_XID))
            return size==SizeOfHeapUpdate;
        if (size!=SizeOfHeapUpdate+sizeof(shard_xid))
            return false;
        memcpy(&shard_xid,(const char *)update+SizeOfHeapUpdate,sizeof(shard_xid));
        return TransactionIdIsNormal(shard_xid);
    }
    if(record->xl_rmid==RM_HEAP_ID && (info & ~XLOG_HEAP_INIT_PAGE)==XLOG_HEAP_INSERT &&
       XLogRecGetDataLen(reader)>=SizeOfHeapInsert)
    {
        xl_heap_insert *insert=(void *)XLogRecGetData(reader);
        Size expected=SizeOfHeapInsert;
        const DecodedBkpBlock *block=&reader->record->blocks[0];
        bool init=(info & XLOG_HEAP_INIT_PAGE)!=0;

        if (init != ((block->flags & BKPBLOCK_WILL_INIT)!=0) ||
            (init && (block->has_image || !block->has_data || insert->offnum!=FirstOffsetNumber)))
            return false;
        /* Patch 0005 appends the shard xid to main data; its redo uses that
         * xid only in BLK_NEEDS_REDO. An APPLY image is already stamped. */
        if(insert->flags & XLH_INSERT_SHARD_XID)
        {
            TransactionId sxid;
            expected+=sizeof(sxid);
            if(XLogRecGetDataLen(reader)!=expected)return false;
            memcpy(&sxid,XLogRecGetData(reader)+SizeOfHeapInsert,sizeof(sxid));
            if(!TransactionIdIsNormal(sxid))return false;
        }
        return XLogRecGetDataLen(reader)==expected &&
               !(insert->flags & ~(XLH_INSERT_ON_TOAST_RELATION|XLH_INSERT_SHARD_XID));
    }
    return record->xl_rmid==RM_BTREE_ID && info==XLOG_BTREE_INSERT_LEAF &&
           XLogRecGetDataLen(reader)==SizeOfBtreeInsert;
}

/* The first leaf root has exactly two initialized pages. An internal root
 * can clear a child's split flag and needs a separate reconstruction. */
static bool
image_initial_root(XLogReaderState *reader, const XLogRecord *record)
{
    DecodedBkpBlock *root, *meta;
    xl_btree_newroot *nr;
    xl_btree_metadata m;
    char *data;
    Size size;

    if (record->xl_rmid != RM_BTREE_ID ||
        (record->xl_info & ~XLR_INFO_MASK) != XLOG_BTREE_NEWROOT ||
        XLogRecGetDataLen(reader) != sizeof(*nr) || reader->record->max_block_id != 2 ||
        reader->record->blocks[1].in_use)
        return false;
    nr = (xl_btree_newroot *) XLogRecGetData(reader);
    root = &reader->record->blocks[0];
    meta = &reader->record->blocks[2];
    if (nr->rootblk != 1 || nr->level || !root->in_use || !meta->in_use ||
        root->blkno != nr->rootblk || meta->blkno != BTREE_METAPAGE ||
        root->forknum != MAIN_FORKNUM || meta->forknum != MAIN_FORKNUM ||
        !RelFileLocatorEquals(root->rlocator, meta->rlocator) ||
        !(root->flags & BKPBLOCK_WILL_INIT) || !(meta->flags & BKPBLOCK_WILL_INIT) ||
        root->has_data || root->has_image || meta->has_image || !meta->has_data)
        return false;
    data = XLogRecGetBlockData(reader, 2, &size);
    if (!data || size != sizeof(m) ||
        (unsigned char)data[offsetof(xl_btree_metadata, allequalimage)] > 1)
        return false;
    memcpy(&m, data, sizeof(m));
    return m.version == BTREE_VERSION && m.root == nr->rootblk &&
           m.fastroot == nr->rootblk && !m.level && !m.fastlevel &&
           !m.last_cleanup_num_delpages;
}

static Page
image_new_scratch(ImageProof *proof, ImagePage *page)
{
    if (!page->scratch)
    {
        if (++proof->scratch_count > (uint64)work_mem * 1024 / BLCKSZ)
            ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                            errmsg("incremental page verification exceeds work_mem")));
        page->scratch = palloc(BLCKSZ);
    }
    return page->scratch;
}

/* Initialize both pages using the same PG primitives as btree_xlog_newroot
 * and _bt_restore_meta. No relation or buffer is modified. */
static void
image_build_initial_root(ImageProof *proof, ImagePage *page, int id)
{
    Page scratch = image_new_scratch(proof, page);

    if (id == 0)
    {
        BTPageOpaque opaque;
        _bt_pageinit(scratch, BLCKSZ);
        opaque = BTPageGetOpaque(scratch);
        opaque->btpo_flags = BTP_ROOT | BTP_LEAF;
        opaque->btpo_prev = opaque->btpo_next = P_NONE;
        opaque->btpo_level = 0;
        opaque->btpo_cycleid = 0;
    }
    else
    {
        xl_btree_metadata meta;
        Size size;
        memcpy(&meta, XLogRecGetBlockData(proof->reader, 2, &size), sizeof(meta));
        _bt_initmetapage(scratch, meta.root, 0, meta.allequalimage);
    }
}

/* Restore the last authenticated page image on demand. Only pages with
 * incremental records need scratch storage. No relation page is modified. */
static Page
image_delta_base(ImageProof *proof, ImagePage *page, ImageHistory *history)
{
    ImageHistoryEntry *entry;
    XLogReaderState *reader = proof->reader;
    DecodedXLogRecord *current = reader->record, *decoded;
    char *body, *error = NULL;
    XLogRecord *record;
    pg_crc32c crc;

    if (page->scratch)
        return page->scratch;
    if (++proof->scratch_count > (uint64)work_mem * 1024 / BLCKSZ)
        ereport(ERROR,(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                       errmsg("incremental page verification exceeds work_mem")));
    entry = &history->entries[page->image_at - 1];
    body = palloc(entry->header.data_len);
    image_history_read(history, entry, body, entry->header.data_len);
    record = (XLogRecord *)body;
    if (entry->header.data_len < SizeOfXLogRecord || record->xl_tot_len != entry->header.data_len)
        elog(ERROR,"invalid retained base image length");
    INIT_CRC32C(crc);
    COMP_CRC32C(crc, body + SizeOfXLogRecord, record->xl_tot_len - SizeOfXLogRecord);
    COMP_CRC32C(crc, body, offsetof(XLogRecord,xl_crc));
    FIN_CRC32C(crc);
    if (!EQ_CRC32C(crc,record->xl_crc))
        elog(ERROR,"retained base image checksum differs");
    decoded = palloc(DecodeXLogRecordRequiredSpace(record->xl_tot_len));
    if (!DecodeXLogRecord(reader,decoded,record,entry->header.orig_lsn,&error))
        elog(ERROR,"cannot decode retained base image: %s",error ? error : "unknown");
    reader->record = decoded;
    page->scratch = palloc(BLCKSZ);
    if (page->image_block > decoded->max_block_id ||
        !decoded->blocks[page->image_block].apply_image ||
        !RestoreBlockImage(reader,page->image_block,page->scratch))
        elog(ERROR,"incremental recovery is missing its preceding base image");
    reader->record = current;
    pfree(decoded);
    pfree(body);
    return page->scratch;
}

/* Replay a same-page heap_xlog_update on an authenticated scratch page.
 * The shape check has excluded VM changes and cross-block updates. HOT
 * does not update the FSM or indexes. No live buffer is touched. */
static bool
image_redo_hot(Page page, XLogReaderState *reader, const char *data, Size size)
{
    xl_heap_update *update = (xl_heap_update *) XLogRecGetData(reader);
    xl_heap_header logged;
    PGAlignedBlock tuple;
    HeapTupleHeader next = (HeapTupleHeader) tuple.data;
    HeapTupleHeader old;
    ItemId item;
    Size oldlen, olddata, bitmap, length;
    uint16 prefix = 0, suffix = 0;
    uint8 bits = update->old_infobits_set;
    TransactionId xid = XLogRecGetXid(reader), xmin = xid;
    ItemPointerData tid;

    if (PageGetSpecialSize(page) || !TransactionIdIsNormal(xid) ||
        update->old_offnum > PageGetMaxOffsetNumber(page) ||
        update->new_offnum > PageGetMaxOffsetNumber(page) + 1 ||
        (bits & ~(XLHL_XMAX_IS_MULTI | XLHL_XMAX_LOCK_ONLY | XLHL_XMAX_EXCL_LOCK |
                  XLHL_XMAX_KEYSHR_LOCK | XLHL_KEYS_UPDATED))) return false;
    item = PageGetItemId(page, update->old_offnum);
    oldlen = ItemIdGetLength(item);
    if (!ItemIdIsNormal(item) || oldlen < SizeofHeapTupleHeader ||
        ItemIdGetOffset(item) < ((PageHeader)page)->pd_upper ||
        ItemIdGetOffset(item) + oldlen > ((PageHeader)page)->pd_special) return false;
    old = (HeapTupleHeader) PageGetItem(page, item);
    if (old->t_hoff < SizeofHeapTupleHeader || old->t_hoff > oldlen) return false;
    olddata = oldlen - old->t_hoff;
    if (update->flags & XLH_UPDATE_PREFIX_FROM_OLD)
    {
        if (size < sizeof(prefix)) return false;
        memcpy(&prefix, data, sizeof(prefix)); data += sizeof(prefix); size -= sizeof(prefix);
    }
    if (update->flags & XLH_UPDATE_SUFFIX_FROM_OLD)
    {
        if (size < sizeof(suffix)) return false;
        memcpy(&suffix, data, sizeof(suffix)); data += sizeof(suffix); size -= sizeof(suffix);
    }
    if ((Size)prefix + suffix > olddata || size < SizeOfHeapHeader) return false;
    memcpy(&logged, data, SizeOfHeapHeader); data += SizeOfHeapHeader; size -= SizeOfHeapHeader;
    length = SizeofHeapTupleHeader + size + prefix + suffix;
    if (length > MaxHeapTupleSize || logged.t_hoff < SizeofHeapTupleHeader ||
        logged.t_hoff - SizeofHeapTupleHeader > size) return false;
    bitmap = logged.t_hoff - SizeofHeapTupleHeader;
    if (update->flags & XLH_UPDATE_SHARD_XID)
        memcpy(&xmin, (char *)update + SizeOfHeapUpdate, sizeof(xmin));
    if (!TransactionIdIsNormal(xmin)) return false;

    memset(next, 0, SizeofHeapTupleHeader);
    memcpy(tuple.data + SizeofHeapTupleHeader, data, bitmap);
    memcpy(tuple.data + logged.t_hoff, (char *)old + old->t_hoff, prefix);
    memcpy(tuple.data + logged.t_hoff + prefix, data + bitmap, size - bitmap);
    memcpy(tuple.data + length - suffix, (char *)old + oldlen - suffix, suffix);
    next->t_infomask = logged.t_infomask;
    next->t_infomask2 = logged.t_infomask2;
    next->t_hoff = logged.t_hoff;
    ItemPointerSet(&tid, reader->record->blocks[0].blkno, update->new_offnum);
    next->t_ctid = tid;
    HeapTupleHeaderSetXmin(next, xmin);
    HeapTupleHeaderSetCmin(next, FirstCommandId);
    HeapTupleHeaderSetXmax(next, update->new_xmax);

    old->t_infomask &= ~(HEAP_XMAX_BITS | HEAP_MOVED);
    old->t_infomask2 &= ~HEAP_KEYS_UPDATED;
    HeapTupleHeaderSetHotUpdated(old);
    if (bits & XLHL_XMAX_IS_MULTI) old->t_infomask |= HEAP_XMAX_IS_MULTI;
    if (bits & XLHL_XMAX_LOCK_ONLY) old->t_infomask |= HEAP_XMAX_LOCK_ONLY;
    if (bits & XLHL_XMAX_EXCL_LOCK) old->t_infomask |= HEAP_XMAX_EXCL_LOCK;
    if (bits & XLHL_XMAX_KEYSHR_LOCK) old->t_infomask |= HEAP_XMAX_KEYSHR_LOCK;
    if (bits & XLHL_KEYS_UPDATED) old->t_infomask2 |= HEAP_KEYS_UPDATED;
    HeapTupleHeaderSetXmax(old, update->old_xmax);
    HeapTupleHeaderSetCmax(old, FirstCommandId, false);
    old->t_ctid = tid;
    PageSetPrunable(page, xid);
    return PageAddItem(page, (Item) next, length, update->new_offnum, true, true) == update->new_offnum;
}

/* Reconstruct single-page heap changes and retail btree leaf inserts.
 * Every accepted delta has exactly one block and no VM, FSM, initialization
 * or split side effects. Unknown operations must still fail the full proof. */
static bool
image_redo_delta(ImageProof *proof, ImagePage *page, ImageHistory *history,
                  int slot, const PartWALRecord *header)
{
    XLogReaderState *reader = proof->reader;
    DecodedBkpBlock *block = &reader->record->blocks[0];
    Page scratch;
    const char *data;
    Size size;
    OffsetNumber offset;
    bool heap = header->rmid == RM_HEAP_ID;
    uint8 role = proof->local.rels[slot].role;

    bool init = heap && (header->info & ~XLR_INFO_MASK) == (XLOG_HEAP_INIT_PAGE | XLOG_HEAP_INSERT);

    if (!proof->end || proof->base != proof->selected_base ||
        !block->has_data || block->has_image ||
        (heap ? (role != SHARD_REL_MAIN && role != SHARD_REL_TOAST) :
                (role != SHARD_REL_INDEX && role != SHARD_REL_TOAST_INDEX)))
        return false;
    if (init)
    {
        if (!proof->local_window_start || (!proof->own && header->partition_lsn >= proof->local_window_start) ||
            page->changed_at || !(block->flags & BKPBLOCK_WILL_INIT))
            return false;
        scratch = image_new_scratch(proof, page);
        PageInit(scratch, BLCKSZ, 0);
    }
    else
    {
        if (page->image_at <= proof->base || page->image_at != page->changed_at ||
            (block->flags & BKPBLOCK_WILL_INIT))
            return false;
        scratch = image_delta_base(proof,page,history);
    }
    if (PageIsNew(scratch) || PageGetPageSize(scratch) != BLCKSZ ||
        PageGetPageLayoutVersion(scratch) != PG_PAGE_LAYOUT_VERSION ||
        ((PageHeader)scratch)->pd_lower < SizeOfPageHeaderData ||
        ((PageHeader)scratch)->pd_lower > ((PageHeader)scratch)->pd_upper ||
        ((PageHeader)scratch)->pd_upper > ((PageHeader)scratch)->pd_special ||
        ((PageHeader)scratch)->pd_special > BLCKSZ)
        return false;
    data = XLogRecGetBlockData(reader,0,&size);
    if (!data) return false;
    if (heap && (header->info & ~XLR_INFO_MASK) == XLOG_HEAP_HOT_UPDATE)
    {
        if (!image_redo_hot(scratch, reader, data, size)) return false;
        if (proof->local_window_start && header->partition_lsn >= proof->local_window_start &&
            role == SHARD_REL_MAIN)
        {
            xl_heap_update *u = (xl_heap_update *) XLogRecGetData(reader);
            uint64 writer = PartWALRecordGxid(header);
            TransactionId sxid;

            if ((u->flags & XLH_UPDATE_SHARD_XID) && writer &&
                GxidLocalXid(writer) == XLogRecGetXid(reader))
            {
                memcpy(&sxid, (char *) u + SizeOfHeapUpdate, sizeof(sxid));
                if (TransactionIdIsNormal(sxid) && u->old_xmax == sxid)
                {
                    page->hot_plsn = header->partition_lsn;
                    page->hot_writer = writer;
                    page->hot_xid = sxid;
                    page->hot_old = u->old_offnum;
                    page->hot_new = u->new_offnum;
                }
            }
        }
    }
    else if (heap)
    {
        xl_heap_insert *insert = (xl_heap_insert *)XLogRecGetData(reader);
        xl_heap_header logged;
        PGAlignedBlock tuple;
        HeapTupleHeader htup = (HeapTupleHeader)tuple.data;
        Size length;
        TransactionId xid = XLogRecGetXid(reader);

        offset = insert->offnum;
        if (PageGetSpecialSize(scratch) != 0 || size <= SizeOfHeapHeader ||
            size - SizeOfHeapHeader > MaxHeapTupleSize - SizeofHeapTupleHeader ||
            !OffsetNumberIsValid(offset) || offset > PageGetMaxOffsetNumber(scratch) + 1)
            return false;
        if (insert->flags & XLH_INSERT_SHARD_XID)
            memcpy(&xid,XLogRecGetData(reader)+SizeOfHeapInsert,sizeof(xid));
        if (!TransactionIdIsNormal(xid)) return false;
        memcpy(&logged,data,SizeOfHeapHeader);
        length = SizeofHeapTupleHeader + size - SizeOfHeapHeader;
        if (logged.t_hoff < SizeofHeapTupleHeader || logged.t_hoff > length)
            return false;
        memset(htup,0,SizeofHeapTupleHeader);
        memcpy(tuple.data+SizeofHeapTupleHeader,data+SizeOfHeapHeader,size-SizeOfHeapHeader);
        htup->t_infomask = logged.t_infomask;
        htup->t_infomask2 = logged.t_infomask2;
        htup->t_hoff = logged.t_hoff;
        HeapTupleHeaderSetXmin(htup,xid);
        HeapTupleHeaderSetCmin(htup,FirstCommandId);
        ItemPointerSet(&htup->t_ctid,block->blkno,offset);
        if (PageAddItem(scratch,(Item)htup,length,offset,true,true) != offset ||
            PageGetHeapFreeSpace(scratch) < BLCKSZ / 5)
            return false;
    }
    else
    {
        xl_btree_insert *insert = (xl_btree_insert *)XLogRecGetData(reader);
        IndexTupleData tuple;
        BTPageOpaque opaque;

        offset = insert->offnum;
        if (PageGetSpecialSize(scratch) != MAXALIGN(sizeof(BTPageOpaqueData)) ||
            size < sizeof(tuple) || !OffsetNumberIsValid(offset) ||
            offset > PageGetMaxOffsetNumber(scratch) + 1)
            return false;
        opaque = BTPageGetOpaque(scratch);
        if (!P_ISLEAF(opaque) || P_IGNORE(opaque) || P_ISMETA(opaque))
            return false;
        memcpy(&tuple,data,sizeof(tuple));
        if (IndexTupleSize(&tuple) != size ||
            PageAddItem(scratch,(Item)data,size,offset,false,false) != offset)
            return false;
    }
    PageSetLSN(scratch,header->orig_lsn);
    if (heap && (header->info & ~XLR_INFO_MASK) == XLOG_HEAP_HOT_UPDATE)
        proof->hot_deltas++;
    else
        proof->insert_deltas++;
    return true;
}

static bool
image_dtx_valid(const PartWALRecord *header,const DtxRecordPayload *d,uint64 selected_base)
{
    if(header->data_len<sizeof(*d) || !DtxRecordKindIsValid(header->info) ||
       d->nparticipants>(MaxAllocSize-sizeof(*d))/sizeof(int64) ||
       header->data_len!=DtxPayloadSize(d->nparticipants) || !d->dtxid || d->coord_gsid<0)
        return false;
    if(d->coord_gsid>0)return true;
    /* Historical local abort cleanup could emit a coordinator-free DTX
     * ABORT. Physical replay never applies DTX to pages or shard CLOG. Only
     * accept this exact metadata-only shape BEFORE the selected complete
     * baseline; its outcomes are not inferred here or used as authority.
     * Current referenced branches still require their original PREPARE and
     * independent positive canonical decision below. */
    return header->partition_lsn<selected_base && header->info==DTX_ABORT &&
        PartWALRecordGxid(header)==0 && d->commit_ts==0 &&
        d->verdict==0 && d->nparticipants==0;
}

static bool
image_prior_abort_metadata_valid(const PartWALRecord *header,
                                const PartWALCtrlAbortMetadata *p,uint64 selected_base)
{
    const PartWALAbortMetadataEntry *entries=(const void *)((const char *)p+sizeof(*p));
    uint32 i;
    if(header->data_len<sizeof(*p) || p->version!=1 || !p->count ||
       p->count>PARTWAL_ABORT_METADATA_LIMIT ||
       header->data_len!=sizeof(*p)+(Size)p->count*sizeof(*entries) ||
       header->partition_lsn>=selected_base)return false;
    for(i=0;i<p->count;i++)
        if(!TransactionIdIsNormal(entries[i].sxid) || entries[i].reserved ||
           !entries[i].start_ts || (i && entries[i].sxid<=entries[i-1].sxid))return false;
    return true;
}

static void
image_record(ImageProof *proof,ImageHistory *history,const PartWALRecord *header,char *body)
{
    uint64 plsn=header->partition_lsn;
    if(PartWALRecordIsCtrl(header))
    {
        if(header->info==PARTWAL_CTRL_ABORT_METADATA)proof->after_outcome=plsn;
        if(header->info==PARTWAL_CTRL_FILESET_UPDATE)
        {
            PartWALCtrlFilesetUpdate *u=(void *)body;
            bool seen[SHARD_FILESET_MAX_RELS]={false};int k;
            if(header->data_len<sizeof(*u) || u->nrels!=proof->local.nrels ||
               (u->flags==PARTWAL_FSUPD_PRIMARY_HANDOVER && u->reserved) ||
               (u->flags==PARTWAL_FSUPD_FULL_BASELINE && u->reserved==PG_UINT16_MAX) ||
               header->data_len!=PartWALCtrlFilesetUpdateSize(u->nrels) ||
               (u->flags!=PARTWAL_FSUPD_FULL_BASELINE && u->flags!=PARTWAL_FSUPD_PRIMARY_HANDOVER))
                ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("logged-image recovery requires a complete immutable fileset and supported baseline/handover history"),
                    errdetail("plsn=%llu payload_size=%u local_relations=%d",(unsigned long long)plsn,header->data_len,proof->local.nrels)));
            for(k=0;k<u->nrels;k++)
            {
                ShardFileSetRel *rel=&PartWALCtrlFilesetRels(u)[k];
                int slot=image_role(proof,rel->role,rel->ord);
                if(seen[slot])elog(ERROR,"duplicate role in logged-image mapping");
                seen[slot]=true;proof->remote[slot]=rel->loc;
            }
            proof->mapped=true;
            if(u->flags==PARTWAL_FSUPD_FULL_BASELINE)
            {
                HASH_SEQ_STATUS scan;ImageOutcome *outcome;
                proof->base=plsn;proof->end=0;
                hash_seq_init(&scan,proof->outcomes);
                while((outcome=hash_seq_search(&scan)))
                {
                    outcome->known=false;outcome->prepared_writer=outcome->prepared_sts=0;
                    outcome->terminal_verified=outcome->unresolved_terminal=false;
                    memset(&outcome->expected,0,sizeof(outcome->expected));
                }
            }
        }
        else if(header->info==PARTWAL_CTRL_BASELINE_END)
        {
            PartWALCtrlBaselineEnd *end=(void *)body;
            if(header->data_len!=sizeof(*end) || !proof->base || proof->end || end->base_plsn!=proof->base)
                elog(ERROR,"logged-image baseline END does not match its FULL");
            proof->end=plsn;
        }
        else if(header->info==PARTWAL_CTRL_SHARD_CLOG)
        {
            PartWALCtrlShardClog *clog=(void *)body;HASH_SEQ_STATUS scan;ImageOutcome *outcome;
            if(header->data_len<sizeof(*clog) || !proof->base || proof->end ||
               clog->nslots>(MaxAllocSize-sizeof(*clog))/sizeof(ShardClogSlot) ||
               header->data_len!=PartWALCtrlShardClogSize(clog->nslots) ||
               (uint64)clog->first_sxid+clog->nslots>UINT64CONST(0x100000000))
                elog(ERROR,"logged-image outcome baseline is incomplete or malformed");
            hash_seq_init(&scan,proof->outcomes);
            while((outcome=hash_seq_search(&scan)))
                if(outcome->xid>=clog->first_sxid && (uint64)outcome->xid-clog->first_sxid<clog->nslots)
                {
                    if(outcome->known)elog(ERROR,"overlapping logged outcome baseline ranges");
                    memcpy(&outcome->expected,PartWALCtrlShardClogSlots(clog)+
                           ((uint64)outcome->xid-clog->first_sxid)*sizeof(ShardClogSlot),sizeof(ShardClogSlot));
                    outcome->known=true;
                }
        }
        else if(header->info==PARTWAL_CTRL_ABORT_METADATA)
        {
            /* The later complete baseline carries the exact referenced CLOG
             * slots after this committed metadata repair. Never synthesize
             * an outcome from a repair inside/after the selected baseline. */
            if(!image_prior_abort_metadata_valid(header,(void *)body,proof->selected_base))
                ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                    errmsg("logged-image abort metadata requires a valid later complete baseline"),
                    errdetail("partition_lsn=%llu selected_baseline=%llu",
                        (unsigned long long)plsn,(unsigned long long)proof->selected_base)));
        }
        else if(header->info!=PARTWAL_CTRL_FREEZE_UPDATE && header->info!=PARTWAL_CTRL_SHARD_MVCC &&
                header->info!=PARTWAL_CTRL_SHARD_XID_STATE)
            elog(ERROR,"unsupported control record in logged-image recovery: %u",header->info);
        return;
    }
    if(PartWALRecordIsMarker(header))
    {
        image_marker(proof,header,(void *)body);
        return;
    }
    if(PartWALRecordIsDtx(header))
    {
        if (header->info >= DTX_DRIVER_PREPARE_SET && header->info <= DTX_DRIVER_FINAL)
        {
            DtxDriverWireInfo *frame;

            if (header->version != PARTWAL_RECORD_VERSION_3 ||
                header->rmid != RM_XACT_ID || header->flags != PARTWAL_FLAG_DTX ||
                header->orig_lsn != InvalidXLogRecPtr || header->gxid != InvalidGlobalXid)
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                    errmsg("noncanonical DTX driver header in logged-image evidence"),
                    errdetail("partition_lsn=%llu kind=%u", (unsigned long long) plsn, header->info)));
            frame = palloc(sizeof(*frame));
            DtxDriverWireValidate((const unsigned char *) body, header->data_len, frame);
            if (frame->kind != header->info)
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                    errmsg("DTX driver frame kind differs from its logged-image header"),
                    errdetail("partition_lsn=%llu kind=%u", (unsigned long long) plsn, header->info)));
            pfree(frame);
        }
        else if(!image_dtx_valid(header,(const DtxRecordPayload *) body,proof->selected_base))
            ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),
                errmsg("invalid or unsupported DTX record in logged-image evidence"),
                errdetail("partition_lsn=%llu kind=%u length=%u selected_baseline=%llu",
                    (unsigned long long)plsn,header->info,header->data_len,
                    (unsigned long long)proof->selected_base)));
        /* DTX describes the logical decision, never a heap page or shard
         * CLOG mutation by itself. Referenced prepared branches are bound to
         * canonical decisions after releasing the physical stream lock. */
        return;
    }
    if(PartWALRecordIsData(header))
    {
        XLogRecord *record=(void *)body;DecodedXLogRecord *decoded;char *error=NULL;
        pg_crc32c crc;int id;
        bool complete, initial_root;
        if(header->data_len<SizeOfXLogRecord || record->xl_tot_len!=header->data_len ||
           record->xl_rmid!=header->rmid || record->xl_info!=header->info || !proof->mapped)
            elog(ERROR,"invalid or unmapped physical record in logged-image recovery");
        INIT_CRC32C(crc);COMP_CRC32C(crc,body+SizeOfXLogRecord,header->data_len-SizeOfXLogRecord);
        COMP_CRC32C(crc,body,offsetof(XLogRecord,xl_crc));FIN_CRC32C(crc);
        if(!EQ_CRC32C(crc,record->xl_crc))elog(ERROR,"physical image record checksum differs");
        if(record->xl_rmid==RM_SMGR_ID)
            ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("logged-image recovery requires explicit recovery for SMGR create/truncate history")));
        if(record->xl_rmid!=RM_HEAP_ID && record->xl_rmid!=RM_HEAP2_ID &&
           record->xl_rmid!=RM_BTREE_ID && record->xl_rmid!=RM_XLOG_ID)
            elog(ERROR,"unsupported resource manager in logged-image recovery: %u",record->xl_rmid);
        decoded=palloc(DecodeXLogRecordRequiredSpace(record->xl_tot_len));
        if(!DecodeXLogRecord(proof->reader,decoded,record,header->orig_lsn,&error))
            elog(ERROR,"cannot decode logged physical image: %s",error?error:"unknown");
        proof->reader->record=decoded;
        /* A later image for the heap alone cannot account for an earlier
         * operation's unreferenced VM/FSM or structural side effects. Require
         * supported complete operations throughout the post-baseline tail,
         * not merely an image for each final visible heap page. */
        initial_root = proof->local_window_start && (plsn < proof->local_window_start || proof->own) &&
                            proof->end && proof->base == proof->selected_base &&
                            image_initial_root(proof->reader, record);
        complete = initial_root || image_supported_shape(proof->reader, record);
        for(id=0;id<=decoded->max_block_id;id++)
        {
            DecodedBkpBlock *block=&decoded->blocks[id];int slot;ImageKey key;ImagePage *page;bool found;
            if(!block->in_use)continue;
            for(slot=0;slot<proof->local.nrels;slot++)
                if(RelFileLocatorEquals(proof->remote[slot],block->rlocator))break;
            if(slot==proof->local.nrels || block->forknum<MAIN_FORKNUM || block->forknum>MAX_FORKNUM || block->blkno==InvalidBlockNumber)
                elog(ERROR,"logged image references a foreign file or invalid block");
            proof->historical[slot][block->forknum]=Max(proof->historical[slot][block->forknum],block->blkno+1);
            key=(ImageKey){slot,block->forknum,block->blkno};
            page=hash_search(proof->pages,&key,HASH_ENTER,&found);
            if(!found){memset((char *)page+sizeof(key),0,sizeof(*page)-sizeof(key));}
            if(hash_get_num_entries(proof->pages)>proof->limit)elog(ERROR,"logged-image history exceeds maintenance memory bound");
            if (record->xl_rmid==RM_HEAP_ID && (record->xl_info & ~XLR_INFO_MASK)==XLOG_HEAP_HOT_UPDATE &&
                proof->local.rels[slot].role!=SHARD_REL_MAIN && proof->local.rels[slot].role!=SHARD_REL_TOAST)
                complete=false;
            if(complete)
            {
                PGAlignedBlock scratch;
                Relation rel=proof->relations[slot];
                if (initial_root)
                {
                    uint8 role = proof->local.rels[slot].role;
                    if ((role != SHARD_REL_INDEX && role != SHARD_REL_TOAST_INDEX) ||
                        (id == 0 && found))
                    {
                        complete = false;
                        page->changed_at = plsn;
                        continue;
                    }
                    image_build_initial_root(proof, page, id);
                    PageSetLSN(page->scratch, header->orig_lsn);
                    memcpy(scratch.data, page->scratch, BLCKSZ);
                }
                else if(block->has_image && block->apply_image)
                {
                    if(!RestoreBlockImage(proof->reader,id,scratch.data))
                        elog(ERROR,"cannot restore logged physical image");
                    if(page->scratch)
                    {
                        pfree(page->scratch);page->scratch=NULL;proof->scratch_count--;
                    }
                    page->image_block=id;
                }
                else if(record->xl_rmid!=RM_XLOG_ID &&
                        image_redo_delta(proof,page,history,slot,header))
                    memcpy(scratch.data,page->scratch,BLCKSZ);
                else
                {
                    complete=false;
                    page->changed_at=plsn;
                    continue;
                }
                if(!PageIsNew(scratch.data))PageSetLSN(scratch.data,header->orig_lsn);
                if(block->forknum==MAIN_FORKNUM && (proof->local.rels[slot].role==SHARD_REL_MAIN || proof->local.rels[slot].role==SHARD_REL_TOAST))
                    PartDistReplicaCanonicalHeap(scratch.data,RelationGetDescr(rel),rel->rd_rel->reltoastrelid,proof->shard,false,NULL);
                ((PageHeader)scratch.data)->pd_checksum=0;
                image_hash(scratch.data,BLCKSZ,page->digest);page->image_at=plsn;
            }
            page->changed_at=plsn;
        }
        if (!complete)
        {
            proof->unsupported_effect = plsn;
            proof->unsupported_rmid = header->rmid;
            proof->unsupported_info = header->info;
        }
        if (complete && plsn > proof->selected_base && (plsn < proof->local_window_start || proof->own) &&
            header->flags == PARTWAL_FLAG_DATA && record->xl_rmid == RM_HEAP_ID &&
            (record->xl_info & ~XLR_INFO_MASK) == XLOG_HEAP_HOT_UPDATE &&
            header->orig_lsn && GxidLocalXid(PartWALRecordGxid(header)) == record->xl_xid)
        {
            proof->checkpointed_hot_plsn = plsn;
            proof->checkpointed_hot_lsn = header->orig_lsn;
            proof->checkpointed_hot_writer = PartWALRecordGxid(header);
            proof->checkpointed_hot_xid = ShardDataRecordShardXid(proof->shard, record, decoded);
        }
        proof->reader->record=NULL;pfree(decoded);
    }
}

/* Verify holes as well as populated slots. There is no native writer or
 * prepared branch on this new learner, so every nonzero slot must occur
 * in the directed baseline, even if no surviving tuple references it. */
static void
verify_learner_clog_files(Oid shard, TransactionId first, uint32 count,
                         const ShardClogSlot *expected, uint32 populated)
{
    char dir[MAXPGPATH], path[MAXPGPATH];
    ShardClogSlot zero = {0}, chunk[128];
    struct dirent *de;
    uint32 found = 0;
    DIR *d;

    snprintf(dir, sizeof(dir), "%s/pg_shard_twophase/%u", DataDir, shard);
    d = AllocateDir(dir);
    if (!d && errno != ENOENT) elog(ERROR, "cannot inspect learner prepared inventory: %m");
    if (d)
    {
        while ((de = ReadDir(d, dir)) != NULL)
            if (strcmp(de->d_name, ".") && strcmp(de->d_name, ".."))
                elog(ERROR, "learner baseline has a remaining two-phase membership");
        FreeDir(d);
        fsync_fname(dir, true);
    }
    snprintf(dir, sizeof(dir), "%s/%s/%u", DataDir, SHARD_CLOG_DIR, shard);
    d = AllocateDir(dir);
    if (!d) elog(ERROR, "cannot inspect learner CLOG inventory: %m");
    while ((de = ReadDir(d, dir)) != NULL)
    {
        struct stat st;
        char canonical[16], extra;
        unsigned seg;
        int fd;
        off_t off;
        if (!strcmp(de->d_name, ".") || !strcmp(de->d_name, "..")) continue;
        if (strlen(de->d_name) != 8 || sscanf(de->d_name, "%8x%c", &seg, &extra) != 1 ||
            (uint64)seg * SHARD_CLOG_XIDS_PER_SEGMENT > SHARD_XID_MASK)
            elog(ERROR, "invalid new learner CLOG segment");
        snprintf(canonical, sizeof(canonical), "%08X", seg);
        if (strcmp(canonical, de->d_name)) elog(ERROR, "noncanonical new learner CLOG segment");
        snprintf(path, sizeof(path), "%s/%s", dir, de->d_name);
        fd = OpenTransientFile(path, O_RDONLY | PG_BINARY | O_NOFOLLOW);
        if (fd < 0) elog(ERROR, "cannot open learner CLOG segment: %m");
        PG_TRY();
        {
            if (fstat(fd,&st) || !S_ISREG(st.st_mode) || st.st_nlink != 1 ||
                st.st_size % sizeof(*chunk) ||
                (uint64)st.st_size > (uint64)SHARD_CLOG_XIDS_PER_SEGMENT * sizeof(*chunk))
                elog(ERROR, "invalid extent of learner CLOG segment");
            for (off = 0; off < st.st_size; )
            {
                Size bytes = Min((off_t)sizeof(chunk), st.st_size - off);
                size_t j;
                if (pg_pread(fd, chunk, bytes, off) != (ssize_t)bytes)
                    elog(ERROR, "incomplete learner CLOG segment read");
                for (j = 0; j < bytes / sizeof(*chunk); j++)
                {
                    TransactionId xid = (uint64)seg * SHARD_CLOG_XIDS_PER_SEGMENT + off / sizeof(*chunk) + j;
                    uint32 pos = ShardXidDistance(first, xid);
                    const ShardClogSlot *want = pos < count ? &expected[pos] : &zero;
                    if (memcmp(want, &chunk[j], sizeof(*want)))
                        elog(ERROR, "learner CLOG differs from its directed baseline at xid %u", xid);
                    if (memcmp(want,&zero,sizeof(*want))) found++;
                }
                off += bytes;
                CHECK_FOR_INTERRUPTS();
            }
            if (pg_fsync(fd)) elog(ERROR, "cannot sync learner CLOG: %m");
        }
        PG_FINALLY(); { CloseTransientFile(fd); } PG_END_TRY();
    }
    FreeDir(d);
    if (found != populated) elog(ERROR, "new learner is missing populated directed baseline CLOG slots");
    fsync_fname(dir, true);
    fsync_fname(SHARD_CLOG_DIR, true);
}

static void
verify_learner_transaction_inventory(Oid shard, ImageHistory *history, uint64 begin, uint64 end)
{
    PartWALCtrlShardXidState xs = {0};
    ShardClogSlot zero = {0}, *expected = NULL;
    TransactionId first = 0;
    uint64 reset = 0, last = 0, plsn;
    uint32 count = 0, populated = 0, cursor = 0;
    if (!begin || end > (uint64)history->count || begin >= end)
        elog(ERROR, "invalid directed baseline bounds for learner inventory");
    for (plsn = begin + 1; plsn < end; plsn++)
    {
        ImageHistoryEntry *entry = &history->entries[plsn - 1];
        const PartWALRecord *h = &entry->header;
        if (h->partition_lsn != plsn) elog(ERROR, "learner image history is not contiguous");
        if (!PartWALRecordIsCtrl(h)) continue;
        if (h->info == PARTWAL_CTRL_SHARD_XID_STATE)
        {
            if (reset || h->data_len != sizeof(xs)) elog(ERROR, "invalid learner XID reset");
            image_history_read(history, entry, &xs, sizeof(xs));
            if (xs.reserved) elog(ERROR, "invalid learner XID reset flags");
            reset = last = plsn;
            first = xs.trunc_before ? xs.trunc_before : FIRST_SHARD_XID;
            count = xs.alloc_wm ? ShardXidDistance(first, xs.alloc_wm) : 0;
            if (count >= SHARD_XID_HALF || count > Min((uint64)MaxAllocSize, (uint64)work_mem*1024) / sizeof(*expected))
                elog(ERROR, "learner CLOG inventory exceeds the recovery memory bound");
            expected = palloc0(Max((Size)count,1) * sizeof(*expected));
        }
        else if (h->info == PARTWAL_CTRL_SHARD_PREPARED)
            elog(ERROR, "new learner recovery requires a directed baseline without prepared branches");
        else if (h->info == PARTWAL_CTRL_SHARD_CLOG)
        {
            PartWALCtrlShardClog *c;
            uint32 pos, j;
            if (!reset || h->data_len < sizeof(*c) ||
                h->data_len > PartWALCtrlShardClogSize(SHARD_CLOG_BASELINE_CHUNK))
                elog(ERROR, "invalid directed learner CLOG chunk");
            c = palloc(h->data_len);
            image_history_read(history, entry, c, h->data_len);
            pos = ShardXidDistance(first, c->first_sxid);
            if (!c->nslots || pos < cursor || pos >= count || c->nslots > count - pos ||
                c->nslots > SHARD_CLOG_BASELINE_CHUNK || h->data_len != PartWALCtrlShardClogSize(c->nslots))
                elog(ERROR, "overlapping or invalid directed learner CLOG chunk");
            memcpy(expected+pos, PartWALCtrlShardClogSlots(c), c->nslots*sizeof(*expected));
            for (j = 0; j < c->nslots; j++)
            {
                const ShardClogSlot *slot = &expected[pos+j];
                if (memcmp(slot, &zero, sizeof(*slot))) populated++;
            }
            cursor = pos + c->nslots;
            last = plsn;
            pfree(c);
        }
    }
    if (!reset || !ShardXidVerifyLearnerBaseline(shard, xs.alloc_wm, xs.trunc_before,
                                                xs.vacuum_xid, reset, last))
        elog(ERROR, "learner XID allocator differs from its directed baseline");
    verify_learner_clog_files(shard, first, count, expected, populated);
    ShardClogVerifyLearnerRedoFences(shard, first, count, GetFlushRecPtr(NULL));
    pfree(expected);
}

/* A node recovering an added learner already holds the exclusive node and
 * relation fences. Its directed FULL must close exactly at the proven cut. */
/* A lagging former leader can qualify at one complete earlier boundary.
 * Only byte/length mismatch may trigger that second, independent proof. */
/* HOT redo uses FirstCommandId for both tuple headers. The original writer
 * stamps the statement's command ID, which only orders commands within that
 * transaction. Compare these two representations only for the final logged
 * local HOT on this block and a closed original branch. The caller still
 * syncs that exact slot, verifies its canonical decision, and hashes every
 * byte of this private page. No on-disk tuple or transaction state changes. */
static bool
image_normalize_closed_hot(ImageProof *proof, ImagePage *expected, Page page)
{
    ItemId old_item, new_item;
    HeapTupleHeader old_tuple, new_tuple;
    ImageOutcome *outcome;
    CommandId command;

    if (!proof->local_window_start || PageIsNew(page) ||
        expected->hot_plsn < proof->local_window_start ||
        expected->hot_plsn != expected->image_at ||
        !OffsetNumberIsValid(expected->hot_old) || !OffsetNumberIsValid(expected->hot_new) ||
        expected->hot_old >= expected->hot_new || expected->hot_new > PageGetMaxOffsetNumber(page))
        return false;
    outcome = hash_search(proof->outcomes, &expected->hot_xid, HASH_FIND, NULL);
    if (!outcome || !outcome->known || !outcome->terminal_verified || outcome->unresolved_terminal ||
        outcome->prepared_writer != expected->hot_writer || outcome->expected.global_xid != expected->hot_writer ||
        !outcome->prepared_sts || outcome->expected.start_ts != outcome->prepared_sts || outcome->expected.parent_xid ||
        outcome->expected.status != TXN_COMMITTED || !outcome->expected.commit_ts ||
        memcmp(&outcome->actual, &outcome->expected, sizeof(ShardClogSlot)))
        return false;
    old_item = PageGetItemId(page, expected->hot_old);
    new_item = PageGetItemId(page, expected->hot_new);
    if (!ItemIdIsNormal(old_item) || !ItemIdIsNormal(new_item))
        return false;
    old_tuple = (HeapTupleHeader) PageGetItem(page, old_item);
    new_tuple = (HeapTupleHeader) PageGetItem(page, new_item);
    if (((old_tuple->t_infomask | new_tuple->t_infomask) & (HEAP_COMBOCID | HEAP_MOVED)) ||
        HeapTupleHeaderGetRawXmax(old_tuple) != expected->hot_xid ||
        HeapTupleHeaderGetRawXmin(new_tuple) != expected->hot_xid ||
        TransactionIdIsValid(HeapTupleHeaderGetRawXmax(new_tuple)))
        return false;
    command = HeapTupleHeaderGetRawCommandId(old_tuple);
    if (command == FirstCommandId || command == InvalidCommandId ||
        command != HeapTupleHeaderGetRawCommandId(new_tuple))
        return false;
    HeapTupleHeaderSetCmax(old_tuple, FirstCommandId, false);
    HeapTupleHeaderSetCmin(new_tuple, FirstCommandId);
    return true;
}

static bool
image_pages_match(ImageProof *proof, Oid shard, int64 boundary, bool allow_lag)
{
    for(int i=0;i<proof->local.nrels;i++)
    {
        ForkNumber fork;Relation rel=proof->relations[i];SMgrRelation smgr=RelationGetSmgr(rel);
        for(fork=MAIN_FORKNUM;fork<=MAX_FORKNUM;fork++)
        {
            BlockNumber block;
            PartDistReplicaObservationFault(2);
            /* log_newpage_range omits PageIsNew blocks. A former writer can
             * have allocated an empty first visibility-map block with no WAL
             * image. An absent VM and a byte-zero VM assert no visibility for
             * any tuple. Never infer an extra heap, index, FSM or nonempty VM
             * page from this rule. The caller holds the relation and storage
             * locks and has already flushed and synced every fork. */
            if (proof->own && proof->local.rels[i].role == SHARD_REL_MAIN &&
                fork == VISIBILITYMAP_FORKNUM && proof->actual[i][fork] == 1 &&
                proof->historical[i][fork] == 0)
            {
                ImageKey key = {i, fork, 0};
                PGAlignedBlock vm;
                static const char zero[BLCKSZ] = {0};

                if (!hash_search(proof->pages, &key, HASH_FIND, NULL))
                {
                    smgrread(smgr, fork, 0, vm.data);
                    if (memcmp(vm.data, zero, BLCKSZ) == 0)
                    {
                        proof->zero_holes++;
                        continue;
                    }
                }
            }
            if(proof->actual[i][fork]!=proof->historical[i][fork] && allow_lag) return false;
            if(proof->actual[i][fork]!=proof->historical[i][fork])
                ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("current physical length differs from retained log history"),
                    errdetail("role=%u ordinal=%u fork=%d current=%u logged=%u",proof->local.rels[i].role,proof->local.rels[i].ord,fork,proof->actual[i][fork],proof->historical[i][fork])));
            for(block=0;block<proof->actual[i][fork];block++)
            {
                ImageKey key={i,fork,block};ImagePage *expected=hash_search(proof->pages,&key,HASH_FIND,NULL);
                PGAlignedBlock page;unsigned char digest[PG_SHA256_DIGEST_LENGTH];
                CHECK_FOR_INTERRUPTS();
                smgrread(smgr,fork,block,page.data);
                /* PG log_newpage_range omits PageIsNew blocks. Extension
                 * to a later logged block creates zero-filled sparse
                 * holes. Accept only bytes that were NEVER referenced in
                 * the complete retained history and are entirely zero;
                 * an earlier page reset to zero is not such a hole. The
                 * enclosing length check still binds the exact EOF. */
                if (!expected)
                {
                    static const char zero[BLCKSZ]={0};
                    if (memcmp(page.data,zero,BLCKSZ)==0)
                    {
                        proof->zero_holes++;
                        continue;
                    }
                }
                PartDistReplicaObservationFault(4);
                if(!expected || expected->image_at<=proof->base || expected->image_at>(uint64)boundary || expected->changed_at!=expected->image_at)
                    ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("physical page lacks a complete final logged image"),
                        errdetail("role=%u ordinal=%u fork=%d block=%u image_plsn=%llu last_change=%llu baseline=(%llu,%llu)",
                            proof->local.rels[i].role,proof->local.rels[i].ord,fork,block,
                            (unsigned long long)(expected?expected->image_at:0),
                            (unsigned long long)(expected?expected->changed_at:0),
                            (unsigned long long)proof->base,(unsigned long long)proof->end)));
                if(!PageIsVerifiedExtended(page.data,block,0))elog(ERROR,"current page failed image checksum verification");
                if(fork==MAIN_FORKNUM && (proof->local.rels[i].role==SHARD_REL_MAIN || proof->local.rels[i].role==SHARD_REL_TOAST))
                    PartDistReplicaCanonicalHeap(page.data,RelationGetDescr(rel),rel->rd_rel->reltoastrelid,shard,true,NULL);
                ((PageHeader)page.data)->pd_checksum=0;image_hash(page.data,BLCKSZ,digest);
                PartDistReplicaObservationFault(1);
                if (memcmp(digest,expected->digest,sizeof(digest)) &&
                    image_normalize_closed_hot(proof,expected,page.data))
                    image_hash(page.data,BLCKSZ,digest);
                if(allow_lag && memcmp(digest,expected->digest,sizeof(digest))) return false;
                if(memcmp(digest,expected->digest,sizeof(digest)))
                    ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("physical page differs from committed full-page image"),
                        errdetail("role=%u ordinal=%u fork=%d block=%u image_plsn=%llu",proof->local.rels[i].role,proof->local.rels[i].ord,fork,block,(unsigned long long)expected->image_at)));
            }
        }
    }
    return true;
}

static Datum
verify_shard_log_image(Oid shard, int64 boundary, uint64 directed_start, int64 retained, bool allow_lag, uint64 local_window_start, OwnAbortWindow *own)
{
    Oid relids[SHARD_FILESET_MAX_RELS];
    ImageProof *proof;HASHCTL ctl={0};
    ImageHistory *history;int i;uint64 next=1;char *answer=NULL;
    bool matched = false;
    void **permit=find_rendezvous_variable("partdist_verified_handover_reconciliation_v1");
    /* The private prefix recheck follows a full comparison in the same
     * standalone statement. Its own storage reservation can now own an XID.
     * Every public/first pass still rejects an existing business XID. */
    if(!superuser() || IsSubTransaction() || !enableFsync || boundary<=0 ||
       (!directed_start && (IsTransactionBlock() ||
        (!retained && TransactionIdIsValid(GetTopTransactionIdIfAny()) && !*permit && !PartDistReplicaObservationActive()))))
        ereport(ERROR,(errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),errmsg("logged-image comparison requires durable standalone superuser autocommit")));
    ShardDurablePinTransaction();
    if (!ShardStorageTryTransactionWriteLock(shard))
        ereport(ERROR,(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                       errmsg("logged-image storage is reserved by an in-flight creation"),
                       errhint("Release the Raft transition and retry the original request.")));
    proof=palloc0(sizeof(*proof));proof->shard=shard;
    proof->limit=Min((uint64)fileset_exclusive_baseline_max_blocks,(uint64)work_mem*1024/256);
    if(!ConditionalLockRelationOid(shard,AccessExclusiveLock))
        ereport(ERROR,(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
            errmsg("logged-image comparison requires an idle replica"),
            errhint("Retry the same management request after concurrent relation access finishes.")));
    proof->relations[0]=relation_open(shard,NoLock);
    if(!PartDistReplaySchemaPresent(shard) || BuildShardFileSetEx(shard,&proof->local,relids)<1 || relids[0]!=shard)
        elog(ERROR,"logged-image comparison requires the durable immutable replica schema");
    /* A toast relation or an index can have an independent locker.
     * Preserve all images from before the first comparison through the
     * worker's overlapping ShareLocks, including VACUUM and file rewrites. */
    proof->local_window_start = local_window_start;
    proof->own = own;
    if (local_window_start)
        for (i = 1; i < proof->local.nrels; i++)
            if (!ConditionalLockRelationOid(relids[i], ShareLock))
                ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                                errmsg("former writer image fileset is busy")));
    if (own)
        for (i = 1; i < own->count; i++)
            own->proven[i] = local_plain_abort(shard, &own->records[i-1], &own->records[i]);
    ctl.keysize=sizeof(ImageKey);ctl.entrysize=sizeof(ImagePage);
    proof->pages=hash_create("replica logged pages",128,&ctl,HASH_ELEM|HASH_BLOBS);
    ctl.keysize=sizeof(TransactionId);ctl.entrysize=sizeof(ImageOutcome);
    proof->outcomes=hash_create("replica logged outcomes",128,&ctl,HASH_ELEM|HASH_BLOBS);
    proof->reader=XLogReaderAllocate(wal_segment_size,NULL,XL_ROUTINE(),NULL);
    if(!proof->reader)elog(ERROR,"cannot allocate logged-image reader");
    if (!PartWALConflictReplayTryExclusive(shard))
        ereport(ERROR,(errcode(ERRCODE_LOCK_NOT_AVAILABLE),errmsg("logged-image comparison storage is busy"),
                       errhint("Release the Raft transition and retry the original request.")));
    PG_TRY();
    {
        /* Choose the final complete baseline while holding the stream lock.
         * Earlier physical records still contribute EOF/history evidence,
         * but superseded transaction states are represented by this baseline
         * rather than replayed into its final referenced CLOG slots. */
        history=image_history_index(shard);
        if (retained)
        {
            if (retained != history->count || boundary >= retained || boundary <= 0)
                elog(ERROR,"committed suffix or handover prefix changed before physical verification");
            history->count = (int)boundary;
        }
        proof->selected_base=image_latest_baseline(history);
        for(i=0;i<proof->local.nrels;i++)
        {
            Relation rel=i?relation_open(relids[i],AccessShareLock):proof->relations[0];ForkNumber fork;
            proof->relations[i]=rel;FlushRelationBuffers(rel);
            for(fork=MAIN_FORKNUM;fork<=MAX_FORKNUM;fork++)
            {
                BlockNumber n,b;SMgrRelation smgr=RelationGetSmgr(rel);
                if(!smgrexists(smgr,fork))continue;
                n=smgrnblocks(smgr,fork);proof->actual[i][fork]=n;proof->blocks+=n;
                if(proof->blocks>proof->limit)elog(ERROR,"logged-image comparison exceeds maintenance memory bound");
                smgrimmedsync(smgr,fork);
                if(fork!=MAIN_FORKNUM || (proof->local.rels[i].role!=SHARD_REL_MAIN && proof->local.rels[i].role!=SHARD_REL_TOAST))continue;
                for(b=0;b<n;b++)
                {
                    PGAlignedBlock page;smgrread(smgr,fork,b,page.data);
                    if(!PageIsVerifiedExtended(page.data,b,0))elog(ERROR,"invalid current page in logged-image evidence");
                    PartDistReplicaCanonicalHeap(page.data,RelationGetDescr(rel),rel->rd_rel->reltoastrelid,shard,true,NULL);
                    image_outcomes(proof,page.data);
                }
            }
        }
        if((uint64)history->count!=(uint64)boundary)
            ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                errmsg("physical image history is beyond or short of its verified boundary"),
                errdetail("shard=%u records=%d verified_boundary=%lld",shard,history->count,(long long)boundary)));
        for(i=0;i<history->count;i++)
        {
            ImageHistoryEntry *entry=&history->entries[i];
            char *body=palloc(Max(entry->header.data_len,1));
            CHECK_FOR_INTERRUPTS();
            image_history_read(history,entry,body,entry->header.data_len);
            image_record(proof,history,&entry->header,body);pfree(body);next++;
        }
        if (directed_start)
            verify_learner_transaction_inventory(shard, history, directed_start, (uint64)boundary);
        image_history_free(history);
        if (directed_start && (proof->base != directed_start || proof->end != (uint64)boundary))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("new learner does not have its exact complete directed baseline at the crash cut")));
        if(next!=(uint64)boundary+1 || !proof->base || proof->end<=proof->base ||
           proof->after_outcome>proof->end || proof->unsupported_effect>proof->end)
            ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                errmsg("logged-image evidence requires an intact baseline and supported outcome history"),
                errdetail("shard=%u next_plsn=%llu verified_boundary=%lld baseline_full=%llu baseline_end=%llu last_outcome=%llu unsupported_plsn=%llu unsupported_rmid=%u unsupported_info=%u",
                    shard,(unsigned long long)next,(long long)boundary,
                    (unsigned long long)proof->base,(unsigned long long)proof->end,
                    (unsigned long long)proof->after_outcome,
                    (unsigned long long)proof->unsupported_effect,
                    proof->unsupported_rmid,proof->unsupported_info),
                errhint("Keep the original warning, pages and retained logs. Unsupported physical or outcome history requires another verified recovery; never remove the marker manually.")));
        matched = image_pages_match(proof,shard,boundary,allow_lag);
        if (matched)
        {
            HASH_SEQ_STATUS scan;ImageOutcome *outcome;
            hash_seq_init(&scan,proof->outcomes);
            while((outcome=hash_seq_search(&scan)))
            {
                PartDistReplicaObservationFault(3);
                if(!outcome->known || outcome->unresolved_terminal ||
                   (outcome->prepared_writer && !outcome->terminal_verified) ||
                   memcmp(&outcome->actual,&outcome->expected,sizeof(ShardClogSlot)) ||
                   !ShardClogVerifyAndSyncSlot(shard,outcome->xid,&outcome->expected))
                    ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("referenced transaction outcome differs from its complete logged history"),errdetail("shard_xid=%u",outcome->xid)));
            }
        }
        if (matched) answer=psprintf("{\"format\":\"retained_full_images_v2\",\"verified_from_plsn\":1,\"verified_through_plsn\":%lld,\"baseline_full\":%llu,\"baseline_end\":%llu,\"blocks\":%llu,\"referenced_outcomes\":%ld,\"implicit_zero_holes\":%llu,\"reconstructed_inserts\":%llu%s,\"physical_images_verified\":true,\"warning_archival_authorized\":false}",
            (long long)boundary,(unsigned long long)proof->base,(unsigned long long)proof->end,(unsigned long long)proof->blocks,hash_get_num_entries(proof->outcomes),(unsigned long long)proof->zero_holes,(unsigned long long)proof->insert_deltas,
            proof->hot_deltas ? psprintf(",\"reconstructed_hot_updates\":%llu",(unsigned long long)proof->hot_deltas) : "");
    }
    PG_FINALLY();
    {
        PartWALConflictReplayUnlock(shard,true);
        if(proof->reader)XLogReaderFree(proof->reader);
    }
    PG_END_TRY();
    /* Do not enter SQL/Raft while holding PartWALConflictReplayLock: the
     * canonical decision lookup validates and synchronizes physical records
     * itself. The outer Raft caller must still recheck the immutable prefix,
     * term, configuration and physical fingerprint before any mutation. */
    if (matched)
    {
        HASH_SEQ_STATUS scan;ImageOutcome *outcome;
        if(SPI_connect()!=SPI_OK_CONNECT)elog(ERROR,"cannot verify image branch decisions");
        hash_seq_init(&scan,proof->outcomes);
        while((outcome=hash_seq_search(&scan)))
        {
            bool isnull;Datum value;bool valid;
            if(!outcome->prepared_writer)continue;
            if(SPI_execute_with_args(
                "SELECT dtxid>0 AND coord_gsid>0 AND transport_gxid=$4 AND verdict=$5 AND commit_ts=$6 "
                "FROM partdist.prepared_branch_decision($1,$2,$3)",6,
                (Oid[]){OIDOID,INT8OID,INT8OID,INT8OID,INT4OID,INT8OID},
                (Datum[]){ObjectIdGetDatum(shard),Int64GetDatum(outcome->xid),Int64GetDatum(outcome->prepared_sts),
                    Int64GetDatum(outcome->prepared_writer),Int32GetDatum(outcome->expected.status==TXN_COMMITTED?1:2),
                    Int64GetDatum(outcome->expected.commit_ts)},NULL,false,2)!=SPI_OK_SELECT || SPI_processed!=1)
                elog(ERROR,"logged-image branch has no unique canonical decision");
            value=SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull);
            valid=!isnull && DatumGetBool(value);
            if(!valid)ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),
                errmsg("logged-image terminal differs from its canonical VACU decision"),
                errdetail("shard_xid=%u original_writer=%llu",outcome->xid,(unsigned long long)outcome->prepared_writer)));
        }
        SPI_finish();
    }
    for(i=0;i<proof->local.nrels;i++)relation_close(proof->relations[i],NoLock);
    hash_destroy(proof->pages);hash_destroy(proof->outcomes);
    if (!matched) return (Datum)0;
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in,CStringGetDatum(answer)));
}

PG_FUNCTION_INFO_V1(partdist_shard_log_image_status);
Datum
partdist_shard_log_image_status(PG_FUNCTION_ARGS)
{
    return verify_shard_log_image(PG_GETARG_OID(0), PG_GETARG_INT64(1), 0, 0, false,0,NULL);
}

/* Authorize only the exact image before the foreign suffix. The relation
 * stays locked through dispatch and the comparison includes referenced CLOG
 * slots and the canonical decisions behind terminal prepared branches. */
static bool
local_terminal_matches(Oid shard, const PartWALVerifyRecord *record)
{
    const TxnMarkerPayload *m = (const TxnMarkerPayload *)record->data;
    ShardClogSlot slot = {0};
    TransactionId xid;
    int op = record->info & XLOG_XACT_OPMASK;

    if (record->rmid != RM_XACT_ID || record->len < sizeof(*m) || m->nsubxacts ||
        (m->flags & ~PARTWAL_MARKER_KNOWN_FLAGS) ||
        !(m->flags & PARTWAL_MARKER_HAS_SHARD_XID) ||
        !(m->flags & PARTWAL_MARKER_STS_IS_TSO) || !m->start_ts ||
        record->len != TxnMarkerPayloadSizeEx(0,m->flags) ||
        !(op == XLOG_XACT_COMMIT || op == XLOG_XACT_ABORT))
        return false;
    xid = *TxnMarkerShardXidPtr(m);
    if (!TransactionIdIsNormal(xid) || !record->gxid ||
        (op == XLOG_XACT_COMMIT && (!(m->flags & PARTWAL_MARKER_CTS_IS_TSO) || !m->commit_ts)) ||
        (op == XLOG_XACT_ABORT && m->commit_ts))
        return false;
    slot.global_xid = record->gxid;
    slot.status = op == XLOG_XACT_COMMIT ? TXN_COMMITTED : TXN_ABORTED;
    slot.start_ts = m->start_ts;
    slot.commit_ts = m->commit_ts;
    if (!ShardClogVerifyAndSyncSlot(shard, xid, &slot))
        return false;
    /* This narrow online path accepts a terminal only with its original
     * branch identity and a matching independently durable decision. */
    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "cannot verify former writer branch decision");
    {
        bool isnull;
        bool matched = false;
        Datum value;

        if (SPI_execute_with_args(
                "SELECT dtxid>0 AND coord_gsid>0 AND transport_gxid=$4 AND verdict=$5 AND commit_ts=$6 "
                "FROM partdist.prepared_branch_decision($1,$2,$3)", 6,
                (Oid[]){OIDOID, INT8OID, INT8OID, INT8OID, INT4OID, INT8OID},
                (Datum[]){ObjectIdGetDatum(shard), Int64GetDatum(xid), Int64GetDatum(slot.start_ts),
                          Int64GetDatum(slot.global_xid), Int32GetDatum(op == XLOG_XACT_COMMIT ? 1 : 2),
                          Int64GetDatum(slot.commit_ts)}, NULL, false, 2) == SPI_OK_SELECT && SPI_processed == 1)
        {
            value = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
            matched = !isnull && DatumGetBool(value);
        }
        SPI_finish();
        return matched;
    }
}

static bool
local_freeze_matches(Oid shard, const PartWALVerifyRecord *record)
{
    const PartWALCtrlFreezeUpdate *u = (const PartWALCtrlFreezeUpdate *)record->data;
    const PartWALFreezeEntry *entries;
    Relation heap;
    bool valid = true;
    bool seen_main = false, seen_toast = false;

    if (record->len < sizeof(*u) || u->flags || !u->nrels || u->nrels > 2 ||
        record->len != PartWALCtrlFreezeUpdateSize(u->nrels))
        return false;
    entries = (const PartWALFreezeEntry *) (u + 1);
    heap = relation_open(shard, NoLock);
    for (int i = 0; i < u->nrels && valid; i++)
    {
        const PartWALFreezeEntry *e = &entries[i];
        Relation rel;

        if (e->reserved || e->ord || !(e->role == SHARD_REL_MAIN ||
            (e->role == SHARD_REL_TOAST && OidIsValid(heap->rd_rel->reltoastrelid))))
        {
            valid = false;
            break;
        }
        if ((e->role == SHARD_REL_MAIN && seen_main) || (e->role == SHARD_REL_TOAST && seen_toast))
        {
            valid = false;
            break;
        }
        if (e->role == SHARD_REL_MAIN)
            seen_main = true;
        else
            seen_toast = true;
        rel = e->role == SHARD_REL_MAIN ? heap : relation_open(heap->rd_rel->reltoastrelid,AccessShareLock);
        valid = rel->rd_rel->relfrozenxid == e->relfrozenxid && rel->rd_rel->relminmxid == e->relminmxid;
        if (rel != heap) relation_close(rel,AccessShareLock);
    }
    relation_close(heap,NoLock);
    return valid;
}

/* The transport descriptor and the heap WAL record independently identify
 * the updating transaction. Bind the shard xid stamped on the new tuple to
 * the prepared marker as well, including records carrying a full page image. */
static bool
local_hot_branch_matches(Oid shard, const PartWALVerifyRecord *r, TransactionId sxid)
{
    XLogRecord *wal = (XLogRecord *) r->data;
    XLogReaderState *reader;
    DecodedXLogRecord *decoded;
    char *error = NULL;
    bool matches;

    if (r->len < SizeOfXLogRecord || wal->xl_tot_len != r->len ||
        wal->xl_rmid != RM_HEAP_ID || ((wal->xl_info & ~XLR_INFO_MASK) != XLOG_HEAP_HOT_UPDATE &&
         (wal->xl_info & ~XLR_INFO_MASK) != (XLOG_HEAP_INIT_PAGE | XLOG_HEAP_INSERT)) ||
        wal->xl_xid != GxidLocalXid(r->gxid))
        return false;
    reader = XLogReaderAllocate(wal_segment_size, NULL, XL_ROUTINE(), NULL);
    if (!reader)
        elog(ERROR, "cannot allocate former writer heap WAL reader");
    decoded = palloc(DecodeXLogRecordRequiredSpace(r->len));
    matches = DecodeXLogRecord(reader, decoded, wal, r->orig_lsn, &error) &&
              ShardDataRecordShardXid(shard, wal, decoded) == sxid;
    pfree(decoded);
    XLogReaderFree(reader);
    return matches;
}

/* A prepared slot may already carry its final state on the former writer.
 * Bind the transport writer, original DTX id, shard xid and start timestamp
 * to the same committed PREPARE pair and later terminal inside this batch.
 * A coordinator's timestamp-free choice alone cannot close it. */
static bool
local_prepare_matches(Oid shard, const PartWALVerifyRecord *records, int count,
                      int at, const DtxRecordPayload *prep)
{
    const PartWALVerifyRecord *r = &records[at];
    const TxnMarkerPayload *m = (const TxnMarkerPayload *) r->data;
    TransactionId xid;

    if (r->len < sizeof(*m) || m->nsubxacts || m->commit_ts || !m->start_ts ||
        (m->flags & ~PARTWAL_MARKER_KNOWN_FLAGS) ||
        !(m->flags & PARTWAL_MARKER_HAS_SHARD_XID) || !(m->flags & PARTWAL_MARKER_STS_IS_TSO) ||
        r->len != TxnMarkerPayloadSizeEx(0,m->flags))
        return false;
    xid = *TxnMarkerShardXidPtr(m);
    if (!TransactionIdIsNormal(xid))
        return false;
    for (int i = 0; i < at; i++)
    {
        const PartWALVerifyRecord *data = &records[i];

        if (data->flags == PARTWAL_FLAG_DATA && data->rmid == RM_HEAP_ID &&
            data->gxid == r->gxid && !local_hot_branch_matches(shard, data, xid))
            return false;
    }
    for (int i = at + 1; i < count; i++)
    {
        const PartWALVerifyRecord *t = &records[i];
        const TxnMarkerPayload *end = (const TxnMarkerPayload *) t->data;
        bool matched, isnull;
        int op = t->info & XLOG_XACT_OPMASK;
        Datum value;

        if (t->flags != PARTWAL_FLAG_MARKER || t->gxid != r->gxid)
            continue;
        if ((op != XLOG_XACT_COMMIT && op != XLOG_XACT_ABORT) ||
            t->len < sizeof(*end) || end->nsubxacts ||
            (end->flags & ~PARTWAL_MARKER_KNOWN_FLAGS) || !(end->flags & PARTWAL_MARKER_HAS_SHARD_XID) ||
            t->len != TxnMarkerPayloadSizeEx(0,end->flags) ||
            *TxnMarkerShardXidPtr(end) != xid || end->start_ts != m->start_ts)
            return false;
        if (SPI_connect() != SPI_OK_CONNECT) elog(ERROR,"cannot verify original prepared branch");
        matched = SPI_execute_with_args(
            "SELECT dtxid=$4 AND coord_gsid=$5 AND transport_gxid=$6 AND verdict=$7 AND commit_ts=$8 "
            "FROM partdist.prepared_branch_decision($1,$2,$3)",8,
            (Oid[]){OIDOID,INT8OID,INT8OID,INT8OID,INT8OID,INT8OID,INT4OID,INT8OID},
            (Datum[]){ObjectIdGetDatum(shard),Int64GetDatum(xid),Int64GetDatum(m->start_ts),
                Int64GetDatum(prep->dtxid),Int64GetDatum(prep->coord_gsid),Int64GetDatum(r->gxid),
                Int32GetDatum(op == XLOG_XACT_COMMIT ? 1 : 2),Int64GetDatum(end->commit_ts)},
            NULL,false,2) == SPI_OK_SELECT && SPI_processed == 1;
        if (matched)
        {
            value = SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull);
            matched = !isnull && DatumGetBool(value);
        }
        SPI_finish();
        return matched;
    }
    return false;
}

/* The worker has no physical action for a DTX record. Coordinator delivery
 * effects belong to Raft apply; verify the exact local group and original
 * timestamped decision before including a choice, decision or cleanup. */
static bool
local_coordinator_matches(Oid shard, const PartWALVerifyRecord *record)
{
    const DtxRecordPayload *d = (const DtxRecordPayload *)record->data;
    bool matched, isnull;
    Datum value;
    const char *sql =
        "SELECT CASE WHEN $4=5 THEN "
        "      NOT EXISTS (SELECT FROM partdist.dtx_decision WHERE dtxid=$3) "
        "  AND NOT EXISTS (SELECT FROM partdist.dtx_commit_decided WHERE dtxid=$3) "
        "  AND (i.verdict=1 AND i.commit_ts>0 OR i.verdict=2 AND i.commit_ts=0) "
        "ELSE ((i.verdict=1 AND i.commit_ts>0 AND ($4<>2 OR i.commit_ts=$5)) "
        " OR ($4=2 AND i.verdict=2 AND i.commit_ts=0 AND $5=0)) "
        " AND EXISTS (SELECT FROM partdist.dtx_outcome o, "
        "      partdist.partwal_read_dtx_record($1,$6) r "
        "      WHERE o.coord_gsid=$2 AND o.dtxid=$3 AND o.decided_plsn>0 "
        "      AND r.coord_gsid=$2 AND r.dtxid=$3 AND r.kind=$4 "
        "      AND r.verdict=i.verdict AND o.participants=r.participants) END "
        "FROM partdist.dtx_peek($2,$3) i WHERE $2=partdist.global_id_for_partition($1)";

    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "cannot verify local coordinator record");
    matched = SPI_execute_with_args(sql, 6,
        (Oid[]){OIDOID, INT8OID, INT8OID, INT4OID, INT8OID, INT8OID},
        (Datum[]){ObjectIdGetDatum(shard), Int64GetDatum(d->coord_gsid),
                  Int64GetDatum(d->dtxid), Int32GetDatum(record->info),
                  Int64GetDatum(d->commit_ts), Int64GetDatum(record->plsn)},
        NULL, false, 2) == SPI_OK_SELECT && SPI_processed == 1;
    if (matched)
    {
        value=SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull);
        matched=!isnull && DatumGetBool(value);
    }
    SPI_finish();
    return matched;
}

bool
PartDistVerifyLocalImagePrefix(Oid shard, int64 retained, int64 prefix,
                              const PartWALVerifyRecord *records, int count)
{
    OwnAbortWindow own = {.records=records, .count=count};

    if (!records || count <= 0 || count > 2 * SHARD_FOLLOWER_BATCH_RECORDS ||
        prefix <= 0 || retained <= prefix)
        return false;
    own.proven = palloc0(count * sizeof(bool));
    if (!verify_shard_log_image(shard,prefix,0,retained,false,records[0].plsn,&own))
        return false;
    for (int i = 0; i < count; i++)
    {
        const PartWALVerifyRecord *r = &records[i];

        if (r->flags == PARTWAL_FLAG_DATA && r->rmid == RM_HEAP_ID)
        {
            int j;
            for (j = i+1; j < count; j++)
                if (records[j].flags == PARTWAL_FLAG_DTX && records[j].info == DTX_PREPARE &&
                    records[j].gxid == r->gxid) break;
            if (j == count && !(i+1 < count && own.proven[i+1])) return false;
        }
        if (r->flags == PARTWAL_FLAG_DTX && r->info == DTX_PREPARE)
        {
            int j;
            for (j = i+1; j < count; j++)
                if (records[j].flags == PARTWAL_FLAG_MARKER && records[j].gxid == r->gxid)
                    break;
            if (j == count || (records[j].info & XLOG_XACT_OPMASK) != XLOG_XACT_PREPARE ||
                !local_prepare_matches(shard,records,count,j,(const DtxRecordPayload *)r->data))
                return false;
        }
        if (r->flags == PARTWAL_FLAG_DTX && (r->info == DTX_DECISION ||
            r->info == DTX_COMMIT_DECISION || r->info == DTX_FORGET) &&
            !local_coordinator_matches(shard,r))
            return false;
        if (r->flags == PARTWAL_FLAG_MARKER)
        {
            if ((r->info & XLOG_XACT_OPMASK) == XLOG_XACT_PREPARE)
            {
                int j;
                for (j = i-1; j >= 0; j--)
                    if (records[j].gxid == r->gxid && (records[j].flags == PARTWAL_FLAG_MARKER ||
                        (records[j].flags == PARTWAL_FLAG_DTX && records[j].info == DTX_PREPARE))) break;
                if (j < 0 || records[j].flags != PARTWAL_FLAG_DTX) return false;
            }
            else if (!own.proven[i] && !local_terminal_matches(shard,r)) return false;
        }
        if (records[i].flags == PARTWAL_FLAG_CTRL && records[i].info == PARTWAL_CTRL_FREEZE_UPDATE &&
            !local_freeze_matches(shard,&records[i]))
            return false;
    }
    return true;
}

Datum
PartDistVerifyReplayPrefix(Oid shard, int64 retained, int64 prefix)
{
    MemoryContext parent = CurrentMemoryContext;
    MemoryContext probe = AllocSetContextCreate(parent,"complete image comparison",ALLOCSET_DEFAULT_SIZES);
    Datum full;

    MemoryContextSwitchTo(probe);
    full = verify_shard_log_image(shard, retained, 0, 0, true,0,NULL);
    MemoryContextSwitchTo(parent);
    if (full) return full;
    MemoryContextDelete(probe);
    return verify_shard_log_image(shard, prefix, 0, retained, false,0,NULL);
}

bool
PartDistVerifyLearnerCrashImage(const ShardManagedDatabaseProofV1 *binding, Oid shard,
                                uint64 begin, uint64 end)
{
    if (!binding || !ShardRecoveryExclusiveHeld(binding) || !OidIsValid(shard) ||
        !begin || begin >= end || end > PG_INT64_MAX)
        return false;
    (void)verify_shard_log_image(shard, (int64)end, begin, 0, false,0,NULL);
    return true;
}

/* Historical versions installed XID_STATE on all voters, even when FULL
 * named another node. A partially replicated baseline could therefore erase
 * a committed branch from all copies of its derived shard CLOG. Only repair
 * the precise history we can prove: a co-located VACU decision, its exact
 * prepared writer and terminal marker, followed by an interrupted foreign
 * FULL whose chunks never reached this xid. No replay cursor is moved. */
static void
verify_directed_commit_history(ImageHistory *history, uint64 boundary, int node,
                               TransactionId xid, const ShardClogSlot *expected,
                               uint64 *reset_plsn, uint64 *clog_plsn)
{
    bool prepared = false, committed = false, full = false, reset = false;
    bool closed_by_handover = false;
    int i;

    if ((uint64) history->count != boundary)
        elog(ERROR, "branch recovery requires the exact committed ParWAL tail");
    for (i = 0; i < history->count; i++)
    {
        ImageHistoryEntry *entry = &history->entries[i];
        PartWALRecord *h = &entry->header;
        if (PartWALRecordIsMarker(h))
        {
            TxnMarkerPayload *m;
            TransactionId sxid;
            uint8 op = h->info & XLOG_XACT_OPMASK;
            if (h->data_len < sizeof(*m) || h->data_len > MaxAllocSize)
                elog(ERROR, "invalid branch marker size");
            m = palloc(h->data_len);
            image_history_read(history, entry, m, h->data_len);
            if ((m->flags & ~PARTWAL_MARKER_KNOWN_FLAGS) ||
                m->nsubxacts > (MaxAllocSize - sizeof(*m) - 8) / sizeof(TransactionId) ||
                h->data_len != TxnMarkerPayloadSizeEx(m->nsubxacts, m->flags))
                elog(ERROR, "invalid branch marker in recovery history");
            sxid = (m->flags & PARTWAL_MARKER_HAS_SHARD_XID) ? *TxnMarkerShardXidPtr(m) : 0;
            if (sxid == xid)
            {
                if (m->nsubxacts || !(m->flags & PARTWAL_MARKER_STS_IS_TSO) ||
                    m->start_ts != expected->start_ts || h->gxid != expected->global_xid)
                    elog(ERROR, "shard xid has another historical owner");
                if (op == XLOG_XACT_PREPARE && !m->commit_ts && !committed)
                    prepared = true;
                else if (prepared && op == XLOG_XACT_COMMIT && !full &&
                         (m->flags & PARTWAL_MARKER_CTS_IS_TSO) && m->commit_ts == expected->commit_ts)
                    committed = true;
                else
                    elog(ERROR, "branch markers disagree with the canonical commit");
            }
            pfree(m);
            continue;
        }
        if (!committed || PartWALRecordIsDtx(h))
            continue;
        if (PartWALRecordIsCtrl(h) && h->info == PARTWAL_CTRL_FILESET_UPDATE)
        {
            PartWALCtrlFilesetUpdate u;
            image_history_read(history, entry, &u, sizeof(u));
            if (!u.nrels || u.nrels > SHARD_FILESET_MAX_RELS ||
                h->data_len != PartWALCtrlFilesetUpdateSize(u.nrels))
                elog(ERROR, "invalid fileset in branch recovery history");
            if (u.flags == PARTWAL_FSUPD_PRIMARY_HANDOVER && !u.reserved)
                closed_by_handover |= full;
            else if (u.flags == PARTWAL_FSUPD_FULL_BASELINE && !full &&
                     u.reserved && u.reserved < PG_UINT16_MAX && u.reserved != node)
                full = true;
            else
                elog(ERROR, "branch recovery requires a single interrupted foreign baseline");
        }
        else if (PartWALRecordIsData(h) && full && !closed_by_handover &&
                 h->rmid == RM_XLOG_ID && (h->info & ~XLR_INFO_MASK) == XLOG_FPI)
            continue;
        else if (PartWALRecordIsCtrl(h) && full && !closed_by_handover &&
                 h->info == PARTWAL_CTRL_SHARD_XID_STATE && !reset)
        {
            PartWALCtrlShardXidState xs;
            image_history_read(history, entry, &xs, sizeof(xs));
            if (h->data_len != sizeof(xs) || xs.reserved || xs.trunc_before ||
                xs.vacuum_xid || xs.alloc_wm <= xid)
                elog(ERROR, "directed baseline does not cover the original unrecycled xid");
            reset = true;
            *reset_plsn = *clog_plsn = h->partition_lsn;
        }
        else if (PartWALRecordIsCtrl(h) && reset && !closed_by_handover &&
                 h->info == PARTWAL_CTRL_SHARD_CLOG)
        {
            PartWALCtrlShardClog chunk;
            image_history_read(history, entry, &chunk, sizeof(chunk));
            if (!chunk.nslots || chunk.nslots > SHARD_CLOG_BASELINE_CHUNK ||
                h->data_len != PartWALCtrlShardClogSize(chunk.nslots) ||
                (uint64) chunk.first_sxid + chunk.nslots > xid)
                elog(ERROR, "directed CLOG history extends beyond the proven missing suffix");
            *clog_plsn = h->partition_lsn;
        }
        else
            elog(ERROR, "unsupported history after branch commit at partition LSN %llu",
                 (unsigned long long) h->partition_lsn);
    }
    if (!prepared || !committed || !reset || !closed_by_handover)
        elog(ERROR, "no interrupted directed baseline after the original prepared commit");
}

/* Compare each retained physical record with the independent committed RDL
 * stream under the replay exclusion. Positively matching a PREPARE alone is
 * insufficient: a changed suffix could contain another owner's transaction. */
static void
verify_directed_recovery_prefix(ImageHistory *history, uint64 boundary, SPITupleTable *rdl,
                                uint64 count)
{
    uint64 i, previous = 0;
    for (i = 0; i < count; i++)
    {
        Datum v[7];
        int column;
        bool isnull;
        ImageHistoryEntry *entry;
        uint64 plsn;
        bytea *payload;
        char *physical;
        for (column = 0; column < 7; column++)
        {
            v[column] = SPI_getbinval(rdl->vals[i], rdl->tupdesc, column + 1, &isnull);
            if (isnull)
                elog(ERROR, "null committed RDL field in branch recovery");
        }
        plsn = DatumGetInt64(v[0]);
        if (!plsn || (plsn != previous && plsn != previous + 1) || plsn > history->count)
            elog(ERROR, "missing committed RDL record in branch recovery");
        previous = plsn;
        entry = &history->entries[plsn - 1];
        payload = DatumGetByteaPP(v[6]);
        if (entry->header.rmid != DatumGetInt32(v[1]) || entry->header.info != DatumGetInt32(v[2]) ||
            entry->header.flags != DatumGetInt32(v[3]) || entry->header.gxid != DatumGetInt64(v[4]) ||
            entry->header.orig_lsn != DatumGetUInt64(v[5]) ||
            entry->header.data_len != VARSIZE_ANY_EXHDR(payload))
            elog(ERROR, "physical branch recovery header differs from committed RDL");
        physical = palloc(Max(1, entry->header.data_len));
        image_history_read(history, entry, physical, entry->header.data_len);
        if (memcmp(physical, VARDATA_ANY(payload), entry->header.data_len) != 0)
            elog(ERROR, "physical branch recovery bytes differ from committed RDL");
        pfree(physical);
    }
    if (previous != boundary || boundary != history->count)
        elog(ERROR, "branch recovery RDL and physical boundaries differ");
}

PG_FUNCTION_INFO_V1(partdist_restore_directed_baseline_commit);
Datum
partdist_restore_directed_baseline_commit(PG_FUNCTION_ARGS)
{
    int64 group = PG_GETARG_INT64(0), sts = PG_GETARG_INT64(2);
    TransactionId xid = ShardXidFromSql(PG_GETARG_INT64(1));
    Oid shard;
    uint64 boundary, reset_plsn = 0, clog_plsn = 0;
    ShardClogSlot expected = {0};
    int node;
    Datum fields[6];
    bool isnull;
    int i;
    ImageHistory *history;

    if (!superuser() || !enableFsync || IsTransactionBlock() || IsSubTransaction() ||
        TransactionIdIsValid(GetTopTransactionIdIfAny()) || group <= 0 || sts <= 0 ||
        !TransactionIdIsNormal(xid))
        elog(ERROR, "directed baseline branch recovery requires durable standalone superuser autocommit");
    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "cannot inspect committed branch history");
    if (SPI_execute_with_args(
        "WITH proof AS MATERIALIZED (SELECT partdist.pg_raft_group_local_recovery_status($1) j) "
        "SELECT i.local_oid,(j->>'physical_plsn')::bigint,(j->>'local_node')::int,"
        "d.transport_gxid,d.commit_ts,j FROM proof,partdist.shard_identity i "
        "CROSS JOIN LATERAL partdist.prepared_branch_decision(i.local_oid,$2,$3) d "
        "WHERE i.global_shard_id=$1 AND j->>'local_voter'='true' "
        "AND j->>'local_recovery_verified'='true' AND j->>'rdl_config_verified'='true' "
        "AND d.coord_gsid=$1 AND d.dtxid>0 AND d.verdict=1 AND d.commit_ts>$3 "
        "AND d.transport_gxid>0 AND NOT EXISTS(SELECT FROM pg_prepared_xacts) "
        "AND partdist.dtx_pending_count()=0", 3,
        (Oid[]){INT8OID,INT8OID,INT8OID}, (Datum[]){Int64GetDatum(group),Int64GetDatum(xid),Int64GetDatum(sts)},
        NULL, false, 2) != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "original branch lacks a unique recovered voter identity and canonical VACU commit");
    for (i = 0; i < 6; i++)
    {
        fields[i] = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, i + 1, &isnull);
        if (isnull)
            elog(ERROR, "original branch recovery has a null identity or position");
    }
    shard = DatumGetObjectId(fields[0]);
    boundary = DatumGetInt64(fields[1]);
    node = DatumGetInt32(fields[2]);
    expected.global_xid = DatumGetInt64(fields[3]);
    expected.start_ts = sts;
    expected.commit_ts = DatumGetInt64(fields[4]);
    ShardDurablePinTransaction();
    if (!ShardStorageTryTransactionWriteLock(shard) ||
        !ConditionalLockRelationOid(shard, AccessExclusiveLock))
        ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                        errmsg("directed baseline recovery requires an idle replica relation")));
    if (SPI_execute_with_args(
        "SELECT 1 FROM partdist.shard_identity i, "
        "LATERAL (SELECT partdist.pg_raft_membership_status($1) j) m "
        "WHERE i.global_shard_id=$1 AND i.local_oid=$2 AND m.j->>'phase'='stable' "
        "AND NOT EXISTS(SELECT FROM unnest(ARRAY['cluster_uuid','generation','config_index',"
        "'config_term','current_term','local_node','role','committed_voters','last_log_index',"
        "'last_applied','journal_commit_index']) k WHERE m.j->k IS DISTINCT FROM $3->k) "
        "AND NOT EXISTS(SELECT FROM pg_prepared_xacts) AND partdist.dtx_pending_count()=0",
        3, (Oid[]){INT8OID,OIDOID,JSONBOID}, (Datum[]){Int64GetDatum(group),ObjectIdGetDatum(shard),fields[5]},
        NULL, false, 1) != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "replica identity or recovery boundary changed before branch reconstruction");
    if (SPI_execute_with_args(
        "SELECT plsn,(descriptor->>'rmid')::int,info,flags,(descriptor->>'gxid')::bigint,"
        "(descriptor->>'orig_lsn')::pg_lsn,decode(record_hex,'hex') "
        "FROM partdist.pg_raft_group_committed_records($1,0,$2) ORDER BY plsn", 2,
        (Oid[]){INT8OID, INT8OID}, (Datum[]){Int64GetDatum(group), Int64GetDatum(boundary)},
        NULL, false, 0) != SPI_OK_SELECT)
        elog(ERROR, "cannot load committed data history for branch recovery");

    if (!PartWALConflictReplayTryExclusive(shard))
        ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                        errmsg("directed baseline recovery requires an idle replica")));
    PG_TRY();
    {
        history = image_history_index(shard);
        verify_directed_recovery_prefix(history, boundary, SPI_tuptable, SPI_processed);
        verify_directed_commit_history(history, boundary, node, xid, &expected, &reset_plsn, &clog_plsn);
        image_history_free(history);
        ShardXidRestoreDirectedCommit(shard, xid, expected.global_xid, sts, expected.commit_ts,
                                      reset_plsn, clog_plsn);
    }
    PG_FINALLY();
    {
        PartWALConflictReplayUnlock(shard, true);
    }
    PG_END_TRY();
    SPI_finish();
    PG_RETURN_INT64(expected.commit_ts);
}
