/*
 * partwal_sync.c
 *
 * parwal-2.0 synchronous PartWAL write path — shared memory ring buffer.
 *
 * Design mirrors PostgreSQL's WAL buffer (XLogCtlData):
 *
 *   XLogInsert()   -> PartWALInsert(): write descriptor to PartWALCtl.slots[]
 *   XLogFlush(lsn) -> PartWALFlush(lsn): drain slots to pg_parwal, fsync
 *
 * wal_insert_hook fires inside XLogInsert() after the WAL record is placed
 * into XLogCtl's shared buffer.  PartWALInsert() writes a small descriptor
 * (partition_id, relfilenode, end_lsn, rmid, info) to the PartWALCtl ring
 * buffer.  At XACT_EVENT_PRE_COMMIT/PRE_PREPARE the backend calls
 * PartWALFlush() which drains the ring buffer to pg_parwal files and fsyncs
 * -- strictly before XLogFlush() writes the pg_wal commit record, maintaining
 * the [A] pg_parwal fsync < [B] pg_wal commit fsync atomicity invariant.
 *
 * Group commit: PartWALFlush() also writes any other backends' valid slots
 * with orig_lsn <= upto_lsn.  If flushed_upto >= upto_lsn another backend
 * already covered our records -- return immediately with zero I/O.
 *
 * Duplicate-block fix: PartWALInsert() breaks after the first matching block
 * reference per WAL record, preventing duplicate entries for cross-page
 * UPDATEs whose WAL record carries the same relfilenode in multiple blocks.
 *
 * ScanWALRangeForPartition() is kept for DemuxCrashRecovery: reads pg_wal
 * segments and writes data_len>0 records for any records missed at runtime.
 */
#include "postgres.h"
#include "storage/dsm.h"
#include "storage/ipc.h"
#include "storage/proc.h"
#include "postmaster/bgworker.h"
#include "tcop/tcopprot.h"
#include "utils/snapmgr.h"
#include "libpq/pqsignal.h"

#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "partwal_sync.h"
#include "dtx_coordinator.h"
#include "dtx_record.h"
#include "partwal_pristine.h"
#include "partition_wal.h"
#include "partition_wal_header.h"
#include "partition_wal_writer.h"
#include "demux_worker.h"
#include "shard_fileset.h"
#include "shard_native_storage.h"
#include "shard_replay.h"
#include "shard_xid.h"		/* U-P5-1：MARKER 携带分片 xid */
#include "shard_worker_create.h"
#include "global_mvcc.h"		/* T7.32：中止路径禁读 catalog 取节点号 */

#include "access/heapam_xlog.h"
#include "access/rmgr.h"
#include "access/xact.h"
#include "catalog/storage_xlog.h"
#include "catalog/pg_control.h"
#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "access/xloginsert.h"
#include "access/xlogreader.h"
#include "access/xlogrecord.h"
#include "fmgr.h"
#include "access/htup_details.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"        /* GetCurrentTimestamp（TSO 就位前的时间源）*/
#include "tso.h"                    /* T4.4：TsoMarkerCommitTs 换源 */

/*
 * 切主重构·prepare 接线（计划文档 §4 阶段 3 四步设计的第 2 步）。
 *
 * pg_partdist 不依赖 pg_raft，复制动作经 PostgreSQL rendezvous variable 注入：
 * pg_raft 的 _PG_init 把它的复制函数指针写进
 * "partdist_partwal_replicate_hook"；PartWALFlush 在 [A]（本地 parwal fsync）
 * 完成后、[B]（pg_wal 提交 fsync）之前，对本事务涉及的每个分区调用它。
 * 未装载 pg_raft / 未启用 raft 时指针为空，零开销。
 * 挂钩内部凑不齐多数派会 ERROR —— 事务在 prepare 即中止（步骤 4 语义）。
 */
typedef void (*PartWALReplicateHook) (Oid partition_id);
static void **partwal_replicate_hook_rv = NULL;
char *partwal_native_archive_directory = NULL;

/* ================================================================== */
/* Shmem names / tranche                                               */
/* ================================================================== */

#define PARTWAL_CTL_SHMEM_NAME    "pg_partdist_wal_ctl"
#define PARTWAL_HASH_SHMEM_NAME   "pg_partdist_relfile_hash"
#define PARTWAL_SYNC_LOCK_TRANCHE "pg_partdist_sync"

/* ================================================================== */
/* RelFileNumber -> partition_id lookup hash                           */
/* ================================================================== */

typedef struct PartWALRelEntry
{
    RelFileLocator locator;    /* complete physical identity: tablespace, database, file */
    Oid           partition_id;
    ShardWorkerCreateOwner owner; /* pid=0 means no active create reservation */
} PartWALRelEntry;

static bool
partwal_same_owner(const ShardWorkerCreateOwner *a, const ShardWorkerCreateOwner *b)
{
    return a->pid != 0 && a->pid == b->pid &&
        memcmp(&a->operation, &b->operation, sizeof(a->operation)) == 0 &&
        memcmp(&a->cluster, &b->cluster, sizeof(a->cluster)) == 0 &&
        memcmp(&a->target_incarnation, &b->target_incarnation, sizeof(a->target_incarnation)) == 0;
}

/* Shared control block (ring buffer + flushed_upto + lock) */
PartWALCtlData *PartWALCtl    = NULL;

/* Relfilenode -> partition_id hash (protected by PartWALCtl->lock) */
static HTAB    *PartWALRelHash = NULL;

/*
 * Per-backend max LSN tracked during PartWALInsert().
 * Mirrors XLogInsert's "insertion point" tracking.
 * Passed implicitly to PartWALFlush() when upto_lsn == InvalidXLogRecPtr.
 */
static XLogRecPtr partwal_my_max_lsn = InvalidXLogRecPtr;

/*
 * 本事务已由 PartWALFlush 落盘的最大 LSN。partwal_my_max_lsn 在 flush 结束时
 * 就被清掉（它表达的是"还有未落盘的插入"），但中止路径需要知道"字节其实已经
 * 在盘上了"才能决定要不要补 ABORT 标记 —— 那个事实由这个变量保存到事务结束。
 */
static XLogRecPtr partwal_my_flushed_lsn = InvalidXLogRecPtr;

/*
 * Per-backend WAL content capture array.
 *
 * Each PartWALInsert() call that matches a tracked partition allocates a
 * copy of the raw XLogRecord bytes (in TopMemoryContext) and appends an
 * entry here.  PartWALFlush() looks up entries by orig_lsn and passes the
 * bytes to AppendPartWALRecord() so pg_parwal records carry the full WAL
 * body (data_len > 0), enabling self-contained replica replay.
 *
 * Entries are freed and the count reset by FreePartWALPendingContent(),
 * called at the end of PartWALFlush() and PartWALAbort().
 *
 * Group-commit slots (backend_id != MyBackendId) are written with
 * data_len = 0 because their content lives in the peer backend's array.
 */
static PartWALPendingContent *partwal_pending      = NULL;
static int                    partwal_pending_count = 0;
static int                    partwal_pending_cap   = 0;

static void
FreePartWALPendingContent(void)
{
    int i;
    for (i = 0; i < partwal_pending_count; i++)
    {
        if (partwal_pending[i].data != NULL)
        {
            pfree(partwal_pending[i].data);
            partwal_pending[i].data = NULL;
        }
    }
    partwal_pending_count = 0;
    /* Keep the array allocated; capacity is reused across transactions. */
}

/*
 * 本事务（本 backend）碰过的分区集合 —— MARKER、复制挂钩与 DTX 接线的
 * 唯一依据（DTX_2PC_DESIGN.md §9.1）。
 *
 * 为什么不像原来那样从 PartWALCtl->slots 里推导：group commit 下 peer backend
 * 可能已经把本事务的槽位消费掉了，此时本 backend 的 PartWALFlush 会在
 * "flushed_upto >= upto_lsn" 处提前返回，一个槽位都遍历不到 —— 于是既不写
 * 提交标记、也不触发复制，而字节其实已经落在段文件里了。改成 backend 本地
 * 记账后，谁写的盘都不影响"本事务碰了哪些分区"这个事实。
 *
 * 数组按需翻倍，不设静默上限：漏掉一个分区就是漏掉一份提交标记，
 * follower 侧该事务永远不可见。
 */
static Oid *partwal_my_touched  = NULL;
/* Monotone until transaction end: a handover-only touch stays harmless at
 * PRE_COMMIT/ABORT as well as inside its immediate emitter. Any real WAL or
 * unclassified touch upgrades it; a later handover must never downgrade it. */
static bool *partwal_my_may_modify = NULL;
static int  partwal_my_ntouched = 0;
static int  partwal_my_touched_cap = 0;

typedef struct PartWALAbortIdentity
{
    Oid shard;
    TransactionId sxid;
} PartWALAbortIdentity;
static PartWALAbortIdentity partwal_abort_identities[SHARD_XID_MAX_PER_XACT];
static int partwal_abort_count = 0;
static int64 partwal_abort_start_ts = 0;

typedef struct AbortWriterEpoch
{
    Oid shard;
    int64 group;
    int64 term;
    uint64 stamp[3];
} AbortWriterEpoch;
static AbortWriterEpoch abort_origin;
static LocalTransactionId abort_origin_lxid;

void
PartWALPreserveAbortIdentity(Oid shard, TransactionId sxid, int64 start_ts)
{
    Assert(partwal_abort_count < SHARD_XID_MAX_PER_XACT);
    Assert(OidIsValid(shard) && TransactionIdIsNormal(sxid));
    Assert(partwal_abort_count == 0 || partwal_abort_start_ts == start_ts);
    partwal_abort_identities[partwal_abort_count].shard = shard;
    partwal_abort_identities[partwal_abort_count++].sxid = sxid;
    partwal_abort_start_ts = start_ts;
}

/*
 * PartWALNoteTouched — 登记"本事务写过分区 partition_id"。
 *
 * 必须在**释放 PartWALCtl->lock 之后**调用：这里会 palloc，而 palloc 在
 * LWLock 下不安全（与本文件捕获 WAL 字节的做法同理）。
 * 集合通常只有 1~2 个元素（一个事务很少跨很多分片），线性去重足够。
 */
static void
PartWALNoteTouchedMode(Oid partition_id, bool may_modify)
{
    int i;

    for (i = 0; i < partwal_my_ntouched; i++)
        if (partwal_my_touched[i] == partition_id)
        {
            partwal_my_may_modify[i] |= may_modify;
            return;
        }

    if (partwal_my_ntouched >= partwal_my_touched_cap)
    {
        int           new_cap = (partwal_my_touched_cap == 0)
                                ? 8 : partwal_my_touched_cap * 2;
        MemoryContext old = MemoryContextSwitchTo(TopMemoryContext);

        partwal_my_touched = (partwal_my_touched == NULL)
            ? palloc(new_cap * sizeof(Oid))
            : repalloc(partwal_my_touched, new_cap * sizeof(Oid));
        partwal_my_may_modify = (partwal_my_may_modify == NULL)
            ? palloc(new_cap * sizeof(bool))
            : repalloc(partwal_my_may_modify, new_cap * sizeof(bool));
        MemoryContextSwitchTo(old);
        partwal_my_touched_cap = new_cap;
    }

    partwal_my_touched[partwal_my_ntouched] = partition_id;
    partwal_my_may_modify[partwal_my_ntouched++] = may_modify;
}

static void
PartWALNoteTouched(Oid partition_id)
{
    PartWALNoteTouchedMode(partition_id, true);
}

/*
 * 对外的触达集合读写接口（DTX 接线用，声明见 partwal_sync.h）。
 *
 * PartWALCopyTouched 必须在 PartWALFlush() **之前**调用：flush 末尾的
 * PartWALReplicateTouched() 会把集合清空。
 */
int
PartWALTouchedCount(void)
{
    return partwal_my_ntouched;
}

int
PartWALCopyTouched(Oid *out, int max)
{
    int n = partwal_my_ntouched;

    if (out != NULL && max > 0)
    {
        int copy = (n < max) ? n : max;

        memcpy(out, partwal_my_touched, copy * sizeof(Oid));
    }
    return n;
}

/*
 * P7-N43：尽力而为的 CTRL 发射（冻结账目）失败后，把它这次登进 touched 表的分区撤掉。
 * 不撤的话：同一事务里后面每一次发射都会先去复制这个坏分区、跟着失败；
 * 而事务提交点的 flush 还会再复制一遍它，把**调用方自己的事务**报错中止
 * （实测一条只读 SELECT 因此在提交点 ERROR）。撤掉后那条 CTRL 字节留在流里当孤儿，
 * 下次该分区有复制时随区间一起送走（与 leader 侧失败回滚"字节留作孤儿"同一约定）。
 */
void
PartWALTouchedTruncate(int n)
{
    if (n >= 0 && n < partwal_my_ntouched)
        partwal_my_ntouched = n;
}

/* P7-N43：尽力而为的 CTRL 发射期间，复制失败不打"分叉"标记（没有物理截断，不会分叉） */
static bool partwal_ctrl_best_effort = false;

void
PartWALSetBestEffortCtrl(bool on)
{
    partwal_ctrl_best_effort = on;
}

/*
 * ★ P7-N97：判决标记（MARKER）的复制失败同样不会分叉 —— 它只是流里的一条账，没有物理改动。
 * 计划内切主时旧主上排着的判决标记被拒（"本节点不是该分区组的 leader"），原来照样打分叉标记，
 * 这份副本被当坏副本，新主扫尾两轮（约 2 分钟）后才重供基线自愈。
 *
 * 不用 PartWALSetBestEffortCtrl 的整体开关：判决可能在调用方自己的事务里闭合（读者解 in-doubt），
 * touched 表里排在前面的是调用方自己触达的分区，它们可能带着真正的物理改动（剪枝等），
 * 复制失败照旧要打标记。所以只豁免"本次追加判决标记时才登进来"的那一段（下标 >= idx）。
 */
static int partwal_no_diverge_from = -1;

int
PartWALSetNoDivergeFrom(int idx)
{
    int prev = partwal_no_diverge_from;

    partwal_no_diverge_from = idx;
    return prev;
}

void
PartWALNoteTouchedPartition(Oid partition_id)
{
    PartWALNoteTouched(partition_id);
}

void
PartWALNoteMetadataPartition(Oid partition_id)
{
    PartWALNoteTouchedMode(partition_id, false);
}

/* ================================================================== */
/* Shmem lifecycle                                                     */
/* ================================================================== */

void
RequestPartWALSyncShmem(void)
{
    RequestAddinShmemSpace(sizeof(PartWALCtlData));
    RequestAddinShmemSpace(hash_estimate_size(PARTWAL_RELFHASH_SIZE,
                                               sizeof(PartWALRelEntry)));
    RequestNamedLWLockTranche(PARTWAL_SYNC_LOCK_TRANCHE, 1);
}

Size
PartWALSyncShmemSize(void)
{
    return sizeof(PartWALCtlData) +
           hash_estimate_size(PARTWAL_RELFHASH_SIZE, sizeof(PartWALRelEntry));
}

void
PartWALSyncShmemInit(void)
{
    bool    found;
    HASHCTL ctl;

    PartWALCtl = (PartWALCtlData *)
        ShmemInitStruct(PARTWAL_CTL_SHMEM_NAME,
                        sizeof(PartWALCtlData),
                        &found);
    if (!found)
    {
        PartWALCtl->lock              = &GetNamedLWLockTranche(PARTWAL_SYNC_LOCK_TRANCHE)[0].lock;
        PartWALCtl->write_pos         = 0;
        PartWALCtl->flushed_upto      = InvalidXLogRecPtr;
        PartWALCtl->freeze_last_check = 0;
        PartWALCtl->nvalid            = 0;
        PartWALCtl->ring_overwrites   = 0;
        PartWALCtl->capture_loss_epoch = 0;
        PartWALCtl->backpressure_flushes = 0;
        PartWALCtl->nlost             = 0;
        PartWALCtl->reprov_n          = 0;    /* 2026-10-03：自动归队等待队列 */
        PartWALCtl->reprov_active     = 0;
        PartWALCtl->lost_overflow     = false;
        PartWALCtl->diverged_pending  = true;   /* 重启前留下的分叉标记也要修 */
        PartWALCtl->repair_last_try   = 0;
        memset(PartWALCtl->slots, 0, sizeof(PartWALCtl->slots));
    }

    memset(&ctl, 0, sizeof(ctl));
    ctl.keysize   = sizeof(RelFileLocator);
    ctl.entrysize = sizeof(PartWALRelEntry);

    PartWALRelHash = ShmemInitHash(PARTWAL_HASH_SHMEM_NAME,
                                    PARTWAL_RELFHASH_SIZE,
                                    PARTWAL_RELFHASH_SIZE,
                                    &ctl,
                                    HASH_ELEM | HASH_BLOBS | HASH_SHARED_MEM);
}

uint64
PartWALCaptureLossEpoch(void)
{
    uint64 epoch;

    if (PartWALCtl == NULL)
        ereport(ERROR,
                (errmsg("pg_partdist: ParWAL capture state is unavailable for baseline certification")));
    LWLockAcquire(PartWALCtl->lock, LW_SHARED);
    epoch = PartWALCtl->capture_loss_epoch;
    LWLockRelease(PartWALCtl->lock);
    return epoch;
}

#ifdef SHARDPG_FAULT_TESTING
void
PartWALInjectCaptureLossForTest(void)
{
    if (PartWALCtl == NULL)
        ereport(ERROR,
                (errmsg("pg_partdist: ParWAL capture state is unavailable for fault injection")));
    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    PartWALCtl->capture_loss_epoch++;
    LWLockRelease(PartWALCtl->lock);
    ereport(LOG,
            (errmsg("pg_partdist: test-only simulated ParWAL capture loss before baseline END")));
}
#endif

/* ================================================================== */
/* Registration                                                        */
/* ================================================================== */

/*
 * Publish all new members under one lock.  The caller must separately prove
 * that the durable fileset is complete and belongs to this incarnation; a
 * shared-memory mapping is not such a proof.  Existing members are retained:
 * removing stale mappings requires a separately authenticated retirement.
 */
void
PartWALSyncRegisterBatch(Oid partition_id, const RelFileLocator *locators,
                         size_t count)
{
    PartWALRelEntry *entry;
    HASH_SEQ_STATUS seq;
    ShardWorkerCreateOwner owner, reserved;
    bool have_owner, have_reservation = false, found;
    bool *inserted;
    size_t i, j;
    Oid db;

    ShardWorkerCreateRegisterGuard();
    if (PartWALRelHash == NULL || PartWALCtl == NULL)
        ereport(ERROR, (errmsg("ParWAL registration shared memory is unavailable")));
    if (!OidIsValid(partition_id) || locators == NULL || count == 0 ||
        count > MaxAllocSize / sizeof(bool))
        ereport(ERROR, (errmsg("ParWAL registration requires a nonempty valid fileset")));
    db = locators[0].dbOid;
    for (i = 0; i < count; ++i)
    {
        if (!OidIsValid(locators[i].spcOid) || !OidIsValid(locators[i].dbOid) ||
            !RelFileNumberIsValid(locators[i].relNumber) || locators[i].dbOid != db)
            ereport(ERROR, (errmsg("ParWAL registration requires complete locators in one database")));
        for (j = 0; j < i; ++j)
            if (RelFileLocatorEquals(locators[i], locators[j]))
                ereport(ERROR, (errmsg("ParWAL fileset contains duplicate relation locators")));
    }
    inserted = palloc0(count * sizeof(bool));
    have_owner = ShardWorkerCreateGetOwner(partition_id, &owner);
    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    hash_seq_init(&seq, PartWALRelHash);
    while ((entry = hash_seq_search(&seq)) != NULL)
    {
        if (entry->partition_id != partition_id)
            continue;
        if (entry->locator.dbOid != db)
        {
            hash_seq_term(&seq);
            LWLockRelease(PartWALCtl->lock);
            pfree(inserted);
            ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                           errmsg("managed shard OID belongs to another database")));
        }
        if (entry->owner.pid != 0)
        {
            if (!have_owner || !partwal_same_owner(&entry->owner, &owner) ||
                (have_reservation && !partwal_same_owner(&entry->owner, &reserved)))
            {
                hash_seq_term(&seq);
                LWLockRelease(PartWALCtl->lock);
                pfree(inserted);
                ereport(ERROR, (errmsg("ParWAL shard registration is reserved by another creation request")));
            }
            reserved = entry->owner;
            have_reservation = true;
        }
    }
    /* Validate all existing entries before adding any. */
    for (i = 0; i < count; ++i)
    {
        entry = hash_search(PartWALRelHash, &locators[i], HASH_FIND, &found);
        if (found && entry->partition_id != partition_id)
        {
            LWLockRelease(PartWALCtl->lock);
            pfree(inserted);
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                           errmsg("physical relation locator is already owned by another shard")));
        }
    }
    for (i = 0; i < count; ++i)
    {
        entry = hash_search(PartWALRelHash, &locators[i], HASH_ENTER_NULL, &found);
        if (entry == NULL)
        {
            for (j = 0; j < i; ++j)
                if (inserted[j])
                    (void) hash_search(PartWALRelHash, &locators[j], HASH_REMOVE, NULL);
            LWLockRelease(PartWALCtl->lock);
            pfree(inserted);
            ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY),
                           errmsg("cannot atomically publish ParWAL fileset: shared hash is full")));
        }
        inserted[i] = !found;
        if (!found)
        {
            entry->partition_id = partition_id;
            memset(&entry->owner, 0, sizeof(entry->owner));
        }
    }
    if (have_reservation)
        for (i = 0; i < count; ++i)
        {
            entry = hash_search(PartWALRelHash, &locators[i], HASH_FIND, NULL);
            entry->owner = reserved;
        }
    LWLockRelease(PartWALCtl->lock);
    pfree(inserted);
}

void
PartWALSyncRegister(Oid partition_id, const RelFileLocator *locator)
{
    PartWALRelEntry *entry;
    HASH_SEQ_STATUS seq;
    bool found;
    ShardWorkerCreateOwner owner, reserved;
    bool have_owner;
    bool have_reservation = false;

    ShardWorkerCreateRegisterGuard();

    if (PartWALRelHash == NULL || PartWALCtl == NULL)
        return;
    if (locator == NULL || !RelFileNumberIsValid(locator->relNumber) ||
        !OidIsValid(locator->dbOid) || !OidIsValid(partition_id))
        ereport(ERROR, (errmsg("ParWAL registration requires a complete relation locator")));
    have_owner = ShardWorkerCreateGetOwner(partition_id, &owner);
    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    /* Storage remains keyed by shard OID in this architecture. Reject a
     * second managed database reusing that namespace instead of overwriting
     * another database's ParWAL/fileset. Ordinary unrelated databases are
     * ignored by the complete locator lookup below. */
    hash_seq_init(&seq, PartWALRelHash);
    while ((entry = hash_seq_search(&seq)) != NULL)
    {
        if (entry->partition_id == partition_id && entry->owner.pid != 0)
        {
            if (!have_owner || !partwal_same_owner(&entry->owner, &owner) ||
                (have_reservation && !partwal_same_owner(&entry->owner, &reserved)))
            {
                hash_seq_term(&seq);
                LWLockRelease(PartWALCtl->lock);
                ereport(ERROR, (errmsg("ParWAL shard registration is reserved by another creation request")));
            }
            reserved = entry->owner;
            have_reservation = true;
        }
        if (entry->partition_id == partition_id && entry->locator.dbOid != locator->dbOid)
        {
            hash_seq_term(&seq);
            LWLockRelease(PartWALCtl->lock);
            ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                           errmsg("managed shard OID belongs to another database"),
                           errhint("Use one ShardPG managed database per PostgreSQL instance; preserve the existing shard files.")));
        }
    }
    entry = hash_search(PartWALRelHash, locator, HASH_ENTER, &found);
    if (found && entry->partition_id != partition_id)
    {
        LWLockRelease(PartWALCtl->lock);
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                       errmsg("physical relation locator is already owned by another shard")));
    }
    if (!found)
        memset(&entry->owner, 0, sizeof(entry->owner));
    if (have_reservation)
        entry->owner = reserved;
    entry->partition_id = partition_id;
    LWLockRelease(PartWALCtl->lock);
}

bool
PartWALSyncIsRegistered(const RelFileLocator *locator)
{
    bool found = false;
    if (PartWALRelHash == NULL || PartWALCtl == NULL || locator == NULL ||
        !RelFileNumberIsValid(locator->relNumber))
        return false;
    LWLockAcquire(PartWALCtl->lock, LW_SHARED);
    (void) hash_search(PartWALRelHash, locator, HASH_FIND, &found);
    LWLockRelease(PartWALCtl->lock);
    return found;
}

/* Reserve before SMGR_CREATE. An existing mapping, even one with the same
 * shard OID, is not proof of this new physical incarnation. */
bool
PartWALSyncReserveFresh(Oid partition_id, const RelFileLocator *locator,
                        const ShardWorkerCreateOwner *owner)
{
    PartWALRelEntry *entry;
    HASH_SEQ_STATUS seq;
    bool found;

    if (PartWALCtl == NULL || PartWALRelHash == NULL || locator == NULL ||
        !OidIsValid(partition_id) || owner == NULL || owner->pid == 0 ||
        !OidIsValid(locator->spcOid) || !OidIsValid(locator->dbOid) ||
        !RelFileNumberIsValid(locator->relNumber))
        return false;
    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    hash_seq_init(&seq, PartWALRelHash);
    while ((entry = hash_seq_search(&seq)) != NULL)
        if (entry->partition_id == partition_id)
        {
            hash_seq_term(&seq);
            LWLockRelease(PartWALCtl->lock);
            return false;
        }
    entry = hash_search(PartWALRelHash, locator, HASH_FIND, &found);
    if (!found)
    {
        entry = hash_search(PartWALRelHash, locator, HASH_ENTER, &found);
        entry->partition_id = partition_id;
        entry->owner = *owner;
    }
    LWLockRelease(PartWALCtl->lock);
    return !found;
}

void
PartWALSyncFinishFresh(Oid partition_id, const ShardWorkerCreateOwner *owner,
                       bool committed)
{
    PartWALRelEntry *entry;
    HASH_SEQ_STATUS seq;
    RelFileLocator locator;
    bool removed;

    if (PartWALCtl == NULL || PartWALRelHash == NULL || owner == NULL || owner->pid == 0)
        return;
    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    do
    {
        removed = false;
        hash_seq_init(&seq, PartWALRelHash);
        while ((entry = hash_seq_search(&seq)) != NULL)
            if (entry->partition_id == partition_id && partwal_same_owner(&entry->owner, owner))
            {
                if (committed)
                    memset(&entry->owner, 0, sizeof(entry->owner));
                else
                {
                    locator = entry->locator;
                    hash_seq_term(&seq);
                    (void) hash_search(PartWALRelHash, &locator, HASH_REMOVE, NULL);
                    removed = true;
                    break;
                }
            }
    } while (removed);
    LWLockRelease(PartWALCtl->lock);
}

/* Check the entire caller-supplied fileset in one protected hash view.  The
 * caller must establish the fileset's completeness and protect its identity;
 * this observation alone says nothing about persistence across restart. */
bool
PartWALSyncLocatorsBelongTo(Oid partition_id, const RelFileLocator *locators,
                            size_t count)
{
    size_t i, j;
    bool result = true;
    ShardWorkerCreateOwner owner;
    bool require_owner;

    if (PartWALCtl == NULL || PartWALRelHash == NULL ||
        !OidIsValid(partition_id) || locators == NULL || count == 0)
        return false;

    for (i = 0; i < count; i++)
        for (j = 0; j < i; j++)
            if (memcmp(&locators[i], &locators[j], sizeof(RelFileLocator)) == 0)
                return false;

    require_owner = ShardWorkerCreateGetOwner(partition_id, &owner);
    LWLockAcquire(PartWALCtl->lock, LW_SHARED);
    for (i = 0; i < count; i++)
    {
        PartWALRelEntry *entry;

        if (!OidIsValid(locators[i].spcOid) || !OidIsValid(locators[i].dbOid) ||
            !RelFileNumberIsValid(locators[i].relNumber))
        {
            result = false;
            break;
        }
        entry = hash_search(PartWALRelHash, &locators[i], HASH_FIND, NULL);
        if (entry == NULL || entry->partition_id != partition_id ||
            (require_owner && !partwal_same_owner(&entry->owner, &owner)))
        {
            result = false;
            break;
        }
    }
    LWLockRelease(PartWALCtl->lock);
    return result;
}

/* ================================================================== */
/* PartWALInsert -- mirrors XLogInsert()                               */
/*                                                                     */
/* Called from wal_insert_hook after each XLogInsert().                */
/* Writes one slot to the shared ring buffer.                          */
/* Breaks after the first matching block (duplicate-block fix).        */
/* ================================================================== */

void
PartWALInsert(XLogRecPtr end_lsn,
              RmgrId rmid,
              uint8 info,
              const WALInsertBlockRef *blocks,
              int nblocks,
              const char *record_data,
              uint32 record_len)
{
    int              i;
    PartWALRelEntry *entry = NULL;
    bool             found = false;
    PartWALSlot     *slot;
    bool             wrote_slot = false;
    RelFileNumber    match_rfn = InvalidRelFileNumber;
    Oid              match_partition = InvalidOid;
    RelFileLocator   smgr_loc;

    if (PartWALCtl == NULL || PartWALRelHash == NULL)
        return;

    /* Skip speculative-insert confirmation records */
    if (rmid == RM_HEAP_ID &&
        (info & ~XLR_INFO_MASK) == XLOG_HEAP_CONFIRM)
        return;

    /*
     * 无块引用路径（FRD §5.2 特判）：RM_SMGR create/truncate 不注册任何
     * buffer，locator 在 main data 里。补丁 0001-v2 让钩子对这类记录以
     * nblocks == 0 触发；这里在加锁前先把 locator 解析出来。
     */
    if (nblocks == 0)
    {
        if (rmid != RM_SMGR_ID ||
            !SmgrRecordGetLocator(record_data, record_len, info, &smgr_loc))
            return;
    }

    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);

    if (nblocks == 0)
    {
        entry = (PartWALRelEntry *)
            hash_search(PartWALRelHash, &smgr_loc,
                        HASH_FIND, &found);
        if (found)
            match_rfn = smgr_loc.relNumber;
    }
    else
    {
        /*
         * fileset 化捕获（FRD §5.2）：任一 block 的 relNumber 命中反向映射
         * 即归入该 shard 的流。不再按 forkno 过滤 —— VM/FSM fork 与主关系
         * 同 relNumber，天然命中。
         */
        for (i = 0; i < nblocks; i++)
        {
            entry = (PartWALRelEntry *)
                hash_search(PartWALRelHash, &blocks[i].rlocator,
                            HASH_FIND, &found);
            if (found)
            {
                match_rfn = blocks[i].rlocator.relNumber;
                break;
            }
        }
    }

    if (found)
    {
        /*
         * Write to ring buffer.  If the target slot is still valid another
         * backend's unconsumed record would be lost -- this should not happen
         * with PARTWAL_BUFFER_SLOTS = 8192 under normal load.
         */
        slot = &PartWALCtl->slots[PartWALCtl->write_pos];
        if (slot->valid)
        {
            /*
             * ★ T7.27（P7-W2）：覆盖 = 那条记录永远进不了分区流 = 副本少一条。
             *   这里在 XLogInsert 里（多半在临界区），既不能等也不能 ERROR，
             *   只能**记账**：记下它属于哪个分区，下一次 PartWALFlush 给该分区
             *   打分叉标记，由心跳自动重做物理基线。此前只有这条 WARNING ——
             *   日志里一闪而过，副本从此静默少页。
             *   正常负载下走不到这里：写路径钩子在环过半时就地排空（背压）。
             */
            int k;

            PartWALCtl->ring_overwrites++;
            PartWALCtl->capture_loss_epoch++;
            for (k = 0; k < PartWALCtl->nlost; k++)
                if (PartWALCtl->lost_parts[k] == slot->partition_id)
                    break;
            if (k == PartWALCtl->nlost)
            {
                if (PartWALCtl->nlost < PARTWAL_LOST_MAX)
                    PartWALCtl->lost_parts[PartWALCtl->nlost++] = slot->partition_id;
                else
                    PartWALCtl->lost_overflow = true;
            }
            ereport(WARNING,
                    (errmsg("pg_partdist: PartWAL ring buffer full at slot %d; "
                            "overwriting unconsumed entry of partition %u "
                            "（副本将缺这条记录，已记账待标分叉）",
                            PartWALCtl->write_pos, slot->partition_id)));
        }
        else
            PartWALCtl->nvalid++;

        /*
         * 记下分区号供出锁后登记触达集合 —— entry 指向共享哈希表，
         * 释放锁之后不得再解引用。
         */
        match_partition    = entry->partition_id;
        slot->partition_id = match_partition;
        slot->relfilenode  = match_rfn;
        slot->orig_lsn     = end_lsn;
        slot->start_lsn    = ProcLastRecPtr;    /* 本条记录的起始 LSN */
        slot->xid          = GetCurrentTransactionIdIfAny();
        slot->rmid         = rmid;
        slot->info         = info;
        slot->drained_plsn = 0;
        slot->valid        = true;
        slot->backend_id   = MyBackendId;

        PartWALCtl->write_pos =
            (PartWALCtl->write_pos + 1) % PARTWAL_BUFFER_SLOTS;

        /* Track per-backend max LSN for PartWALFlush(InvalidXLogRecPtr) */
        if (partwal_my_max_lsn == InvalidXLogRecPtr ||
            end_lsn > partwal_my_max_lsn)
            partwal_my_max_lsn = end_lsn;

        /* One slot per WAL record per partition -- avoids duplicate entries
         * for cross-page UPDATEs that carry the same relfilenode in multiple
         * block references. */
        wrote_slot = true;
    }

    LWLockRelease(PartWALCtl->lock);

    /*
     * 登记"本事务碰过这个分区"。放在锁外：数组是 backend 本地的，
     * 且 palloc 不能在 LWLock 下做 —— 所以 partition_id 在锁内先取到局部变量，
     * 不能出锁后再解 entry（shmem 哈希项出锁即不保证有效）。
     */
    if (wrote_slot && OidIsValid(match_partition))
        PartWALNoteTouched(match_partition);

    /*
     * Capture WAL record body outside the LWLock (palloc is not safe under
     * LWLock).  The copy is stored in TopMemoryContext so it outlives the
     * current portal/transaction context and is available at PRE_COMMIT.
     *
     * Only captured when this backend wrote a slot (wrote_slot) and the
     * caller supplied a non-empty record buffer.  Group-commit slots written
     * by another backend get data_len = 0 at flush time (their content lives
     * in the peer backend's partwal_pending array).
     */
    if (wrote_slot && record_data != NULL && record_len > 0)
    {
        MemoryContext old;
        char         *copy;

        /* Grow the pending array if needed (doubles each time) */
        if (partwal_pending_count >= partwal_pending_cap)
        {
            int new_cap = (partwal_pending_cap == 0) ? 64
                                                     : partwal_pending_cap * 2;
            old = MemoryContextSwitchTo(TopMemoryContext);
            partwal_pending = (partwal_pending == NULL)
                ? palloc(new_cap * sizeof(PartWALPendingContent))
                : repalloc(partwal_pending,
                           new_cap * sizeof(PartWALPendingContent));
            MemoryContextSwitchTo(old);
            partwal_pending_cap = new_cap;
        }

        old  = MemoryContextSwitchTo(TopMemoryContext);
        copy = palloc(record_len);
        memcpy(copy, record_data, record_len);
        MemoryContextSwitchTo(old);

        partwal_pending[partwal_pending_count].orig_lsn  = end_lsn;
        partwal_pending[partwal_pending_count].xid       = GetCurrentTransactionIdIfAny();
        partwal_pending[partwal_pending_count].data      = copy;
        partwal_pending[partwal_pending_count].data_len  = record_len;
        partwal_pending_count++;
    }
}

/* ================================================================== */
/* 原始 WAL 记录字节装配                                               */
/* ================================================================== */

static void PartWALOpenSegment(XLogReaderState *state, XLogSegNo nextSegNo,
                               TimeLineID *tli_p);
static void PartWALCloseSegment(XLogReaderState *state);
static int  PartWALReadPage(XLogReaderState *state, XLogRecPtr targetPagePtr,
                            int reqLen, XLogRecPtr targetRecPtr, char *readBuf);

/*
 * AssembleRawWALRecord — 从 pg_wal 段文件按 start_lsn 装配一条记录的
 * **原始连续字节**（跨页时剥掉后续页的页头），并按 xl_crc 校验。
 *
 * 为什么不能用 reader->readRecordBuf：PG16 只有**跨页**记录才装配进
 * readRecordBuf；单页记录的 record 指针直指页缓冲(readBuf)，此时
 * readRecordBuf 里是陈旧字节。旧 demux 崩溃恢复路径正踩此坑 —— 单页
 * 记录写进 parwal 的 payload 是垃圾，仅因下游只校验过头部而未暴露。
 *
 * 返回 palloc 的缓冲（调用方负责 pfree）；失败返回 NULL。
 * 调用前提：该 LSN 区间已 XLogFlush 落盘。
 */
static char *
AssembleRawWALRecord(XLogReaderState *state, XLogRecPtr start_lsn,
                     uint32 total_len)
{
    char       *buf;
    char        pagebuf[XLOG_BLCKSZ];
    uint32      copied = 0;
    XLogRecPtr  cur = start_lsn;
    pg_crc32c   crc;
    XLogRecord *rechdr;

    if (total_len < SizeOfXLogRecord)
        return NULL;

    buf = palloc(total_len);

    while (copied < total_len)
    {
        XLogRecPtr pagestart = cur - (cur % XLOG_BLCKSZ);
        uint32     off_in_page;
        uint32     hdrsz;
        uint32     avail;
        uint32     n;
        uint32     reqlen;

        /*
         * 只要求"到本记录在本页的末尾"这么多字节，不要求整页（2026-09-15）。
         * PartWALReadPage 现在按 flush 位点截断返回长度（reader 页缓存不能残留
         * 未刷盘的零），peer 记录多半就在当前这一页、页尾还没写满 —— 要整页
         * 必然短读失败。记录本身 ≤ upto ≤ flush 位点，要多少给多少永远够。
         * 续段页 cur 在页首，这里算出的是不含页头的下界（≤ 真正要读的长度），
         * 只会少要不会多要；真正拷的 [hdrsz, hdrsz+n) 仍在已刷盘范围内。
         */
        reqlen = (uint32) (cur % XLOG_BLCKSZ) + (total_len - copied);
        if (reqlen > XLOG_BLCKSZ)
            reqlen = XLOG_BLCKSZ;

        if (PartWALReadPage(state, pagestart, (int) reqlen, cur, pagebuf) < 0)
        {
            ereport(WARNING,
                    (errmsg("pg_partdist: 装配原始 WAL 记录时读页失败 @%X/%08X（页 %X/%08X，需 %u 字节）",
                            LSN_FORMAT_ARGS(start_lsn), LSN_FORMAT_ARGS(pagestart), reqlen)));
            pfree(buf);
            return NULL;
        }

        hdrsz       = XLogPageHeaderSize((XLogPageHeader) pagebuf);
        off_in_page = (uint32) (cur % XLOG_BLCKSZ);
        if (off_in_page < hdrsz)
            off_in_page = hdrsz;    /* 续段从页头之后开始 */

        avail = XLOG_BLCKSZ - off_in_page;
        n     = Min(avail, total_len - copied);
        memcpy(buf + copied, pagebuf + off_in_page, n);
        copied += n;
        cur = pagestart + XLOG_BLCKSZ;
    }

    /* CRC 校验（与 ValidXLogRecord 同算法），装配错误在此 fail-fast */
    rechdr = (XLogRecord *) buf;
    INIT_CRC32C(crc);
    COMP_CRC32C(crc, buf + SizeOfXLogRecord, total_len - SizeOfXLogRecord);
    COMP_CRC32C(crc, buf, offsetof(XLogRecord, xl_crc));
    FIN_CRC32C(crc);

    if (!EQ_CRC32C(crc, rechdr->xl_crc))
    {
        ereport(WARNING,
                (errmsg("pg_partdist: 原始 WAL 记录装配 CRC 不符 @%X/%08X",
                        LSN_FORMAT_ARGS(start_lsn))));
        pfree(buf);
        return NULL;
    }

    return buf;
}

/*
 * ReadRawWALRecordAt — 定位 + 校验 + 装配 start_lsn 处的记录。
 * group-commit 场景下为 peer backend 的槽位补齐字节（其 pending 内容
 * 在 peer 的私有数组里，本 backend 拿不到）。
 */
static bool
ReadRawWALRecordAt(XLogRecPtr start_lsn, XLogRecPtr expect_end_lsn,
                   char **out_buf, uint32 *out_len, TransactionId *out_xid)
{
    static XLogReaderState *raw_reader = NULL;
    XLogRecord *record;
    char       *errormsg = NULL;
    char       *buf;
    MemoryContext oldctx;

    /*
     * ★ reader 与其全部内部缓冲必须活在 TopMemoryContext（2026-08-03 修）。
     *
     * 本函数只在 PRE_COMMIT 的 PartWALFlush 里被调用（group-commit 场景为
     * peer backend 的槽位回读字节），彼时 CurrentMemoryContext 是**事务级**
     * 上下文。此前 XLogReaderAllocate 未切换 context：static 指针跨事务存活，
     * 而 reader 结构与内部缓冲（readBuf/readRecordBuf/errormsg_buf）随事务
     * 结束被释放 —— 第二次进来就是 use-after-free，写穿的是**下一个事务**
     * 复用同一块内存后放进去的 palloc chunk。症状：并发写入下 backend 报
     * `pfree called with invalid pointer 0x...`（每次同一地址：fork 出的
     * backend 分配序列相同）或直接 SIGSEGV，节点整体进 crash recovery。
     * 串行负载永远走不到这条回读路径，所以此前从未暴露。
     *
     * 同理，XLogReadRecord 期间的**懒分配**（decode_buffer 首次读取时创建、
     * readRecordBuf 遇长记录扩容）也发生在"调用时"的 context 里，所以整个
     * 读取过程都必须在 TopMemoryContext 下执行，不能只包 Allocate。
     * ERROR 逃逸时 context 由事务中止路径统一恢复，无需 PG_TRY。
     */
    oldctx = MemoryContextSwitchTo(TopMemoryContext);

    if (raw_reader == NULL)
    {
        raw_reader = XLogReaderAllocate(wal_segment_size, NULL,
                                        XL_ROUTINE(.page_read     = PartWALReadPage,
                                                   .segment_open  = PartWALOpenSegment,
                                                   .segment_close = PartWALCloseSegment),
                                        NULL);
        if (raw_reader == NULL)
        {
            MemoryContextSwitchTo(oldctx);
            return false;
        }
    }

    XLogBeginRead(raw_reader, start_lsn);
    record = XLogReadRecord(raw_reader, &errormsg);
    MemoryContextSwitchTo(oldctx);
    if (record == NULL)
    {
        ereport(WARNING,
                (errmsg("pg_partdist: 无法读取 peer WAL 记录 @%X/%08X: %s",
                        LSN_FORMAT_ARGS(start_lsn),
                        errormsg ? errormsg : "(no message)")));
        return false;
    }

    if (expect_end_lsn != InvalidXLogRecPtr &&
        raw_reader->EndRecPtr != expect_end_lsn)
    {
        ereport(WARNING,
                (errmsg("pg_partdist: peer WAL 记录端点不符 @%X/%08X "
                        "(读到 %X/%08X, 期望 %X/%08X)",
                        LSN_FORMAT_ARGS(start_lsn),
                        LSN_FORMAT_ARGS(raw_reader->EndRecPtr),
                        LSN_FORMAT_ARGS(expect_end_lsn))));
        return false;
    }

    buf = AssembleRawWALRecord(raw_reader, start_lsn, record->xl_tot_len);
    if (buf == NULL)
        return false;

    *out_buf = buf;
    *out_len = record->xl_tot_len;
    *out_xid = XLogRecGetXid(raw_reader);
    return true;
}

/* ================================================================== */
/* PartWALFlush -- mirrors XLogFlush(lsn)                             */
/*                                                                     */
/* Drains all valid ring-buffer slots with orig_lsn <= upto_lsn to    */
/* pg_parwal segment files and fsyncs.                                 */
/* Group commit: returns immediately if flushed_upto >= upto_lsn.     */
/* ================================================================== */

#define PARTWAL_WRITER_CACHE_MAX  PARTWAL_BUFFER_SLOTS
static Oid partwal_cached_partitions[PARTWAL_WRITER_CACHE_MAX];
static PartitionWALWriter *partwal_cached_writers[PARTWAL_WRITER_CACHE_MAX];

/*
 * 排空顺序的排序缓冲与比较器（见 PartWALFlush 里 drain_order 的长注释）。
 *
 * 数组是文件级 static 而不是栈上变量：PARTWAL_BUFFER_SLOTS 条 int 有 32KB，
 * 放栈上太大；也不能 palloc —— 这段代码持 PartWALCtl->lock，而本文件的规矩是
 * 锁下不 palloc。static 在这里安全：PartWALFlush 全程持排他锁，同一进程内
 * 不会重入，跨进程各有各的副本。
 */
static int drain_order[PARTWAL_BUFFER_SLOTS];

static int
PartWALSlotCmp(const void *a, const void *b)
{
    const PartWALSlot *sa = &PartWALCtl->slots[*(const int *) a];
    const PartWALSlot *sb = &PartWALCtl->slots[*(const int *) b];

    if (sa->orig_lsn < sb->orig_lsn)
        return -1;
    if (sa->orig_lsn > sb->orig_lsn)
        return 1;
    if (sa->start_lsn < sb->start_lsn)
        return -1;
    if (sa->start_lsn > sb->start_lsn)
        return 1;
    return 0;
}

/*
 * PartWALBuildTxnMarker — 组装本事务的 MARKER 载荷（FRD §4.3）。
 *
 * 返回 palloc 出来的缓冲区，*out_len 是 24 + 4*nsubxacts。
 * 时间戳源已收口（T4.4）：TsoMarkerCommitTs —— 遗留模式=本地 TimestampTz
 * （微秒，与先前逐字节一致），TSO 模式=本事务暂存的 TSO commit_ts；
 * 字段宽度与磁盘格式都不动。
 */
char *
PartWALBuildMarkerPayload(bool with_children, bool with_commit_ts,
                          uint32 *out_len)
{
    TransactionId  *children = NULL;
    int             nchildren;
    char           *buf;
    TxnMarkerPayload *m;
    bool            has_shard_xid;
    uint32          flags;
    int64           sts;
    int64           cts = 0;
    bool            cts_is_tso = false;

    /*
     * 已提交子事务清单。中止的子事务**不在**这个列表里 —— 于是它们的 gxid
     * 在增强型 CLOG 中没有 COMMITTED 记录，天然不可见，SAVEPOINT 回滚语义
     * 由"缺席"表达，不需要额外的中止清单。
     */
    nchildren = with_children ? xactGetCommittedChildren(&children) : 0;
    if (nchildren < 0)
        nchildren = 0;

    /*
     * U-P5-1：本事务碰过分片打标表就带上分片 xid 尾（值留 0 占位，由
     * PartWALMarkerSetShardXid 逐分区回填）。**没碰过就不置位** —— 载荷
     * 字节与既有格式逐字节相同，R1/R2/TX1 时代的流与套件不受影响。
     */
    has_shard_xid = (ShardXidXactCount() > 0 || partwal_abort_count > 0);
    flags = has_shard_xid ? (PARTWAL_MARKER_HAS_SHARD_XID |
                             PARTWAL_MARKER_HAS_ALLOC_WM) : 0;

    /*
     * ★ T7.11（R-P6-18）：start_ts 优先取 **TSO 的**，取不到才退回本地墙钟，
     *   并且**用一位标出这个值属于哪个宇宙**（见 PARTWAL_MARKER_STS_IS_TSO）。
     *
     * 缺陷：这里一直无条件用 `GetCurrentTransactionStartTimestamp()`，回放侧原样
     * 写进分片 clog 的 IN_PROGRESS 槽及独立 2PC 记录（`ShardTwoPhasePrepare(..., m->start_ts)`），
     * 于是副本上 `sts = 842001420732582`（微秒墙钟）而 leader 的 TSO 是个小整数
     * —— R-P3-2「双 ts 宇宙串线」成真：升主后 §4.2 三态处置的第一支拿它与 TSO
     * 快照比，**恒为"跳过"**，那一支等于没有。
     *
     * 用 `TsoPeekStartTs()`（只看不取）而不是 `TsoGetStartTs()`：后者会给没取过号
     * 的事务凭空发起一次 RPC —— 每条 MARKER 一次往返，且那种事务本就不该占号。
     * 返回 0 时保持原样：普通事务/遗留模式的载荷字节与从前逐字节相同。
     */
    sts = partwal_abort_count > 0 ? partwal_abort_start_ts : TsoPeekStartTs();
    if (sts > 0)
        flags |= PARTWAL_MARKER_STS_IS_TSO;

    /*
     * ★ T7.29（P7-G4）：commit_ts 同样标出宇宙。值不改（遗留模式仍是墙钟，载荷
     *   字节与从前相同），只在来自 TSO 时置 CTS_IS_TSO —— 见该宏的注释。
     */
    if (with_commit_ts)
    {
        cts = TsoMarkerCommitTsEx(&cts_is_tso);
        if (cts_is_tso)
            flags |= PARTWAL_MARKER_CTS_IS_TSO;
    }

    *out_len = (uint32) TxnMarkerPayloadSizeEx(nchildren, flags);
    buf = palloc0(*out_len);        /* palloc0：flags 与尾部必须是确定字节 */

    m = (TxnMarkerPayload *) buf;
    m->start_ts = (sts > 0)
        ? (uint64) sts
        : (uint64) GetCurrentTransactionStartTimestamp();
    m->commit_ts = with_commit_ts ? (uint64) cts : UINT64CONST(0);
    m->nsubxacts = (uint32) nchildren;
    m->flags     = flags;

    if (nchildren > 0)
        memcpy(TxnMarkerSubxacts(m), children,
               (size_t) nchildren * sizeof(TransactionId));

    return buf;
}

/*
 * PartWALBuildVerdictMarker —— T7.1（R-P6-15）：判决落账时补发的终局标记。
 *
 * 与 PartWALBuildMarkerPayload 的差别只有一处但要害：**三个值全部显式传入，
 * 一个都不从当前事务取**。
 *
 * 为什么必须这样：判决落账（`dtx_pending_apply_verdict`）跑在广播接收、
 * 清扫工作者或恢复守护的事务里，那个事务**没碰过任何分片表** ——
 *   · `ShardXidXactCount()` = 0 ⇒ 旧函数不置 HAS_SHARD_XID ⇒ 24 字节旧格式
 *     ⇒ 回放侧 `sxid` 非法 ⇒ `ShardClogSetVerdict` 被跳过（R-P6-15 的机制）；
 *   · `TsoMarkerCommitTs()` 会**新取一个号**，而不是决议的 commit_ts ——
 *     那会让 follower 的分片 clog 记上一个比 leader 晚的提交时间戳，
 *     升主后同一行在两侧对同一快照可见性不同（本可以避免的 SI 分歧）。
 *
 * 所以 start_ts / commit_ts 由调用方从未决登记与决议里给，
 * 分片 xid 由 PartWALAppendMarkerForShardXid 逐分区给。
 * 子事务清单恒空：整棵提交树已由第一段的 PREPARE 标记（带 parent_xid）落成
 * TXN_PREPARED，读路径把子事务解析到顶层判决上。
 */
char *
PartWALBuildVerdictMarker(int64 start_ts, int64 commit_ts, uint32 *out_len)
{
    char             *buf;
    TxnMarkerPayload *m;
    /*
     * 这里的 start_ts 来自未决登记，与 leader 自己那条
     * `ShardTwoPhasePrepare(..., TsoGetStartTs(), ...)` 同源 —— 要么是 TSO 号，
     * 要么是 0（遗留模式），不会是墙钟。>0 即置位。
     */
    uint32            flags = (start_ts > 0 ? PARTWAL_MARKER_STS_IS_TSO : 0) |
                              /* T7.29：commit_ts 来自决议，TSO 号或遗留 0，同理 >0 即置位 */
                              (commit_ts > 0 ? PARTWAL_MARKER_CTS_IS_TSO : 0) |
                              PARTWAL_MARKER_HAS_SHARD_XID |
                              PARTWAL_MARKER_HAS_ALLOC_WM;

    *out_len = (uint32) TxnMarkerPayloadSizeEx(0, flags);
    buf = palloc0(*out_len);        /* palloc0：flags 与尾部必须是确定字节 */

    m = (TxnMarkerPayload *) buf;
    m->start_ts  = (uint64) start_ts;
    m->commit_ts = (uint64) commit_ts;
    m->nsubxacts = 0;
    m->flags     = flags;

    return buf;
}

/*
 * U-P5-1：把某个分区对应的分片 xid 回填进已组装好的载荷。
 *
 * 纯内存写、不 palloc、不取锁 —— 因此可以在 PartWALCtl->lock 之下、逐分区
 * 的循环里调用（载荷本身必须在加锁前组装，见 PartWALBuildMarkerPayload 上方
 * 的注释）。本分区没有分片写时写 0，follower 见 0 即跳过。
 */
static void
PartWALMarkerSetShardXid(char *payload, Oid partition_id,
                         TransactionId explicit_sxid)
{
    TxnMarkerPayload *m = (TxnMarkerPayload *) payload;

    if (payload == NULL)
        return;

    /*
     * ★ T7.1（R-P6-15）：分片 xid 有两个来源。
     *   · 隐式（explicit_sxid = InvalidTransactionId）：本事务自己写的分片，
     *     从 xact_map 取 —— 单机路径与 2PC 的 PREPARE 标记走这条；
     *   · 显式：判决落账时补发标记，此刻跑在**另一个事务**里，xact_map 是空的，
     *     值只能由调用方从未决登记的 pairs 里给。
     */
    if (m->flags & PARTWAL_MARKER_HAS_SHARD_XID)
    {
        int i;
        *TxnMarkerShardXidPtr(m) =
            (uint32) (TransactionIdIsValid(explicit_sxid)
                      ? explicit_sxid
                      : ShardXidMineForShard(partition_id));
        if (!TransactionIdIsValid(*TxnMarkerShardXidPtr(m)))
            for (i = 0; i < partwal_abort_count; i++)
                if (partwal_abort_identities[i].shard == partition_id)
                {
                    *TxnMarkerShardXidPtr(m) = partwal_abort_identities[i].sxid;
                    break;
                }
    }

    /*
     * U-P5-1 之二：带 leader **此刻真实的 next_xid**（下一个待发号）。
     *
     * ★ 2026-09-06 改：此前带的是按批次（SHARD_XID_BATCH=4096）向上取整的
     * **已持久化水位**，理由是"中止且字节未入流的事务会在 leader 上悄悄吃掉号，
     * 宽一个批次正好盖住"。实测代价是切主后新主从 4099 起发号，而旧主明明只发到
     * 9 —— 每个分片自己的号被白白跳过一整批。
     *
     * 那段"窗口"其实不需要靠跳号来盖：
     *   - 字节**入了流**的号，follower 都看得见（MARKER 带分片 xid；DATA 记录的
     *     分片 xid 由回放侧喂进影子水位，见 shard_replay.c ShardReplayNoteDataShardXid），
     *     升主时影子与本值取 Max，绝不重发；
     *   - 字节**没入流**的号，旧主一旦降级/重做基线，那些元组就不存在于本分片的
     *     宇宙里，新主重发它们没有任何东西会引用旧值。
     * 于是新主从 next_xid 继续，切主收尾的认领区间 [claim_wm, next_xid) 只把
     * "发出去了、流里却没有提交标记"的号（如被 ROLLBACK 的那笔）改判 ABORTED。
     *
     * leader 自己的批次水位（崩溃恢复起点）不受影响，仍由发号路径按批次落盘。
     */
    if (m->flags & PARTWAL_MARKER_HAS_ALLOC_WM)
        *TxnMarkerAllocWmPtr(m) = (uint32) ShardXidNextToIssue(partition_id);
}

static char *
PartWALBuildTxnMarker(bool committed, uint32 *out_len)
{
    /* 单机路径：提交才收集子事务、才带提交时间戳 */
    return PartWALBuildMarkerPayload(committed, committed, out_len);
}

/*
 * PartWALAppendTxnMarker — 给一个分区追加一条 MARKER 记录。
 *
 * 调用方必须持有 PartWALCtl->lock：partition_lsn 的分配是"读盘上的
 * last_partition_lsn 再 +1"，并发写同一分区不加锁会分配出相同编号。
 *
 * orig_lsn 取本事务数据记录的最大 LSN（此刻提交记录还没写进 pg_wal，
 * 拿不到真正的提交 LSN）：既保证 orig_lsn 在流内单调，也让标记与它所
 * 标记的数据落在同一个段文件里（段号由 orig_lsn 换算）。
 */
static void
PartWALAppendTxnMarker(PartitionWALWriter *writer, XLogRecPtr orig_lsn,
                       TransactionId xid, bool committed,
                       const char *payload, uint32 payload_len)
{
    AppendPartWALRecord(writer, orig_lsn,
                        RM_XACT_ID,
                        committed ? XLOG_XACT_COMMIT : XLOG_XACT_ABORT,
                        payload, payload_len,
                        MakeGlobalXid(PartDistLocalNodeId(), xid),
                        PARTWAL_FLAG_MARKER);
}

/*
 * PartWALAppendMarkerFor — 给指定分区独立追加一条 MARKER 并 fsync（2PC 用）。
 *
 * 与 PartWALFlush 内联的那条标记写入路径的区别，全在"标记属于谁"：
 * 单机事务的标记 xid 就是当前事务的 xid，可以就地取；而 2PC 的
 * COMMIT/ABORT 标记是在 **COMMIT PREPARED 那条语句自己的事务**里补写的，
 * 被标记的是那笔早已 prepared 的事务，xid 必须由调用方显式给出
 * （见 DTX_2PC_DESIGN.md §3.3 阶段 3）。
 *
 * op 取 XLOG_XACT_PREPARE / XLOG_XACT_COMMIT / XLOG_XACT_ABORT。
 *
 * orig_lsn 传 0：标记不是 WAL 记录。段号因此沿用 writer 从 checkpoint
 * 恢复出来的当前段（AppendPartWALRecordAt 对 orig_lsn==0 有专门守卫），
 * 不会把标记甩到 1 号段去。
 *
 * 自己取 PartWALCtl->lock —— 调用方（PRE_PREPARE 接线、阶段 3）此刻都不持有。
 */
void
PartWALAppendMarkerFor(Oid partition_id, TransactionId xid, uint8 op,
                       const char *payload, uint32 payload_len)
{
    PartWALAppendMarkerForShardXid(partition_id, xid, op, payload, payload_len,
                                   InvalidTransactionId);
}

/* Both records belong to the same original branch and shard. Keep its
 * verified writer and physical serialization lock between them, including
 * the flush of the logical PREPARE. Each append still captures its own
 * durable descriptor and validates its own sealed-record authorization.
 * The caller replicates the complete prefix before voting. */
void
PartWALAppendPreparePair(Oid shard, TransactionId xid, int64 dtxid,
                         int64 coordinator, char *marker, uint32 marker_len)
{
    DtxRecordPayload logical = {0};
    PartitionWALWriter *volatile writer = NULL;
    volatile bool held = false;
    volatile bool sealed = false;
    uint64 origin;

    if (!TransactionIdIsValid(xid) || !marker || !marker_len || !PartWALCtl)
        elog(ERROR, "invalid ParWAL PREPARE record pair");
    logical.dtxid = dtxid;
    logical.coord_gsid = coordinator;
    origin = MakeGlobalXid(PartDistLocalNodeId(), xid);
    PartWALMarkerSetShardXid(marker, shard, InvalidTransactionId);
    PG_TRY();
    {
        sealed = DtxDriverPrepareRecordEnter(shard, DTX_PREPARE, PARTWAL_FLAG_DTX,
                                             origin, (char *)&logical, sizeof(logical));
        PartWALPrepareCaptureContext(shard);
        LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
        held = true;
        PartWALRequireExistingDirectory(shard);
        writer = CreatePartitionWALWriter(shard, InvalidRelFileNumber);
        if (!writer)
            elog(ERROR, "could not open PREPARE writer for partition %u", shard);
        AppendPartWALRecord(writer, InvalidXLogRecPtr, RM_XACT_ID, DTX_PREPARE,
                            (char *)&logical, sizeof(logical), origin, PARTWAL_FLAG_DTX);
        FlushPartitionWALWriter(writer, true);
        DtxDriverPrepareRecordEnd(sealed);
        sealed = false;
        sealed = DtxDriverPrepareRecordEnter(shard, XLOG_XACT_PREPARE, PARTWAL_FLAG_MARKER,
                                             origin, marker, marker_len);
        AppendPartWALRecord(writer, InvalidXLogRecPtr, RM_XACT_ID, XLOG_XACT_PREPARE,
                            marker, marker_len, origin, PARTWAL_FLAG_MARKER);
        DestroyPartitionWALWriter(writer);
        writer = NULL;
    }
    PG_FINALLY();
    {
        if (writer)
            AbandonPartitionWALWriter(writer);
        if (held)
            LWLockRelease(PartWALCtl->lock);
        DtxDriverPrepareRecordEnd(sealed);
    }
    PG_END_TRY();
}

/*
 * T7.1（R-P6-15）：同上，但分片 xid 由调用方显式给出。
 * 判决落账补发标记时用这一支 —— 见 partwal_sync.h 的说明。
 */
void
PartWALAppendMarkerForShardXid(Oid partition_id, TransactionId xid, uint8 op,
                               const char *payload, uint32 payload_len,
                               TransactionId shard_xid)
{
    if (!TransactionIdIsValid(xid)) return;
    PartWALAppendMarkerForOriginShardXid(partition_id,MakeGlobalXid(PartDistLocalNodeId(),xid),
                                       op,payload,payload_len,shard_xid);
}

void
PartWALAppendMarkerForOriginShardXid(Oid partition_id, uint64 origin_gxid, uint8 op,
                                    const char *payload, uint32 payload_len,
                                    TransactionId shard_xid)
{
    PartitionWALWriter *w;
    bool sealed_record;

    /*
     * U-P5-1：2PC 的 PREPARE/COMMIT/ABORT 标记同样带上本分区的分片 xid。
     * 本函数逐分区调用，回填在这里做最自然。载荷由调用方 palloc，
     * 回填是就地写 —— 与单机路径同一条纪律。
     */
    PartWALMarkerSetShardXid((char *) payload, partition_id, shard_xid);

    if (!GlobalXidIsValid(origin_gxid))
        return;                 /* 无 xid 可标记：无账可记 */

    sealed_record=DtxDriverPrepareRecordEnter(partition_id,op,PARTWAL_FLAG_MARKER,origin_gxid,payload,payload_len);
    PartWALPrepareCaptureContext(partition_id);
    if (PartWALCtl != NULL)
        LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    PG_TRY();
    {
        w = CreatePartitionWALWriter(partition_id, InvalidRelFileNumber);
        if (w == NULL)
            ereport(ERROR,
                    (errmsg("pg_partdist: 无法为分区 %u 打开 writer 写 2PC 标记",
                            partition_id)));

        AppendPartWALRecord(w, InvalidXLogRecPtr,
                            RM_XACT_ID, op,
                            payload, payload_len,
                            origin_gxid,
                            PARTWAL_FLAG_MARKER);
        DestroyPartitionWALWriter(w);   /* flush + fsync */
    }
    PG_FINALLY();
    {
        if (PartWALCtl != NULL)
            LWLockRelease(PartWALCtl->lock);
        DtxDriverPrepareRecordEnd(sealed_record);
    }
    PG_END_TRY();
}

static void PartWALReplicateTouched(void);

/*
 * PartWALHasPendingRecords — 本 backend 当前事务是否还有未落盘的分区记录。
 *
 * 冻结账目发射（§13 约束 5）用它来**回避**：正在写分片流的事务里插一条 CTRL，
 * 会让 CTRL 的 partition_lsn 排到那些逻辑上更早的 DATA 前面，流序错乱。
 */
bool
PartWALHasPendingRecords(void)
{
    return partwal_my_max_lsn != InvalidXLogRecPtr;
}

/*
 * PartWALFreezeCheckDue — 冻结账目检查的节点级限流（§13 约束 5）。
 * 语义与实现动机见 partwal_sync.h 的声明处注释。
 */
bool
PartWALFreezeCheckDue(int interval_ms)
{
    TimestampTz now = GetCurrentTimestamp();
    bool        due;

    if (PartWALCtl == NULL)
        return false;

    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    due = (PartWALCtl->freeze_last_check == 0) ||
          (interval_ms <= 0) ||
          TimestampDifferenceExceeds(PartWALCtl->freeze_last_check, now,
                                     interval_ms);
    if (due)
        PartWALCtl->freeze_last_check = now;
    LWLockRelease(PartWALCtl->lock);

    return due;
}

/*
 * PartWALSyncListPartitions — 收集本节点当前捕获的全部分区 OID（去重）。
 *
 * 反向哈希的键是 relfilenode、值是 partition_id，一个分区有多个成员
 * （主堆/索引/TOAST），所以要去重。返回写进 out 的个数。
 *
 * 用途：DDL 之后需要"把本地每个 shard 的 fileset 重新算一遍再 diff"
 * （shard_fileset.c 的 §12 发射路径）。不从 pg_parwal 目录枚举是因为
 * 目录里也有本节点作为 follower 持有的副本流，那些 shard 的 fileset
 * 不归本节点维护。
 */
int
PartWALSyncListPartitions(Oid *out, int max)
{
    HASH_SEQ_STATUS  seq;
    PartWALRelEntry *entry;
    int              n = 0;

    if (PartWALRelHash == NULL || PartWALCtl == NULL || max <= 0)
        return 0;

    LWLockAcquire(PartWALCtl->lock, LW_SHARED);
    hash_seq_init(&seq, PartWALRelHash);
    while ((entry = (PartWALRelEntry *) hash_seq_search(&seq)) != NULL)
    {
        int i;

        if (entry->locator.dbOid != MyDatabaseId)
            continue;
        for (i = 0; i < n; i++)
            if (out[i] == entry->partition_id)
                break;
        if (i < n)
            continue;

        if (n >= max)
        {
            hash_seq_term(&seq);
            break;
        }
        out[n++] = entry->partition_id;
    }
    LWLockRelease(PartWALCtl->lock);

    return n;
}

/*
 * PartWALAppendCtrl — 给一个分区追加一条 CTRL 控制记录（FRD §7.7/§12）。
 *
 * 与 MARKER 的两点不同：
 *   1. orig_lsn 取**当前 WAL 插入位置**，不是本事务数据记录的最大 LSN ——
 *      控制记录之后紧跟着的是它自己触发的那批 FPI（新文件内容），那些记录的
 *      orig_lsn 必然更大。取当前插入位置才能让"CTRL 在前、FPI 在后"这个
 *      顺序同时体现在 partition_lsn 和 orig_lsn 两个维度上，段号也不会倒挂。
 *   2. 顺手把该分区登进本事务的 touched 表 —— 纯 DDL 事务可能一条 DML 都没有，
 *      不登记的话复制挂钩根本不会遍历到它，控制记录只落本地不进 Raft。
 *
 * 调用方必须**不持有** PartWALCtl->lock（本函数自己取）。
 */
/* These records change recoverable metadata, not heap/index files. A failed
 * quorum attempt must retain the existing divergence evidence instead of
 * replacing it with a new physical-write warning. Unknown/malformed CTRLs
 * remain conservative; an actual DATA touch always wins in the touched set. */
static bool
PartWALCtrlMayModifyPages(uint8 opcode, const char *payload, uint32 payload_len)
{
    if (payload == NULL)
        return true;
    if (opcode == PARTWAL_CTRL_FILESET_UPDATE &&
        payload_len >= sizeof(PartWALCtrlFilesetUpdate))
    {
        const PartWALCtrlFilesetUpdate *p = (const void *) payload;
        if (p->flags == PARTWAL_FSUPD_PRIMARY_HANDOVER && p->reserved == 0 &&
            p->nrels > 0 && p->nrels <= SHARD_FILESET_MAX_RELS &&
            payload_len == PartWALCtrlFilesetUpdateSize(p->nrels))
            return false;
    }
    if (opcode == PARTWAL_CTRL_ABORT_METADATA &&
        payload_len >= sizeof(PartWALCtrlAbortMetadata))
    {
        const PartWALCtrlAbortMetadata *p = (const void *) payload;
        const PartWALAbortMetadataEntry *entries =
            (const void *) (payload + sizeof(*p));
        uint32 i;

        if (p->version != 1 || p->count == 0 ||
            p->count > PARTWAL_ABORT_METADATA_LIMIT ||
            payload_len != sizeof(*p) + (size_t) p->count * sizeof(*entries))
            return true;
        for (i = 0; i < p->count; i++)
            if (!TransactionIdIsNormal(entries[i].sxid) ||
                entries[i].reserved || !entries[i].start_ts ||
                (i && entries[i].sxid <= entries[i - 1].sxid))
                return true;
        return false;
    }
    return true;
}

static uint64
PartWALAppendCtrlInternal(Oid partition_id, uint8 opcode,
                          const char *payload, uint32 payload_len, bool replicate)
{
    XLogRecPtr    ctrl_lsn = GetXLogInsertRecPtr();
    TransactionId my_xid   = GetCurrentTransactionIdIfAny();
    uint64        assigned_plsn = 0;
    PartitionWALWriter *volatile writer = NULL;

    PartWALPrepareCaptureContext(partition_id);
    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    PG_TRY();
    {
        writer = CreatePartitionWALWriter(partition_id, InvalidRelFileNumber);
        if (writer == NULL)
            ereport(ERROR,
                    (errmsg("pg_partdist: 无法为分区 %u 打开 writer 写控制记录",
                            partition_id)));

        AppendPartWALRecord(writer, ctrl_lsn,
                            PARTWAL_CTRL_RMID, opcode,
                            payload, payload_len,
                            MakeGlobalXid(PartDistLocalNodeId(), my_xid),
                            PARTWAL_FLAG_CTRL);
        /* 编号在 writer 里，销毁前取走（T6.1：基线要拿它当 base_part_lsn） */
        assigned_plsn = writer->last_partition_lsn;
        DestroyPartitionWALWriter(writer);       /* flush + fsync */
        writer = NULL;
    }
    PG_CATCH();
    {
        /* A maintenance caller can catch this ERROR and keep its outer
         * transaction alive. Do not leave a live lease into its commit;
         * independently durable ingress remains for exact recovery. */
        if (writer) AbandonPartitionWALWriter(writer);
        LWLockRelease(PartWALCtl->lock);
        PG_RE_THROW();
    }
    PG_END_TRY();
    LWLockRelease(PartWALCtl->lock);

    /* Keep the classification through commit hooks, including retries after
     * the emitter has returned. It never bypasses replication or durability. */
    PartWALNoteTouchedMode(partition_id,
                           PartWALCtrlMayModifyPages(opcode, payload, payload_len));

    /*
     * 就地复制一次，不等 PRE_COMMIT 的那次 flush —— 纯结构变更事务
     * （典型是 DROP INDEX）不产生任何 DATA 记录，PartWALFlush 会在
     * "本 backend 无插入"分支直接返回，控制记录就只落本地、永远进不了 Raft。
     */
    if (replicate)
        PartWALReplicateTouched();

    return assigned_plsn;
}

uint64
PartWALAppendCtrl(Oid partition_id, uint8 opcode,
                  const char *payload, uint32 payload_len)
{
    return PartWALAppendCtrlInternal(partition_id, opcode, payload, payload_len, true);
}

/* Only the exclusive, standalone baseline emitter uses this path. Each
 * record still completes independent ingress capture and local ParWAL sync.
 * A returned position is NOT a quorum acknowledgement. The emitter confirms
 * bounded batches and its final tail before it may produce BASELINE_END. No
 * backend-wide defer flag survives an ERROR, abort, PREPARE or later request. */
static PartitionWALWriter *baseline_clog_writer;

void
PartWALResetBaselineClog(void)
{
    PartitionWALWriter *writer = baseline_clog_writer;
    baseline_clog_writer = NULL;
    if (writer) AbandonPartitionWALWriter(writer);
}

uint64
PartWALAppendBaselineClogUnconfirmed(Oid partition_id, uint8 opcode,
                                    const char *payload, uint32 payload_len)
{
    XLogRecPtr lsn = GetXLogInsertRecPtr();
    TransactionId xid = GetCurrentTransactionIdIfAny();
    uint64 assigned;
    if (opcode != PARTWAL_CTRL_SHARD_CLOG && opcode != PARTWAL_CTRL_SHARD_PREPARED)
        elog(ERROR, "pg_partdist: only baseline CLOG/2PC chunks may defer quorum confirmation");
    if (baseline_clog_writer && baseline_clog_writer->partition_id != partition_id)
        elog(ERROR, "pg_partdist: another shard owns the bounded baseline CLOG writer");
    if (!baseline_clog_writer) PartWALPrepareCaptureContext(partition_id);
    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    PG_TRY();
    {
        if (!baseline_clog_writer)
            baseline_clog_writer = CreatePartitionWALWriter(partition_id, InvalidRelFileNumber);
        if (!baseline_clog_writer) elog(ERROR, "pg_partdist: baseline CLOG writer is unavailable");
        AppendPartWALRecord(baseline_clog_writer, lsn, PARTWAL_CTRL_RMID, opcode,
            payload, payload_len, MakeGlobalXid(PartDistLocalNodeId(), xid), PARTWAL_FLAG_CTRL);
        /* Retain this one verified native lease for at most 32 chunks, but
         * keep each returned position independently durable. Reopening the
         * writer for every chunk recursively recovered the preceding whole
         * stream and prevented a multi-voter baseline from completing. */
        FlushPartitionWALWriter(baseline_clog_writer, true);
        assigned = baseline_clog_writer->last_partition_lsn;
    }
    PG_FINALLY(); { LWLockRelease(PartWALCtl->lock); } PG_END_TRY();
    PartWALNoteTouchedMode(partition_id, true);
    return assigned;
}

void
PartWALConfirmBaselineClog(void)
{
    PartitionWALWriter *writer = baseline_clog_writer;
    baseline_clog_writer = NULL;
    if (writer)
    {
        PG_TRY(); { DestroyPartitionWALWriter(writer); }
        PG_CATCH(); { AbandonPartitionWALWriter(writer); PG_RE_THROW(); }
        PG_END_TRY();
    }
    /* Drop the native group-transition pin before any network/quorum wait. */
    PartWALReplicateTouched();
}

/*
 * PartWALReplicateTouched — 对本事务碰过的每个分区调一次复制挂钩。
 *
 * 挂钩是区间式的（[last_data_plsn+1, get_partition_flush_lsn]），所以重复调用
 * 只会把"这次新落盘的那些记录"送走，没有重放代价。
 */
static void
PartWALReplicateTouched(void)
{
    PartWALReplicateHook fn;
    int                  i;

    if (partwal_my_ntouched <= 0)
        return;

    if (partwal_replicate_hook_rv == NULL)
        partwal_replicate_hook_rv =
            find_rendezvous_variable("partdist_partwal_replicate_hook");
    fn = (PartWALReplicateHook) *partwal_replicate_hook_rv;
    if (fn == NULL)
    {
        /* A failed transaction may already have made nontransactional page
         * changes. Preserve the same repair signal used for a failed hook. */
        for (i = 0; i < partwal_my_ntouched; i++)
            if (partwal_my_may_modify[i] && !partwal_ctrl_best_effort &&
                !(partwal_no_diverge_from >= 0 && i >= partwal_no_diverge_from))
                ShardMarkDiverged(partwal_my_touched[i],
                                  "ParWAL replication hook is unavailable; "
                                  "physical changes may require replica repair");
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("ParWAL replication hook is unavailable for touched shards"),
                 errhint("Check that the compatible pg_raft extension is loaded and its replication hook is installed.")));
    }

    for (i = 0; i < partwal_my_ntouched; i++)
    {
        Oid part = partwal_my_touched[i];

        /*
         * ★★ §13 约束 13 的"检测"（批次 #8）。
         *
         * 复制挂钩一失败，本事务就会中止 —— 提交路径是 fail-closed 的。
         * **但那挡不住分叉**：`lazy_truncate_heap()` 的物理截断在 leader 上
         * 已经做掉且**不随事务回滚**（内核在 AccessExclusiveLock 下截空页），
         * 于是 leader 短了、follower 没短，那条 XLOG_SMGR_TRUNCATE 再也不会
         * 重发。原文把它定性成「永久分叉，既无检测也无修复路径」。
         *
         * 修复路径现在有了（shard_baseline_emit / provision_shard_replica），
         * 这里补上**检测**：就地打一个**非事务性**标记。写表是不行的 ——
         * 事务马上要中止，标记会跟着回滚，等于没记。
         */
        PG_TRY();
        {
            fn(part);
        }
        PG_CATCH();
        {
            /*
             * P7-N43：冻结账目这类尽力而为的 CTRL 发射不带物理截断，复制失败不会分叉；
             * 原来照样打分叉标记 ⇒ 心跳工作者自动 repair_diverged_shards() 重做物理基线 ——
             * 128 组建组期间组主一漂，每个分区每分钟都被误判一次，平白多出成批的重供。
             */
            if (partwal_my_may_modify[i] && !partwal_ctrl_best_effort &&
                !(partwal_no_diverge_from >= 0 && i >= partwal_no_diverge_from))
                ShardMarkDiverged(part, "复制挂钩失败：本事务已中止，但 leader 侧的"
                                  "物理截断不随回滚撤销，副本可能已分叉（§13 约束 13）");
            PG_RE_THROW();
        }
        PG_END_TRY();
    }
}

/* ================================================================== */
/* T7.27（P7-W2）：捕获环背压 + 溢出记账 + 自动修复的触发位             */
/* ================================================================== */

int  partwal_ring_high_water = 50;      /* GUC：占用百分比；0 = 关闭背压 */
static bool partwal_in_flush = false;   /* 本后端正在 PartWALFlush 里（含复制挂钩的嵌套 SPI） */

static void PartWALFlushImpl(XLogRecPtr upto_lsn, bool write_marker, bool replicate);

/*
 * 把覆盖记账取走，给对应分区打分叉标记。锁外做：打标要写文件。
 *
 * 为什么是"打标 + 自动重做基线"而不是"让事务 ERROR"：被覆盖的记录不一定属于
 * 当前事务，而且有些写入（VACUUM 的剪枝/截断）是**非事务**的 —— 事务回滚了，
 * leader 页面上的改动还在。唯一对所有情形都成立的修复是让副本重新对齐
 * leader 的物理页面，也就是重做物理基线（FULL_BASELINE 会先截断副本全部成员）。
 */
static void
PartWALHandleLostRecords(void)
{
    Oid     parts[PARTWAL_LOST_MAX];
    int     n = 0;
    int     i;
    bool    overflow;
    uint64  total;
    char    reason[256];

    if (PartWALCtl == NULL ||
        (PartWALCtl->nlost == 0 && !PartWALCtl->lost_overflow))
        return;                 /* 无锁快门：绝大多数调用在这里返回 */

    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    n = PartWALCtl->nlost;
    memcpy(parts, PartWALCtl->lost_parts, sizeof(Oid) * n);
    overflow = PartWALCtl->lost_overflow;
    total = PartWALCtl->ring_overwrites;
    PartWALCtl->nlost = 0;
    PartWALCtl->lost_overflow = false;
    LWLockRelease(PartWALCtl->lock);

    snprintf(reason, sizeof(reason),
             "捕获环溢出：未消费的分区 WAL 记录被覆盖（累计覆盖 %llu 次，P7-W2）",
             (unsigned long long) total);

    if (overflow)
    {
        Oid     all[PARTWAL_LOST_MAX * 64];
        int     nall = PartWALSyncListPartitions(all, lengthof(all));

        for (i = 0; i < nall; i++)
            ShardMarkDiverged(all[i], reason);
        n = nall;
    }
    else
        for (i = 0; i < n; i++)
            ShardMarkDiverged(parts[i], reason);

    ereport(WARNING,
            (errmsg("pg_partdist: 捕获环溢出，%d 个分区的副本缺记录，已标记分叉%s",
                    n, overflow ? "（受影响分区超过记账上限，已对全部捕获分区打标）" : ""),
             errdetail("累计覆盖 %llu 次。被覆盖的记录永远进不了分区流。",
                       (unsigned long long) total),
             errhint("心跳工作者会自动调 partdist.repair_diverged_shards() 重做物理基线；"
                     "也可手工调用。持续出现说明有不经写路径钩子的大批量写入（如大表 VACUUM）。")));
}

void
PartWALBackpressure(void)
{
    int high;

    if (PartWALCtl == NULL || partwal_ring_high_water <= 0 ||
        partwal_in_flush || CritSectionCount > 0)
        return;
    if (partwal_my_max_lsn == InvalidXLogRecPtr)
        return;                 /* 本后端没有待排空的记录 —— 它排不动别人的 */

    high = (PARTWAL_BUFFER_SLOTS * partwal_ring_high_water) / 100;
    if (PartWALCtl->nvalid < high)
        return;                 /* 无锁读：差一两个不要紧，下一行再判 */
    if (!IsTransactionState())
        return;

    PartWALCtl->backpressure_flushes++;     /* 观测计数，不要求精确 */
    PartWALFlush(InvalidXLogRecPtr, false);
}

void
PartWALNoteDivergedPending(void)
{
    if (PartWALCtl != NULL)
        PartWALCtl->diverged_pending = true;
}

bool
PartWALDivergedRepairDue(int interval_ms)
{
    TimestampTz now = GetCurrentTimestamp();
    bool        due = false;

    if (PartWALCtl == NULL || !PartWALCtl->diverged_pending)
        return false;

    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    if (PartWALCtl->diverged_pending &&
        TimestampDifferenceExceeds(PartWALCtl->repair_last_try, now, interval_ms))
    {
        PartWALCtl->repair_last_try = now;
        PartWALCtl->diverged_pending = false;   /* 修不掉的由修复函数重新置位 */
        due = true;
    }
    LWLockRelease(PartWALCtl->lock);
    return due;
}

/* 自动归队请求排队（去重）；队列满返回 false */
bool
PartWALReprovQueuePush(int64 gsid, int32 target)
{
    int  i;
    bool ok = false;

    if (PartWALCtl == NULL)
        return false;
    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    for (i = 0; i < PartWALCtl->reprov_n; i++)
        if (PartWALCtl->reprov_gsid[i] == gsid && PartWALCtl->reprov_target[i] == target)
            break;
    if (i < PartWALCtl->reprov_n)
        ok = true;              /* 已在队里 */
    else if (PartWALCtl->reprov_n < PARTWAL_REPROV_QUEUE_MAX)
    {
        PartWALCtl->reprov_gsid[PartWALCtl->reprov_n] = gsid;
        PartWALCtl->reprov_target[PartWALCtl->reprov_n] = target;
        PartWALCtl->reprov_n++;
        ok = true;
    }
    LWLockRelease(PartWALCtl->lock);
    return ok;
}

bool
PartWALReprovQueuePop(int64 *gsid, int32 *target)
{
    bool got = false;

    if (PartWALCtl == NULL)
        return false;
    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    if (PartWALCtl->reprov_n > 0)
    {
        *gsid = PartWALCtl->reprov_gsid[0];
        *target = PartWALCtl->reprov_target[0];
        PartWALCtl->reprov_n--;
        memmove(&PartWALCtl->reprov_gsid[0], &PartWALCtl->reprov_gsid[1],
                sizeof(int64) * PartWALCtl->reprov_n);
        memmove(&PartWALCtl->reprov_target[0], &PartWALCtl->reprov_target[1],
                sizeof(int32) * PartWALCtl->reprov_n);
        got = true;
    }
    LWLockRelease(PartWALCtl->lock);
    return got;
}

bool
PartWALReprovTryBegin(int max_active)
{
    bool ok = false;

    if (PartWALCtl == NULL)
        return true;
    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    if (PartWALCtl->reprov_active < max_active)
    {
        PartWALCtl->reprov_active++;
        ok = true;
    }
    LWLockRelease(PartWALCtl->lock);
    return ok;
}

void
PartWALReprovEnd(void)
{
    if (PartWALCtl == NULL)
        return;
    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    if (PartWALCtl->reprov_active > 0)
        PartWALCtl->reprov_active--;
    LWLockRelease(PartWALCtl->lock);
}

int
PartWALReprovQueueLen(void)
{
    return PartWALCtl != NULL ? PartWALCtl->reprov_n : 0;
}

/* 2026-10-12：正在跑的归队工作者数（reprovision_sweep 据此避让在途的重供） */
int
PartWALReprovActive(void)
{
    return PartWALCtl != NULL ? PartWALCtl->reprov_active : 0;
}

/* 观测面：partdist.partwal_ring_stats() */
PG_FUNCTION_INFO_V1(partdist_partwal_ring_stats);
Datum
partdist_partwal_ring_stats(PG_FUNCTION_ARGS)
{
    TupleDesc   tupdesc;
    Datum       values[5];
    bool        nulls[5] = {false, false, false, false, false};

    if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
        elog(ERROR, "return type must be a row type");
    tupdesc = BlessTupleDesc(tupdesc);

    if (PartWALCtl == NULL)
        PG_RETURN_NULL();
    LWLockAcquire(PartWALCtl->lock, LW_SHARED);
    values[0] = Int32GetDatum(PARTWAL_BUFFER_SLOTS);
    values[1] = Int32GetDatum(PartWALCtl->nvalid);
    values[2] = Int64GetDatum((int64) PartWALCtl->ring_overwrites);
    values[3] = Int64GetDatum((int64) PartWALCtl->backpressure_flushes);
    values[4] = BoolGetDatum(PartWALCtl->diverged_pending);
    LWLockRelease(PartWALCtl->lock);
    PG_RETURN_DATUM(HeapTupleGetDatum(heap_form_tuple(tupdesc, values, nulls)));
}

/*
 * PartWALFlush —— 对外入口：先处理溢出记账，再做真正的排空。
 * partwal_in_flush 让复制挂钩里嵌套的 SPI 写入不会再触发背压、递归进来。
 */
void
PartWALFlush(XLogRecPtr upto_lsn, bool write_marker)
{
    bool save = partwal_in_flush;

    PartWALHandleLostRecords();
    partwal_in_flush = true;
    PG_TRY();
    {
        PartWALFlushImpl(upto_lsn, write_marker, true);
    }
    PG_FINALLY();
    {
        partwal_in_flush = save;
    }
    PG_END_TRY();
}

/* Local DATA precedes PREPARE in the physical stream, but need not make a
 * separate quorum round trip. PRE_PREPARE's participant wrapper always follows
 * this drain with the normal quorum flush, including all retained touched
 * partitions. An ERROR here unwinds to ABORT; no positive vote was sent. */
void
PartWALFlushPrepareData(void)
{
    bool save = partwal_in_flush;

    PartWALHandleLostRecords();
    partwal_in_flush = true;
    PG_TRY();
    {
        PartWALFlushImpl(InvalidXLogRecPtr, false, false);
    }
    PG_FINALLY();
    {
        partwal_in_flush = save;
    }
    PG_END_TRY();
}

/*
 * replicate=false is also used by the bounded PRE_PREPARE DATA drain above.
 * In PartWALAbort (T7.32): 中止回调里不做复制 —— 复制挂钩要等
 * 多数派、可能访问 catalog，都不适合放在事务中止路径上。挂钩是区间式的，这些记录由
 * 同分区的下一次写入顺带送出（与既有 ABORT 标记同一条路）。
 */
static int
PartWALOidCmp(const void *a, const void *b)
{
    Oid left = *(const Oid *) a;
    Oid right = *(const Oid *) b;
    return left < right ? -1 : left > right ? 1 : 0;
}

/* The ring can contain peer backends' records. Prepare every candidate shard
 * without the LWLock, then verify the ring again while acquiring exclusive
 * ownership. A newly appeared shard makes the caller retry before any append. */
static void
PartWALLockPreparedCaptureGroups(XLogRecPtr upto_lsn, bool write_marker)
{
    size_t capacity = (size_t) PARTWAL_BUFFER_SLOTS +
                      (write_marker ? (size_t) partwal_my_ntouched : 0);
    Oid *groups = palloc(sizeof(Oid) * capacity);
    size_t n = 0, unique = 0, i;
    bool changed = false;

    LWLockAcquire(PartWALCtl->lock, LW_SHARED);
    for (i = 0; i < PARTWAL_BUFFER_SLOTS; i++)
        if (PartWALCtl->slots[i].valid && PartWALCtl->slots[i].orig_lsn <= upto_lsn)
            groups[n++] = PartWALCtl->slots[i].partition_id;
    LWLockRelease(PartWALCtl->lock);
    if (write_marker)
        for (i = 0; i < (size_t) partwal_my_ntouched; i++)
            groups[n++] = partwal_my_touched[i];
    if (n > 1)
        qsort(groups, n, sizeof(Oid), PartWALOidCmp);
    for (i = 0; i < n; i++)
        if (i == 0 || groups[i] != groups[i - 1])
            groups[unique++] = groups[i];
    for (i = 0; i < unique; i++)
        PartWALPrepareCaptureContext(groups[i]);

    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    for (i = 0; i < PARTWAL_BUFFER_SLOTS; i++)
    {
        PartWALSlot *slot = &PartWALCtl->slots[i];
        if (slot->valid && slot->orig_lsn <= upto_lsn &&
            bsearch(&slot->partition_id, groups, unique, sizeof(Oid), PartWALOidCmp) == NULL)
        {
            changed = true;
            break;
        }
    }
    if (write_marker)
        for (i = 0; i < (size_t) partwal_my_ntouched; i++)
            if (bsearch(&partwal_my_touched[i], groups, unique,
                        sizeof(Oid), PartWALOidCmp) == NULL)
            {
                changed = true;
                break;
            }
    pfree(groups);
    if (changed)
    {
        LWLockRelease(PartWALCtl->lock);
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                        errmsg("ParWAL capture groups changed during preparation"),
                        errhint("Retry the transaction; no unprepared group was appended.")));
    }
}

static void
PartWALFlushImpl(XLogRecPtr upto_lsn, bool write_marker, bool replicate)
{
    int                 i;
    Oid                *cache_partition = partwal_cached_partitions;
    PartitionWALWriter **cache_writer = partwal_cached_writers;
    volatile int        ncached = 0;
    PartitionWALWriter *volatile uncached_writer = NULL;
#define PARTWAL_READFAIL_MAX 32
    Oid                 readfail[PARTWAL_READFAIL_MAX];  /* peer 槽位回读失败、记录未进流的分区 */
    int                 nreadfail = 0;
    int                 nreadfail_slots = 0;
    XLogRecPtr          last_lsn = InvalidXLogRecPtr;
    XLogRecPtr          marker_lsn;
    TransactionId       my_xid;
    char               *marker_payload = NULL;
    uint32              marker_len = 0;
    bool                drain_needed = true;

    /* Default: flush up to the per-backend tracked max LSN */
    if (upto_lsn == InvalidXLogRecPtr)
        upto_lsn = partwal_my_max_lsn;

    if (upto_lsn == InvalidXLogRecPtr)
    {
        partwal_my_max_lsn = InvalidXLogRecPtr;

        /*
         * 本 backend 没有经 WAL 插入挂钩产生过待落盘记录，但触达集合仍可能
         * 非空 —— DTX 接线会在第一次 flush 之后**直接**往段文件追加
         * DTX_PREPARE 标记并重新登记触达分区，正是靠这条路径把标记复制出去。
         * 复制挂钩取的是"当前 flush 点"，直接追加的记录已经在盘上，覆盖成立；
         * 挂钩是区间式的，空集合 / 无新字节时等价于 no-op。集合本身不在这里
         * 清（归 PartWALEndTxn / PartWALAbort），与 D1 纯结构变更路径同规则。
         */
        if (replicate)
            PartWALReplicateTouched();
        return;
    }

    /*
     * 标记记录的 orig_lsn 取本事务数据记录的最大 LSN —— 段号由 orig_lsn 换算，
     * 这样标记与它所标记的数据落在同一个段文件里。（此刻提交记录还没写进
     * pg_wal，拿不到真正的提交 LSN。）ntouched > 0 时 partwal_my_max_lsn 必然
     * 有效；退一步用 upto_lsn 兜底，避免 Invalid 把标记甩到 1 号段去。
     */
    marker_lsn = (partwal_my_max_lsn != InvalidXLogRecPtr)
                 ? partwal_my_max_lsn : upto_lsn;
    my_xid     = GetCurrentTransactionIdIfAny();

    /*
     * 载荷在加锁前组装：xactGetCommittedChildren / GetCurrentTimestamp 都不
     * 适合放在 LWLock 下，palloc 更不行。
     */
    if (write_marker && partwal_my_ntouched > 0 && TransactionIdIsValid(my_xid))
        marker_payload = PartWALBuildTxnMarker(true, &marker_len);

    PartWALLockPreparedCaptureGroups(upto_lsn, write_marker);

    /*
     * Group commit: another backend already wrote our records to pg_parwal.
     * Mirrors XLogFlush()'s "already flushed" early-return check.
     *
     * 注意这里**不能直接 return**：字节虽然是别人写的，本事务的提交标记
     * 和复制触发仍然得由本 backend 负责（见 partwal_my_touched 的注释）。
     */
    if (PartWALCtl->flushed_upto != InvalidXLogRecPtr &&
        PartWALCtl->flushed_upto >= upto_lsn)
        drain_needed = false;

    /*
     * 先把 pg_wal 刷到 upto_lsn：group-commit 场景下我们会消费 peer backend
     * 的槽位，其记录字节不在本 backend 的 pending 数组里，只能按 start_lsn
     * 从 pg_wal 回读 —— 回读的前提是字节已落盘。时序不变式不受影响：
     * 这里刷的只是数据记录（[B] 是本事务提交记录的 XLogFlush，尚未发生），
     * [A] parwal fsync 仍然先于 [B]。
     */
    PG_TRY();
    {
        if (drain_needed)
            XLogFlush(upto_lsn);

        /*
         * ★ 排空顺序必须按 orig_lsn，不能按环槽下标（2026-08-08 修）。
         *
         * write_pos 每 PARTWAL_BUFFER_SLOTS 条回绕一次。一笔事务的记录跨过
         * 下标 0 时（例如占了 8190、8191、0、1 四个槽），按下标遍历会**先**
         * 排空 0、1 —— 而那两条的 orig_lsn 更大。于是更新的 WAL 记录拿到更小的
         * partition_lsn，段号又由 orig_lsn 换算，结果是"段文件名升序 ≠ plsn 升序"。
         *
         * 回放器有 qsort 兜底不受影响，但 TruncatePartWALTo / partwal_find_record /
         * GetLastWrittenPartitionLSN 三处都硬依赖那个不变式：倒置会让截断删掉
         * 本该保留的记录，留下永久空洞，replay worker 从此无限重启。
         *
         * 排序键取 (orig_lsn, start_lsn)：同一条 WAL 记录可能命中多个分区各占
         * 一个槽，orig_lsn 相同，用 start_lsn 兜底保持确定性。
         */
        int  nsorted = 0;

        for (i = 0; drain_needed && i < PARTWAL_BUFFER_SLOTS; i++)
        {
            PartWALSlot *slot = &PartWALCtl->slots[i];

            if (!slot->valid)
                continue;
            if (slot->orig_lsn > upto_lsn)
                continue;
            drain_order[nsorted++] = i;
        }
        if (nsorted > 1)
            qsort(drain_order, nsorted, sizeof(int), PartWALSlotCmp);

        for (i = 0; i < nsorted; i++)
        {
            PartWALSlot        *slot = &PartWALCtl->slots[drain_order[i]];
            PartitionWALWriter *writer = NULL;
            int                 j;
            bool                cache_it;

            /* Look for cached writer for this partition */
            for (j = 0; j < ncached; j++)
            {
                if (cache_partition[j] == slot->partition_id)
                {
                    writer = cache_writer[j];
                    break;
                }
            }

            if (writer == NULL)
            {
                writer = CreatePartitionWALWriter(slot->partition_id,
                                                  InvalidRelFileNumber);
                if (writer == NULL)
                    ereport(ERROR,
                            (errmsg("pg_partdist: could not create WAL writer "
                                    "for partition %u", slot->partition_id)));

                cache_it = (ncached < PARTWAL_WRITER_CACHE_MAX);
                if (cache_it)
                {
                    cache_partition[ncached] = slot->partition_id;
                    cache_writer[ncached]    = writer;
                    ncached++;
                }
            }
            else
                cache_it = true;

            if (!cache_it)
                uncached_writer = writer;

            /*
             * Look up the WAL record body captured by PartWALInsert().
             * 本 backend 的槽位从 pending 数组取；peer backend 的槽位
             * （group-commit）按 start_lsn 从 pg_wal 回读 —— 流必须
             * 自包含（data_len > 0），data_len=0 的 DATA 记录会让
             * 物理回放断链（FRD §5/§7）。
             */
            {
                const char    *wal_data  = NULL;
                uint32         wal_len   = 0;
                TransactionId  wal_xid   = slot->xid;
                char          *read_buf  = NULL;

                if (slot->backend_id == MyBackendId)
                {
                    int k;
                    for (k = 0; k < partwal_pending_count; k++)
                    {
                        if (partwal_pending[k].orig_lsn == slot->orig_lsn)
                        {
                            wal_data = partwal_pending[k].data;
                            wal_len  = partwal_pending[k].data_len;
                            wal_xid  = partwal_pending[k].xid;
                            break;
                        }
                    }
                }

                if (wal_data == NULL &&
                    slot->start_lsn != InvalidXLogRecPtr)
                {
                    uint32        rlen = 0;
                    TransactionId rxid = InvalidTransactionId;

                    if (ReadRawWALRecordAt(slot->start_lsn, slot->orig_lsn,
                                           &read_buf, &rlen, &rxid))
                    {
                        wal_data = read_buf;
                        wal_len  = rlen;
                        wal_xid  = rxid;
                    }
                }

                if (wal_data == NULL)
                {
                    /*
                     * ★ 2026-09-15（Codex 复核，32 客户端实测 42 次/分钟）：
                     *   回读失败时原先照样 AppendPartWALRecord(…, NULL, 0, …)，
                     *   往流里写一条 data_len=0 的 DATA 记录；副本回放到它只打
                     *   一句 WARNING 就跳过并推进游标 —— 那条物理变更从此在副本上
                     *   静默缺失，没有任何标记。现在**不写**：把分区记下来，锁外
                     *   打分叉标记，交心跳自动重做物理基线（与 P7-W2 覆盖、P7-W4
                     *   中止排空失败同一处置）。槽位照样消费（否则永远重试）。
                     *   失败的主因（reader 页缓存里残留未刷盘的零字节）已在
                     *   PartWALReadPage 按 flush 位点截断修掉，这里是兜底。
                     */
                    int k;

                    nreadfail_slots++;
                    for (k = 0; k < nreadfail && readfail[k] != slot->partition_id; k++)
                        ;
                    if (k == nreadfail && nreadfail < PARTWAL_READFAIL_MAX)
                        readfail[nreadfail++] = slot->partition_id;
                }
                else
                {
                    /*
                     * gxid 在这里合成，而不是在捕获点（PartWALInsert）。
                     * 捕获点跑在 XLogInsert 内部，那里不允许碰目录，而节点号要
                     * 扫 pg_dist_local_group —— 所以捕获侧只记 32 位本地 xid，
                     * 到 flush 路径（已在事务上下文里）再补上高 16 位来源节点。
                     */
                    AppendPartWALRecord(writer, slot->orig_lsn,
                                        slot->rmid, slot->info,
                                        wal_data, wal_len,
                                        MakeGlobalXid(PartDistLocalNodeId(), wal_xid),
                                        PARTWAL_FLAG_DATA);
                    slot->drained_plsn = writer->last_partition_lsn;
                }

                if (read_buf != NULL)
                    pfree(read_buf);
            }
            last_lsn = slot->orig_lsn;

            slot->valid = false;  /* consumed */
            PartWALCtl->nvalid--;

            if (!cache_it)
            {
                DestroyPartitionWALWriter(writer);
                uncached_writer = NULL;
            }
        }

        /* Flush and close all cached writers (includes fsync) */
        for (i = 0; i < ncached; i++)
        {
            DestroyPartitionWALWriter(cache_writer[i]);
            cache_writer[i] = NULL;
        }
        ncached = 0;
    }
    PG_CATCH();
    {
        /* ERROR resets interrupt holdoffs before longjmp. Restore the lock's
         * holdoff for this retail release; the outer abort handler restores
         * its own saved counts when it consumes the error. */
        HOLD_INTERRUPTS();
        AbandonPartitionWALWriter(uncached_writer);
        /* Successfully closed entries were cleared before a later close failed. */
        for (i = 0; i < ncached; i++)
        {
            AbandonPartitionWALWriter(cache_writer[i]);
        }
        LWLockRelease(PartWALCtl->lock);
        /* Leave partwal_my_max_lsn set so PartWALAbort() can clean up slots */
        PG_RE_THROW();
    }
    PG_END_TRY();

    /* Update high-water mark */
    if (PartWALCtl->flushed_upto == InvalidXLogRecPtr ||
        PartWALCtl->flushed_upto < upto_lsn)
        PartWALCtl->flushed_upto = upto_lsn;

    /* Publish the loss before releasing the ring lock.  A concurrent
     * baseline must not observe the old generation and append END during
     * the gap between a missing peer record and its divergence warning. */
    if (nreadfail_slots > 0)
        PartWALCtl->capture_loss_epoch++;

    LWLockRelease(PartWALCtl->lock);

    if (nreadfail > 0)
    {
        char    reason[256];

        snprintf(reason, sizeof(reason),
                 "group-commit 排空时 peer 槽位的 WAL 字节回读失败，%d 条记录未进流"
                 "（P7-W7）", nreadfail_slots);
        for (i = 0; i < nreadfail; i++)
        {
            PG_TRY();
            {
                ShardMarkDiverged(readfail[i], reason);
            }
            PG_CATCH();
            {
                FlushErrorState();
            }
            PG_END_TRY();
        }
        ereport(WARNING,
                (errmsg("pg_partdist: 排空时 %d 条 peer 记录无法从 pg_wal 回读、未写入分区流，"
                        "%d 个分区已标记分叉", nreadfail_slots, nreadfail),
                 errhint("心跳工作者会自动重做物理基线；也可手工调 partdist.repair_diverged_shards()。")));
    }
#undef PARTWAL_READFAIL_MAX

    /* Advance last_processed_lsn for demux_progress() / demux_flush() */
    if (DemuxState != NULL && last_lsn != InvalidXLogRecPtr)
    {
        LWLockAcquire(DemuxState->lock, LW_EXCLUSIVE);
        if (DemuxState->last_processed_lsn == InvalidXLogRecPtr ||
            DemuxState->last_processed_lsn < last_lsn)
            DemuxState->last_processed_lsn = last_lsn;
        LWLockRelease(DemuxState->lock);
    }

    FreePartWALPendingContent();
    /*
     * 记下"本事务已经有字节落盘"，并保留 partwal_my_touched 到事务真正结束。
     *
     * 本函数返回后事务仍可能失败 —— 最常见的就是下面那个复制挂钩自己 ERROR
     * （凑不齐多数派 / 本节点已不是该组 leader）。那时 DATA 记录已经在段文件
     * 里了，PartWALAbort 必须还认得出"哪些分区要补 ABORT 标记"，所以这里不能
     * 像以前那样把状态清干净。清理改由 PartWALEndTxn() 在 COMMIT/PREPARE 事件
     * 里做（见 pg_partdist.c 的 PartWALXactCallback）。
     */
    partwal_my_flushed_lsn = upto_lsn;
    partwal_my_max_lsn = InvalidXLogRecPtr;

    /*
     * [A] 已完成（本地 parwal 已 fsync）。在 [B]（提交/prepare 记录的
     * XLogFlush）之前，把本事务涉及分区的新记录复制到各自的 raft 组。
     * 锁已全部释放，网络往返不占 PartWALCtl；挂钩 ERROR 即事务中止。
     */
    if (replicate)
        PartWALReplicateTouched();

    /*
     * COMMIT 标记**在 DATA 复制成功之后**才写，因此有一条强不变式：
     *
     *     段流里出现某个 gxid 的 COMMIT 标记 ⇒ 该事务的 DATA 记录已经
     *     在多数派上持久化。
     *
     * 反过来如果先写标记再复制，上面那个挂钩一旦 ERROR（凑不齐多数派、
     * 本节点已不是 leader），事务中止时就得再补一条 ABORT 标记 ——
     * 同一个 gxid 先 COMMIT 后 ABORT，回放侧只要停在两者中间就会把一个
     * 已回滚的事务判成可见。把顺序倒过来就没有这个中间态。
     *
     * 代价是标记要重开一次 writer 再 fsync 一次；相对每条记录一次带 fsync
     * 的 Raft 往返，这点开销可以忽略。
     */
    if (marker_payload != NULL)
    {
        int t;
        for (t = 0; t < partwal_my_ntouched; t++)
            PartWALPrepareCaptureContext(partwal_my_touched[t]);
        LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
        PG_TRY();
        {
            int t;

            for (t = 0; t < partwal_my_ntouched; t++)
            {
                PartitionWALWriter *w;

                w = CreatePartitionWALWriter(partwal_my_touched[t],
                                             InvalidRelFileNumber);
                if (w == NULL)
                    ereport(ERROR,
                            (errmsg("pg_partdist: 无法为分区 %u 打开 writer "
                                    "写提交标记", partwal_my_touched[t])));
                PartWALMarkerSetShardXid(marker_payload, partwal_my_touched[t],
                                         InvalidTransactionId);
                PartWALAppendTxnMarker(w, marker_lsn, my_xid, true,
                                       marker_payload, marker_len);
                DestroyPartitionWALWriter(w);   /* flush + fsync */
            }
        }
        PG_CATCH();
        {
            LWLockRelease(PartWALCtl->lock);
            PG_RE_THROW();
        }
        PG_END_TRY();
        LWLockRelease(PartWALCtl->lock);

        pfree(marker_payload);

        /* 再跑一次挂钩，把刚落盘的标记送出去（区间式，只会多出这一条） */
        PartWALReplicateTouched();
    }
}

/*
 * PartWALEndTxn — 事务真正结束（COMMIT / PREPARE 事件）后清掉本事务的记账。
 *
 * 与 PartWALAbort 的分工：中止路径要先补 ABORT 标记再清，所以它自己清；
 * 这里只负责成功路径。
 */
void
PartWALEndTxn(void)
{
    abort_origin_lxid = InvalidLocalTransactionId;
    partwal_my_flushed_lsn = InvalidXLogRecPtr;
    partwal_my_ntouched    = 0;
    partwal_abort_count = 0;
    partwal_abort_start_ts = 0;
}

/* ================================================================== */
/* PartWALAbort -- 中止：排空本事务的记录，补 ABORT 标记                */
/* ================================================================== */

/* The abort callback has lost its catalog transaction. A separate backend can
 * obtain the standard native writer lease. The original backend keeps its
 * ring slots alive until the helper has completed or relinquished the work. */
typedef struct AbortHOTDescriptor
{
    XLogRecPtr end;
    uint32 size;
    pg_crc32c crc;
} AbortHOTDescriptor;

typedef struct AbortCaptureRequest
{
    AbortWriterEpoch origin;
    Oid database;
    TransactionId xid;
    int backend;
    int count;
    XLogRecPtr upto;
    XLogRecPtr abort_start;
    XLogRecPtr flush_upto;
    TransactionId shard_xid;
    uint32 marker_len;
    union
    {
        uint64 alignment;
        char bytes[64];
    } marker;
    pg_atomic_uint32 state;
    pg_atomic_uint32 proof_stage;
    AbortHOTDescriptor records[FLEXIBLE_ARRAY_MEMBER];
} AbortCaptureRequest;

enum { ABORT_CAPTURE_PENDING, ABORT_CAPTURE_WRITING, ABORT_CAPTURE_DONE, ABORT_CAPTURE_CANCELLED };
enum { ABORT_PROOF_INITIAL, ABORT_PROOF_SOURCE_WAL, ABORT_PROOF_CLAIMED, ABORT_PROOF_WRITER };
#define ABORT_CAPTURE_STALL_MS 3000
#define ABORT_CAPTURE_MAX_MS (4 * ABORT_CAPTURE_STALL_MS)

/* Only this helper writes its proof stage. Acquiring a claim twice cannot
 * renew the timeout at the same stage or authorize a physical append. */
static AbortCaptureRequest *abort_proving;

static void
PartWALAbortCaptureClaimed(Oid relation)
{
    if (abort_proving && relation == abort_proving->origin.shard &&
        pg_atomic_read_u32(&abort_proving->proof_stage) == ABORT_PROOF_SOURCE_WAL)
        pg_atomic_write_u32(&abort_proving->proof_stage, ABORT_PROOF_CLAIMED);
}

typedef bool (*AbortEpochFn)(Oid, int64, int64, uint64 *);

static bool
PartWALReadWriterEpoch(AbortWriterEpoch *origin)
{
    AbortEpochFn provider = (AbortEpochFn)
        *find_rendezvous_variable("partdist_abort_capture_epoch_v1");

    return provider && provider(origin->shard, origin->group, origin->term, origin->stamp);
}

void
PartWALNoteServingTerm(Oid shard, int64 group, int64 term)
{
    if (abort_origin_lxid == MyProc->lxid)
    {
        if (abort_origin.shard != shard || abort_origin.term != term)
            abort_origin.shard = InvalidOid;
        return;
    }
    abort_origin_lxid = MyProc->lxid;
    abort_origin = (AbortWriterEpoch) { .shard = shard, .group = group, .term = term };
    if (!PartWALReadWriterEpoch(&abort_origin))
        abort_origin.shard = InvalidOid;
}

/* Called under the normal exclusive drain lock, after preparing the native
 * writer outside it. Validate the entire ordered input before emitting a byte.
 * In particular a peer's earlier slot cannot be skipped by flushed_upto. */
static void
PartWALWriteAbortedHOT(AbortCaptureRequest *req, char **raw)
{
    int count = 0;
    uint32 expected = ABORT_CAPTURE_PENDING;
    PartitionWALWriter *volatile writer = NULL;
    RelFileNumber file = InvalidRelFileNumber;

    bool peer_drained = PartWALCtl->flushed_upto >= req->records[0].end;
    PartWALVerifyRecord *proof = NULL;
    XLogRecPtr marker_origin = req->upto;

    if (PartWALCtl->lost_overflow || PartWALCtl->nlost ||
        (peer_drained && PartWALCtl->flushed_upto < req->upto))
        elog(ERROR, "aborted HOT prefix has pending loss or is partially drained");
    if (peer_drained)
        proof = palloc0(sizeof(*proof) * req->count);
    for (int i = 0; i < PARTWAL_BUFFER_SLOTS; i++)
    {
        PartWALSlot *slot = &PartWALCtl->slots[i];

        if (slot->orig_lsn > req->upto)
            continue;
        if (peer_drained)
        {
            if (slot->valid)
                elog(ERROR, "drained abort prefix still contains a live slot");
            if (!slot->drained_plsn || slot->backend_id != req->backend ||
                slot->xid != req->xid || slot->partition_id != req->origin.shard)
                continue;
        }
        else if (!slot->valid)
            continue;
        if (count >= req->count || slot->backend_id != req->backend ||
            slot->xid != req->xid || slot->partition_id != req->origin.shard ||
            slot->rmid != RM_HEAP_ID || (slot->info & XLOG_HEAP_OPMASK) != XLOG_HEAP_HOT_UPDATE ||
            (file != InvalidRelFileNumber && file != slot->relfilenode))
            elog(ERROR, "aborted HOT drain does not own the complete ordered prefix");
        file = slot->relfilenode;
        drain_order[count++] = i;
    }
    if (count != req->count || file == InvalidRelFileNumber)
        elog(ERROR, "original aborted HOT ring prefix is unavailable");
    qsort(drain_order, count, sizeof(int), PartWALSlotCmp);
    for (int i = 0; i < count; i++)
    {
        PartWALSlot *slot = &PartWALCtl->slots[drain_order[i]];
        const AbortHOTDescriptor *desc = &req->records[i];
        XLogRecord *record;
        uint32 size;
        TransactionId xid;

        if (slot->orig_lsn != desc->end ||
            !ReadRawWALRecordAt(slot->start_lsn, desc->end, &raw[i], &size, &xid) ||
            xid != req->xid || size != desc->size || size < SizeOfXLogRecord)
            elog(ERROR, "original aborted HOT WAL range does not match its ring descriptor");
        record = (XLogRecord *) raw[i];
        if (record->xl_crc != desc->crc || record->xl_rmid != slot->rmid ||
            record->xl_info != slot->info)
            elog(ERROR, "original aborted HOT bytes changed");
        if (peer_drained)
            proof[i] = (PartWALVerifyRecord) {slot->drained_plsn, desc->end,
                MakeGlobalXid(PartDistLocalNodeId(), req->xid), slot->rmid, slot->info,
                PARTWAL_FLAG_DATA, desc->size, raw[i]};
    }
    if (peer_drained)
    {
        uint64 tip = GetLastWrittenPartitionLSN(req->origin.shard);

        if (!PartWALVerifyPeerDrainedHOT(req->origin.shard, proof, count, tip))
            elog(ERROR, "cannot verify already-drained aborted HOT at original PLSN " UINT64_FORMAT
                 " through checkpoint " UINT64_FORMAT, proof[0].plsn, tip);
        /* A delayed transaction marker follows intervening DATA using the
         * logical marker format. It leaves the native WAL checkpoint intact. */
        if (tip > proof[count - 1].plsn)
            marker_origin = InvalidXLogRecPtr;
    }
    if (!pg_atomic_compare_exchange_u32(&req->state, &expected, ABORT_CAPTURE_WRITING))
        return;

    PG_TRY();
    {
        writer = CreatePartitionWALWriter(req->origin.shard, file);
        for (int i = 0; !peer_drained && i < count; i++)
        {
            PartWALSlot *slot = &PartWALCtl->slots[drain_order[i]];

            AppendPartWALRecord(writer, slot->orig_lsn, slot->rmid, slot->info,
                                raw[i], req->records[i].size,
                                MakeGlobalXid(PartDistLocalNodeId(), req->xid),
                                PARTWAL_FLAG_DATA);
        }
        PartWALAppendTxnMarker(writer, marker_origin, req->xid, false,
                               req->marker.bytes, req->marker_len);
        DestroyPartitionWALWriter(writer);
        writer = NULL;
        if (!peer_drained)
        {
            for (int i = 0; i < count; i++)
                PartWALCtl->slots[drain_order[i]].valid = false;
            PartWALCtl->nvalid -= count;
            PartWALCtl->flushed_upto = req->upto;
        }
    }
    PG_FINALLY();
    {
        AbandonPartitionWALWriter(writer);
    }
    PG_END_TRY();
}

/* PG may have sent the client ERROR before the asynchronous abort WAL was
 * flushed. Bind the marker to the same native abort and per-shard XID, then
 * synchronize it before making either physical record durable. */
static bool
PartWALVerifyOriginalAbort(const AbortCaptureRequest *req)
{
    XLogReaderState *reader;
    char *error = NULL;
    XLogRecord *record;
    bool valid = false;

    if (req->abort_start < req->upto || req->flush_upto <= req->abort_start)
        return false;
    XLogFlush(req->flush_upto);
    reader = XLogReaderAllocate(wal_segment_size, NULL,
                                XL_ROUTINE(.page_read = PartWALReadPage,
                                           .segment_open = PartWALOpenSegment,
                                           .segment_close = PartWALCloseSegment), NULL);
    if (!reader)
        return false;
    XLogBeginRead(reader, req->abort_start);
    record = XLogReadRecord(reader, &error);
    if (record && reader->ReadRecPtr == req->abort_start && reader->EndRecPtr <= req->flush_upto &&
        record->xl_xid == req->xid && record->xl_rmid == RM_XACT_ID &&
        (record->xl_info & XLOG_XACT_OPMASK) == XLOG_XACT_ABORT &&
        XLogRecGetDataLen(reader) >= MinSizeOfXactAbort)
    {
        xl_xact_parsed_abort parsed;
        ParseAbortRecord(record->xl_info, (xl_xact_abort *) XLogRecGetData(reader), &parsed);
        valid = parsed.nsubxacts == 0 && parsed.nshardxids == 1 && parsed.shard_commit_ts == 0 &&
                parsed.shardxids[0] == req->origin.shard && parsed.shardxids[1] == req->shard_xid;
    }
    XLogReaderFree(reader);
    return valid;
}

/* Native transaction status is keyed by a 32-bit xid. The transport field
 * has 48 bits, so compare its complete canonical encoding. A stored plain
 * ABORT has no full-xid epoch. Leave a wrapped cluster to native recovery
 * until the original WAL identifies an unambiguous epoch. */
static bool
original_abort_transaction_id(GlobalTransactionId gxid, int node,
                              FullTransactionId next, TransactionId *xid)
{
    TransactionId local = GxidLocalXid(gxid);

    if (node <= 0 || !TransactionIdIsNormal(local) ||
        gxid != MakeGlobalXid(node, local) ||
        EpochFromFullTransactionId(next) != 0 || local >= XidFromFullTransactionId(next))
        return false;
    *xid = local;
    return true;
}

/* EndRecPtr includes alignment and WAL continuation headers. Work backwards
 * over payload bytes only. A candidate offset never certifies a record. */
static XLogRecPtr
original_hot_start(XLogRecPtr end, uint32 len)
{
    Size remaining = MAXALIGN(len);

    while (end > 0 && remaining > 0)
    {
        XLogRecPtr page = (end - 1) - (end - 1) % XLOG_BLCKSZ;
        uint32 header = XLogSegmentOffset(page, wal_segment_size) == 0 ?
                        SizeOfXLogLongPHD : SizeOfXLogShortPHD;
        uint32 available = end - page;

        if (available <= header)
            return InvalidXLogRecPtr;
        available -= header;
        if (remaining <= available)
            return end - remaining;
        remaining -= available;
        end = page;
    }
    return InvalidXLogRecPtr;
}

/* The former writer's native WAL and pg_xact can attest a plain abort
 * even if this node has never replayed a transport marker into pg_gclog.
 * Only a byte-identical HOT followed by the top-level native ABORT for
 * this xid and shard is supported. A recycled page, PREPARE or any other
 * intervening same-xid record hands back to recovery. */
bool
PartWALOriginalPlainAbort(Oid shard, TransactionId sxid, const PartWALVerifyRecord *hot)
{
    XLogReaderState *reader;
    XLogRecPtr start, page_start, position, flush;
    int available;
    PGAlignedBlock page;
    TransactionId local_xid;
    bool matched = false;
    char *error = NULL;

    if (RecoveryInProgress() || !OidIsValid(shard) || !TransactionIdIsNormal(sxid) ||
        !hot || !hot->data || !original_abort_transaction_id(hot->gxid, PartDistLocalNodeId(),
                                                            ReadNextFullTransactionId(), &local_xid) ||
        hot->flags != PARTWAL_FLAG_DATA || hot->rmid != RM_HEAP_ID ||
        (hot->info & ~XLR_INFO_MASK) != XLOG_HEAP_HOT_UPDATE ||
        hot->len < SizeOfXLogRecord || hot->len > XLOG_BLCKSZ ||
        hot->orig_lsn <= MAXALIGN(hot->len) || !TransactionIdDidAbort((TransactionId)local_xid))
        return false;
    start = original_hot_start(hot->orig_lsn, hot->len);
    flush = GetFlushRecPtr(NULL);
    if (!XLogRecPtrIsValid(start) || hot->orig_lsn % MAXIMUM_ALIGNOF != 0 || flush < hot->orig_lsn)
        return false;

    reader = XLogReaderAllocate(wal_segment_size, NULL,
              XL_ROUTINE(.page_read = PartWALReadPage, .segment_open = PartWALOpenSegment,
                         .segment_close = PartWALCloseSegment), NULL);
    if (!reader)
        return false;
    reader->system_identifier = GetSystemIdentifier();
    PG_TRY();
    {
        XLogRecord *record = NULL;
        uint32 length;
        uint32 offset = start % XLOG_BLCKSZ;
        bool identical = false;

        page_start = start - offset;
        available = PartWALReadPage(reader, page_start, offset + sizeof(length), start, page.data);
        if (available >= 0)
        {
            memcpy(&length, page.data + offset, sizeof(length));
            if (length == hot->len)
            {
                if (hot->len <= available - offset)
                    identical = memcmp(page.data + offset, hot->data, hot->len) == 0;
                else
                {
                    char *raw = AssembleRawWALRecord(reader, start, hot->len);

                    if (raw)
                    {
                        identical = memcmp(raw, hot->data, hot->len) == 0;
                        pfree(raw);
                    }
                }
            }
        }
        if (identical)
        {
            XLogBeginRead(reader, start);
            record = XLogReadRecord(reader, &error);
        }
        if (record && reader->ReadRecPtr == start && reader->EndRecPtr == hot->orig_lsn &&
            record->xl_tot_len == hot->len && record->xl_xid == local_xid &&
            record->xl_rmid == hot->rmid && record->xl_info == hot->info &&
            ShardDataRecordShardXid(shard, record, reader->record) == sxid)
        {
            /* The native reader validates the page headers, continuation and
             * CRC. Search at most one more page for the next same-xid record. */
            position = hot->orig_lsn;
            page_start = position - position % XLOG_BLCKSZ;
            if (position == page_start)
                position += XLogSegmentOffset(page_start, wal_segment_size) == 0 ?
                            SizeOfXLogLongPHD : SizeOfXLogShortPHD;
            offset = position - page_start;
            available = offset + sizeof(length) <= XLOG_BLCKSZ ?
                PartWALReadPage(reader, page_start, offset + sizeof(length), position, page.data) : -1;
            while (available >= 0 && position - page_start + SizeOfXLogRecord <= available)
            {
                memcpy(&length, page.data + (position - page_start), sizeof(length));
                if (length < SizeOfXLogRecord || length > available - (position - page_start))
                    break;
                record = XLogReadRecord(reader, &error);
                if (!record || reader->ReadRecPtr != position || record->xl_tot_len != length ||
                    reader->EndRecPtr <= position || reader->EndRecPtr > flush)
                    break;
                if (record->xl_xid == local_xid)
                {
                    if (record->xl_rmid == RM_XACT_ID &&
                        (record->xl_info & XLOG_XACT_OPMASK) == XLOG_XACT_ABORT &&
                        XLogRecGetDataLen(reader) >= MinSizeOfXactAbort)
                    {
                        xl_xact_parsed_abort parsed;
                        ParseAbortRecord(record->xl_info, (xl_xact_abort *)XLogRecGetData(reader), &parsed);
                        matched = !parsed.nsubxacts && !parsed.nrels && !parsed.nstats &&
                            !parsed.twophase_xid && !parsed.origin_lsn && !parsed.shard_commit_ts &&
                            parsed.nshardxids == 1 && parsed.shardxids[0] == shard &&
                            parsed.shardxids[1] == sxid;
                    }
                    break;
                }
                position = reader->EndRecPtr;
            }
        }
    }
    PG_FINALLY(); { XLogReaderFree(reader); } PG_END_TRY();
    return matched && EpochFromFullTransactionId(ReadNextFullTransactionId()) == 0;
}

void
PartWALAbortCaptureMain(Datum arg)
{
    dsm_segment *seg;
    AbortCaptureRequest *req;
    AbortWriterEpoch current;
    char **raw;

    pqsignal(SIGTERM, die);
    BackgroundWorkerUnblockSignals();
    seg = dsm_attach(DatumGetUInt32(arg));
    if (!seg)
        proc_exit(1);
    req = dsm_segment_address(seg);
    BackgroundWorkerInitializeConnectionByOid(req->database, InvalidOid, 0);
    StartTransactionCommand();
    PushActiveSnapshot(GetTransactionSnapshot());
    if (!TransactionIdDidAbort(req->xid) || !PartWALVerifyOriginalAbort(req))
        elog(ERROR, "native abort status is unavailable for xid %u", req->xid);
    pg_atomic_write_u32(&req->proof_stage, ABORT_PROOF_SOURCE_WAL);
    {
        void **observer = find_rendezvous_variable("partdist_abort_capture_claimed_v1");

        abort_proving = req;
        *observer = (void *) PartWALAbortCaptureClaimed;
        PG_TRY();
        {
            PartWALPrepareCaptureContext(req->origin.shard);
        }
        PG_FINALLY();
        {
            *observer = NULL;
            abort_proving = NULL;
        }
        PG_END_TRY();
    }
    current = req->origin;
    if (!PartWALReadWriterEpoch(&current) ||
        memcmp(current.stamp, req->origin.stamp, sizeof(current.stamp)))
        elog(ERROR, "aborted HOT writer epoch has changed");
    pg_atomic_write_u32(&req->proof_stage, ABORT_PROOF_WRITER);
    raw = palloc(req->count * sizeof(char *));
    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    PG_TRY();
    {
        PartWALWriteAbortedHOT(req, raw);
    }
    PG_FINALLY();
    {
        LWLockRelease(PartWALCtl->lock);
    }
    PG_END_TRY();
    PopActiveSnapshot();
    CommitTransactionCommand();
    if (pg_atomic_read_u32(&req->state) == ABORT_CAPTURE_WRITING)
        pg_atomic_write_u32(&req->state, ABORT_CAPTURE_DONE);
    dsm_detach(seg);
    proc_exit(0);
}

static bool
PartWALCaptureAbortedHOT(TransactionId xid, char *marker, uint32 marker_len)
{
    BackgroundWorker worker = {0};
    BackgroundWorkerHandle *handle;
    dsm_segment *seg;
    AbortCaptureRequest *req;
    XLogRecPtr previous = InvalidXLogRecPtr;
    bool done = false;

    if (partwal_my_ntouched != 1 || abort_origin.shard != partwal_my_touched[0] ||
        !partwal_pending_count || partwal_pending_count > PARTWAL_BUFFER_SLOTS ||
        partwal_my_flushed_lsn != InvalidXLogRecPtr || !marker || !marker_len ||
        marker_len > sizeof(req->marker.bytes) || partwal_abort_count != 1 ||
        partwal_abort_identities[0].shard != abort_origin.shard || !TransactionIdIsNormal(xid))
        return false;
    for (int i = 0; i < partwal_pending_count; i++)
    {
        XLogRecord *r = (XLogRecord *) partwal_pending[i].data;

        if (!r || partwal_pending[i].data_len < SizeOfXLogRecord ||
            r->xl_xid != xid || r->xl_rmid != RM_HEAP_ID ||
            (r->xl_info & XLOG_HEAP_OPMASK) != XLOG_HEAP_HOT_UPDATE ||
            partwal_pending[i].orig_lsn <= previous)
            return false;
        previous = partwal_pending[i].orig_lsn;
    }
    if (previous != partwal_my_max_lsn)
        return false;
    seg = dsm_create(offsetof(AbortCaptureRequest, records) +
                     partwal_pending_count * sizeof(AbortHOTDescriptor), DSM_CREATE_NULL_IF_MAXSEGMENTS);
    if (!seg)
        return false;
    req = dsm_segment_address(seg);
    req->origin = abort_origin;
    req->database = MyDatabaseId;
    req->xid = xid;
    req->backend = MyBackendId;
    req->upto = previous;
    req->abort_start = ProcLastRecPtr;
    /* The next insertion pointer can include a not-yet-written page header. */
    req->flush_upto = GetXLogInsertEndRecPtr();
    req->shard_xid = partwal_abort_identities[0].sxid;
    req->count = partwal_pending_count;
    req->marker_len = marker_len;
    memcpy(req->marker.bytes, marker, marker_len);
    PartWALMarkerSetShardXid(req->marker.bytes, abort_origin.shard, partwal_abort_identities[0].sxid);
    for (int i = 0; i < req->count; i++)
    {
        XLogRecord *r = (XLogRecord *) partwal_pending[i].data;
        req->records[i] = (AbortHOTDescriptor) { partwal_pending[i].orig_lsn,
                                                partwal_pending[i].data_len, r->xl_crc };
    }
    pg_atomic_init_u32(&req->state, ABORT_CAPTURE_PENDING);
    pg_atomic_init_u32(&req->proof_stage, ABORT_PROOF_INITIAL);
    snprintf(worker.bgw_name, BGW_MAXLEN, "ParWAL abort capture %u", xid);
    strlcpy(worker.bgw_type, "ParWAL abort capture", BGW_MAXLEN);
    strlcpy(worker.bgw_library_name, "pg_partdist", BGW_MAXLEN);
    strlcpy(worker.bgw_function_name, "PartWALAbortCaptureMain", BGW_MAXLEN);
    worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
    worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
    worker.bgw_restart_time = BGW_NEVER_RESTART;
    worker.bgw_main_arg = UInt32GetDatum(dsm_segment_handle(seg));
    worker.bgw_notify_pid = MyProcPid;
    if (RegisterDynamicBackgroundWorker(&worker, &handle))
    {
        TimestampTz start = GetCurrentTimestamp();
        TimestampTz last_advanced = start;
        uint32 last_stage = ABORT_PROOF_INITIAL;
        pid_t pid;
        BgwHandleStatus status;
        uint32 expected = ABORT_CAPTURE_PENDING;

        while ((status = GetBackgroundWorkerPid(handle, &pid)) != BGWH_STOPPED &&
               status != BGWH_POSTMASTER_DIED)
        {
            TimestampTz now = GetCurrentTimestamp();
            uint32 stage = pg_atomic_read_u32(&req->proof_stage);

            if (stage > last_stage)
            {
                last_stage = stage;
                last_advanced = now;
            }
            if (TimestampDifferenceExceeds(start, now, ABORT_CAPTURE_MAX_MS) ||
                TimestampDifferenceExceeds(last_advanced, now, ABORT_CAPTURE_STALL_MS))
                break;
            pg_usleep(10000L);
        }
        if (status != BGWH_STOPPED && status != BGWH_POSTMASTER_DIED)
        {
            /* Cancellation before the first append needs no acknowledgement.
             * Once writing, wait for durable completion or process exit before
             * letting the original recovery path inspect the ring. */
            if (pg_atomic_compare_exchange_u32(&req->state, &expected, ABORT_CAPTURE_CANCELLED))
                TerminateBackgroundWorker(handle);
            else
                WaitForBackgroundWorkerShutdown(handle);
        }
        done = pg_atomic_read_u32(&req->state) == ABORT_CAPTURE_DONE;
        pfree(handle);
    }
    dsm_detach(seg);
    return done;
}

#define PARTWAL_ABORT_LOST_MAX 32

static void
PartWALAbortImpl(bool explicit_rollback)
{
    int             i;
    XLogRecPtr      my_max;
    TransactionId   my_xid = GetCurrentTransactionIdIfAny();
    char           *payload = NULL;
    uint32          payload_len = 0;
    bool            already_on_disk;
    bool            drain_failed = false;
    volatile bool   captured = false;
    char            drain_err[256] = "";
    Oid             lost[PARTWAL_ABORT_LOST_MAX];
    int             nlost = 0;
    const uint32    saved_interrupts = InterruptHoldoffCount;
    const uint32    saved_cancel = QueryCancelHoldoffCount;
    MemoryContext   abort_context = CurrentMemoryContext;

    /*
     * 两条来源：还没 flush 过（partwal_my_max_lsn）、或者已经 flush 完了但
     * 事务在其之后才失败（partwal_my_flushed_lsn，典型是复制挂钩 ERROR）。
     */
    my_max = (partwal_my_max_lsn != InvalidXLogRecPtr)
             ? partwal_my_max_lsn : partwal_my_flushed_lsn;

    if (my_max == InvalidXLogRecPtr)
    {
        PartWALEndTxn();
        return;  /* no inserts from this backend */
    }

    if (PartWALCtl == NULL)
    {
        partwal_my_max_lsn = InvalidXLogRecPtr;
        PartWALEndTxn();
        return;
    }

    /* 载荷在加锁前 palloc —— 与 PartWALFlush 同理 */
    if (partwal_my_ntouched > 0 && TransactionIdIsValid(my_xid))
        payload = PartWALBuildTxnMarker(false, &payload_len);

    /*
     * ★ T7.32（P7-W4）：还没排空的记录**不再丢弃**，排进分区流。
     *
     * 原生 WAL 对 INSERT 不论提交还是回滚都照写（回滚只追加 ABORT 记录，元组留在页上、
     * 之后才被标 dead），所以原生备库的页面恒与主一致。这里原先把本事务未排空的槽位
     * 直接丢弃 —— 被回滚的元组在 leader 页面上是物理事实，副本却收不到：页内行号断档；
     * CHECKPOINT 之后页上第一条插入还带"建新页"标记、恰好属于被回滚的事务 ⇒ 之后
     * **已提交**的插入在副本上找不到这一页，redo 当作页面不存在静默跳过 ⇒ 已提交的行
     * 在副本上丢失，回放却报成功（test_abort_page_p7.sh：副本主堆 0 块 vs leader 1 块）。
     *
     * 做法与提交路径的排空完全相同（PartWALFlushImpl），三点差别：
     *   · 不写 COMMIT 标记，下面照旧补 ABORT 标记（排空成功 ⇒ already_on_disk 必为真）；
     *   · 不复制（replicate=false）：挂钩要等多数派、可能碰 catalog，不属于中止路径；
     *     这些字节由同分区的下一次写入顺带送出 —— 与原先的 ABORT 标记是同一条路；
     *   · 合成 gxid 取节点号时禁读 catalog（中止回调里没有快照），只认侧影文件。
     * 仍按"LSN 不超过本事务上界的**全部**槽位"排空（含别的后端的，按 start_lsn 回读
     * pg_wal），不能只排自己的：同分区里 orig_lsn 更小的他人槽位会在之后拿到更大的
     * plsn，段号与 plsn 就此倒挂（见 PartWALFlushImpl 的排序注释）。XLogFlush 在
     * PartWALFlushImpl 里先做 —— 分区流不许超前于已落盘的 pg_wal，否则 leader 崩溃
     * 丢掉的记录副本却留着，那才是真分叉。
     *
     * 失败（磁盘满、侧影文件缺失……）不许抛：中止回调里 ERROR 会升 FATAL。退路是
     * 丢弃槽位并给这些分区打分叉标记，交心跳自动重做物理基线 —— 不许静默丢记录。
     */
    if (partwal_my_max_lsn != InvalidXLogRecPtr)
    {
        bool            saved_catalog_forbidden = partdist_nodeid_catalog_forbidden;
        bool            save_flush = partwal_in_flush;

        partwal_in_flush = true;
        partdist_nodeid_catalog_forbidden = true;
        PG_TRY();
        {
            captured = !explicit_rollback && PartWALCaptureAbortedHOT(my_xid, payload, payload_len);
            if (!captured)
                PartWALFlushImpl(partwal_my_max_lsn, false, false);
        }
        PG_CATCH();
        {
            ErrorData  *ed;

            InterruptHoldoffCount = saved_interrupts;
            QueryCancelHoldoffCount = saved_cancel;
            MemoryContextSwitchTo(abort_context);
            ed = CopyErrorData();
            FlushErrorState();
            strlcpy(drain_err, ed->message, sizeof(drain_err));
            FreeErrorData(ed);
            drain_failed = true;
        }
        PG_END_TRY();
        partdist_nodeid_catalog_forbidden = saved_catalog_forbidden;
        partwal_in_flush = save_flush;
        if (captured)
        {
            pfree(payload);
            FreePartWALPendingContent();
            partwal_my_max_lsn = InvalidXLogRecPtr;
            PartWALEndTxn();
            return;
        }
    }

    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);

    /*
     * 本事务的字节是否已经落进段文件？两种情况会：
     *   1) group commit —— peer backend 的 PartWALFlush 顺手写掉了我们的槽位；
     *   2) 本事务已过 PRE_COMMIT（parwal 写完），之后才失败中止。
     * 两种情况下丢弃槽位都为时已晚：follower 已经/即将拿到这些 DATA 记录。
     */
    already_on_disk = (PartWALCtl->flushed_upto != InvalidXLogRecPtr &&
                       PartWALCtl->flushed_upto >= my_max);

    /*
     * ★ T7.27：事务中途排空过（写路径背压、或基线分块）⇒ 前面那几段 DATA 已经
     *   在流里、甚至已复制到多数派，哪怕后面还有没排空的记录。只看 my_max 会
     *   判成"没落盘"而不补 ABORT 标记 —— 副本上那批 DATA 的 gxid 永远无终态。
     */
    if (partwal_my_flushed_lsn != InvalidXLogRecPtr)
        already_on_disk = true;

    /*
     * 排空成功时这里一个本后端槽位都不剩；只有排空失败才会丢弃 —— 那就把受影响的
     * 分区记下来，锁外打分叉标记。
     */
    for (i = 0; i < PARTWAL_BUFFER_SLOTS; i++)
    {
        PartWALSlot *slot = &PartWALCtl->slots[i];
        if (slot->valid && slot->backend_id == MyBackendId)
        {
            int     k;

            for (k = 0; k < nlost && lost[k] != slot->partition_id; k++)
                ;
            if (k == nlost && nlost < PARTWAL_ABORT_LOST_MAX)
                lost[nlost++] = slot->partition_id;
            slot->valid = false;
            PartWALCtl->nvalid--;
        }
    }

    /*
     * 补一条 ABORT 标记（commit_ts = 0）。没有它，follower 上这批 DATA 记录
     * 的 gxid 在增强型 CLOG 里始终是"无状态"，和"尚未提交"分不开 ——
     * 空间无法回收，可见性判断也没有终态。
     *
     * 整段包在 PG_TRY 里并降级为 WARNING：这里已经在事务中止路径上，
     * 再抛 ERROR 会升级成 FATAL。写不下去时 follower 侧只是继续把这批 xid
     * 当作未决（不可见，语义安全），下次该分区有写入时标记会被补上复制。
     */
    LWLockRelease(PartWALCtl->lock);

    if (already_on_disk && payload != NULL)
    {
        volatile bool marker_lock = false;
        PartitionWALWriter *volatile writer = NULL;
        PG_TRY();
        {
            int     t;

            for (t = 0; t < partwal_my_ntouched; t++)
                PartWALPrepareCaptureContext(partwal_my_touched[t]);

            LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
            marker_lock = true;

            for (t = 0; t < partwal_my_ntouched; t++)
            {
                writer = CreatePartitionWALWriter(partwal_my_touched[t],
                                             InvalidRelFileNumber);
                if (writer == NULL)
                    elog(ERROR, "could not open ParWAL writer for rollback of partition %u",
                         partwal_my_touched[t]);
                PartWALMarkerSetShardXid(payload, partwal_my_touched[t],
                                         InvalidTransactionId);
                PartWALAppendTxnMarker(writer, my_max, my_xid, false,
                                       payload, payload_len);
                DestroyPartitionWALWriter(writer);   /* flush + fsync */
                writer = NULL;
            }
        }
        PG_CATCH();
        {
            ErrorData *ed;

            AbandonPartitionWALWriter(writer);
            if (marker_lock)
            {
                HOLD_INTERRUPTS();
                LWLockRelease(PartWALCtl->lock);
                marker_lock = false;
            }
            if (explicit_rollback)
                PG_RE_THROW();

            InterruptHoldoffCount = saved_interrupts;
            QueryCancelHoldoffCount = saved_cancel;
            MemoryContextSwitchTo(abort_context);
            ed = CopyErrorData();
            FlushErrorState();
            drain_failed = true;
            strlcpy(drain_err, ed->message, sizeof(drain_err));
            ereport(WARNING,
                    (errmsg("pg_partdist: 中止标记落盘失败：%s", ed->message),
                     errdetail("原物理事务尚无可验证的中止标记，受影响分区将交由原恢复流程处理。")));
            FreeErrorData(ed);
        }
        PG_END_TRY();
        if (marker_lock) LWLockRelease(PartWALCtl->lock);
    }

    if (drain_failed)
    {
        char    reason[400];

        /* 排空中途失败时，本事务碰过的分区都可能缺了一段 —— 一并打标 */
        for (i = 0; i < partwal_my_ntouched; i++)
        {
            int     k;

            for (k = 0; k < nlost && lost[k] != partwal_my_touched[i]; k++)
                ;
            if (k == nlost && nlost < PARTWAL_ABORT_LOST_MAX)
                lost[nlost++] = partwal_my_touched[i];
        }
        snprintf(reason, sizeof(reason),
                 "事务中止时未能把已产生的记录排进分区流（P7-W4）：%s", drain_err);
        for (i = 0; i < nlost; i++)
        {
            PG_TRY();
            {
                ShardMarkDiverged(lost[i], reason);
            }
            PG_CATCH();
            {
                InterruptHoldoffCount = saved_interrupts;
                QueryCancelHoldoffCount = saved_cancel;
                MemoryContextSwitchTo(abort_context);
                FlushErrorState();
            }
            PG_END_TRY();
        }
        ereport(WARNING,
                (errmsg("pg_partdist: 事务中止时排空分区记录失败，%d 个分区已标记分叉：%s",
                        nlost, drain_err),
                 errhint("心跳工作者会自动重做物理基线；也可手工调 partdist.repair_diverged_shards()。")));
    }

    if (payload != NULL)
        pfree(payload);
    FreePartWALPendingContent();
    partwal_my_max_lsn = InvalidXLogRecPtr;
    PartWALEndTxn();
}

void
PartWALAbort(void)
{
    PartWALAbortImpl(false);
}

void
PartWALDrainExplicitRollback(void)
{
    if (partwal_my_max_lsn == InvalidXLogRecPtr &&
        partwal_my_flushed_lsn == InvalidXLogRecPtr)
        return;
    /* Flush physical changes before undoing the native transaction. These
     * records preserve heap line offsets even when their rows stay invisible.
     * The next committing writer must replicate this ordered suffix. ROLLBACK
     * needs no positive PREPARE vote and cannot reverse its native outcome. */
    PartWALFlushPrepareData();
    PartWALAbortImpl(true);
}


/* ================================================================== */
/* WAL reader callbacks (used by ScanWALRangeForPartition)             */
/* ================================================================== */

static void PartWALOpenSegment(XLogReaderState *state, XLogSegNo nextSegNo,
                               TimeLineID *tli_p);
static void PartWALCloseSegment(XLogReaderState *state);

static int
PartWALReadPage(XLogReaderState *state, XLogRecPtr targetPagePtr,
                int reqLen, XLogRecPtr targetRecPtr, char *readBuf)
{
    off_t      offset;
    ssize_t    count;
    XLogSegNo  segno;
    TimeLineID tli = 1;

    XLByteToSeg(targetPagePtr, segno, state->segcxt.ws_segsize);
    if (state->seg.ws_file < 0 || state->seg.ws_segno != segno)
    {
        if (state->seg.ws_file >= 0)
            PartWALCloseSegment(state);
        PartWALOpenSegment(state, segno, &tli);
    }

    if (state->seg.ws_file < 0)
        return -1;

    offset = XLogSegmentOffset(targetPagePtr, state->segcxt.ws_segsize);
    do
    {
        count = pread(state->seg.ws_file, readBuf, XLOG_BLCKSZ, offset);
    } while (count < 0 && errno == EINTR);

    /*
     * ★★ 只把**已刷盘**的那部分算作读到（2026-09-15，Codex 复核）。
     *
     * 段文件是整段预分配的（wal_init_zero=on），read() 永远给满一页，页尾
     * 还没写到的部分是零。XLogReader 会把整页连同 readLen=8192 **缓存**在
     * reader 里（ReadPageInternal：同段同页且 reqLen <= readLen 就不再读盘）。
     * 本 reader 是 backend 级 static、跨事务复用：上一次读的页当时只写了一半，
     * 这次要读的 peer 记录恰好落在同一页的后半 —— XLogFlush 已把字节刷到盘上，
     * reader 却拿缓存里的零交差："无法读取 peer WAL 记录 … expected at least 24,
     * got 0"，32 客户端实测每分钟 42 次，每次都往流里写一条空记录。
     * 截到 flush 位点，缓存里的 readLen 就是诚实的，后面要更多字节时自然重读。
     * 取 flush 而不是 write 位点：分区流不能领先于已落盘的 pg_wal（[A] 先于 [B]）。
     * 崩溃恢复期不查 flush 位点（GetFlushRecPtr 断言不在恢复中；那时读的都是
     * 已落盘的历史段）。
     */
    if (count > 0 && !RecoveryInProgress())
    {
        XLogRecPtr  flushed = GetFlushRecPtr(NULL);

        if (targetPagePtr >= flushed)
            return -1;
        if ((XLogRecPtr) count > flushed - targetPagePtr)
            count = (ssize_t) (flushed - targetPagePtr);
    }

    /*
     * 短读按失败处理（page_read 回调的契约是"至少 reqLen 字节"）。
     * 此前 count < reqLen 也当成功返回，readBuf 尾部是未初始化内存 ——
     * AssembleRawWALRecord 有 CRC 兜底，但 XLogReadRecord 路径会拿它当
     * 页头解析。wal_init_zero=on 时段文件预分配为整段，正常读不满页的
     * 只有文件被并发回收/截断的窗口，此时就该失败重来。
     */
    return (count < reqLen) ? -1 : (int) count;
}

static void
PartWALOpenArchivedSegment(XLogReaderState *state, const char *filename,
                          XLogSegNo segno, TimeLineID timeline)
{
    const char *directory = state->private_data;
    XLogLongPageHeaderData header;
    XLogRecPtr segment_start;
    struct stat st;
    int dirfd;
    int fd;
    ssize_t bytes;

    dirfd = open(directory, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (dirfd < 0)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("cannot open native WAL archive directory \"%s\": %m", directory)));
    fd = openat(dirfd, filename, O_RDONLY | O_NOFOLLOW | O_NONBLOCK | O_CLOEXEC | PG_BINARY);
    if (fd < 0)
    {
        int saved_errno = errno;

        close(dirfd);
        if (saved_errno != ENOENT)
        {
            errno = saved_errno;
            ereport(ERROR, (errcode_for_file_access(),
                            errmsg("cannot open archived native WAL segment \"%s\": %m", filename)));
        }
        return;
    }
    close(dirfd);
    /* Register the fd before validation so the reader's PG_FINALLY closes
     * it on either an ERROR or an interrupt. Archive names alone prove
     * neither ownership nor the physical identity of a segment. */
    state->seg.ws_file = fd;
    XLogSegNoOffsetToRecPtr(segno, 0, state->segcxt.ws_segsize, segment_start);
    if (fstat(fd, &st) != 0)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("cannot stat archived native WAL segment \"%s\": %m", filename)));
    if (!S_ISREG(st.st_mode) || st.st_size != state->segcxt.ws_segsize)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("archived native WAL segment \"%s\" is not a complete regular WAL file", filename)));
    do
    {
        bytes = pread(fd, &header, sizeof(header), 0);
    } while (bytes < 0 && errno == EINTR);
    if (bytes != sizeof(header) || header.std.xlp_magic != XLOG_PAGE_MAGIC ||
        !(header.std.xlp_info & XLP_LONG_HEADER) ||
        header.std.xlp_tli != timeline || header.std.xlp_pageaddr != segment_start ||
        header.xlp_sysid != state->system_identifier ||
        header.xlp_seg_size != state->segcxt.ws_segsize || header.xlp_xlog_blcksz != XLOG_BLCKSZ)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("archived native WAL segment \"%s\" does not match this node, timeline or segment position", filename)));
    ereport(DEBUG1, (errmsg("reading archived native WAL segment \"%s\"", filename)));
}

static void
PartWALOpenSegment(XLogReaderState *state, XLogSegNo nextSegNo,
                   TimeLineID *tli_p)
{
    char fname[MAXPGPATH];
    char path[MAXPGPATH];

    /* 时间线取当前插入时间线（PITR / 提升之后不再是 1），恢复期退回 1 */
    *tli_p = RecoveryInProgress() ? 1 : GetWALInsertionTimeLine();
    XLogFileName(fname, *tli_p, nextSegNo, state->segcxt.ws_segsize);
    snprintf(path, MAXPGPATH, "%s/pg_wal/%s", DataDir, fname);

    state->seg.ws_file = open(path, O_RDONLY | PG_BINARY, 0);
    /* The ordinary capture reader uses private_data = NULL. Only recovery
     * scans may consult the archive, and never replace a corrupt local file
     * with a second candidate. The XLogReader still checks page headers,
     * record CRCs and previous-record links across both sources. */
    if (state->seg.ws_file < 0 && errno == ENOENT && state->private_data != NULL)
        PartWALOpenArchivedSegment(state, fname, nextSegNo, *tli_p);
    if (state->seg.ws_file < 0)
    {
        ereport(DEBUG1,
                (errmsg("pg_partdist sync: WAL segment \"%s\" not found",
                        path)));
        return;
    }
    state->seg.ws_segno = nextSegNo;
    state->seg.ws_tli   = *tli_p;
}

static void
PartWALCloseSegment(XLogReaderState *state)
{
    if (state->seg.ws_file >= 0)
    {
        close(state->seg.ws_file);
        state->seg.ws_file = -1;
    }
}

/* ================================================================== */
/* WAL range scan (for crash recovery only)                            */
/* ================================================================== */

/*
 * RecordTouchesPartition — 记录是否属于该分区的物理子流。
 *
 * 判据与运行时捕获(PartWALInsert)一致：任一 block 的 relNumber 经
 * shmem 反向哈希命中该 partition_id（fileset 化，覆盖索引/TOAST/VM/FSM）；
 * 无块引用的 RM_SMGR 记录按 main data 里的 locator 特判（FRD §5.2）。
 */
static bool
RecordTouchesPartition(XLogReaderState *reader, Oid partition_id)
{
    int blk;
    int max_blk;

    if (!XLogRecHasAnyBlockRefs(reader))
    {
        RelFileLocator loc;
        xl_smgr_truncate trunc;
        xl_smgr_create   create;
        uint8   op;

        if (XLogRecGetRmid(reader) != RM_SMGR_ID)
            return false;

        op = XLogRecGetInfo(reader) & XLR_RMGR_INFO_MASK;
        if (op == XLOG_SMGR_TRUNCATE &&
            XLogRecGetDataLen(reader) >= sizeof(trunc))
        {
            memcpy(&trunc, XLogRecGetData(reader), sizeof(trunc));
            loc = trunc.rlocator;
        }
        else if (op == XLOG_SMGR_CREATE &&
                 XLogRecGetDataLen(reader) >= sizeof(create))
        {
            memcpy(&create, XLogRecGetData(reader), sizeof(create));
            loc = create.rlocator;
        }
        else
            return false;

        {
            PartWALRelEntry *entry;
            bool             found;

            LWLockAcquire(PartWALCtl->lock, LW_SHARED);
            entry = (PartWALRelEntry *)
                hash_search(PartWALRelHash, &loc, HASH_FIND, &found);
            found = found && entry->partition_id == partition_id;
            LWLockRelease(PartWALCtl->lock);
            return found;
        }
    }

    max_blk = XLogRecMaxBlockId(reader);

    for (blk = 0; blk <= max_blk; blk++)
    {
        RelFileLocator rlocator;
        ForkNumber     fork;
        BlockNumber    blkno;

        if (XLogRecGetBlockTagExtended(reader, (uint8) blk, &rlocator, &fork,
                                        &blkno, NULL))
        {
            PartWALRelEntry *entry;
            bool             found;

            LWLockAcquire(PartWALCtl->lock, LW_SHARED);
            entry = (PartWALRelEntry *)
                hash_search(PartWALRelHash, &rlocator,
                            HASH_FIND, &found);
            found = found && entry->partition_id == partition_id;
            LWLockRelease(PartWALCtl->lock);
            if (found)
                return true;
        }
    }
    return false;
}

XLogRecPtr
PartWALScanNativeRange(XLogRecPtr start_lsn, XLogRecPtr end_lsn,
                       PartWALNativeRecordConsumer consume, void *arg)
{
    XLogReaderState *volatile reader = NULL;
    MemoryContext oldcontext = CurrentMemoryContext;
    MemoryContext scancontext;
    XLogRecPtr last_read = start_lsn;
    char *archive = partwal_native_archive_directory;

    if (start_lsn == InvalidXLogRecPtr || end_lsn == InvalidXLogRecPtr ||
        start_lsn > end_lsn || consume == NULL)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("native WAL recovery requires an ordered, nonzero record range")));
    if (RecoveryInProgress() || end_lsn > GetFlushRecPtr(NULL))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("native WAL recovery end is not durably available"),
                        errdetail("Requested end is %X/%08X.", LSN_FORMAT_ARGS(end_lsn))));
    if (start_lsn == end_lsn)
        return end_lsn;
    if (archive && *archive && !is_absolute_path(archive))
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("pg_partdist.native_wal_archive_directory must be an absolute path")));

    /* XLogReader's reallocating palloc path can ERROR after freeing its old
     * record buffer. Own all reader allocations in one context, so error
     * cleanup never individually frees a potentially stale reader pointer. */
    scancontext = AllocSetContextCreate(oldcontext, "PartWAL native recovery scan",
                                        ALLOCSET_DEFAULT_SIZES);
    PG_TRY();
    {
        MemoryContextSwitchTo(scancontext);
        reader = XLogReaderAllocate(wal_segment_size, NULL,
                    XL_ROUTINE(.page_read = PartWALReadPage,
                               .segment_open = PartWALOpenSegment,
                               .segment_close = PartWALCloseSegment),
                    archive && *archive ? pstrdup(archive) : NULL);
        if (reader == NULL)
            ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY),
                            errmsg("could not allocate native WAL recovery reader")));
        reader->system_identifier = GetSystemIdentifier();
        XLogBeginRead(reader, start_lsn);
        while (last_read < end_lsn)
        {
            XLogRecord *record;
            char *errormsg = NULL;

            CHECK_FOR_INTERRUPTS();
            record = XLogReadRecord(reader, &errormsg);
            if (record == NULL)
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                    errmsg("native WAL recovery could not read the complete range"),
                    errdetail("Range %X/%08X to %X/%08X stopped at %X/%08X: %s.",
                        LSN_FORMAT_ARGS(start_lsn), LSN_FORMAT_ARGS(end_lsn),
                        LSN_FORMAT_ARGS(last_read), errormsg ? errormsg : "WAL segment or record is unavailable"),
                    errhint("Retain the original checkpoint. Restore this node's matching native WAL or use a verified replica baseline; do not skip the missing prefix.")));
            if (reader->EndRecPtr <= last_read || reader->EndRecPtr > end_lsn)
                ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                    errmsg("native WAL recovery endpoints do not bound complete records"),
                    errdetail("Read record %X/%08X to %X/%08X; requested end %X/%08X.",
                        LSN_FORMAT_ARGS(reader->ReadRecPtr), LSN_FORMAT_ARGS(reader->EndRecPtr),
                        LSN_FORMAT_ARGS(end_lsn))));
            /* A consumer error propagates. Only a fully processed record
             * advances the observed frontier; no partial prefix is success. */
            consume(reader, arg);
            last_read = reader->EndRecPtr;
        }
    }
    PG_FINALLY();
    {
        MemoryContextSwitchTo(oldcontext);
        if (reader != NULL)
            PartWALCloseSegment(reader);
        MemoryContextDelete(scancontext);
    }
    PG_END_TRY();
    return last_read;
}

typedef struct NativeWindowScan
{
    const ShardNativeWalWindow *window;
    const ShardFileSet *fileset;
    ShardNativeWalMatch match;
    void *arg;
    bool marker_seen;
} NativeWindowScan;

static bool
native_window_locator(const ShardFileSet *set, RelFileLocator loc)
{
    int i;
    for (i = 0; i < set->nrels; i++)
        if (RelFileLocatorEquals(set->rels[i].loc, loc)) return true;
    return false;
}

static void
native_window_record(XLogReaderState *reader, void *arg)
{
    NativeWindowScan *scan = arg;
    uint8 rmid = XLogRecGetRmid(reader), info = XLogRecGetInfo(reader);
    int block;
    bool matched = false;
    uint32 length;
    char *raw;
    if (!scan->marker_seen)
    {
        if (reader->ReadRecPtr != scan->window->start ||
            reader->EndRecPtr != scan->window->first_end || rmid != RM_XLOG_ID ||
            (info & ~XLR_INFO_MASK) != XLOG_NOOP || XLogRecGetDataLen(reader) != 16 ||
            memcmp(XLogRecGetData(reader), scan->window->nonce, 16))
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("native recovery seal is absent from the local WAL interval")));
        scan->marker_seen = true;
        return;
    }
    if (rmid == RM_XLOG_ID && (info & ~XLR_INFO_MASK) == XLOG_FPW_CHANGE)
    {
        bool enabled;
        if (XLogRecGetDataLen(reader) != sizeof(enabled))
            elog(ERROR, "invalid full-page-write transition in native WAL");
        memcpy(&enabled, XLogRecGetData(reader), sizeof(enabled));
        if (!enabled)
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("native recovery WAL interval crossed disabled full_page_writes")));
    }
    if (!scan->fileset || (rmid == RM_HEAP_ID && (info & ~XLR_INFO_MASK) == XLOG_HEAP_CONFIRM))
        return;
    for (block = 0; block <= XLogRecMaxBlockId(reader); block++)
    {
        RelFileLocator loc;
        ForkNumber fork;
        BlockNumber blk;
        if (XLogRecGetBlockTagExtended(reader, (uint8)block, &loc, &fork, &blk, NULL) &&
            native_window_locator(scan->fileset, loc))
        {
            matched = true;
            break;
        }
    }
    if (!XLogRecHasAnyBlockRefs(reader) && rmid == RM_SMGR_ID)
    {
        RelFileLocator loc;
        uint8 op = info & XLR_RMGR_INFO_MASK;
        if (op == XLOG_SMGR_TRUNCATE && XLogRecGetDataLen(reader) >= sizeof(xl_smgr_truncate))
        {
            xl_smgr_truncate rec;
            memcpy(&rec, XLogRecGetData(reader), sizeof(rec));
            loc = rec.rlocator;
        }
        else if (op == XLOG_SMGR_CREATE && XLogRecGetDataLen(reader) >= sizeof(xl_smgr_create))
        {
            xl_smgr_create rec;
            memcpy(&rec, XLogRecGetData(reader), sizeof(rec));
            loc = rec.rlocator;
        }
        else
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("unrecognized storage WAL during native recovery")));
        matched = native_window_locator(scan->fileset, loc);
    }
    if (!matched) return;
    length = XLogRecGetTotalLen(reader);
    raw = AssembleRawWALRecord(reader, reader->ReadRecPtr, length);
    if (!raw || !scan->match(scan->arg, reader->EndRecPtr, rmid, info, raw, length))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("native WAL at %X/%08X for relation %u has no matching locally authored committed Raft record",
                               LSN_FORMAT_ARGS(reader->EndRecPtr), scan->fileset->shard_oid),
                        errdetail("Resource manager %u, info %u, length %u.", rmid, info, length)));
    pfree(raw);
}

bool
PartWALVerifyNativeWindow(const ShardNativeWalWindow *window, const ShardFileSet *fileset,
                          ShardNativeWalMatch match, void *arg)
{
    NativeWindowScan scan = {window, fileset, match, arg, false};
    if (!window || !window->start || window->first_end <= window->start ||
        window->end <= window->first_end ||
        (fileset && (!match || fileset->magic != SHARD_FILESET_MAGIC ||
                     fileset->nrels < 1 || fileset->nrels > SHARD_FILESET_MAX_RELS)))
        return false;
    return PartWALScanNativeRange(window->start, window->end, native_window_record, &scan)
           == window->end && scan.marker_seen;
}

typedef struct PartWALRecoveryScan
{
    PartitionWALWriter *writer;
    uint64 scanned;
    uint64 written;
} PartWALRecoveryScan;

static void
RecoverNativePartWALRecord(XLogReaderState *reader, void *arg)
{
    PartWALRecoveryScan *scan = arg;
    PartitionWALWriter *writer = scan->writer;
    uint32 record_len = XLogRecGetTotalLen(reader);
    uint8 rmid = XLogRecGetRmid(reader);
    char *raw;

    ++scan->scanned;
    if (!RecordTouchesPartition(reader, writer->partition_id) ||
        (rmid == RM_HEAP_ID &&
         (XLogRecGetInfo(reader) & ~XLR_INFO_MASK) == XLOG_HEAP_CONFIRM) ||
        reader->EndRecPtr <= writer->last_wal_lsn)
        return;
    raw = AssembleRawWALRecord(reader, reader->ReadRecPtr, record_len);
    if (raw == NULL)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("cannot reconstruct native WAL record for partition %u", writer->partition_id),
                        errdetail("Record starts at %X/%08X.", LSN_FORMAT_ARGS(reader->ReadRecPtr))));
    AppendPartWALRecord(writer, reader->EndRecPtr, rmid, XLogRecGetInfo(reader),
                        raw, record_len,
                        MakeGlobalXid(PartDistLocalNodeId(), XLogRecGetXid(reader)),
                        PARTWAL_FLAG_DATA);
    pfree(raw);
    ++scan->written;
}

XLogRecPtr
ScanWALRangeForPartition(PartitionWALWriter *writer,
                          XLogRecPtr start_lsn, XLogRecPtr end_lsn)
{
    PartWALRecoveryScan scan = {writer, 0, 0};
    XLogRecPtr examined;

    PartWALPrepareCaptureContext(writer->partition_id);
    examined = PartWALScanNativeRange(start_lsn, end_lsn, RecoverNativePartWALRecord, &scan);
    ereport(DEBUG1, (errmsg("pg_partdist: recovered native WAL for partition %u, scanned=" UINT64_FORMAT
                            " written=" UINT64_FORMAT " through %X/%08X",
                            writer->partition_id, scan.scanned, scan.written, LSN_FORMAT_ARGS(examined))));
    return examined;
}
