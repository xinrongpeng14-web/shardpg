/* A bounded physical comparison, never a baseline, vote or cleanup permit.
 * Normalize only the catalog-local external TOAST owner and the derived page
 * checksum. Preserve tuple status bits, page LSNs, dead tuples and free space:
 * unequal copies require explicit recovery, not a logical SELECT comparison. */
#include "postgres.h"
#include <fcntl.h>
#include <unistd.h>
#include "access/detoast.h"
#include "access/htup_details.h"
#include "access/relation.h"
#include "access/xact.h"
#include "catalog/pg_class.h"
#include "catalog/pg_type_d.h"
#include "executor/spi.h"
#include "utils/guc.h"
#include "utils/hsearch.h"
#include "common/cryptohash.h"
#include "common/sha2.h"
#include "miscadmin.h"
#include "storage/bufmgr.h"
#include "storage/bufpage.h"
#include "storage/lmgr.h"
#include "storage/fd.h"
#include "storage/smgr.h"
#include "utils/builtins.h"
#include "utils/jsonb.h"
#include "utils/rel.h"
#include "utils/timestamp.h"
#include "partwal_conflict.h"
#include "shard_fileset.h"
#include "shard_clog.h"
#include "shard_twophase.h"
#include "shard_replay.h"
#include "replay_schema.h"
#include "partition_wal.h"
#include "partwal_sync.h"
#include "replica_fingerprint.h"
#include "shard_storage_guard.h"
#include "shard_durable_io.h"

static void
replica_observation_storage_fence(Oid shard)
{
    ShardDurablePinTransaction();
    if (!ShardStorageTryTransactionWriteLock(shard))
        ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                        errmsg("replica storage is reserved by an in-flight creation"),
                        errhint("Release the Raft transition and retry the same request.")));
}

/* A relation lock may assign a PG XID for standby conflict logging. Only
 * this fixed read-only wrapper can admit that lock-only XID in subsequent
 * image/fingerprint checks. The separate Raft archival permit is untouched. */
static bool observation_active = false;
#ifdef SHARDPG_FAULT_TESTING
static int observation_test_fault = 0;
#endif

bool
PartDistReplicaObservationActive(void)
{
    return observation_active;
}

void
PartDistReplicaObservationDefineGucs(void)
{
#ifdef SHARDPG_FAULT_TESTING
    DefineCustomIntVariable("shardpg.test_replica_observation_fault",
        "Disposable-build-only mismatched page, length, outcome, or missing image evidence.",
        NULL,&observation_test_fault,0,0,4,PGC_SUSET,0,NULL,NULL,NULL);
    DefineCustomIntVariable("shardpg.test_abort_metadata_fault",
        "Disposable-build-only error before or after durable abort metadata replay.",
        NULL,&shardpg_test_abort_metadata_fault,0,0,2,PGC_SUSET,0,NULL,NULL,NULL);
#endif
}

void
PartDistReplicaObservationFault(int stage)
{
#ifdef SHARDPG_FAULT_TESTING
    if (observation_test_fault == stage)
        ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),
            errmsg("test-only replica observation mismatch at stage %d",stage)));
#endif
}

extern Datum partdist_shard_log_image_status(PG_FUNCTION_ARGS);
extern Datum partdist_shard_physical_fingerprint(PG_FUNCTION_ARGS);

static Datum
handover_observation(FunctionCallInfo fcinfo, bool images)
{
    MemoryContext caller=CurrentMemoryContext;
    Datum args[4], recovery, result=(Datum)0;
    Oid types[4]={JSONBOID,JSONBOID,JSONBOID,OIDOID};
    Oid shard;
    Oid preflight_shard = InvalidOid;
    int64 boundary;
    bool isnull;
    if (!superuser() || IsTransactionBlock() || IsSubTransaction() ||
        TransactionIdIsValid(GetTopTransactionIdIfAny()) || observation_active || !enableFsync)
        ereport(ERROR,(errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
            errmsg("physical recovery observation requires durable standalone superuser autocommit")));
    if (SPI_connect()!=SPI_OK_CONNECT) elog(ERROR,"cannot start physical recovery observation");
    if (images)
    {
        if (SPI_execute_with_args("SELECT local_oid FROM partdist.shard_identity WHERE global_shard_id=$1",1,
            (Oid[]){INT8OID},(Datum[]){PG_GETARG_DATUM(0)},NULL,true,1)!=SPI_OK_SELECT || SPI_processed!=1)
            elog(ERROR,"image preflight has no local replica identity");
        shard=DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull));
        if(isnull || !OidIsValid(shard))elog(ERROR,"image preflight has an invalid local replica identity");
        preflight_shard=shard;
        replica_observation_storage_fence(shard);
        PartDistLogImagePreflight(shard);
    }
    /* Call recovery first, before any AccessExclusiveLock assigns an XID. */
    if (SPI_execute_with_args("SELECT partdist.pg_raft_group_local_recovery_status($1)",1,
        (Oid[]){INT8OID},(Datum[]){PG_GETARG_DATUM(0)},NULL,false,1)!=SPI_OK_SELECT || SPI_processed!=1)
        elog(ERROR,"local recovery observation is unavailable");
    recovery=SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull);
    if (isnull) elog(ERROR,"local recovery observation is null");
    MemoryContextSwitchTo(caller);
    args[0]=JsonbPGetDatum(DatumGetJsonbPCopy(recovery));
    if (SPI_execute_with_args("SELECT i.local_oid,($1->>'physical_plsn')::bigint "
        "FROM partdist.shard_identity i WHERE i.global_shard_id=$2 "
        "AND $1->>'local_recovery_verified'='true' "
        "AND NOT EXISTS(SELECT 1 FROM pg_prepared_xacts) AND partdist.dtx_pending_count()=0",2,
        (Oid[]){JSONBOID,INT8OID},(Datum[]){args[0],PG_GETARG_DATUM(0)},NULL,false,1)!=SPI_OK_SELECT || SPI_processed!=1)
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("physical recovery observation requires verified history and resolved transactions")));
    shard=DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull));
    if (isnull) elog(ERROR,"physical recovery observation has no local identity");
    if (OidIsValid(preflight_shard) && preflight_shard != shard)
        ereport(ERROR,(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),errmsg("local replica identity changed during recovery observation")));
    boundary=DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,2,&isnull));
    if (isnull || boundary<=0) elog(ERROR,"physical recovery observation has no verified log boundary");
    SPI_finish();
    replica_observation_storage_fence(shard);
    observation_active=true;
    PG_TRY();
    {
        args[1]=images ? DirectFunctionCall2(partdist_shard_log_image_status,ObjectIdGetDatum(shard),Int64GetDatum(boundary)) :
            DirectFunctionCall1(jsonb_in,CStringGetDatum("null"));
        args[2]=DirectFunctionCall1(partdist_shard_physical_fingerprint,ObjectIdGetDatum(shard));
        args[3]=ObjectIdGetDatum(shard);
        if (SPI_connect()!=SPI_OK_CONNECT) elog(ERROR,"cannot finish physical recovery observation");
        if (SPI_execute_with_args("SELECT jsonb_build_object('recovery',$1,'log_images',$2,'fingerprint',$3,"
            "'checkpoint',(partdist.shard_baseline_status($4)->>'checkpoint_durable')::bigint,"
            "'warning',partdist.shard_divergence($4),'schema',partdist.replica_schema_signature($4))",
            4,types,args,NULL,false,1)!=SPI_OK_SELECT || SPI_processed!=1)
            elog(ERROR,"physical recovery observation returned no result");
        result=SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull);
        if (isnull) elog(ERROR,"physical recovery observation result is null");
        MemoryContextSwitchTo(caller);
        result=JsonbPGetDatum(DatumGetJsonbPCopy(result));
        SPI_finish();
    }
    PG_FINALLY(); { observation_active=false; } PG_END_TRY();
    PG_RETURN_DATUM(result);
}

PG_FUNCTION_INFO_V1(partdist_handover_image_observation);
Datum
partdist_handover_image_observation(PG_FUNCTION_ARGS)
{
    return handover_observation(fcinfo,true);
}

/* No warning is ignored by this observation. The caller must authenticate
 * a current, warning-free follower with a matching durable replay boundary
 * before using it to corroborate another replica's legacy warning. */
PG_FUNCTION_INFO_V1(partdist_handover_peer_observation);
Datum
partdist_handover_peer_observation(PG_FUNCTION_ARGS)
{
    return handover_observation(fcinfo,false);
}

typedef struct AbortMetadataSlot { TransactionId xid; uint64 start; } AbortMetadataSlot;

static void
canonical_heap(Page page, TupleDesc desc, Oid toast, Oid shard,
               bool check_owner, pg_cryptohash_ctx *hash, HTAB *abort_slots)
{
    OffsetNumber off;
    Datum values[MaxTupleAttributeNumber];
    bool nulls[MaxTupleAttributeNumber];
    if (PageIsNew(page)) return;
    for (off=FirstOffsetNumber; off<=PageGetMaxOffsetNumber(page); off++)
    {
        ItemId item=PageGetItemId(page,off);
        HeapTupleData tuple;
        int att;
        if (!ItemIdIsNormal(item)) continue;
        if (ItemIdGetOffset(item)<((PageHeader)page)->pd_upper ||
            ItemIdGetOffset(item)+ItemIdGetLength(item)>((PageHeader)page)->pd_special)
            elog(ERROR,"invalid heap item in replica comparison");
        tuple.t_data=(HeapTupleHeader)PageGetItem(page,item);
        tuple.t_len=ItemIdGetLength(item);
        if (tuple.t_len<SizeofHeapTupleHeader || tuple.t_data->t_hoff>tuple.t_len ||
            HeapTupleHeaderGetNatts(tuple.t_data)>desc->natts)
            elog(ERROR,"replica comparison tuple layout is invalid");
        if (hash && (tuple.t_data->t_infomask & HEAP_XMAX_IS_MULTI))
            ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                errmsg("physical outcome comparison does not yet support MultiXact tuple outcomes")));
        /* The same heap bytes are not sufficient when transaction outcomes
         * differ. Bind each referenced stamped XID and its parent chain to
         * its complete CLOG slot; allocator reservation holes are irrelevant. */
        for (att=0;hash && att<2;att++)
        {
            TransactionId xid=att ? HeapTupleHeaderGetRawXmax(tuple.t_data) : HeapTupleHeaderGetRawXmin(tuple.t_data);
            int depth=0;
            while (TransactionIdIsNormal(xid))
            {
                ShardClogSlot slot={0};
                if (++depth>64) elog(ERROR,"replica outcome parent chain is invalid");
                (void)ShardClogReadSlotRaw(shard,xid,&slot);
                PartDistReplicaObservationFault(3);
                if (abort_slots && slot.status==TXN_ABORTED && !slot.global_xid &&
                    !slot.parent_xid && !slot.commit_ts)
                {
                    AbortMetadataSlot *entry;bool found;
                    if(ShardTwoPhaseIsPrepared(shard,xid))
                        elog(ERROR,"terminal abort metadata has unresolved prepared membership");
                    entry=hash_search(abort_slots,&xid,HASH_ENTER,&found);
                    if (hash_get_num_entries(abort_slots)>PARTWAL_ABORT_METADATA_LIMIT)
                        ereport(ERROR,(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                            errmsg("abort metadata observation exceeds the bounded repair limit")));
                    if (found && entry->start!=slot.start_ts)
                        elog(ERROR,"abort metadata changed during physical observation");
                    entry->start=slot.start_ts;
                    /* Auxiliary digest only, used to propose a durable repair.
                     * The full digest below still includes this exact field
                     * and is mandatory for warning archival/membership. */
                    slot.start_ts=0;
                }
                if (pg_cryptohash_update(hash,(uint8 *)&xid,sizeof(xid))<0 ||
                    pg_cryptohash_update(hash,(uint8 *)&slot,sizeof(slot))<0)
                    elog(ERROR,"replica outcome SHA256 failed");
                xid=slot.parent_xid;
            }
        }
        if (!HeapTupleHasExternal(&tuple)) continue;
        heap_deform_tuple(&tuple,desc,values,nulls);
        for (att=0; att<desc->natts; att++)
        {
            struct varlena *value;
            struct varatt_external external;
            if (nulls[att] || TupleDescAttr(desc,att)->attlen!=-1) continue;
            value=(struct varlena *)DatumGetPointer(values[att]);
            if (!VARATT_IS_EXTERNAL_ONDISK(value)) continue;
            VARATT_EXTERNAL_GET_POINTER(external,value);
            if (!OidIsValid(toast) || !OidIsValid(external.va_toastrelid) ||
                (check_owner && external.va_toastrelid!=toast) || !OidIsValid(external.va_valueid))
                elog(ERROR,"replica comparison found a foreign TOAST owner");
            external.va_toastrelid=1; /* canonical token, in scratch memory only */
            memcpy(VARDATA_EXTERNAL(value),&external,sizeof(external));
        }
    }
}

void
PartDistReplicaCanonicalHeap(Page page, TupleDesc desc, Oid toast, Oid shard,
                            bool check_owner, pg_cryptohash_ctx *hash)
{
    canonical_heap(page,desc,toast,shard,check_owner,hash,NULL);
}

PG_FUNCTION_INFO_V1(partdist_shard_physical_fingerprint);
Datum
partdist_shard_physical_fingerprint(PG_FUNCTION_ARGS)
{
    Oid shard=PG_GETARG_OID(0), relids[SHARD_FILESET_MAX_RELS];
    ShardFileSet fs;
    Relation heap;
    StringInfoData result;
    pg_cryptohash_ctx *volatile hash=NULL;
    pg_cryptohash_ctx *volatile repair_hash=NULL;
    HASHCTL ctl={0};HTAB *abort_slots;HASH_SEQ_STATUS scan;AbortMetadataSlot *entry;
    uint64 total=0;
    int i;
    bool comma=false;
    void **permit=find_rendezvous_variable("partdist_verified_handover_reconciliation_v1");
    if (!superuser() || IsTransactionBlock() || IsSubTransaction() ||
        (TransactionIdIsValid(GetTopTransactionIdIfAny()) && !*permit && !PartDistReplicaObservationActive()) || !enableFsync)
        ereport(ERROR,(errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
            errmsg("physical comparison requires durable standalone superuser autocommit")));
    replica_observation_storage_fence(shard);
    /* Recovery verification can already hold AccessShareLock. Waiting to
     * upgrade it lets two observers deadlock. Retry the whole statement
     * instead; ERROR releases all its transaction-owned relation locks. */
    if (!ConditionalLockRelationOid(shard,AccessExclusiveLock))
        ereport(ERROR,(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
            errmsg("physical comparison requires an idle replica"),
            errhint("Retry the same management request after the concurrent reader or writer finishes.")));
    heap=relation_open(shard,NoLock);
    if (heap->rd_rel->relkind!=RELKIND_RELATION || heap->rd_rel->relpersistence!=RELPERSISTENCE_PERMANENT ||
        !PartDistReplaySchemaPresent(shard))
        elog(ERROR,"physical comparison requires a permanent heap with verified replay schema");
    if (BuildShardFileSetEx(shard,&fs,relids)<1) elog(ERROR,"physical comparison has no fileset");
    ctl.keysize=sizeof(TransactionId);ctl.entrysize=sizeof(AbortMetadataSlot);
    abort_slots=hash_create("physical abort metadata",128,&ctl,HASH_ELEM|HASH_BLOBS);
    initStringInfo(&result);
    appendStringInfoString(&result,"{\"format\":\"physical_sha256_toast_owner_v2\",\"abort_metadata_protocol\":1,\"forks\":[");
    if (!PartWALConflictReplayTryExclusive(shard))
        ereport(ERROR,(errcode(ERRCODE_LOCK_NOT_AVAILABLE),errmsg("replica physical comparison is busy"),
                       errhint("Release the Raft transition and retry the original request.")));
    PG_TRY();
    {
        for (i=0;i<fs.nrels;i++)
        {
            Relation rel=relation_open(relids[i],AccessShareLock);
            SMgrRelation smgr=RelationGetSmgr(rel);
            ForkNumber fork;
            FlushRelationBuffers(rel);
            for (fork=MAIN_FORKNUM;fork<=MAX_FORKNUM;fork++)
            {
                BlockNumber nblocks,block;
                unsigned char digest[PG_SHA256_DIGEST_LENGTH];
                unsigned char repair_digest[PG_SHA256_DIGEST_LENGTH];
                char hex[PG_SHA256_DIGEST_LENGTH*2+1];
                char repair_hex[PG_SHA256_DIGEST_LENGTH*2+1];
                PGAlignedBlock buffer;
                int k;
                if (!smgrexists(smgr,fork)) continue;
                nblocks=smgrnblocks(smgr,fork);total+=nblocks;
                PartDistReplicaObservationFault(2);
                if (total>(uint64)fileset_exclusive_baseline_max_blocks)
                    ereport(ERROR,(errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),errmsg("physical comparison exceeds the maintenance block limit")));
                smgrimmedsync(smgr,fork);
                hash=pg_cryptohash_create(PG_SHA256);
                repair_hash=pg_cryptohash_create(PG_SHA256);
                if (!hash || pg_cryptohash_init(hash)<0) elog(ERROR,"cannot initialize replica SHA256");
                if (!repair_hash || pg_cryptohash_init(repair_hash)<0) elog(ERROR,"cannot initialize repair SHA256");
                for (block=0;block<nblocks;block++)
                {
                    CHECK_FOR_INTERRUPTS();
                    smgrread(smgr,fork,block,buffer.data);
                    PartDistReplicaObservationFault(1);
                    if (!PageIsVerifiedExtended(buffer.data,block,0))
                        ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("invalid physical page in replica comparison")));
                    if (fork==MAIN_FORKNUM &&
                        (fs.rels[i].role==SHARD_REL_MAIN || fs.rels[i].role==SHARD_REL_TOAST))
                    {
                        PartDistReplicaCanonicalHeap(buffer.data,RelationGetDescr(rel),rel->rd_rel->reltoastrelid,shard,true,hash);
                        canonical_heap(buffer.data,RelationGetDescr(rel),rel->rd_rel->reltoastrelid,shard,false,repair_hash,abort_slots);
                    }
                    ((PageHeader)buffer.data)->pd_checksum=0;
                    if (pg_cryptohash_update(hash,(const uint8 *)buffer.data,BLCKSZ)<0)
                        elog(ERROR,"replica SHA256 update failed");
                    if (pg_cryptohash_update(repair_hash,(const uint8 *)buffer.data,BLCKSZ)<0)
                        elog(ERROR,"repair SHA256 update failed");
                }
                if (pg_cryptohash_final(hash,digest,sizeof(digest))<0) elog(ERROR,"replica SHA256 finalization failed");
                pg_cryptohash_free(hash);hash=NULL;
                if (pg_cryptohash_final(repair_hash,repair_digest,sizeof(repair_digest))<0) elog(ERROR,"repair SHA256 finalization failed");
                pg_cryptohash_free(repair_hash);repair_hash=NULL;
                for (k=0;k<PG_SHA256_DIGEST_LENGTH;k++) snprintf(hex+2*k,3,"%02x",digest[k]);
                for (k=0;k<PG_SHA256_DIGEST_LENGTH;k++) snprintf(repair_hex+2*k,3,"%02x",repair_digest[k]);
                appendStringInfo(&result,"%s{\"role\":%u,\"ord\":%u,\"fork\":%d,\"blocks\":%u,\"sha256\":\"%s\",\"abort_metadata_sha256\":\"%s\"}",
                    comma ? "," : "",fs.rels[i].role,fs.rels[i].ord,fork,nblocks,hex,repair_hex);
                comma=true;
            }
            relation_close(rel,NoLock);
        }
    }
    PG_FINALLY();
    {
        if (hash) pg_cryptohash_free(hash);
        if (repair_hash) pg_cryptohash_free(repair_hash);
        PartWALConflictReplayUnlock(shard,true);
    }
    PG_END_TRY();
    appendStringInfo(&result,"],\"blocks\":%llu,\"abort_start_slots\":{",(unsigned long long)total);
    comma=false;hash_seq_init(&scan,abort_slots);
    while ((entry=hash_seq_search(&scan)))
    {
        appendStringInfo(&result,"%s\"%u\":%llu",comma?",":"",entry->xid,(unsigned long long)entry->start);
        comma=true;
    }
    appendStringInfoString(&result,"}}");hash_destroy(abort_slots);
    relation_close(heap,NoLock);
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in,CStringGetDatum(result.data)));
}

/* Only the authenticated all-voter Raft repair endpoint can emit this record.
 * It holds the source relation lock and a generation/configuration capture
 * scope. The record is independently durable and replicated; this function
 * never patches local files or archives a warning. */
PG_FUNCTION_INFO_V1(partdist_emit_abort_metadata_repair);
Datum
partdist_emit_abort_metadata_repair(PG_FUNCTION_ARGS)
{
    Oid shard=PG_GETARG_OID(0);
    void **permit=find_rendezvous_variable("partdist_verified_abort_metadata_repair_v1");
    char *body;PartWALCtrlAbortMetadata *header;PartWALAbortMetadataEntry *entries;
    uint32 count,i;uint64 plsn;
    if (!superuser() || !*permit || IsTransactionBlock() || IsSubTransaction() || !enableFsync)
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("abort metadata repair requires a live all-voter Raft proof")));
    replica_observation_storage_fence(shard);
    if (!ConditionalLockRelationOid(shard,AccessExclusiveLock))
        ereport(ERROR,(errcode(ERRCODE_LOCK_NOT_AVAILABLE),errmsg("abort metadata repair requires an idle source")));
    if(SPI_connect()!=SPI_OK_CONNECT)elog(ERROR,"cannot inspect abort metadata repair slots");
    if(SPI_execute_with_args("SELECT key::bigint,value::bigint FROM jsonb_each_text($1) WHERE value::bigint>0 ORDER BY key::bigint",
        1,(Oid[]){JSONBOID},(Datum[]){PG_GETARG_DATUM(1)},NULL,false,PARTWAL_ABORT_METADATA_LIMIT+1)!=SPI_OK_SELECT ||
        !SPI_processed || SPI_processed>PARTWAL_ABORT_METADATA_LIMIT)
        elog(ERROR,"invalid abort metadata repair slot count");
    count=(uint32)SPI_processed;
    body=palloc0(sizeof(*header)+(size_t)count*sizeof(*entries));header=(void *)body;
    entries=(void *)(body+sizeof(*header));header->version=1;header->count=count;
    for(i=0;i<count;i++)
    {
        bool null_xid,null_ts;ShardClogSlot slot;
        int64 xid=DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[i],SPI_tuptable->tupdesc,1,&null_xid));
        int64 ts=DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[i],SPI_tuptable->tupdesc,2,&null_ts));
        if(null_xid || null_ts || xid<FirstNormalTransactionId || xid>PG_UINT32_MAX || ts<=0 ||
           !ShardClogReadSlotRaw(shard,(TransactionId)xid,&slot) || slot.status!=TXN_ABORTED ||
           slot.global_xid || slot.commit_ts || slot.parent_xid || slot.start_ts!=(uint64)ts ||
           ShardTwoPhaseIsPrepared(shard,(TransactionId)xid))
            ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("source abort metadata changed before repair proposal")));
        entries[i].sxid=(TransactionId)xid;entries[i].start_ts=(uint64)ts;
    }
    /* SPI_finish frees its memory; copy payload into the outer context first. */
    {
        char *copy=SPI_palloc(sizeof(*header)+(size_t)count*sizeof(*entries));
        memcpy(copy,body,sizeof(*header)+(size_t)count*sizeof(*entries));SPI_finish();body=copy;
    }
    plsn=PartWALAppendCtrl(shard,PARTWAL_CTRL_ABORT_METADATA,body,
        sizeof(PartWALCtrlAbortMetadata)+(size_t)count*sizeof(PartWALAbortMetadataEntry));
    pfree(body);PG_RETURN_INT64((int64)plsn);
}

/* The only caller allowed to retire a warning is the in-process Raft proof
 * endpoint. It keeps the relation and transition locks while this runs.
 * Archive both proof and original warning before removing the active fence.
 * A failed sync has an unknown outcome; no rows/cursors are manufactured. */
PG_FUNCTION_INFO_V1(partdist_finish_handover_reconciliation);
Datum
partdist_finish_handover_reconciliation(PG_FUNCTION_ARGS)
{
    Oid shard=PG_GETARG_OID(0);
    char *expected=text_to_cstring(PG_GETARG_TEXT_PP(1));
    char *proof=DatumGetCString(DirectFunctionCall1(jsonb_out,PG_GETARG_DATUM(2)));
    char dir[MAXPGPATH],old[MAXPGPATH],archive[MAXPGPATH],evidence[MAXPGPATH];
    char *warning;
    void **permit=find_rendezvous_variable("partdist_verified_handover_reconciliation_v1");
    int fd;
    static uint64 serial;
    if (!superuser() || !*permit || IsTransactionBlock() || IsSubTransaction() || !enableFsync)
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("handover warning reconciliation requires a live verified Raft boundary")));
    replica_observation_storage_fence(shard);
    if (!ConditionalLockRelationOid(shard,AccessExclusiveLock))
        ereport(ERROR,(errcode(ERRCODE_LOCK_NOT_AVAILABLE),errmsg("replica reconciliation requires an idle relation")));
    if (!PartWALConflictReplayTryExclusive(shard))
        ereport(ERROR,(errcode(ERRCODE_LOCK_NOT_AVAILABLE),errmsg("replica reconciliation storage is busy"),
                       errhint("Release the Raft transition and retry the original request.")));
    PG_TRY();
    {
        warning=ShardDivergedReason(shard);
        if (!warning || strcmp(warning,expected))
            ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),errmsg("replica warning changed during reconciliation")));
        snprintf(dir,sizeof(dir),"%s/%s/%u",DataDir,PARTITION_WAL_DIR,shard);
        snprintf(old,sizeof(old),"%s/diverged",dir);
        snprintf(archive,sizeof(archive),"%s/reconciled_%lld_%d_%llu.warning",dir,
                 (long long)GetCurrentTimestamp(),MyProcPid,(unsigned long long)++serial);
        snprintf(evidence,sizeof(evidence),"%s.json",archive);
        fd=OpenTransientFile(evidence,O_CREAT|O_EXCL|O_WRONLY|PG_BINARY);
        if (fd<0) ereport(ERROR,(errcode_for_file_access(),errmsg("cannot create replica reconciliation evidence: %m")));
        if (write(fd,proof,strlen(proof))!=(ssize_t)strlen(proof) || ShardDurableSyncFd(fd)!=0)
        {
            int saved=errno;CloseTransientFile(fd);errno=saved;
            ereport(ERROR,(errcode_for_file_access(),errmsg("cannot persist replica reconciliation evidence: %m")));
        }
        if (CloseTransientFile(fd)!=0) ereport(ERROR,(errcode_for_file_access(),errmsg("cannot close replica reconciliation evidence: %m")));
        if (ShardDurableSyncDirectory(dir)!=0 ||
            ShardDurableRenameSameDirectory(old,archive)!=0)
            ereport(ERROR,(errcode_for_file_access(),errmsg("cannot durably archive replica reconciliation evidence: %m")));
    }
    PG_FINALLY(); { PartWALConflictReplayUnlock(shard,true); } PG_END_TRY();
    PG_RETURN_TEXT_P(cstring_to_text(archive));
}
