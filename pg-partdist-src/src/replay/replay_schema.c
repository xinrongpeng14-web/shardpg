/* Physical WAL retains source TOAST OIDs inside heap tuples. File locator
 * remapping alone is insufficient. After heap redo (including FPI and
 * BLK_DONE), normalize external pointers to this heap's own TOAST relation.
 * PG guarantees on-disk external attributes belong to their owning heap's
 * toast relation; value IDs and compressed/raw sizes remain unchanged.
 * No catalog access is used in the background replay path.
 */
#include "postgres.h"
#include <errno.h>
#include <fcntl.h>
#include <float.h>
#include <unistd.h>
#include "access/detoast.h"
#include "access/heapam.h"
#include "access/htup_details.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/pg_type_d.h"
#include "catalog/namespace.h"
#include "catalog/index.h"
#include "catalog/dependency.h"
#include "catalog/pg_class_d.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "port/pg_crc32c.h"
#include "storage/bufmgr.h"
#include "storage/fd.h"
#include "storage/lmgr.h"
#include "utils/builtins.h"
#include "utils/datum.h"
#include "utils/fmgrprotos.h"
#include "utils/guc.h"
#include "utils/jsonb.h"
#include "utils/rel.h"
#include "utils/lsyscache.h"
#include "utils/syscache.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/uuid.h"
#include "nodes/makefuncs.h"
#include "nodes/parsenodes.h"
#include "partition_wal.h"
#include "replay_schema.h"
#include "replica_fingerprint.h"
#include "shardpg_ddl.h"
#include "shard_replay.h"
#include "shard_clog.h"
#include "partwal_sync.h"
#include "shard_storage_guard.h"
#include "shard_durable_io.h"

#define REPLAY_SCHEMA_MAGIC 0x52534331U
#define REPLAY_SCHEMA_VERSION 1U
#define REPLAY_SCHEMA_FILE "tuple_schema"

/* Set only around performDeletion after fixed cleanup policy verification.
 * Not a GUC and not a general permission to mutate the replica schema. */
static Oid retirement_heap = InvalidOid;
static Oid retirement_toast = InvalidOid;
static Oid retirement_pending_forget = InvalidOid;
extern Datum pg_partdist_replay_disable(PG_FUNCTION_ARGS);
#ifdef SHARDPG_FAULT_TESTING
static int cleanup_test_fault = 0;
#endif

static void
retirement_xact_callback(XactEvent event, void *arg)
{
    if (!OidIsValid(retirement_pending_forget))
        return;
    if (event == XACT_EVENT_PRE_COMMIT &&
        !ShardReplayRetirementIdle(retirement_pending_forget))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("retired replica replay was rearmed before cleanup commit")));
    if (event == XACT_EVENT_COMMIT)
        ShardReplayRetirementForget(retirement_pending_forget);
    if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT)
        retirement_pending_forget = InvalidOid;
}

void
PartDistReplicaCleanupDefineGucs(void)
{
    RegisterXactCallback(retirement_xact_callback, NULL);
    PartDistReplicaObservationDefineGucs();
#ifdef SHARDPG_FAULT_TESTING
    DefineCustomIntVariable("shardpg.test_replica_cleanup_fault",
        "Disposable-build-only failure before drop, after drop or after receipt.",
        NULL,&cleanup_test_fault,0,0,3,PGC_SUSET,0,NULL,NULL,NULL);
#endif
}

typedef struct RetiredStorageMarker
{
    uint32 magic, version;
    uint64 system_identifier, group;
    Oid relation, relfilenode;
    unsigned char request[16];
    uint32 crc, reserved;
} RetiredStorageMarker;
StaticAssertDecl(sizeof(RetiredStorageMarker) == 56, "retired storage marker must have no implicit padding");

static bool
retired_storage_read(Oid relation, RetiredStorageMarker *out)
{
    char path[MAXPGPATH], extra;
    RetiredStorageMarker marker;
    pg_crc32c crc;
    uint32 saved;
    int fd;
    ssize_t got;

    snprintf(path,sizeof(path),"%s/%s/%u/retired_storage",DataDir,PARTITION_WAL_DIR,relation);
    fd=OpenTransientFile(path,O_RDONLY|PG_BINARY);
    if(fd<0)
    {
        if(errno==ENOENT)return false;
        ereport(ERROR,(errcode_for_file_access(),errmsg("cannot inspect retired storage marker: %m")));
    }
    got=read(fd,&marker,sizeof(marker));
    if(got!=sizeof(marker) || read(fd,&extra,1)!=0)
    {
        CloseTransientFile(fd);
        ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("retired storage marker has invalid length for relation %u",relation)));
    }
    if(CloseTransientFile(fd)!=0)
        ereport(ERROR,(errcode_for_file_access(),errmsg("cannot close retired storage marker: %m")));
    saved=marker.crc;marker.crc=0;
    INIT_CRC32C(crc);COMP_CRC32C(crc,&marker,sizeof(marker));FIN_CRC32C(crc);
    if(marker.magic!=0x52535431U || marker.version!=1 || marker.reserved ||
       marker.system_identifier!=GetSystemIdentifier() || marker.relation!=relation ||
       !OidIsValid(marker.relfilenode) || !marker.group || saved!=crc)
        ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("retired storage marker identity or checksum is invalid for relation %u",relation)));
    marker.crc=saved;
    if(out)*out=marker;
    return true;
}

bool
PartDistReplayRetiredStoragePresent(Oid relation)
{
    return retired_storage_read(relation,NULL);
}

/* Used with the clean recovery RLI pin or the original cleanup request lock.
 * Only a committed DROP receipt with its original physical marker accounts
 * for an archival directory. It never supplies a live fileset. */
Oid
PartDistVerifiedRetiredArchive(uint64 group, const pg_uuid_t *request)
{
    Oid types[] = {INT8OID, UUIDOID};
    Datum args[] = {Int64GetDatum((int64)group), UUIDPGetDatum(request)};
    Oid relation = InvalidOid, filenode = InvalidOid;
    RetiredStorageMarker marker;
    bool pushed = false;

    if (SPI_connect() != SPI_OK_CONNECT) elog(ERROR, "cannot inspect retired archive receipt");
    PG_TRY();
    {
        if (!ActiveSnapshotSet())
        {
            PushActiveSnapshot(GetTransactionSnapshot());
            pushed = true;
        }
        if (SPI_execute_with_args(
            "SELECT r.local_oid,r.relfilenode FROM partdist.replica_cleanup_receipt r "
            "WHERE r.group_id=$1 AND r.removal_request=$2 "
            "AND r.local_incarnation=partdist.pg_raft_local_incarnation_status($1) "
            "AND (partdist.pg_raft_group_lifetime_status($1)->>'present')='false' "
            "AND NOT EXISTS (SELECT FROM pg_catalog.pg_class c WHERE c.oid=r.local_oid) "
            "AND NOT EXISTS (SELECT FROM partdist.shard_identity i WHERE i.local_oid=r.local_oid OR i.global_shard_id=$1) "
            "AND NOT EXISTS (SELECT FROM partdist.follower_partition_map WHERE global_shard_id=$1) "
            "AND NOT EXISTS (SELECT FROM partdist.raft_group WHERE group_id=$1)",
            2, types, args, NULL, true, 2) == SPI_OK_SELECT && SPI_processed == 1)
        {
            bool missing;
            relation = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &missing));
            filenode = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &missing));
        }
    }
    PG_FINALLY();
    {
        if (pushed) PopActiveSnapshot();
        SPI_finish();
    }
    PG_END_TRY();
    if (!OidIsValid(relation) || !OidIsValid(filenode) || !retired_storage_read(relation, &marker) ||
        marker.group != group || marker.relfilenode != filenode ||
        memcmp(marker.request, request->data, sizeof(marker.request)))
        return InvalidOid;
    return relation;
}

static void
retired_storage_write(Oid relation, Oid filenode, int64 group, const pg_uuid_t *request)
{
    RetiredStorageMarker marker={0},old;
    char path[MAXPGPATH],tmp[MAXPGPATH];
    pg_crc32c crc;
    int fd;

    marker.magic=0x52535431U;marker.version=1;marker.system_identifier=GetSystemIdentifier();
    marker.group=group;marker.relation=relation;marker.relfilenode=filenode;
    memcpy(marker.request,request->data,16);
    INIT_CRC32C(crc);COMP_CRC32C(crc,&marker,sizeof(marker));FIN_CRC32C(crc);marker.crc=crc;
    if(retired_storage_read(relation,&old) && memcmp(&marker,&old,sizeof(marker)))
        ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("retired storage marker belongs to another physical incarnation")));
    snprintf(path,sizeof(path),"%s/%s/%u/retired_storage",DataDir,PARTITION_WAL_DIR,relation);
    snprintf(tmp,sizeof(tmp),"%s.tmp",path);
    fd=OpenTransientFile(tmp,O_WRONLY|O_CREAT|O_TRUNC|PG_BINARY);
    if(fd<0)ereport(ERROR,(errcode_for_file_access(),errmsg("cannot create retired storage marker: %m")));
    if(write(fd,&marker,sizeof(marker))!=sizeof(marker) || ShardDurableSyncFd(fd)!=0)
    {
        int saved=errno;CloseTransientFile(fd);errno=saved;
        ereport(ERROR,(errcode_for_file_access(),errmsg("cannot persist retired storage marker: %m")));
    }
    if(CloseTransientFile(fd)!=0)
        ereport(ERROR,(errcode_for_file_access(),errmsg("cannot close retired storage marker: %m")));
    durable_rename(tmp,path,ERROR);
    {
        char dir[MAXPGPATH];
        snprintf(dir,sizeof(dir),"%s/%s/%u",DataDir,PARTITION_WAL_DIR,relation);
        if (ShardDurableSyncDirectory(dir)!=0)
            ereport(ERROR,(errcode_for_file_access(),errmsg("cannot sync retired storage directory: %m")));
    }
}

typedef struct ReplayAttribute
{
    int16 len;
    uint8 align;
    uint8 byval;
    Oid type;
} ReplayAttribute;

typedef struct ReplaySchema
{
    uint32 magic, version;
    uint64 system_identifier;
    Oid relation, toast;
    RelFileLocator heap;
    uint32 natts;
    ReplayAttribute attrs[MaxTupleAttributeNumber];
    pg_crc32c crc;
} ReplaySchema;

static void
schema_path(char *path, Oid relation)
{
    snprintf(path, MAXPGPATH, "%s/%s/%u/%s", DataDir, PARTITION_WAL_DIR, relation, REPLAY_SCHEMA_FILE);
}

/* Missing is distinct from a partial/corrupt historical manifest. */
static bool
schema_read(Oid relation, ReplaySchema *schema)
{
    char path[MAXPGPATH], extra;
    int fd;
    ssize_t got;
    pg_crc32c crc, saved;
    uint32 i;
    schema_path(path, relation);
    fd = OpenTransientFile(path, O_RDONLY | PG_BINARY);
    if (fd < 0)
    {
        if (errno == ENOENT) return false;
        ereport(ERROR, (errcode_for_file_access(), errmsg("cannot open replay tuple schema \"%s\": %m", path)));
    }
    got = read(fd, schema, sizeof(*schema));
    if (got != sizeof(*schema) || read(fd, &extra, 1) != 0)
    {
        CloseTransientFile(fd);
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("replay tuple schema length is invalid for relation %u", relation)));
    }
    if (CloseTransientFile(fd) != 0)
        ereport(ERROR, (errcode_for_file_access(), errmsg("cannot close replay tuple schema: %m")));
    saved=schema->crc; schema->crc=0;
    INIT_CRC32C(crc);
    COMP_CRC32C(crc, schema, sizeof(*schema));
    FIN_CRC32C(crc);
    schema->crc=saved;
    if (schema->magic != REPLAY_SCHEMA_MAGIC || schema->version != REPLAY_SCHEMA_VERSION ||
        schema->relation != relation || schema->system_identifier != GetSystemIdentifier() ||
        schema->natts == 0 || schema->natts > MaxTupleAttributeNumber || !EQ_CRC32C(crc,schema->crc))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("replay tuple schema identity or checksum is invalid for relation %u", relation)));
    for (i=0; i<schema->natts; i++)
        if ((schema->attrs[i].len < 1 && schema->attrs[i].len != -1) ||
            !schema->attrs[i].align || !strchr("csid",schema->attrs[i].align) || schema->attrs[i].byval > 1 ||
            (schema->attrs[i].byval && schema->attrs[i].len != 1 && schema->attrs[i].len != 2 &&
             schema->attrs[i].len != 4 && schema->attrs[i].len != 8))
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid attribute in replay tuple schema")));
    return true;
}

static TupleDesc
schema_descriptor(const ReplaySchema *schema)
{
    TupleDesc desc = CreateTemplateTupleDesc(schema->natts);
    uint32 i;
    for (i=0; i<schema->natts; i++)
    {
        Form_pg_attribute a = TupleDescAttr(desc,i);
        a->attnum=i+1; a->atttypid=schema->attrs[i].type;
        a->attlen=schema->attrs[i].len; a->attalign=schema->attrs[i].align;
        a->attbyval=schema->attrs[i].byval; a->attcacheoff=-1;
        a->atttypmod=-1;
    }
    return desc;
}

/* Caller holds the buffer lock. Inspection and rewriting share the same
 * tuple decoder; initialization cannot bless an older foreign-TOAST page. */
static bool
schema_page(Page page, TupleDesc desc, Oid toast, Buffer rewrite_buffer)
{
    OffsetNumber off;
    bool changed=false;
    Datum values[MaxTupleAttributeNumber];
    bool nulls[MaxTupleAttributeNumber];
    char *rewrite_at[BLCKSZ/(sizeof(struct varatt_external)+VARHDRSZ_EXTERNAL)];
    int count=0, i;
    if (PageIsNew(page)) return false;
    for (off=FirstOffsetNumber; off<=PageGetMaxOffsetNumber(page); off++)
    {
        ItemId item=PageGetItemId(page,off);
        HeapTupleData tuple;
        int att;
        if (!ItemIdIsNormal(item)) continue;
        tuple.t_data=(HeapTupleHeader)PageGetItem(page,item);
        tuple.t_len=ItemIdGetLength(item);
        if (tuple.t_len<SizeofHeapTupleHeader || tuple.t_data->t_hoff>tuple.t_len ||
            HeapTupleHeaderGetNatts(tuple.t_data)>desc->natts)
            ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("heap tuple does not match the verified replay schema")));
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
            if (!OidIsValid(toast) || !OidIsValid(external.va_toastrelid) || !OidIsValid(external.va_valueid))
                ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("heap external value has no valid TOAST owner")));
            if (external.va_toastrelid==toast) continue;
            if (!BufferIsValid(rewrite_buffer))
                ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                    errmsg("existing replica contains foreign TOAST references"),
                    errhint("Preserve its history and restore a fresh committed physical baseline with tuple translation before activation; do not mark an old checkpoint as verified.")));
            if (count>=lengthof(rewrite_at))
                ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("too many external values on one heap page")));
            rewrite_at[count++]=VARDATA_EXTERNAL(value);
        }
    }
    if (count)
    {
        /* All decoding/checks precede modification. No ERROR or interrupt may
         * expose a partly rewritten, unmarked buffer. Checkpoint sync includes
         * this dirty page before publishing replay progress. */
        START_CRIT_SECTION();
        for (i=0;i<count;i++)
        {
            struct varatt_external external;
            memcpy(&external,rewrite_at[i],sizeof(external));
            external.va_toastrelid=toast;
            memcpy(rewrite_at[i],&external,sizeof(external));
        }
        MarkBufferDirty(rewrite_buffer);
        END_CRIT_SECTION();
        changed=true;
    }
    return changed;
}

static void
schema_sync(Oid relation)
{
    char paths[4][MAXPGPATH];
    int i,fd;
    schema_path(paths[0],relation);
    snprintf(paths[1],MAXPGPATH,"%s/%s/%u",DataDir,PARTITION_WAL_DIR,relation);
    snprintf(paths[2],MAXPGPATH,"%s/%s",DataDir,PARTITION_WAL_DIR);
    strlcpy(paths[3],DataDir,MAXPGPATH);
    for (i=0;i<4;i++)
    {
        fd=OpenTransientFile(paths[i],O_RDONLY|PG_BINARY);
        if (fd<0) ereport(ERROR,(errcode_for_file_access(),errmsg("cannot open replay schema persistence path: %m")));
        if (ShardDurableSyncFd(fd)!=0)
        {
            int save_errno=errno; CloseTransientFile(fd); errno=save_errno;
            ereport(ERROR,(errcode_for_file_access(),errmsg("cannot synchronize replay schema persistence path: %m")));
        }
        if (CloseTransientFile(fd)!=0)
            ereport(ERROR,(errcode_for_file_access(),errmsg("cannot close replay schema persistence path: %m")));
    }
}

static bool
replay_schema_present_unlocked(Oid shard)
{
    ReplaySchema schema;
    if (!schema_read(shard,&schema)) return false;
    /* Reconfirm a publication whose original response/directory sync may
     * have failed. This is immutable local recovery metadata, never a vote. */
    schema_sync(shard);
    return true;
}

bool
PartDistReplaySchemaPresent(Oid shard)
{
    volatile bool released = false;
    volatile bool present = false;
    if (!ShardStorageTryWriteLock(shard))
        ereport(ERROR,(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                       errmsg("replay schema storage is reserved by an in-flight creation")));
    PG_TRY(); { present = replay_schema_present_unlocked(shard); }
    PG_FINALLY(); { released = ShardStorageReleaseWriteLock(shard); }
    PG_END_TRY();
    if (!released) elog(ERROR, "shard storage write lock was lost");
    return present;
}

PG_FUNCTION_INFO_V1(pg_partdist_replay_schema_ready);
Datum
pg_partdist_replay_schema_ready(PG_FUNCTION_ARGS)
{
    Oid oid=PG_GETARG_OID(0);
    ReplaySchema schema;
    Relation relation;
    TupleDesc desc;
    bool valid;
    int i;
    if (!superuser())
        ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("replay schema verification requires superuser")));
    if (!schema_read(oid,&schema)) PG_RETURN_BOOL(false);
    relation=table_open(oid,AccessShareLock);
    desc=RelationGetDescr(relation);
    valid=RelFileLocatorEquals(schema.heap,relation->rd_locator) &&
          schema.toast==relation->rd_rel->reltoastrelid && schema.natts==desc->natts;
    for (i=0;valid && i<desc->natts;i++)
    {
        Form_pg_attribute a=TupleDescAttr(desc,i);
        valid=!a->attisdropped && !a->atthasmissing && a->attlen==schema.attrs[i].len &&
              a->attalign==schema.attrs[i].align && a->attbyval==schema.attrs[i].byval &&
              a->atttypid==schema.attrs[i].type;
    }
    table_close(relation,NoLock);
    if (valid) schema_sync(oid);
    PG_RETURN_BOOL(valid);
}

PG_FUNCTION_INFO_V1(pg_partdist_replica_binary_format);
Datum
pg_partdist_replica_binary_format(PG_FUNCTION_ARGS)
{
    uint32 byte_order=1;
    char *json=psprintf("{\"format\":1,\"postgres\":%d,\"block_size\":%d,"
        "\"relation_segment_blocks\":%d,\"little_endian\":%s,\"datum_bytes\":%d,"
        "\"long_bytes\":%d,\"maximum_alignment\":%d,\"float_radix\":%d,"
        "\"double_mantissa_bits\":%d,\"double_max_exponent\":%d}",
        PG_VERSION_NUM,BLCKSZ,RELSEG_SIZE,*((unsigned char *)&byte_order) ? "true" : "false",
        (int)sizeof(Datum),(int)sizeof(long),MAXIMUM_ALIGNOF,FLT_RADIX,DBL_MANT_DIG,DBL_MAX_EXP);
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in,CStringGetDatum(json)));
}

/* Object-access hooks also see implicit dependency/cascade drops. Checking
 * only explicit DROP TABLE/INDEX syntax left DROP SCHEMA/OWNED unprotected.
 * A future retirement endpoint must validate its durable authorization before
 * it can introduce a narrowly scoped exception here. */
void
PartDistReplaySchemaDropGuard(Oid relation)
{
    ReplaySchema schema;
    char kind=get_rel_relkind(relation);
    if (kind==RELKIND_INDEX || kind==RELKIND_PARTITIONED_INDEX)
        relation=IndexGetRelation(relation,true);
    if (OidIsValid(retirement_heap) &&
        (relation == retirement_heap || relation == retirement_toast))
        return;
    if (OidIsValid(relation) && schema_read(relation,&schema))
        ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("cannot delete relation %u or its physical layout before verified replica retirement",relation),
            errhint("Keep the replica and its recovery metadata. Complete the authorized membership, routing and retirement protocol before storage cleanup.")));
}

/* Local cleanup changes no membership and grants no voting rights. RLI was
 * retired in an earlier independent durable operation. The SQL policy gets
 * fresh target/configuration/route evidence from the coordinator, then this
 * endpoint locks and checks the exact physical identity. PG's own transactional
 * drop and receipt commit together; rollback restores the table and receipt,
 * while the independently retired copy remains fenced and may be retried. */
PG_FUNCTION_INFO_V1(pg_partdist_cleanup_retired_replica);
Datum
pg_partdist_cleanup_retired_replica(PG_FUNCTION_ARGS)
{
    Oid types[4] = {TEXTOID, INT8OID, UUIDOID, JSONBOID};
    Datum args[4] = {PG_GETARG_DATUM(0), PG_GETARG_DATUM(1), PG_GETARG_DATUM(2), 0};
    Oid relation, filenode;
    bool isnull, already;
    Datum evidence;
    Relation rel;
    Oid toast;
    ObjectAddress object;
    MemoryContext caller = CurrentMemoryContext;
    char *answer;

    if (!superuser() || IsTransactionBlock() || IsSubTransaction() ||
        TransactionIdIsValid(GetTopTransactionIdIfAny()) || PartWALTouchedCount() != 0)
        ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
            errmsg("retired replica cleanup requires a fresh standalone administrative transaction")));
    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "cannot open replica cleanup policy");
    if (SPI_execute_with_args("SELECT * FROM partdist.replica_cleanup_local_check($1,$2,$3)",
                             3, types, args, NULL, false, 1) != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "replica cleanup policy returned no verified identity");
    relation = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
    if (isnull || !OidIsValid(relation)) elog(ERROR, "cleanup relation identity is missing");
    filenode = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull));
    if (isnull || !OidIsValid(filenode)) elog(ERROR, "cleanup physical identity is missing");
    already = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3, &isnull));
    if (isnull) elog(ERROR, "cleanup receipt state is missing");
    evidence = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 4, &isnull);
    if (isnull) elog(ERROR, "cleanup recovery evidence is missing");
    MemoryContextSwitchTo(caller);
    args[3] = datumCopy(evidence, false, -1);
    SPI_finish();
    if (!ShardStorageTryTransactionWriteLock(relation))
        ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                        errmsg("retired replica storage is reserved by a concurrent creation"),
                        errhint("Retry the original cleanup request after that transaction ends.")));
    /* The initial observation preceded both fences. Re-read the exact
     * request, physical identity and evidence after acquiring them. */
    LockRelationOid(relation, AccessExclusiveLock);
    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "cannot recheck replica cleanup policy");
    if (SPI_execute_with_args("SELECT * FROM partdist.replica_cleanup_local_check($1,$2,$3)",
                              3, types, args, NULL, false, 1) != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "replica cleanup policy returned no verified identity after locking");
    {
        Datum value;
        value = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        if (isnull || DatumGetObjectId(value) != relation)
            ereport(ERROR, (errmsg("retired replica identity changed during cleanup")));
        value = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull);
        if (isnull || DatumGetObjectId(value) != filenode)
            ereport(ERROR, (errmsg("retired replica physical identity changed during cleanup")));
        value = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3, &isnull);
        if (isnull || DatumGetBool(value) != already)
            ereport(ERROR, (errmsg("retired replica cleanup state changed; retry the original request")));
        value = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 4, &isnull);
        if (isnull) elog(ERROR, "retired replica has no locked cleanup evidence");
        /* The fresh full verifier may observe later committed business
         * records. A durable cleanup fence fixes the membership/removal,
         * not the data frontier. Retain the newly verified evidence instead
         * of requiring two independently valid observations to have equal
         * commit/ParWAL cursors while other shards continue serving writes. */
        MemoryContextSwitchTo(caller);
        args[3] = datumCopy(value, false, -1);
    }
    /* Reject an old/incomplete SQL upgrade too. Only the fixed policy above
     * can supply this evidence; the public C endpoint accepts no JSON proof.
     * RELEASE cannot be authorized before this source commits its DROP
     * receipt, so the committed same-stream BEGIN spans the whole deletion. */
    if (SPI_execute_with_args(
        "SELECT $4->'cleanup_fence'->>'state'='fenced' "
        "AND $4->'cleanup_fence'->>'group_id'=$2::text "
        "AND $4->'cleanup_fence'->>'request_id'=$3::text "
        "AND $4->'cleanup_fence'->>'source_node'=current_setting('pg_raft.node_id') "
        "AND $4->'cleanup_fence'->>'generation'=$4->>'generation' "
        "AND $4->'cleanup_fence'->>'config_index'=$4->>'config_index' "
        "AND $4->'cleanup_fence'->>'config_term'=$4->>'config_term' "
        "AND ($4->'cleanup_fence'->>'begin_index')::bigint>0 "
        "AND ($4->'cleanup_fence'->>'release_index')::bigint=0",
        4, types, args, NULL, false, 1) != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "retired replica cleanup fence verifier returned no result");
    {
        Datum valid = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        if (isnull || !DatumGetBool(valid))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                errmsg("retired replica cleanup has no matching committed data-group fence"),
                errhint("Install matching native and SQL cleanup implementations and resume the original migration; preserve source storage.")));
    }
    SPI_finish();
    if (!already)
    {
        rel = table_open(relation, AccessExclusiveLock);
        if (rel->rd_rel->relkind != RELKIND_RELATION ||
            rel->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT ||
            rel->rd_rel->relfilenode != filenode)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("retired relation physical identity changed during cleanup")));
        /* Removal is already durable; disabling replay remains safe if this
         * PG transaction aborts. Do not wait while holding a worker's lock. */
        (void) DirectFunctionCall1(pg_partdist_replay_disable, ObjectIdGetDatum(relation));
        if (!ShardReplayRetirementIdle(relation))
        {
            table_close(rel, NoLock);
            answer = psprintf("{\"state\":\"replay_draining\",\"group_id\":%lld,\"local_oid\":%u,\"source_storage_retained\":true}",
                              (long long) PG_GETARG_INT64(1), relation);
            PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(answer)));
        }
        retired_storage_write(relation,filenode,PG_GETARG_INT64(1),PG_GETARG_UUID_P(2));
#ifdef SHARDPG_FAULT_TESTING
        if (cleanup_test_fault==1) elog(ERROR,"test-only failure after retired replay fence, before relation drop");
#endif
        toast = rel->rd_rel->reltoastrelid;
        table_close(rel, NoLock);
        PG_TRY();
        {
            retirement_heap = relation;
            retirement_toast = toast;
            ObjectAddressSet(object, RelationRelationId, relation);
            /* RESTRICT prevents this operation from deleting unrelated user
             * dependencies. No Citus routing or remote table DDL is issued. */
            performDeletion(&object, DROP_RESTRICT, 0);
            ShardClogRememberDrop(relation);
#ifdef SHARDPG_FAULT_TESTING
            if (cleanup_test_fault==2) elog(ERROR,"test-only failure after retired relation drop, before receipt");
#endif
        }
        PG_FINALLY();
        {
            retirement_heap = retirement_toast = InvalidOid;
        }
        PG_END_TRY();
        CommandCounterIncrement();
        if (SPI_connect() != SPI_OK_CONNECT) elog(ERROR, "cannot record replica cleanup");
        if (SPI_execute_with_args(
            "INSERT INTO partdist.replica_cleanup_receipt(group_id,removal_request,operation_key,local_oid,relfilenode,local_incarnation,evidence) "
            "SELECT $2,$3,$1,i.local_oid,i.relfilenode,partdist.pg_raft_local_incarnation_status($2),$4 "
            "FROM partdist.shard_identity i WHERE i.global_shard_id=$2",
            4, types, args, NULL, false, 0) != SPI_OK_INSERT || SPI_processed != 1)
            elog(ERROR, "cannot atomically record the retired physical identity");
        if (SPI_execute_with_args("DELETE FROM partdist.follower_partition_map WHERE global_shard_id=$2",
                                  3, types, args, NULL, false, 0) != SPI_OK_DELETE ||
            SPI_execute_with_args("DELETE FROM partdist.shard_identity WHERE global_shard_id=$2",
                                  3, types, args, NULL, false, 0) != SPI_OK_DELETE || SPI_processed != 1)
            elog(ERROR, "cannot remove retired replica catalog mappings");
        /* Remove the local discovery projection only after independent RLI
         * retirement. Retain raft_log/RDL, hardstate and authorization history;
         * deleting a SQL discovery row is never the retirement operation. */
        if (SPI_execute_with_args("DELETE FROM partdist.raft_group WHERE group_id=$2",
                                  3, types, args, NULL, false, 0) != SPI_OK_DELETE)
            elog(ERROR, "cannot remove retired replica discovery projection");
        SPI_finish();
#ifdef SHARDPG_FAULT_TESTING
        if (cleanup_test_fault==3) elog(ERROR,"test-only failure after cleanup receipt, before PG commit");
#endif
    }
    else if (PartDistVerifiedRetiredArchive((uint64)PG_GETARG_INT64(1), PG_GETARG_UUID_P(2)) != relation)
        ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),
                       errmsg("completed cleanup lost its matching receipt, storage identity or durable replay fence")));
    /* Keep the slot's physical flush protection until PG commits the DROP.
     * The durable receipt makes a lost-reply retry perform the same release. */
    retirement_pending_forget = relation;
    answer = psprintf("{\"state\":\"source_cleaned\",\"group_id\":%lld,\"local_oid\":%u,"
                      "\"already_cleaned\":%s,\"consensus_history_retained\":true,\"archival_parwal_retained\":true}",
                      (long long) PG_GETARG_INT64(1), relation, already ? "true" : "false");
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(answer)));
}

static void
schema_guard_relation(RangeVar *rv, bool index)
{
    Oid relation;
    ReplaySchema schema;
    if (!rv) return;
    relation=RangeVarGetRelid(rv,NoLock,true);
    if (!OidIsValid(relation)) return;
    if (index || get_rel_relkind(relation)==RELKIND_INDEX ||
        get_rel_relkind(relation)==RELKIND_PARTITIONED_INDEX)
        relation=IndexGetRelation(relation,true);
    if (OidIsValid(relation) && schema_read(relation,&schema))
        ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
            errmsg("relation %u has an immutable physical replica schema",relation),
            errhint("Use a verified schema migration or replica retirement before changing storage, index layout or deleting this replica. The fixed table-activation operation only removes its own write fences.")));
}

static void
schema_guard_scope(const char *namespace_name)
{
    Oid namespace=InvalidOid;
    Relation catalog;
    TableScanDesc scan;
    HeapTuple tuple;
    ReplaySchema schema;
    if (namespace_name)
    {
        namespace=get_namespace_oid(namespace_name,true);
        if (!OidIsValid(namespace)) return;
    }
    catalog=table_open(RelationRelationId,AccessShareLock);
    scan=table_beginscan(catalog,GetLatestSnapshot(),0,NULL);
    while ((tuple=heap_getnext(scan,ForwardScanDirection))!=NULL)
    {
        Form_pg_class c=(Form_pg_class)GETSTRUCT(tuple);
        if (c->relkind==RELKIND_RELATION &&
            (!OidIsValid(namespace) || c->relnamespace==namespace) && schema_read(c->oid,&schema))
            ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                errmsg("storage mutation scope includes immutable replica relation %u",c->oid),
                errhint("Name an unrelated object, or complete verified schema migration or replica retirement before changing this storage.")));
    }
    table_endscan(scan);
    table_close(catalog,AccessShareLock);
}

void
PartDistReplaySchemaUtilityGuard(Node *stmt)
{
    ListCell *cell;
    if (!stmt || ShardpgActivationUtilityAllowed(stmt)) return;
    if (IsA(stmt,AlterTableStmt))
        schema_guard_relation(((AlterTableStmt *)stmt)->relation,false);
    else if (IsA(stmt,IndexStmt))
        schema_guard_relation(((IndexStmt *)stmt)->relation,false);
    else if (IsA(stmt,ClusterStmt))
    {
        if (((ClusterStmt *)stmt)->relation)
            schema_guard_relation(((ClusterStmt *)stmt)->relation,false);
        else schema_guard_scope(NULL);
    }
    else if (IsA(stmt,ReindexStmt))
    {
        ReindexStmt *reindex=(ReindexStmt *)stmt;
        if (reindex->relation)
            schema_guard_relation(reindex->relation,reindex->kind==REINDEX_OBJECT_INDEX);
        else
            schema_guard_scope(reindex->kind==REINDEX_OBJECT_SCHEMA ? reindex->name : NULL);
    }
    else if (IsA(stmt,TruncateStmt))
    {
        foreach(cell,((TruncateStmt *)stmt)->relations)
            schema_guard_relation(lfirst_node(RangeVar,cell),false);
    }
    else if (IsA(stmt,DropStmt))
    {
        DropStmt *drop=(DropStmt *)stmt;
        if (drop->removeType==OBJECT_TABLE || drop->removeType==OBJECT_INDEX)
            foreach(cell,drop->objects)
                schema_guard_relation(makeRangeVarFromNameList((List *)lfirst(cell)),drop->removeType==OBJECT_INDEX);
        else if (drop->removeType==OBJECT_SCHEMA)
        {
            /* Reject before dependency traversal takes AccessExclusiveLock on
             * unrelated extension objects. Waiting for the OAT_DROP fallback
             * can deadlock with a replay worker reading those objects. Keep
             * the object hook as protection for implicit dependencies too. */
            foreach(cell,drop->objects)
                schema_guard_scope(strVal(lfirst(cell)));
        }
    }
}

PG_FUNCTION_INFO_V1(pg_partdist_prepare_replay_schema);
Datum
pg_partdist_prepare_replay_schema(PG_FUNCTION_ARGS)
{
    Oid relation=PG_GETARG_OID(0);
    ReplaySchema wanted, old;
    Relation rel;
    TupleDesc desc;
    HeapTuple catalog;
    BlockNumber block, blocks;
    char path[MAXPGPATH], tmp[MAXPGPATH];
    int i,fd;
    if (!superuser() || IsTransactionBlock() || IsSubTransaction() ||
        TransactionIdIsValid(GetTopTransactionIdIfAny()))
        ereport(ERROR,(errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),errmsg("replay schema preparation requires standalone committed catalog state")));
    if (!ShardStorageTryTransactionWriteLock(relation))
        ereport(ERROR,(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                       errmsg("replay schema storage is reserved by an in-flight creation")));
    rel=table_open(relation,ShareLock);
    if (rel->rd_rel->relkind!=RELKIND_RELATION || rel->rd_rel->relpersistence!=RELPERSISTENCE_PERMANENT)
        ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("replay schema requires a permanent ordinary heap")));
    catalog=SearchSysCache1(RELOID,ObjectIdGetDatum(relation));
    if (!HeapTupleIsValid(catalog) || TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetRawXmin(catalog->t_data)))
        ereport(ERROR,(errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),errmsg("replay relation catalog change is not committed")));
    ReleaseSysCache(catalog);
    MemSet(&wanted,0,sizeof(wanted));
    wanted.magic=REPLAY_SCHEMA_MAGIC; wanted.version=REPLAY_SCHEMA_VERSION;
    wanted.system_identifier=GetSystemIdentifier(); wanted.relation=relation;
    wanted.toast=rel->rd_rel->reltoastrelid; wanted.heap=rel->rd_locator;
    desc=RelationGetDescr(rel); wanted.natts=desc->natts;
    if (!wanted.natts || wanted.natts>MaxTupleAttributeNumber)
        ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("replay schema has an unsupported column count")));
    for (i=0;i<desc->natts;i++)
    {
        Form_pg_attribute a=TupleDescAttr(desc,i);
        if (a->attisdropped || a->atthasmissing || (a->attlen<1 && a->attlen!=-1))
            ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("replay schema does not support dropped or missing-value columns")));
        wanted.attrs[i].len=a->attlen; wanted.attrs[i].align=a->attalign;
        wanted.attrs[i].byval=a->attbyval; wanted.attrs[i].type=a->atttypid;
    }
    { pg_crc32c crc; INIT_CRC32C(crc); COMP_CRC32C(crc,&wanted,sizeof(wanted)); FIN_CRC32C(crc); wanted.crc=crc; }
    if (schema_read(relation,&old))
    {
        if (memcmp(&wanted,&old,sizeof(wanted)))
            ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                          errmsg("existing replay tuple schema differs from committed local catalog"),
                          errhint("Use a versioned schema migration; never overwrite an existing tuple-layout manifest.")));
        /* A prior rename may have succeeded while directory fsync failed.
         * Existence/visibility cannot substitute for the retry's durability. */
        schema_sync(relation);
        table_close(rel,NoLock);
        PG_RETURN_BOOL(true);
    }
    /* A read-only audit is required to upgrade a pre-manifest replica. */
    blocks=RelationGetNumberOfBlocks(rel);
    for (block=0;block<blocks;block++)
    {
        Buffer buffer=ReadBuffer(rel,block);
        LockBuffer(buffer,BUFFER_LOCK_SHARE);
        (void)schema_page(BufferGetPage(buffer),desc,wanted.toast,InvalidBuffer);
        UnlockReleaseBuffer(buffer);
        CHECK_FOR_INTERRUPTS();
    }
    InitPartitionWALDirectory(relation);
    schema_path(path,relation);
    snprintf(tmp,sizeof(tmp),"%s.tmp.%d.%lld",path,MyProcPid,(long long)GetCurrentTimestamp());
    fd=OpenTransientFile(tmp,O_WRONLY|O_CREAT|O_EXCL|PG_BINARY);
    if (fd<0) ereport(ERROR,(errcode_for_file_access(),errmsg("cannot create replay tuple schema: %m")));
    if (write(fd,&wanted,sizeof(wanted))!=sizeof(wanted) || ShardDurableSyncFd(fd)!=0)
    {
        int save_errno=errno; CloseTransientFile(fd); errno=save_errno;
        ereport(ERROR,(errcode_for_file_access(),errmsg("cannot persist replay tuple schema: %m")));
    }
    if (CloseTransientFile(fd)!=0 || rename(tmp,path)!=0)
        ereport(ERROR,(errcode_for_file_access(),errmsg("cannot publish replay tuple schema: %m")));
    schema_sync(relation);
    table_close(rel,NoLock);
    PG_RETURN_BOOL(true);
}

void
PartDistReplayRemapToast(Oid shard, const RelFileLocator *local_heap, const DecodedXLogRecord *record)
{
    ReplaySchema schema;
    TupleDesc desc=NULL;
    int id;
    for (id=0;id<=record->max_block_id;id++)
    {
        const DecodedBkpBlock *block=&record->blocks[id];
        Buffer buffer;
        Page page;
        OffsetNumber off;
        bool external=false;
        if (!block->in_use || block->forknum!=MAIN_FORKNUM ||
            !RelFileLocatorEquals(block->rlocator,*local_heap)) continue;
        buffer=ReadBufferWithoutRelcache(block->rlocator,MAIN_FORKNUM,block->blkno,RBM_NORMAL,NULL,true);
        LockBuffer(buffer,BUFFER_LOCK_EXCLUSIVE);
        page=BufferGetPage(buffer);
        if (!PageIsNew(page))
            for (off=FirstOffsetNumber;off<=PageGetMaxOffsetNumber(page);off++)
            {
                ItemId item=PageGetItemId(page,off);
                if (ItemIdIsNormal(item) && ItemIdGetLength(item)>=SizeofHeapTupleHeader &&
                    (((HeapTupleHeader)PageGetItem(page,item))->t_infomask & HEAP_HASEXTERNAL))
                    external=true;
            }
        if (external)
        {
            if (!desc)
            {
                if (!schema_read(shard,&schema) || !RelFileLocatorEquals(schema.heap,*local_heap))
                    ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("external tuple replay requires the matching durable local schema manifest"),
                        errhint("Prepare and verify this replica schema before importing its baseline; no replay checkpoint was advanced.")));
                desc=schema_descriptor(&schema);
            }
            (void)schema_page(page,desc,schema.toast,buffer);
        }
        UnlockReleaseBuffer(buffer);
    }
    if (desc) FreeTupleDesc(desc);
}
