/*
 * Empty SHARD KEY schema publication. The physical relation is ordinary PG
 * state until its committed receipt is consumed by data-group admission.
 * No ParWAL registration, fileset publication or Raft vote occurs here.
 *
 * A backend-private utility scope publishes each exact Citus task in shmem.
 * The worker obtains it over an authenticated coordinator connection, checks
 * both native database identities, and commits a physical creation receipt
 * in the SAME native PG transaction as CREATE. Citus owns that transaction's
 * original 2PC/recovery. An aborted/expired source cannot issue another grant.
 */
#include "postgres.h"
#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/statvfs.h>
#include <unistd.h>

#include "access/htup_details.h"
#include "access/table.h"
#include "access/tableam.h"
#include "access/transam.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "access/xloginsert.h"
#include "access/xlogrecovery.h"
#include "access/xlog_internal.h"
#include "catalog/namespace.h"
#include "catalog/pg_am_d.h"
#include "catalog/pg_class.h"
#include "catalog/pg_namespace_d.h"
#include "catalog/pg_type_d.h"
#include "catalog/pg_control.h"
#include "common/controldata_utils.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "libpq-fe.h"
#include "libpq/hba.h"
#include "libpq/libpq-be.h"
#include "mb/pg_wchar.h"
#include "miscadmin.h"
#include "parser/parser.h"
#include "port/pg_crc32c.h"
#include "postmaster/bgwriter.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "storage/shmem.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/json.h"
#include "utils/jsonb.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/snapmgr.h"
#include "utils/syscache.h"
#include "utils/uuid.h"
#include "utils/xid8.h"

#include "partwal_sync.h"
#include "demux_worker.h"
#include "shard_durable_io.h"
#include "shard_managed_database.h"
#include "shard_recovery_fence.h"
#include "shard_schema_create.h"
#include "shard_initial_storage.h"
#include "shard_fileset.h"
#include "shard_storage_guard.h"
#include "partwal_pristine.h"
#include "shard_native_storage.h"
#include "replay_schema.h"
#include "partition_wal_writer.h"

#define SCHEMA_TASK_SLOTS 128
#define SCHEMA_TASK_BYTES 32768

extern Datum pg_partdist_partwal_initialize_pristine(PG_FUNCTION_ARGS);
extern Datum pg_partdist_prepare_replay_schema(PG_FUNCTION_ARGS);
extern Datum pg_partdist_replay_schema_ready(PG_FUNCTION_ARGS);

typedef struct SchemaTaskSlot
{
    int pid;
    int procno;
    LocalTransactionId lxid;
    Oid database;
    Oid role;
    pg_uuid_t request;
    char frame[SCHEMA_TASK_BYTES];
} SchemaTaskSlot;

typedef struct SchemaTaskRegistry
{
    SchemaTaskSlot slots[SCHEMA_TASK_SLOTS];
} SchemaTaskRegistry;

typedef struct SchemaWorker
{
    pg_uuid_t request;
    char *frame;
    char schema[NAMEDATALEN];
    char name[NAMEDATALEN];
    List *metadata_commands;
    uint64 shard;
    Oid relid;
    RelFileLocator locator;
    bool observed;
    bool finished;
    struct SchemaWorker *next;
} SchemaWorker;

static SchemaTaskRegistry *registry;
static bool source_started;
static Oid source_relation;
static TransactionId source_xid;
static SchemaWorker *worker;
static SchemaWorker *finished;
static bool internal_catalog_write;
static Oid initial_checkpoint_relation;
static RelFileNumber initial_checkpoint_file;
static bool initial_checkpoint_borrowed;
static bool native_startup_was_clean;
static bool native_startup_was_interrupted;
static TimeLineID native_startup_timeline;
static XLogRecPtr native_startup_redo;
static void native_observe_startup(void);
static uint64 native_startup_system_identifier;

/* The native initializer has already checked the complete allocation,
 * schema, pristine directory and storage fence before ParWALCtl is taken.
 * These callbacks perform only bounded backend-local checks under that lock. */
static bool
initial_checkpoint_begin(Oid relation, RelFileNumber *file)
{
    if (!OidIsValid(initial_checkpoint_relation) || initial_checkpoint_borrowed ||
        relation != initial_checkpoint_relation || !RelFileNumberIsValid(initial_checkpoint_file))
        return false;
    initial_checkpoint_borrowed = true;
    *file = initial_checkpoint_file;
    return true;
}

static void
initial_checkpoint_end(void)
{
    initial_checkpoint_borrowed = false;
}

static PartWALPristineProviderV1 initial_checkpoint_provider =
    {1, sizeof(PartWALPristineProviderV1), initial_checkpoint_begin, initial_checkpoint_end};

typedef struct InitialSchemaStorageFile
{
    uint32 magic, version;
    ShardManagedDatabaseProofV1 database;
    uint64 group, generation, allocation_index, allocation_term, creation_xid;
    pg_uuid_t allocation, creation;
    ShardFileSet fileset;
    pg_crc32c checksum;
} InitialSchemaStorageFile;

static LWLock *
registry_lock(void)
{
    return &GetNamedLWLockTranche("shardpg_schema_tasks")[0].lock;
}

void
ShardSchemaCreateShmemRequest(void)
{
    RequestAddinShmemSpace(MAXALIGN(sizeof(SchemaTaskRegistry)));
    RequestNamedLWLockTranche("shardpg_schema_tasks", 1);
}

void
ShardSchemaCreateShmemStartup(void)
{
    bool found;
    LWLockAcquire(AddinShmemInitLock, LW_EXCLUSIVE);
    registry = ShmemInitStruct("ShardPG schema tasks v1", sizeof(*registry), &found);
    if (!found) memset(registry, 0, sizeof(*registry));
    LWLockRelease(AddinShmemInitLock);
    if (!IsUnderPostmaster) native_observe_startup();
}

static bool
local_database(ShardManagedDatabaseProofV1 *proof)
{
    typedef int (*Provider)(Oid, ShardManagedDatabaseProofV1 *);
    void **slot = find_rendezvous_variable("partdist_verified_citus_database_state_v1");
    memset(proof, 0, sizeof(*proof));
    return *slot && ((Provider)*slot)(MyDatabaseId, proof) == 1 &&
        proof->database_oid == MyDatabaseId &&
        proof->system_identifier == GetSystemIdentifier() &&
        proof->control_index && proof->control_term && proof->node_id;
}

static void
require_clean_scope(void)
{
    if (!enableFsync || PartWALTouchedCount() || IsSubTransaction() ||
        strcmp(GetConfigOption("full_page_writes", false, false), "on"))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("empty schema publication cannot contain managed data work")));
    ShardDurablePinTransaction();
}

static void
require_authenticated_role(void)
{
    if (!superuser() || !MyProcPort || !MyClientConnectionInfo.authn_id ||
        GetUserId() != GetSessionUserId() ||
        MyClientConnectionInfo.auth_method != uaSCRAM ||
        strcmp(MyClientConnectionInfo.authn_id,
               GetUserNameFromId(GetSessionUserId(), false)))
        ereport(ERROR, (errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
                        errmsg("schema task requires the registered SCRAM service login")));
}

void
ShardSchemaCreateBegin(Oid relation)
{
    HeapTuple tuple;
    Form_pg_class row;
    ShardManagedDatabaseProofV1 proof;

    if (!registry || source_relation || worker || finished || !superuser() ||
        IsTransactionBlock() || !local_database(&proof) ||
        proof.node_id != (uint32)pg_strtoint32(GetConfigOption("pg_raft.coordinator_node_id", false, false)) ||
        !ShardRecoveryTryEnterTransaction())
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("new schema publication requires the recovered coordinator utility context"),
                        errhint("Use a standalone CREATE TABLE ... SHARD KEY on the coordinator with matching preloaded modules.")));
    require_clean_scope();
    if (!OidIsValid(relation))
    {
        if (source_started || TransactionIdIsValid(GetTopTransactionIdIfAny()))
            elog(ERROR, "empty schema scope requires the original fresh utility transaction");
        source_xid = GetTopTransactionId();
        source_started = true;
        (void)set_config_option("synchronous_commit", "on", PGC_USERSET,
                                PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
        return;
    }
    if (!source_started || GetTopTransactionIdIfAny() != source_xid)
        elog(ERROR, "new logical relation is outside its original schema utility transaction");
    tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relation));
    if (!HeapTupleIsValid(tuple)) elog(ERROR, "new logical relation disappeared");
    row = (Form_pg_class) GETSTRUCT(tuple);
    if (row->relkind != RELKIND_RELATION || row->relpersistence != RELPERSISTENCE_PERMANENT ||
        row->relam != HEAP_TABLE_AM_OID ||
        !TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetRawXmin(tuple->t_data)))
        ereport(ERROR, (errmsg("schema publication requires this transaction's new permanent heap")));
    ReleaseSysCache(tuple);
    source_relation = relation;
    source_xid = GetTopTransactionId();
    (void)set_config_option("synchronous_commit", "on", PGC_USERSET,
                            PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
}

static char *
spi_scalar(const char *query)
{
    char *answer = NULL;
    MemoryContext caller = CurrentMemoryContext;
    bool pushed = false;
    if (SPI_connect() != SPI_OK_CONNECT) elog(ERROR, "schema task cannot connect SPI");
    PG_TRY();
    {
        if (!ActiveSnapshotSet())
        {
            PushActiveSnapshot(GetTransactionSnapshot());
            pushed = true;
        }
        if (SPI_execute(query, true, 2) != SPI_OK_SELECT || SPI_processed != 1)
            ereport(ERROR, (errmsg("schema task does not have one verified endpoint")));
        answer = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
        if (answer) answer = MemoryContextStrdup(caller, answer);
    }
    PG_FINALLY();
    {
        if (pushed) PopActiveSnapshot();
        SPI_finish();
    }
    PG_END_TRY();
    if (!answer) elog(ERROR, "schema task endpoint proof is missing");
    return answer;
}

static char *
json_string(Jsonb *json, const char *key)
{
    JsonbValue k, *v;
    k.type = jbvString; k.val.string.val = (char *) key;
    k.val.string.len = strlen(key);
    v = findJsonbValueFromContainer(&json->root, JB_FOBJECT, &k);
    if (v && v->type == jbvNumeric)
        return DatumGetCString(DirectFunctionCall1(numeric_out, NumericGetDatum(v->val.numeric)));
    if (!v || v->type != jbvString)
        ereport(ERROR, (errmsg("schema task field %s is missing", key)));
    return pnstrdup(v->val.string.val, v->val.string.len);
}

static uint64
json_u64(Jsonb *json, const char *key)
{
    char *text = json_string(json, key), *end;
    uint64 value;
    errno = 0;
    if (!text[0] || text[0] < '1' || text[0] > '9')
        elog(ERROR, "invalid positive schema identity field %s", key);
    value = strtou64(text, &end, 10);
    if (errno || *end || !value) elog(ERROR, "invalid schema identity field %s", key);
    return value;
}

bool
ShardSchemaCreateTask(Oid relation, uint64 shard, uint32 group, List **commands)
{
    ShardManagedDatabaseProofV1 proof;
    StringInfoData q, frame;
    pg_uuid_t request;
    char *uuid, *endpoint, *binding, *schema, *name, *suffix, *role;
    char *cluster, *database, *incarnation;
    Jsonb *target;
    ListCell *lc;
    int slot = -1, i;

    if (!source_relation) return false;
    require_clean_scope();
    if (relation != source_relation || GetTopTransactionIdIfAny() != source_xid ||
        !shard || !group || !commands || *commands == NIL || !local_database(&proof) ||
        !ShardRecoveryTransactionHeld())
        ereport(ERROR, (errmsg("Citus creation task is outside its original empty DDL scope")));
    /* Endpoint selection uses the actual Citus task group, then obtains the
     * remote native identity. Neither a SQL node-map row nor an address is
     * itself authorization for physical creation. */
    initStringInfo(&q);
    appendStringInfo(&q,
        "SELECT partdist.addr_exec(nodename,nodeport,"
        "'SELECT partdist.pg_raft_recovery_database_binding()::text') "
        "FROM pg_catalog.pg_dist_node WHERE groupid=%u AND noderole='primary' AND isactive", group);
    endpoint = spi_scalar(q.data);
    target = DatumGetJsonbP(DirectFunctionCall1(jsonb_in, CStringGetDatum(endpoint)));
    binding = json_string(target, "database");
    database = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&proof.database)));
    cluster = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&proof.cluster)));
    incarnation = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&proof.node_incarnation)));
    if (strcmp(binding, database) || strcmp(json_string(target, "cluster"), cluster))
        ereport(ERROR, (errmsg("Citus target belongs to a different native database identity")));
    if (!pg_strong_random(request.data, sizeof(request.data))) elog(ERROR, "schema request allocation failed");
    request.data[6] = (request.data[6] & 0x0f) | 0x40;
    request.data[8] = (request.data[8] & 0x3f) | 0x80;
    uuid = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&request)));
    schema = get_namespace_name(get_rel_namespace(relation));
    name = get_rel_name(relation);
    suffix = psprintf("_" UINT64_FORMAT, shard);
    name = psprintf("%.*s%s", pg_mbcliplen(name, strlen(name), NAMEDATALEN - 1 - strlen(suffix)), name, suffix);
    role = GetUserNameFromId(GetSessionUserId(), false);
    initStringInfo(&frame);
    appendStringInfo(&frame, "{\"version\":1,\"request\":\"%s\",\"source_node\":\"%u\","
                     "\"source_system_identifier\":\"" UINT64_FORMAT "\",\"source_incarnation\":\"%s\","
                     "\"cluster_uuid\":\"%s\",\"database_uuid\":\"%s\",\"source_xid\":\"%u\","
                     "\"shard\":\"" UINT64_FORMAT "\",\"target\":%s,\"role\":",
                     uuid, proof.node_id, proof.system_identifier, incarnation, cluster, database,
                     source_xid, shard, endpoint);
    escape_json(&frame, role);
    appendStringInfoString(&frame, ",\"schema\":"); escape_json(&frame, schema);
    appendStringInfoString(&frame, ",\"relation\":"); escape_json(&frame, name);
    appendStringInfoString(&frame, ",\"commands\":[");
    foreach(lc, *commands)
    {
        if (lc != list_head(*commands)) appendStringInfoChar(&frame, ',');
        escape_json(&frame, (char *)lfirst(lc));
    }
    appendStringInfoString(&frame, "]}");
    if (frame.len >= SCHEMA_TASK_BYTES)
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                        errmsg("empty schema task exceeds %d bytes", SCHEMA_TASK_BYTES - 1)));
    LWLockAcquire(registry_lock(), LW_EXCLUSIVE);
    for (i = 0; i < SCHEMA_TASK_SLOTS; ++i)
        if (!registry->slots[i].pid || !BackendPidGetProc(registry->slots[i].pid))
        { slot = i; break; }
    if (slot >= 0)
    {
        SchemaTaskSlot *entry = &registry->slots[slot];
        memset(entry, 0, sizeof(*entry));
        entry->pid = MyProcPid; entry->procno = MyProc->pgprocno;
        entry->lxid = MyProc->lxid; entry->database = MyDatabaseId;
        entry->role = GetSessionUserId(); entry->request = request;
        memcpy(entry->frame, frame.data, frame.len + 1);
    }
    LWLockRelease(registry_lock());
    if (slot < 0)
        ereport(ERROR, (errcode(ERRCODE_CONFIGURATION_LIMIT_EXCEEDED),
                        errmsg("all %d empty schema authorization slots are in use", SCHEMA_TASK_SLOTS),
                        errhint("Wait for current CREATE transactions and retry; no task was sent.")));
    *commands = lcons(psprintf("SELECT partdist.schema_create_begin('%s'::uuid)", uuid), *commands);
    *commands = lappend(*commands, psprintf("SELECT partdist.schema_create_finish('%s'::uuid)", uuid));
    return true;
}

PG_FUNCTION_INFO_V1(partdist_schema_create_grant);
Datum
partdist_schema_create_grant(PG_FUNCTION_ARGS)
{
    pg_uuid_t *request = PG_GETARG_UUID_P(0);
    ShardManagedDatabaseProofV1 proof;
    char *frame = NULL;
    int i;
    require_authenticated_role();
    if (!registry || !local_database(&proof) ||
        proof.node_id != (uint32)pg_strtoint32(GetConfigOption("pg_raft.coordinator_node_id", false, false)))
        ereport(ERROR, (errmsg("schema grant requires the native coordinator identity")));
    frame = palloc(SCHEMA_TASK_BYTES);
    frame[0] = '\0';
    LWLockAcquire(registry_lock(), LW_SHARED);
    for (i = 0; i < SCHEMA_TASK_SLOTS; ++i)
    {
        SchemaTaskSlot *entry = &registry->slots[i];
        PGPROC *owner;
        if (!entry->pid || entry->database != MyDatabaseId || entry->role != GetSessionUserId() ||
            memcmp(&entry->request, request, sizeof(*request))) continue;
        owner = BackendPidGetProc(entry->pid);
        if (owner && owner->pgprocno == entry->procno && owner->lxid == entry->lxid)
            memcpy(frame, entry->frame, SCHEMA_TASK_BYTES);
        break;
    }
    LWLockRelease(registry_lock());
    if (!frame[0])
        ereport(ERROR, (errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
                        errmsg("original empty schema request is absent or its producer has ended"),
                        errhint("Do not replay a physical CREATE from an expired request. Resolve the original native Citus transaction first.")));
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(frame)));
}

static char *
fetch_grant(const pg_uuid_t *request)
{
    const char *base = GetConfigOption("pg_partdist.tso_conninfo", false, false);
    const char *keys[] = {"dbname", "connect_timeout", "options", NULL};
    const char *values[] = {base, "5", "-c statement_timeout=10000", NULL};
    PGconn *conn;
    PGresult *result;
    char *answer = NULL;
    char *uuid = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(request)));
    const char *parameters[] = {uuid};
    if (!base || !base[0]) elog(ERROR, "schema task coordinator connection is not configured");
    conn = PQconnectdbParams(keys, values, 1);
    if (PQstatus(conn) != CONNECTION_OK)
    {
        PQfinish(conn);
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("schema task cannot authenticate its coordinator"),
                        errhint("Check pg_partdist.tso_conninfo, SCRAM credentials and coordinator reachability.")));
    }
    result = PQexecParams(conn, "SELECT partdist.schema_create_grant($1::uuid)::text", 1, NULL, parameters, NULL, NULL, 0);
    if (PQresultStatus(result) == PGRES_TUPLES_OK && PQntuples(result) == 1 && !PQgetisnull(result, 0, 0))
        answer = pstrdup(PQgetvalue(result, 0, 0));
    PQclear(result); PQfinish(conn);
    if (!answer)
        ereport(ERROR, (errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
                        errmsg("coordinator did not authorize this original schema task")));
    return answer;
}

/* Citus publishes the new logical table's MX metadata on the same original
 * worker connection after creating its physical placement. Authorize those
 * exact original DDL bodies as well, rather than granting arbitrary utility
 * access or rejecting legitimate metadata publication. */
static List *
schema_metadata_commands(Jsonb *frame)
{
    JsonbValue key, *array, value;
    JsonbIterator *iterator;
    JsonbIteratorToken token;
    List *commands = NIL;
    key.type = jbvString; key.val.string.val = "commands"; key.val.string.len = 8;
    array = findJsonbValueFromContainer(&frame->root, JB_FOBJECT, &key);
    if (!array || array->type != jbvBinary || !JsonContainerIsArray(array->val.binary.data))
        elog(ERROR, "schema task has no complete original command list");
    iterator = JsonbIteratorInit(array->val.binary.data);
    while ((token = JsonbIteratorNext(&iterator, &value, true)) != WJB_DONE)
    {
        List *parsed, *ddl;
        RawStmt *raw;
        SelectStmt *select;
        ResTarget *result;
        FuncCall *function;
        A_Const *body;
        if (token != WJB_ELEM) continue;
        if (value.type != jbvString) elog(ERROR, "invalid original schema task command");
        parsed = raw_parser(pnstrdup(value.val.string.val, value.val.string.len), RAW_PARSE_DEFAULT);
        if (list_length(parsed) != 1) elog(ERROR, "schema task command is not one original statement");
        raw = linitial_node(RawStmt, parsed);
        if (!IsA(raw->stmt, SelectStmt)) elog(ERROR, "schema task command is not a Citus DDL application");
        select = (SelectStmt *) raw->stmt;
        if (list_length(select->targetList) != 1) elog(ERROR, "schema task has an invalid DDL result list");
        result = linitial_node(ResTarget, select->targetList);
        if (!IsA(result->val, FuncCall)) elog(ERROR, "schema task command is not a Citus DDL function");
        function = (FuncCall *) result->val;
        if (strcmp(strVal(llast(function->funcname)), "worker_apply_shard_ddl_command") ||
            (list_length(function->args) != 2 && list_length(function->args) != 3) ||
            !IsA(llast(function->args), A_Const))
            ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                            errmsg("empty schema authorization does not support this Citus creation command")));
        body = llast_node(A_Const, function->args);
        if (body->isnull || !IsA(&body->val, String)) elog(ERROR, "schema DDL body is not a literal");
        ddl = raw_parser(strVal(&body->val), RAW_PARSE_DEFAULT);
        if (list_length(ddl) != 1) elog(ERROR, "schema task DDL body is not a single statement");
        commands = lappend(commands, copyObject(linitial_node(RawStmt, ddl)->stmt));
    }
    if (commands == NIL) elog(ERROR, "schema task command list is empty");
    return commands;
}

PG_FUNCTION_INFO_V1(partdist_schema_create_begin);
Datum
partdist_schema_create_begin(PG_FUNCTION_ARGS)
{
    pg_uuid_t *request = PG_GETARG_UUID_P(0);
    ShardManagedDatabaseProofV1 proof;
    char *frame, *uuid, *name, *schema, *cluster, *database, *incarnation;
    Jsonb *json, *target;
    JsonbValue key, *value;
    SchemaWorker *item;
    require_authenticated_role();
    require_clean_scope();
    if (source_started || worker || !local_database(&proof) || !ShardRecoveryTryEnterTransaction())
        ereport(ERROR, (errmsg("schema worker is not ready for a new native creation task")));
    frame = fetch_grant(request);
    json = DatumGetJsonbP(DirectFunctionCall1(jsonb_in, CStringGetDatum(frame)));
    key.type = jbvString; key.val.string.val = "target"; key.val.string.len = 6;
    value = findJsonbValueFromContainer(&json->root, JB_FOBJECT, &key);
    if (!value || value->type != jbvBinary) elog(ERROR, "schema target identity is missing");
    target = JsonbValueToJsonb(value);
    uuid = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(request)));
    cluster = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&proof.cluster)));
    database = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&proof.database)));
    incarnation = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&proof.node_incarnation)));
    if (strcmp(json_string(json, "request"), uuid) ||
        strcmp(json_string(json, "role"), GetUserNameFromId(GetSessionUserId(), false)) ||
        strcmp(json_string(json, "cluster_uuid"), cluster) ||
        strcmp(json_string(json, "database_uuid"), database) ||
        json_u64(json, "source_node") !=
            (uint32)pg_strtoint32(GetConfigOption("pg_raft.coordinator_node_id", false, false)) ||
        strcmp(json_string(target, "cluster"), cluster) ||
        strcmp(json_string(target, "database"), database) ||
        strcmp(json_string(target, "node_incarnation"), incarnation) ||
        strcmp(json_string(target, "request"), DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&proof.request)))) ||
        json_u64(target, "control_index") != proof.control_index ||
        json_u64(target, "control_term") != proof.control_term ||
        json_u64(target, "node_id") != proof.node_id ||
        json_u64(target, "system_identifier") != proof.system_identifier ||
        json_u64(target, "database_oid") != MyDatabaseId)
        ereport(ERROR, (errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION), errmsg("schema task native endpoint identity mismatch")));
    schema = json_string(json, "schema"); name = json_string(json, "relation");
    if (!schema[0] || !name[0] || strlen(schema) >= NAMEDATALEN || strlen(name) >= NAMEDATALEN ||
        OidIsValid(get_relname_relid(name, get_namespace_oid(schema, false))))
        ereport(ERROR, (errmsg("schema task target is not a new physical relation")));
    for (item = finished; item; item = item->next)
        if (!memcmp(&item->request, request, sizeof(*request)))
            ereport(ERROR, (errmsg("schema task already executed in this native transaction")));
    worker = MemoryContextAllocZero(TopTransactionContext, sizeof(*worker));
    worker->request = *request;
    worker->frame = MemoryContextStrdup(TopTransactionContext, frame);
    strlcpy(worker->schema, schema, sizeof(worker->schema));
    strlcpy(worker->name, name, sizeof(worker->name));
    worker->shard = json_u64(json, "shard");
    {
        MemoryContext previous = MemoryContextSwitchTo(TopTransactionContext);
        worker->metadata_commands = schema_metadata_commands(json);
        MemoryContextSwitchTo(previous);
    }
    (void)set_config_option("synchronous_commit", "on", PGC_USERSET,
                            PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
    PG_RETURN_VOID();
}

void
ShardSchemaCreatePrecreate(Relation relation)
{
    if (!worker) return;
    if (relation->rd_rel->relkind == RELKIND_INDEX) return;
    if (worker->relid && relation->rd_rel->relkind == RELKIND_TOASTVALUE &&
        RelationGetNamespace(relation) == PG_TOAST_NAMESPACE &&
        !strcmp(RelationGetRelationName(relation), psprintf("pg_toast_%u", worker->relid)))
        return;
    if (worker->relid || relation->rd_rel->relkind != RELKIND_RELATION ||
        relation->rd_rel->relam != HEAP_TABLE_AM_OID ||
        relation->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT ||
        strcmp(get_namespace_name(RelationGetNamespace(relation)), worker->schema) ||
        strcmp(RelationGetRelationName(relation), worker->name))
        ereport(ERROR, (errmsg("physical schema CREATE differs from its original Citus task")));
    worker->relid = RelationGetRelid(relation);
    worker->locator = relation->rd_locator;
}

bool
ShardSchemaCreateObserved(Oid relation)
{
    if (!worker || worker->relid != relation) return false;
    if (worker->observed) elog(ERROR, "schema task observed duplicate heap creation");
    worker->observed = true;
    return true;
}

PG_FUNCTION_INFO_V1(partdist_schema_create_finish);
Datum
partdist_schema_create_finish(PG_FUNCTION_ARGS)
{
    Oid types[8] = {UUIDOID, JSONBOID, INT8OID, OIDOID, OIDOID, OIDOID, OIDOID, XID8OID};
    Datum args[8];
    Relation relation;
    TableScanDesc scan;
    TupleTableSlot *tuple;
    bool nonempty;
    char *check;
    pg_uuid_t *request = PG_GETARG_UUID_P(0);
    require_clean_scope(); require_authenticated_role();
    if (!worker || !worker->observed || !worker->relid || worker->finished ||
        memcmp(request, &worker->request, sizeof(*request)) || !ShardRecoveryTransactionHeld())
        ereport(ERROR, (errmsg("schema task did not finish its original physical CREATE"),
                        errdetail("scope=%s observed=%s relation_oid=%u finished=%s recovery_lease=%s",
                                  worker ? "present" : "absent", worker && worker->observed ? "true" : "false",
                                  worker ? worker->relid : InvalidOid, worker && worker->finished ? "true" : "false",
                                  ShardRecoveryTransactionHeld() ? "held" : "absent")));
    relation = table_open(worker->relid, AccessExclusiveLock);
    if (!RelFileLocatorEquals(relation->rd_locator, worker->locator))
        elog(ERROR, "schema task physical locator changed");
    scan = table_beginscan(relation, GetLatestSnapshot(), 0, NULL);
    tuple = table_slot_create(relation, NULL);
    nonempty = table_scan_getnextslot(scan, ForwardScanDirection, tuple);
    ExecDropSingleTupleTableSlot(tuple); table_endscan(scan);
    table_close(relation, NoLock);
    if (nonempty) elog(ERROR, "schema task unexpectedly contains business rows");
    check = spi_scalar(psprintf("SELECT (count(*)=1)::text FROM pg_catalog.pg_constraint "
        "WHERE conrelid=%u AND contype='c' "
        "AND conname='shardpg_onboarding_write_fence' AND pg_catalog.pg_get_expr(conbin,conrelid)='false'", worker->relid));
    if (strcmp(check, "true")) elog(ERROR, "schema task write fence is missing");
    args[0] = UUIDPGetDatum(request);
    args[1] = DirectFunctionCall1(jsonb_in, CStringGetDatum(worker->frame));
    args[2] = Int64GetDatum((int64)worker->shard);
    args[3] = ObjectIdGetDatum(worker->relid);
    args[4] = ObjectIdGetDatum(worker->locator.spcOid);
    args[5] = ObjectIdGetDatum(worker->locator.dbOid);
    args[6] = ObjectIdGetDatum(worker->locator.relNumber);
    args[7] = FullTransactionIdGetDatum(GetTopFullTransactionId());
    internal_catalog_write = true;
    if (SPI_connect() != SPI_OK_CONNECT) elog(ERROR, "cannot persist schema creation receipt");
    PG_TRY();
    {
        if (SPI_execute_with_args("INSERT INTO partdist.shardpg_schema_creation_receipt "
            "(request,authorization_frame,shard_id,relation_oid,tablespace_oid,database_oid,relfilenumber,creation_xid) "
            "VALUES($1,$2,$3,$4,$5,$6,$7,$8)", 8, types, args, NULL, false, 0) != SPI_OK_INSERT)
            elog(ERROR, "cannot record original schema creation receipt");
    }
    PG_FINALLY();
    {
        SPI_finish(); internal_catalog_write = false;
    }
    PG_END_TRY();
    worker->finished = true; worker->next = finished; finished = worker; worker = NULL;
    PG_RETURN_VOID();
}

bool
ShardSchemaCreateNativeCommit(void)
{
    if (!source_started && !worker && !finished) return false;
    require_clean_scope();
    if (!ShardRecoveryTransactionHeld()) elog(ERROR, "schema publication lost its recovery lease");
    return true;
}

void
ShardSchemaCreatePlanGuard(Query *query)
{
    RangeTblEntry *rte;
    char *schema;
    if ((!source_started && !worker && !finished) || internal_catalog_write || !query ||
        (query->commandType != CMD_INSERT && query->commandType != CMD_UPDATE &&
         query->commandType != CMD_DELETE && query->commandType != CMD_MERGE)) return;
    if (query->resultRelation <= 0 || query->resultRelation > list_length(query->rtable))
        elog(ERROR, "schema publication cannot authorize an unknown write target");
    rte = list_nth_node(RangeTblEntry, query->rtable, query->resultRelation - 1);
    schema = rte->rtekind == RTE_RELATION ? get_namespace_name(get_rel_namespace(rte->relid)) : NULL;
    if (source_started && schema && !strcmp(schema, "partdist"))
    {
        const char *name = get_rel_name(rte->relid);
        if (name && (!strcmp(name, "shardpg_onboarding_operation") ||
                     !strcmp(name, "shardpg_onboarding_shard") ||
                     !strcmp(name, "shardpg_table_creation_receipt"))) return;
    }
    if (!schema || strcmp(schema, "pg_catalog"))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("business row writes cannot join empty schema publication"),
                        errhint("Finish CREATE and data-group admission before executing business transactions through VACU.")));
}

/* PL/pgSQL/SPI and PREPARE can reuse a plan compiled before this scope.
 * Recheck its actual write inventory before any executor registration/WAL. */
void
ShardSchemaCreateExecutorGuard(PlannedStmt *plan)
{
    Query query = {0};
    ListCell *lc;
    if ((!source_started && !worker && !finished) || internal_catalog_write || !plan ||
        (plan->commandType != CMD_INSERT && plan->commandType != CMD_UPDATE &&
         plan->commandType != CMD_DELETE && plan->commandType != CMD_MERGE)) return;
    query.commandType = plan->commandType;
    query.rtable = plan->rtable;
    if (plan->resultRelations != NIL)
    {
        foreach(lc, plan->resultRelations)
        {
            query.resultRelation = lfirst_int(lc);
            ShardSchemaCreatePlanGuard(&query);
        }
    }
    else
    {
        int index = 0;
        foreach(lc, plan->rtable)
        {
            RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
            ++index;
            if (rte->rtekind != RTE_RELATION) continue;
            query.resultRelation = index;
            ShardSchemaCreatePlanGuard(&query);
        }
    }
}

void
ShardSchemaCreateUtilityGuard(Node *utility)
{
    RangeVar *target = NULL;
    if ((source_started || worker || finished) && utility)
    {
        if ((IsA(utility, CopyStmt) && ((CopyStmt *)utility)->is_from) ||
            IsA(utility, TruncateStmt) || IsA(utility, CreateTableAsStmt))
            ereport(ERROR, (errmsg("row-writing utilities cannot join empty schema publication")));
    }
    if (source_started && utility)
    {
        if (IsA(utility, CreateStmt) || IsA(utility, DropStmt) || IsA(utility, RenameStmt) ||
            IsA(utility, ClusterStmt) || IsA(utility, VacuumStmt) || IsA(utility, ReindexStmt) ||
            IsA(utility, AlterObjectSchemaStmt))
            ereport(ERROR, (errmsg("additional relation DDL cannot join empty schema publication")));
        if (IsA(utility, AlterTableStmt) || IsA(utility, IndexStmt))
        {
            Oid relation;
            HeapTuple tuple;
            bool created_here;
            target = IsA(utility, AlterTableStmt) ? ((AlterTableStmt *)utility)->relation :
                                                   ((IndexStmt *)utility)->relation;
            relation = RangeVarGetRelid(target, NoLock, true);
            tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relation));
            created_here = HeapTupleIsValid(tuple) &&
                TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetRawXmin(tuple->t_data));
            if (HeapTupleIsValid(tuple)) ReleaseSysCache(tuple);
            if (!created_here || (OidIsValid(source_relation) && relation != source_relation))
                ereport(ERROR, (errmsg("empty schema publication cannot alter an existing business relation")));
        }
    }
    if (!worker && finished && utility && !IsA(utility, TransactionStmt))
    {
        SchemaWorker *item;
        bool allowed = false;
        if (IsA(utility, VariableSetStmt))
        {
            VariableSetStmt *setting = (VariableSetStmt *) utility;
            if (setting->kind == VAR_SET_VALUE && setting->name &&
                !strcmp(setting->name, "citus.enable_ddl_propagation") &&
                list_length(setting->args) == 1 && IsA(linitial(setting->args), A_Const))
            {
                A_Const *value = linitial_node(A_Const, setting->args);
                allowed = !value->isnull && IsA(&value->val, String) &&
                    !strcmp(strVal(&value->val), "off");
            }
        }
        for (item = finished; !allowed && item; item = item->next)
        {
            ListCell *lc;
            foreach(lc, item->metadata_commands)
                if (equal(utility, lfirst(lc))) { allowed = true; break; }
        }
        if (!allowed)
            ereport(ERROR, (errmsg("utility is outside the completed schema task and its original Citus metadata DDL"),
                            errdetail("Utility node tag is %d.", (int)nodeTag(utility))));
    }
    if (!worker || !utility) return;
    if (IsA(utility, CreateStmt)) target = ((CreateStmt *)utility)->relation;
    else if (IsA(utility, IndexStmt)) target = ((IndexStmt *)utility)->relation;
    else if (IsA(utility, AlterTableStmt)) target = ((AlterTableStmt *)utility)->relation;
    else if (IsA(utility, TransactionStmt)) return;
    else ereport(ERROR, (errmsg("utility command is not part of empty shard schema creation")));
    if (!target || !target->schemaname || strcmp(target->schemaname, worker->schema) ||
        strcmp(target->relname, worker->name))
        ereport(ERROR, (errmsg("schema utility target differs from its original creation grant")));
}

static void
schema_xact(XactEvent event, void *arg)
{
    int i;
    if (event == XACT_EVENT_PRE_COMMIT || event == XACT_EVENT_PRE_PREPARE)
    {
        if (source_started && !OidIsValid(source_relation))
            elog(ERROR, "empty schema scope did not create and bind its logical relation");
        if (worker) ereport(ERROR, (errmsg("cannot commit an unfinished physical schema task")));
        (void)ShardSchemaCreateNativeCommit();
    }
    if (event != XACT_EVENT_COMMIT && event != XACT_EVENT_ABORT &&
        event != XACT_EVENT_PREPARE && event != XACT_EVENT_PARALLEL_ABORT &&
        event != XACT_EVENT_PARALLEL_COMMIT) return;
    if (registry)
    {
        LWLockAcquire(registry_lock(), LW_EXCLUSIVE);
        for (i = 0; i < SCHEMA_TASK_SLOTS; ++i)
            if (registry->slots[i].pid == MyProcPid && registry->slots[i].procno == MyProc->pgprocno)
                memset(&registry->slots[i], 0, sizeof(registry->slots[i]));
        LWLockRelease(registry_lock());
    }
    source_started = false; source_relation = InvalidOid; source_xid = InvalidTransactionId;
    worker = finished = NULL; internal_catalog_write = false;
}

static bool
initial_schema_storage_impl(const ShardInitialStorageAuthorizationV1 *auth, bool history_only)
{
    InitialSchemaStorageFile expected = {0}, existing;
    ShardManagedDatabaseProofV1 database;
    Oid relations[SHARD_FILESET_MAX_RELS];
    Jsonb *receipt, *frame, *target;
    JsonbValue key, *value;
    char *text, *path, *directory, *parent, *cluster, *db, *incarnation;
    struct stat st, named;
    bool directory_present, marker_present;
    uint64 creation_xid;
    TransactionId xid;
    int fd, i;
    size_t offset;

    if (!auth || (history_only && auth->allow_create) || auth->version != 1 || auth->bytes != sizeof(*auth) ||
        !auth->group_id || !auth->generation || !auth->allocation_index || !auth->allocation_term ||
        !OidIsValid(auth->relation) || !OidIsValid(auth->relfilenumber) ||
        !ShardStorageTransactionWriteHeld(auth->relation) ||
        !local_database(&database) ||
        database.database_oid != auth->database.database_oid || database.node_id != auth->database.node_id ||
        database.system_identifier != auth->database.system_identifier ||
        database.control_index != auth->database.control_index || database.control_term != auth->database.control_term ||
        memcmp(&database.request, &auth->database.request, sizeof(pg_uuid_t)) ||
        memcmp(&database.cluster, &auth->database.cluster, sizeof(pg_uuid_t)) ||
        memcmp(&database.database, &auth->database.database, sizeof(pg_uuid_t)) ||
        memcmp(&database.node_incarnation, &auth->database.node_incarnation, sizeof(pg_uuid_t)))
        ereport(ERROR, (errmsg("initial schema storage lacks its native allocation and database authority")));
    require_clean_scope();
    text = spi_scalar(psprintf("SELECT jsonb_build_object('request',request,'frame',authorization_frame,"
        "'creation_xid',creation_xid::text,'receipt_xmin',xmin::text)::text "
        "FROM partdist.shardpg_schema_creation_receipt WHERE shard_id=" UINT64_FORMAT
        " AND relation_oid=%u AND database_oid=%u AND relfilenumber=%u",
        auth->group_id, auth->relation, MyDatabaseId, auth->relfilenumber));
    receipt = DatumGetJsonbP(DirectFunctionCall1(jsonb_in, CStringGetDatum(text)));
    key.type = jbvString; key.val.string.val = "frame"; key.val.string.len = 5;
    value = findJsonbValueFromContainer(&receipt->root, JB_FOBJECT, &key);
    if (!value || value->type != jbvBinary) elog(ERROR, "committed schema creation authorization is missing");
    frame = JsonbValueToJsonb(value);
    key.val.string.val = "target"; key.val.string.len = 6;
    value = findJsonbValueFromContainer(&frame->root, JB_FOBJECT, &key);
    if (!value || value->type != jbvBinary) elog(ERROR, "committed schema target identity is missing");
    target = JsonbValueToJsonb(value);
    cluster = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&database.cluster)));
    db = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&database.database)));
    incarnation = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&database.node_incarnation)));
    creation_xid = json_u64(receipt, "creation_xid");
    xid = XidFromFullTransactionId(FullTransactionIdFromU64(creation_xid));
    if (!TransactionIdIsNormal(xid) || TransactionIdIsCurrentTransactionId(xid) || !TransactionIdDidCommit(xid) ||
        json_u64(receipt, "receipt_xmin") != xid || json_u64(frame, "shard") != auth->group_id ||
        strcmp(json_string(frame, "cluster_uuid"), cluster) || strcmp(json_string(frame, "database_uuid"), db) ||
        strcmp(json_string(target, "cluster"), cluster) || strcmp(json_string(target, "database"), db) ||
        strcmp(json_string(target, "node_incarnation"), incarnation) ||
        json_u64(target, "node_id") != database.node_id || json_u64(target, "database_oid") != MyDatabaseId ||
        json_u64(target, "system_identifier") != database.system_identifier ||
        json_u64(target, "control_index") != database.control_index || json_u64(target, "control_term") != database.control_term)
        ereport(ERROR, (errmsg("initial storage does not match the original committed schema receipt")));
    expected.magic = UINT32_C(0x53495331); expected.version = 1;
    expected.database = database; expected.group = auth->group_id; expected.generation = auth->generation;
    expected.allocation_index = auth->allocation_index; expected.allocation_term = auth->allocation_term;
    expected.allocation = auth->allocation; expected.creation_xid = creation_xid;
    expected.creation = *DatumGetUUIDP(DirectFunctionCall1(uuid_in, CStringGetDatum(json_string(receipt, "request"))));
    if (BuildShardFileSetEx(auth->relation, &expected.fileset, relations) < 1 ||
        expected.fileset.rels[0].loc.relNumber != auth->relfilenumber)
        elog(ERROR, "initial schema fileset cannot be reconstructed");
    for (i = 0; i < expected.fileset.nrels; ++i)
    {
        HeapTuple tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relations[i]));
        bool matches = HeapTupleIsValid(tuple) && HeapTupleHeaderGetRawXmin(tuple->t_data) == xid;
        if (HeapTupleIsValid(tuple)) ReleaseSysCache(tuple);
        if (!matches) elog(ERROR, "initial fileset includes a relation outside its original committed CREATE");
    }
    INIT_CRC32C(expected.checksum);
    COMP_CRC32C(expected.checksum, &expected, offsetof(InitialSchemaStorageFile, checksum));
    FIN_CRC32C(expected.checksum);
    parent = psprintf("%s/pg_parwal", DataDir);
    directory = psprintf("%s/%u", parent, auth->relation);
    path = psprintf("%s/pg_raft_initial_storage." UINT64_FORMAT, DataDir, auth->group_id);
    if (lstat(parent, &st) || !S_ISDIR(st.st_mode)) elog(ERROR, "initial ParWAL parent is missing or unsafe");
    directory_present = lstat(directory, &st) == 0;
    if ((!directory_present && errno != ENOENT) || (directory_present && !S_ISDIR(st.st_mode)))
        elog(ERROR, "initial ParWAL directory is unavailable or unsafe");
    fd = open(path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    marker_present = fd >= 0;
    if (!marker_present && errno != ENOENT) elog(ERROR, "initial storage receipt cannot be opened: %m");
    if (marker_present)
    {
        offset = 0;
        if (fstat(fd, &st) || !S_ISREG(st.st_mode) || st.st_nlink != 1 || st.st_size != sizeof(existing))
        { close(fd); elog(ERROR, "initial storage receipt has an invalid extent"); }
        while (offset < sizeof(existing))
        {
            ssize_t n = read(fd, (char *)&existing + offset, sizeof(existing) - offset);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) { close(fd); elog(ERROR, "initial storage receipt is incomplete"); }
            offset += n;
        }
        if (memcmp(&expected, &existing, sizeof(existing)) || ShardDurableSyncFd(fd) ||
            lstat(path, &named) || named.st_ino != st.st_ino || named.st_dev != st.st_dev)
        { close(fd); elog(ERROR, "initial storage receipt differs from the native allocation and committed schema"); }
        if (close(fd)) elog(ERROR, "cannot close initial storage receipt: %m");
    }
    else
    {
        char *temporary;
        uint32 nonce;
        if (!auth->allow_create || directory_present)
            ereport(ERROR, (errmsg("historical ParWAL storage lacks its original initialization receipt"),
                            errhint("Preserve the directory and group history; do not recreate missing historical components.")));
        if (!pg_strong_random(&nonce, sizeof(nonce))) elog(ERROR, "cannot allocate storage receipt temporary name");
        temporary = psprintf("%s.tmp.%d.%u", path, MyProcPid, nonce);
        fd = open(temporary, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
        if (fd < 0) elog(ERROR, "cannot create initial storage receipt: %m");
        offset = 0;
        while (offset < sizeof(expected))
        {
            ssize_t n = write(fd, (char *)&expected + offset, sizeof(expected) - offset);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) { close(fd); elog(ERROR, "cannot persist initial storage receipt: %m"); }
            offset += n;
        }
        if (ShardDurableSyncFd(fd)) { close(fd); elog(ERROR, "cannot synchronize initial storage receipt: %m"); }
        if (close(fd) || ShardDurableRenameSameDirectory(temporary, path))
            elog(ERROR, "initial storage receipt installation outcome is unknown: %m");
    }
    /* The native caller has independently verified every retained descriptor
     * and physical byte as original metadata-only history. Observe the exact
     * original CREATE/storage receipt above; never initialize its checkpoint
     * or erase/rewrite the existing ParWAL stream on this path. */
    if (history_only)
    {
        if (!marker_present || !directory_present ||
            !DatumGetBool(DirectFunctionCall1(pg_partdist_replay_schema_ready,
                                               ObjectIdGetDatum(auth->relation))))
            elog(ERROR, "original metadata history lacks its existing storage receipt or tuple schema");
        if (ShardDurableSyncDirectory(directory) || ShardDurableSyncDirectory(parent) ||
            ShardDurableSyncDirectory(DataDir))
            elog(ERROR, "original metadata storage synchronization outcome is unknown: %m");
        return true;
    }
    if (!directory_present)
    {
        if (!auth->allow_create)
            elog(ERROR, "historical ParWAL directory is missing; initialization is not authorized");
        if (mkdir(directory, 0700)) elog(ERROR, "cannot create initial ParWAL directory: %m");
    }
    {
        DIR *dir = opendir(directory);
        struct dirent *entry;
        bool empty = true;
        if (!dir) elog(ERROR, "cannot inspect initial ParWAL directory: %m");
        while ((entry = readdir(dir)) != NULL)
            if (strcmp(entry->d_name, ".") && strcmp(entry->d_name, "..") &&
                strcmp(entry->d_name, "checkpoint") && strcmp(entry->d_name, "tuple_schema"))
            { empty = false; break; }
        if (closedir(dir) || !empty) elog(ERROR, "initial ParWAL directory already contains history");
    }
    if (ShardDurableSyncDirectory(directory) || ShardDurableSyncDirectory(parent) || ShardDurableSyncDirectory(DataDir))
        elog(ERROR, "initial ParWAL directory synchronization outcome is unknown: %m");
    for (i = 0; i < expected.fileset.nrels; ++i)
        if (PartWALSyncIsRegistered(&expected.fileset.rels[i].loc))
            elog(ERROR, "initial schema storage already has a capture registration");
    if (OidIsValid(initial_checkpoint_relation)) elog(ERROR, "another initial checkpoint scope is active");
    initial_checkpoint_relation = auth->relation;
    initial_checkpoint_file = auth->relfilenumber;
    PG_TRY();
    {
        if (!DatumGetBool(DirectFunctionCall1(pg_partdist_partwal_initialize_pristine,
                                              ObjectIdGetDatum(auth->relation))))
            elog(ERROR, "initial ParWAL checkpoint was not confirmed");
    }
    PG_FINALLY();
    {
        initial_checkpoint_relation = InvalidOid;
        initial_checkpoint_file = InvalidRelFileNumber;
        initial_checkpoint_borrowed = false;
    }
    PG_END_TRY();
    if (!DatumGetBool(DirectFunctionCall1(pg_partdist_replay_schema_ready,
                                          ObjectIdGetDatum(auth->relation))) &&
        !DatumGetBool(DirectFunctionCall1(pg_partdist_prepare_replay_schema,
                                          ObjectIdGetDatum(auth->relation))))
        elog(ERROR, "initial replay tuple layout was not confirmed");
    return true;
}

static bool
initial_schema_storage(const ShardInitialStorageAuthorizationV1 *auth)
{
    return initial_schema_storage_impl(auth, false);
}

static bool
original_schema_storage(const ShardInitialStorageAuthorizationV1 *auth)
{
    return initial_schema_storage_impl(auth, true);
}

typedef struct NativeLayoutFile
{
    uint32 magic, version;
    ShardNativeStorageOriginV1 origin;
    uint64 creation_xid;
    ShardFileSet fileset;
    pg_crc32c checksum;
} NativeLayoutFile;

static bool
native_layout_read_exact(const char *path, void *bytes, size_t length)
{
    int fd = open(path, O_RDONLY | O_CLOEXEC | O_NOFOLLOW);
    struct stat held, named;
    size_t offset = 0;
    if (fd < 0 && errno == ENOENT) return false;
    if (fd < 0) elog(ERROR, "cannot open native storage certificate %s: %m", path);
    PG_TRY();
    {
        if (fstat(fd, &held) || !S_ISREG(held.st_mode) || held.st_nlink != 1 || held.st_size != length)
            elog(ERROR, "native storage certificate has an invalid extent: %s", path);
        while (offset < length)
        {
            ssize_t n = read(fd, (char *)bytes + offset, length - offset);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) elog(ERROR, "native storage certificate is incomplete: %s", path);
            offset += n;
        }
        if (ShardDurableSyncFd(fd) || lstat(path, &named) ||
            held.st_dev != named.st_dev || held.st_ino != named.st_ino ||
            !S_ISREG(named.st_mode) || named.st_nlink != 1)
            elog(ERROR, "native storage certificate changed or could not be synchronized: %s", path);
    }
    PG_FINALLY(); { close(fd); } PG_END_TRY();
    return true;
}

static void
native_layout_write(const char *path, const void *bytes, size_t length)
{
    uint32 nonce;
    char *temporary;
    int fd;
    size_t offset = 0;
    if (!pg_strong_random(&nonce, sizeof(nonce))) elog(ERROR, "cannot allocate layout certificate temporary name");
    temporary = psprintf("%s.tmp.%d.%u", path, MyProcPid, nonce);
    fd = open(temporary, O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
    if (fd < 0) elog(ERROR, "cannot create native layout certificate: %m");
    PG_TRY();
    {
        while (offset < length)
        {
            ssize_t n = write(fd, (const char *)bytes + offset, length - offset);
            if (n < 0 && errno == EINTR) continue;
            if (n <= 0) elog(ERROR, "cannot persist native layout certificate: %m");
            offset += n;
        }
        if (ShardDurableSyncFd(fd)) elog(ERROR, "cannot synchronize native layout certificate: %m");
    }
    PG_FINALLY(); { close(fd); } PG_END_TRY();
    if (ShardDurableRenameSameDirectory(temporary, path))
        elog(ERROR, "native layout certificate installation outcome is unknown: %m");
}

/* Only the never-voted, no-descriptor import may create missing storage.
 * Once its RDL origin exists the caller sets initialize=false, including
 * retries after a lost response. Existing history is never reset here. */
static void
native_learner_initialize(const ShardNativeStorageOriginV1 *origin)
{
    char *parent = psprintf("%s/pg_parwal", DataDir);
    char *directory = psprintf("%s/%u", parent, origin->relation);
    struct stat st;
    DIR *dir;
    struct dirent *entry;
    if (lstat(parent, &st) || !S_ISDIR(st.st_mode))
        elog(ERROR, "native learner ParWAL parent is missing or unsafe");
    if (lstat(directory, &st))
    {
        if (errno != ENOENT || mkdir(directory, 0700))
            elog(ERROR, "cannot create native learner ParWAL directory: %m");
    }
    else if (!S_ISDIR(st.st_mode))
        elog(ERROR, "native learner ParWAL directory is unsafe");
    dir = opendir(directory);
    if (!dir) elog(ERROR, "cannot inspect native learner storage: %m");
    while ((entry = readdir(dir)) != NULL)
        if (strcmp(entry->d_name, ".") && strcmp(entry->d_name, "..") &&
            strcmp(entry->d_name, "checkpoint") && strcmp(entry->d_name, "tuple_schema"))
        { closedir(dir); elog(ERROR, "new learner storage already contains historical files"); }
    if (closedir(dir) || ShardDurableSyncDirectory(directory) ||
        ShardDurableSyncDirectory(parent) || ShardDurableSyncDirectory(DataDir))
        elog(ERROR, "native learner storage synchronization outcome is unknown: %m");
    if (OidIsValid(initial_checkpoint_relation)) elog(ERROR, "another pristine checkpoint scope is active");
    initial_checkpoint_relation = origin->relation;
    initial_checkpoint_file = origin->relfilenumber;
    PG_TRY();
    {
        if (!DatumGetBool(DirectFunctionCall1(pg_partdist_partwal_initialize_pristine,
                                            ObjectIdGetDatum(origin->relation))))
            elog(ERROR, "native learner pristine checkpoint was not confirmed");
    }
    PG_FINALLY();
    {
        initial_checkpoint_relation = InvalidOid;
        initial_checkpoint_file = InvalidRelFileNumber;
        initial_checkpoint_borrowed = false;
    }
    PG_END_TRY();
    if (!DatumGetBool(DirectFunctionCall1(pg_partdist_replay_schema_ready, ObjectIdGetDatum(origin->relation))) &&
        !DatumGetBool(DirectFunctionCall1(pg_partdist_prepare_replay_schema, ObjectIdGetDatum(origin->relation))))
        elog(ERROR, "native learner replay tuple layout was not confirmed");
}

/* The physical map is immutable in this protocol. It derives from a prior
 * committed CREATE, so publishing it does not depend on the registering
 * transaction's commit/abort. A transactional layout change must use FSI. */
static bool
native_committed_layout(const ShardNativeStorageOriginV1 *origin,
                         const ShardFileSet *fileset, bool initialize_learner)
{
    NativeLayoutFile record = {0};
    InitialSchemaStorageFile initial;
    ShardFileSet actual;
    Oid relations[SHARD_FILESET_MAX_RELS];
    pg_crc32c crc;
    char *path, *text;
    TransactionId creation;
    uint64 creation_full;
    int i;

    if (!origin || origin->version != 1 || origin->bytes != sizeof(*origin) || !fileset ||
        origin->database.database_oid != MyDatabaseId || origin->database.system_identifier != GetSystemIdentifier() ||
        origin->relation != fileset->shard_oid || !origin->group || !origin->generation ||
        !origin->incarnation || !origin->index || !origin->term ||
        !ShardStorageTransactionWriteHeld(origin->relation) ||
        BuildShardFileSetEx(origin->relation, &actual, relations) < 1 ||
        memcmp(fileset, &actual, sizeof(actual)) || actual.rels[0].loc.relNumber != origin->relfilenumber)
        elog(ERROR, "native immutable layout lacks its original physical and allocation identity");
    path = psprintf("%s/pg_raft_schema_layout." UINT64_FORMAT, DataDir, origin->group);
    if (native_layout_read_exact(path, &record, sizeof(record)))
    {
        INIT_CRC32C(crc); COMP_CRC32C(crc, &record, offsetof(NativeLayoutFile, checksum)); FIN_CRC32C(crc);
        if (record.magic != UINT32_C(0x4e534c31) || record.version != 1 ||
            !EQ_CRC32C(crc, record.checksum) || memcmp(&record.origin, origin, sizeof(*origin)) ||
            memcmp(&record.fileset, fileset, sizeof(*fileset)))
            elog(ERROR, "native immutable layout certificate differs from the current replica or fileset");
        if (initialize_learner && origin->authorization_group == origin->group)
            native_learner_initialize(origin);
        return true;
    }
    /* Certifying an already committed immutable layout is also required by
     * the control applier's subtransaction. It creates no relation, ParWAL
     * directory or checkpoint, and remains valid if that projection aborts.
     * Only first-time learner storage initialization needs a clean utility
     * transaction. Keep its stronger guard before any durable side effect. */
    if (!enableFsync || strcmp(GetConfigOption("full_page_writes", false, false), "on"))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("native layout certification requires fsync and full_page_writes")));
    if (initialize_learner)
        require_clean_scope();
    else
        ShardDurablePinTransaction();
    if (origin->authorization_group == 0)
    {
        char *initial_path = psprintf("%s/pg_raft_initial_storage." UINT64_FORMAT, DataDir, origin->group);
        if (!native_layout_read_exact(initial_path, &initial, sizeof(initial)))
            elog(ERROR, "original native schema storage receipt is missing");
        INIT_CRC32C(crc); COMP_CRC32C(crc, &initial, offsetof(InitialSchemaStorageFile, checksum)); FIN_CRC32C(crc);
        if (initial.magic != UINT32_C(0x53495331) || initial.version != 1 || !EQ_CRC32C(crc, initial.checksum) ||
            memcmp(&initial.database, &origin->database, sizeof(initial.database)) ||
            initial.group != origin->group || initial.generation != origin->generation ||
            initial.allocation_index != origin->index || initial.allocation_term != origin->term ||
            memcmp(&initial.allocation, &origin->request, sizeof(pg_uuid_t)) ||
            memcmp(&initial.fileset, fileset, sizeof(*fileset)))
            elog(ERROR, "original native CREATE does not authorize this complete layout");
        creation_full = initial.creation_xid;
    }
    else
    {
        char *request;
        if (!initialize_learner || origin->authorization_group != origin->group ||
            !origin->source_node || origin->source_node == origin->database.node_id)
            elog(ERROR, "historical learner lost its original immutable layout certificate");
        request = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&origin->request)));
        text = spi_scalar(psprintf("SELECT xmin::text FROM partdist.learner_storage_prepare "
            "WHERE group_id=" UINT64_FORMAT " AND invitation='%s'::uuid AND source_node=%u AND target_node=%u "
            "AND generation=" UINT64_FORMAT " AND incarnation=" UINT64_FORMAT " AND local_oid=%u AND relfilenode=%u",
            origin->group, request, origin->source_node, origin->database.node_id,
            origin->generation, origin->incarnation, origin->relation, origin->relfilenumber));
        creation_full = (uint64)pg_strtoint64(text);
    }
    creation = XidFromFullTransactionId(FullTransactionIdFromU64(creation_full));
    if (!TransactionIdIsNormal(creation) || TransactionIdIsCurrentTransactionId(creation) || !TransactionIdDidCommit(creation))
        elog(ERROR, "native immutable layout requires its original committed CREATE");
    for (i = 0; i < actual.nrels; i++)
    {
        HeapTuple tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relations[i]));
        bool matches = HeapTupleIsValid(tuple) && HeapTupleHeaderGetRawXmin(tuple->t_data) == creation;
        if (HeapTupleIsValid(tuple)) ReleaseSysCache(tuple);
        if (!matches) elog(ERROR, "immutable layout includes a file outside the original CREATE");
    }
    XLogFlush(GetXLogInsertEndRecPtr());
    record.magic = UINT32_C(0x4e534c31); record.version = 1;
    record.origin = *origin; record.creation_xid = creation_full; record.fileset = *fileset;
    INIT_CRC32C(record.checksum); COMP_CRC32C(record.checksum, &record, offsetof(NativeLayoutFile, checksum)); FIN_CRC32C(record.checksum);
    native_layout_write(path, &record, sizeof(record));
    if (initialize_learner && origin->authorization_group == origin->group)
        native_learner_initialize(origin);
    return true;
}

static bool
native_clean_startup(uint64 system_identifier)
{
    return native_startup_system_identifier == system_identifier && !RecoveryInProgress() &&
           (DemuxLiveReseal() || (native_startup_was_clean && GetXLogReplayRecPtr(NULL) == InvalidXLogRecPtr));
}

typedef struct NativeWalSeal
{
    uint32 magic, version;
    ShardManagedDatabaseProofV1 binding;
    uint64 rli_sequence;
    TimeLineID timeline;
    XLogRecPtr start, end, checkpoint_redo;
    uint8 nonce[16];
    uint32 count;
    pg_crc32c crc;
    ShardNativeWalCut cuts[FLEXIBLE_ARRAY_MEMBER];
} NativeWalSeal;

static bool
native_crash_startup(uint64 system_identifier)
{
    return native_startup_was_interrupted && enableFsync && fullPageWrites &&
           !RecoveryInProgress() && system_identifier == native_startup_system_identifier &&
           GetWALInsertionTimeLine() == native_startup_timeline;
}

/* The postmaster also reinitializes shared memory after an abnormal child
 * exit. Observe pg_control on each such start. A subsequent fast shutdown
 * of a still-fenced node must not convert an unresolved crash into a clean
 * start. Keep that requirement durable until the full proof is resealed. */
static void
native_observe_startup(void)
{
    bool crc_ok = false;
    ControlFileData *control = get_controlfile(DataDir, &crc_ok);
    char latch[MAXPGPATH], seal[MAXPGPATH], history[MAXPGPATH];
    struct stat st;
    uint64 pending = 0;
    bool has_latch, has_seal, has_history;

    native_startup_was_clean = native_startup_was_interrupted = false;
    native_startup_system_identifier = 0;
    native_startup_timeline = 0;
    native_startup_redo = InvalidXLogRecPtr;
    if (!crc_ok || !control ||
        (control->state != DB_SHUTDOWNED && control->state != DB_IN_PRODUCTION &&
         control->state != DB_IN_CRASH_RECOVERY && control->state != DB_SHUTDOWNING))
    {
        if (control) pfree(control);
        return;
    }
    snprintf(latch, sizeof(latch), "%s/pg_shard_native_wal_pending", DataDir);
    snprintf(seal, sizeof(seal), "%s/pg_shard_native_wal_seal", DataDir);
    has_latch = native_layout_read_exact(latch, &pending, sizeof(pending));
    if (has_latch && ShardDurableSyncDirectory(DataDir))
        elog(ERROR, "cannot synchronize pending node crash recovery: %m");
    has_seal = lstat(seal, &st) == 0;
    if (!has_seal && errno != ENOENT)
        elog(ERROR, "cannot inspect native recovery WAL seal: %m");
    snprintf(history, sizeof(history), "%s/pg_raft_local_incarnation.history", DataDir);
    has_history = lstat(history, &st) == 0;
    if (!has_history && errno != ENOENT)
        elog(ERROR, "cannot inspect native replica history: %m");
    if (has_latch && pending != control->system_identifier)
        elog(ERROR, "pending native crash recovery belongs to another database system");
    if ((has_seal || has_history) && control->state != DB_SHUTDOWNED && !has_latch)
    {
        pending = control->system_identifier;
        native_layout_write(latch, &pending, sizeof(pending));
        has_latch = true;
    }
    native_startup_was_clean = control->state == DB_SHUTDOWNED && !has_latch;
    native_startup_was_interrupted = control->state != DB_SHUTDOWNED || has_latch;
    native_startup_system_identifier = control->system_identifier;
    native_startup_timeline = control->checkPointCopy.ThisTimeLineID;
    native_startup_redo = control->checkPointCopy.redo;
    pfree(control);
}

static XLogRecPtr native_wal_marker(uint8 nonce[16], XLogRecPtr *start);

/* Use complete segments: a switch ends at the next segment boundary.
 * Run the same check before membership changes and immediately before writing. */
void
ShardNativeCheckWalCapacity(XLogRecPtr target)
{
    XLogRecPtr current = GetFlushRecPtr(NULL);
    uint64 required, budget, available;
    struct statvfs disk;

    if (!target || current > target) return;
    required = (target / wal_segment_size - current / wal_segment_size + 1);
    budget = (uint64)Min(max_wal_size_mb, wal_keep_size_mb > 0 ? wal_keep_size_mb : 128) * 1024 * 1024;
    if (required > budget / wal_segment_size)
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
            errmsg("promotion WAL capacity: local %X/%08X, target %X/%08X, needs " UINT64_FORMAT
                   " segments of %d bytes; wal_keep_size=%d MB, max_wal_size=%d MB",
                   LSN_FORMAT_ARGS(current), LSN_FORMAT_ARGS(target), required, wal_segment_size,
                   wal_keep_size_mb, max_wal_size_mb),
            errhint("Check free space, configure sufficient WAL retention and checkpoint capacity on the target, then retry the original request.")));
    required *= wal_segment_size;
    if (statvfs(XLOGDIR, &disk) < 0 || !disk.f_frsize)
        ereport(ERROR, (errcode_for_file_access(), errmsg("cannot determine free space on the target PG WAL volume: %m")));
    available = disk.f_bavail > UINT64_MAX / disk.f_frsize ? UINT64_MAX : (uint64)disk.f_bavail * disk.f_frsize;
    if (available < required + wal_segment_size)
        ereport(ERROR, (errcode(ERRCODE_DISK_FULL),
            errmsg("insufficient free space on target PG WAL volume: need " UINT64_FORMAT
                   " bytes including one spare segment, available " UINT64_FORMAT, required + wal_segment_size, available),
            errhint("Provide sufficient free space on the target WAL volume and retry the original request.")));
}

void
ShardNativeAdvanceWal(XLogRecPtr target, Oid relation)
{
    XLogRecPtr current;
    uint8 nonce[16];

    if (target == InvalidXLogRecPtr) return;
    /* A promotion checkpoint can recycle the very WAL this boot is still
     * authenticating. Raft may elect and replay while the node is fenced.
     * The promotion caller retries this step before it grants write service. */
    if (native_startup_was_interrupted && target != InvalidXLogRecPtr)
    {
        if (!RecoveryInProgress() && GetFlushRecPtr(NULL) > target) return;
        if (!ShardRecoveryTryEnterTransaction())
        {
            void **slot = find_rendezvous_variable("pg_raft_note_promotion_wal_wait_v1");
            if (OidIsValid(relation) && slot && *slot)
            {
                char *id = spi_scalar(psprintf("SELECT global_shard_id::text FROM partdist.shard_identity WHERE local_oid=%u",
                                               relation));
                ((void (*)(int64))*slot)(pg_strtoint64(id));
            }
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("native WAL advancement is waiting for node crash recovery"),
                            errhint("Preserve the local WAL seal and retry promotion after node recovery completes.")));
        }
    }
    current = GetFlushRecPtr(NULL);
    if (current > target) return;
    /* A pointer jump creates an unreadable hole even with perfect WAL
     * archiving. Force normal segment switches; the marker supplies a
     * real record on an empty segment and a durable end address. */
    ShardNativeCheckWalCapacity(target);
    while (current <= target)
    {
        XLogRecPtr marker_start;
        CHECK_FOR_INTERRUPTS();
        current = native_wal_marker(nonce, &marker_start);
        if (current > target) break;
        (void) RequestXLogSwitch(false);
        current = GetFlushRecPtr(NULL);
    }
}

/* The nonce in the actual WAL record makes a cursor copied from another
 * boot or timeline insufficient. PostgreSQL ignores XLOG_NOOP during redo. */
static XLogRecPtr
native_wal_marker(uint8 nonce[16], XLogRecPtr *start)
{
    XLogRecPtr end;
    if (!pg_strong_random(nonce, 16))
        elog(ERROR, "could not generate native crash-recovery marker");
    XLogBeginInsert();
    XLogRegisterData((char *)nonce, 16);
    end = XLogInsert(RM_XLOG_ID, XLOG_NOOP);
    *start = ProcLastRecPtr;
    XLogFlush(end);
    return end;
}

static bool
native_wal_seal(const ShardManagedDatabaseProofV1 *binding, uint64 sequence,
                const ShardNativeWalCut *cuts, size_t count)
{
    NativeWalSeal *seal;
    Size size;
    char path[MAXPGPATH];
    bool crc_ok = false;
    ControlFileData *control;
    ShardNativeWalWindow published = {0};
    uint8 nonce[16];
    XLogRecPtr start;
    if (!binding || !enableFsync || !ShardRecoveryExclusiveHeld(binding) ||
        binding->system_identifier != GetSystemIdentifier() || RecoveryInProgress())
        return false;
    if (!sequence)
    {
        /* The caller proved no historical data group under the same node
         * fence. Never discard an existing used-node seal on this path. */
        struct stat st;
        snprintf(path, sizeof(path), "%s/pg_shard_native_wal_seal", DataDir);
        if (lstat(path, &st) == 0 || errno != ENOENT) return false;
        snprintf(path, sizeof(path), "%s/pg_shard_native_wal_pending", DataDir);
        if (!native_startup_was_interrupted) return true;
        if (unlink(path) != 0 && errno != ENOENT) return false;
        return ShardDurableSyncDirectory(DataDir) == 0;
    }
    size = add_size(offsetof(NativeWalSeal, cuts), mul_size(count, sizeof(*cuts)));
    seal = palloc0(size);
    seal->count = count;
    if (count) memcpy(seal->cuts, cuts, sizeof(*cuts) * count);
    seal->magic = UINT32_C(0x57534333);
    seal->version = 3;
    seal->binding = *binding;
    seal->rli_sequence = sequence;
    seal->timeline = GetWALInsertionTimeLine();
    seal->end = native_wal_marker(seal->nonce, &seal->start);
    /* A restart must not replay older local page updates across the
     * physical state already certified under the node and relation fences. */
    RequestCheckpoint(CHECKPOINT_IMMEDIATE | CHECKPOINT_FORCE | CHECKPOINT_WAIT);
    control = get_controlfile(DataDir, &crc_ok);
    if (!control || !crc_ok || !control->checkPointCopy.fullPageWrites || control->system_identifier != binding->system_identifier ||
        control->checkPointCopy.ThisTimeLineID != seal->timeline ||
        control->checkPointCopy.redo < seal->end)
    {
        if (control) pfree(control);
        return false;
    }
    seal->checkpoint_redo = control->checkPointCopy.redo;
    pfree(control);
    /* A checkpoint may also satisfy a previously requested promotion
     * advance. Publish only a marker still connected to the current WAL. */
    published.start = seal->start;
    published.first_end = seal->end;
    memcpy(published.nonce, seal->nonce, sizeof(published.nonce));
    published.end = native_wal_marker(nonce, &start);
    if (!PartWALVerifyNativeWindow(&published, NULL, NULL, NULL)) return false;
    INIT_CRC32C(seal->crc);
    COMP_CRC32C(seal->crc, seal, offsetof(NativeWalSeal, crc));
    COMP_CRC32C(seal->crc, seal->cuts, count * sizeof(*cuts));
    FIN_CRC32C(seal->crc);
    snprintf(path, sizeof(path), "%s/pg_shard_native_wal_seal", DataDir);
    native_layout_write(path, seal, size);
    pfree(seal);
    if (native_startup_was_interrupted)
    {
        snprintf(path, sizeof(path), "%s/pg_shard_native_wal_pending", DataDir);
        if ((unlink(path) != 0 && errno != ENOENT) || ShardDurableSyncDirectory(DataDir))
            elog(ERROR, "could not durably finish native crash recovery: %m");
    }
    return true;
}

/* Read the same durable certificate for both admission and crash recovery. */
static NativeWalSeal *
native_read_wal_seal(const ShardManagedDatabaseProofV1 *binding, size_t max_cuts)
{
    const Size header = offsetof(NativeWalSeal, cuts);
    char path[MAXPGPATH];
    struct stat st;
    NativeWalSeal *seal;
    size_t count;
    pg_crc32c crc;

    snprintf(path, sizeof(path), "%s/pg_shard_native_wal_seal", DataDir);
    if (lstat(path, &st) != 0)
    {
        if (errno == ENOENT) return NULL;
        elog(ERROR, "cannot inspect native crash WAL seal: %m");
    }
    if (!S_ISREG(st.st_mode) || st.st_size < (off_t)header ||
        (uint64)st.st_size > MaxAllocSize ||
        ((Size)st.st_size - header) % sizeof(ShardNativeWalCut) != 0)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("native crash recovery WAL seal has an invalid replica inventory extent")));
    count = (st.st_size - header) / sizeof(ShardNativeWalCut);
    if (count > max_cuts)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("native crash recovery WAL seal has an invalid replica inventory extent")));
    seal = palloc(st.st_size);
    if (!native_layout_read_exact(path, seal, st.st_size))
    {
        pfree(seal);
        return NULL;
    }
    if (ShardDurableSyncDirectory(DataDir))
        elog(ERROR, "could not synchronize the directory of the native crash recovery seal: %m");
    INIT_CRC32C(crc);
    COMP_CRC32C(crc, seal, offsetof(NativeWalSeal, crc));
    COMP_CRC32C(crc, seal->cuts, count * sizeof(ShardNativeWalCut));
    FIN_CRC32C(crc);
    if (seal->magic != UINT32_C(0x57534333) || seal->version != 3 || seal->count != count ||
        !EQ_CRC32C(seal->crc, crc) || memcmp(&seal->binding, binding, sizeof(*binding)) ||
        !seal->rli_sequence || !seal->start || seal->end <= seal->start ||
        seal->checkpoint_redo < seal->end || seal->end > GetFlushRecPtr(NULL))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("native crash recovery WAL seal does not match this node's durable identity, timeline or replica history")));
    return seal;
}

/* A quorum-authorized physical baseline may be needed to finish this very
 * boot. Pad with real NOOP records without a forced segment switch while
 * the crash verifier still needs its old WAL. For a cross-segment advance,
 * require wal_keep_size to cover the seal through the padded endpoint. */
void
ShardNativeAdvanceBaselineWal(XLogRecPtr target, Oid relation)
{
    static char padding[XLOG_BLCKSZ];
    ShardManagedDatabaseProofV1 binding;
    NativeWalSeal *seal;
    XLogRecPtr current = GetFlushRecPtr(NULL);
    uint64 last_segment;

    if (!target || current > target) return;
    if (!native_startup_was_interrupted || ShardRecoveryTryEnterTransaction())
    {
        ShardNativeAdvanceWal(target, relation);
        return;
    }
    if (!local_database(&binding) || !native_crash_startup(binding.system_identifier))
        elog(ERROR, "physical baseline cannot bind recovery WAL to this node");
    seal = native_read_wal_seal(&binding, MaxAllocSize / sizeof(ShardNativeWalCut));
    if (!seal || seal->timeline != GetWALInsertionTimeLine())
        elog(ERROR, "physical baseline requires this timeline's durable recovery WAL seal");
    ShardNativeCheckWalCapacity(target);
    /* Allow for a final padding record and a WAL page header. */
    last_segment = target / wal_segment_size +
        ((target % wal_segment_size + 2 * XLOG_BLCKSZ) / wal_segment_size);
    if (last_segment > current / wal_segment_size &&
        last_segment - seal->start / wal_segment_size >
            (uint64) wal_keep_size_mb * 1024 * 1024 / wal_segment_size)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("physical baseline would exceed WAL retained from the crash recovery seal"),
                        errhint("Increase wal_keep_size on the baseline source and retry the same recovery request.")));
    pfree(seal);
    while (current <= target)
    {
        CHECK_FOR_INTERRUPTS();
        XLogBeginInsert();
        XLogRegisterData(padding, sizeof(padding));
        current = XLogInsert(RM_XLOG_ID, XLOG_NOOP);
    }
    XLogFlush(current);
}

PG_FUNCTION_INFO_V1(partdist_activation_wal_ready);
Datum
partdist_activation_wal_ready(PG_FUNCTION_ARGS)
{
    ShardManagedDatabaseProofV1 binding;
    uint64 group = PG_GETARG_INT64(0), generation = PG_GETARG_INT64(1);
    Oid relation = PG_GETARG_OID(2);
    NativeWalSeal *seal;
    size_t i;
    bool ready = false;

    if (!superuser() || !local_database(&binding))
        elog(ERROR, "activation requires the original managed database binding");
    if (!DemuxState)
        PG_RETURN_BOOL(false);
    LWLockAcquire(DemuxState->lock, LW_SHARED);
    ready = DemuxState->node_recovery_ready && DemuxState->recovery_complete;
    LWLockRelease(DemuxState->lock);
    if (!ready)
        PG_RETURN_BOOL(false);
    ready = false;
    seal = native_read_wal_seal(&binding, MaxAllocSize / sizeof(ShardNativeWalCut));
    if (seal)
    {
        if (seal->timeline != GetWALInsertionTimeLine())
            elog(ERROR, "activation WAL seal belongs to another timeline");
        for (i = 0; i < seal->count; i++)
        {
            const ShardNativeWalCut *cut = &seal->cuts[i];
            if (cut->group == group && cut->generation == generation && cut->relation == relation &&
                cut->incarnation && cut->index && cut->term)
            {
                ready = true;
                break;
            }
        }
        pfree(seal);
    }
    if (!ready) DemuxRequestWalSeal();
    PG_RETURN_BOOL(ready);
}

static bool
native_wal_window(const ShardManagedDatabaseProofV1 *binding, uint64 sequence,
                  ShardNativeWalCut *cuts, size_t count, ShardNativeWalWindow *window)
{
    NativeWalSeal *seal;
    size_t i, j, matched = 0, old_count;
    uint8 nonce[16];
    XLogRecPtr start;
    if (!binding || !window || !ShardRecoveryExclusiveHeld(binding) ||
        !native_crash_startup(binding->system_identifier))
        return false;
    seal = native_read_wal_seal(binding, count);
    if (!seal)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("native crash recovery has no verified local WAL seal"),
                        errhint("Retain this node and its original recovery evidence.")));
    old_count = seal->count;
    if (seal->rli_sequence > sequence ||
        sequence - seal->rli_sequence != 2 * (count - old_count) || seal->timeline != native_startup_timeline ||
        native_startup_redo < seal->checkpoint_redo)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("native crash recovery WAL seal does not match this node's durable identity, timeline or replica history")));
    for (i = 0; i < count; i++)
    {
        const ShardNativeWalCut *old;
        for (j = 0; j < old_count && seal->cuts[j].group != cuts[i].group; j++) {}
        if (j == old_count)
        {
            /* The caller must independently prove a fresh first-incarnation
             * invitation, both RLI records and the complete physical image. */
            cuts[i].index = 0;
            continue;
        }
        old = &seal->cuts[j];
        if (old->generation != cuts[i].generation || old->incarnation != cuts[i].incarnation ||
            old->relation != cuts[i].relation || !old->index || !old->term ||
            old->index > cuts[i].index || old->plsn > cuts[i].plsn)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("native crash recovery WAL seal conflicts with the original replica cut")));
        cuts[i] = *old;
        matched++;
    }
    if (matched != old_count)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("native crash recovery is missing an originally sealed replica")));
    window->sealed_sequence = seal->rli_sequence;
    window->start = seal->start;
    window->first_end = seal->end;
    memcpy(window->nonce, seal->nonce, sizeof(window->nonce));
    pfree(seal);
    window->end = native_wal_marker(nonce, &start);
    return window->end > window->first_end;
}

/* Native RLI supplies the complete inventory; directory enumeration can
 * reject an orphan, never invent a replica. This callback neither replays a
 * foreign PG WAL position nor initializes missing historical storage. */
static bool
native_used_inventory(const ShardManagedDatabaseProofV1 *binding,
                       const ShardFileSet *filesets, size_t count,
                       const ShardRetiredReplicaV1 *retired, size_t retired_count)
{
    char root[MAXPGPATH];
    DIR *directory;
    struct dirent *entry;
    size_t seen = 0, i;
    Oid *archives;
    bool valid = true;

    if (!binding || (!native_clean_startup(binding->system_identifier) &&
                     !native_crash_startup(binding->system_identifier)) ||
        !ShardRecoveryExclusiveHeld(binding) || binding->database_oid != MyDatabaseId)
        return false;
    if ((uint64)pg_strtoint64(spi_scalar("SELECT count(*)::text FROM partdist.shard_identity")) != count)
        return false;
    for (i = 0; i < count; i++)
    {
        ShardFileSet actual;
        if (!ShardStorageTransactionWriteHeld(filesets[i].shard_oid) ||
            !LoadShardFileSet(filesets[i].shard_oid, &actual) ||
            memcmp(&actual, &filesets[i], sizeof(actual)))
            return false;
    }
    archives = palloc0(sizeof(*archives) * Max(retired_count, (size_t)1));
    for (i = 0; i < retired_count; i++)
    {
        archives[i] = PartDistVerifiedRetiredArchive(retired[i].group, &retired[i].request);
        if (!OidIsValid(archives[i])) return false;
    }
    snprintf(root, sizeof(root), "%s/pg_parwal", DataDir);
    directory = opendir(root);
    if (!directory) return false;
    for (;;)
    {
        unsigned long oid;
        char *end, canonical[32], path[MAXPGPATH];
        struct stat st;
        errno = 0;
        entry = readdir(directory);
        if (!entry)
        {
            if (errno != 0) valid = false;
            break;
        }
        if (entry->d_name[0] < '0' || entry->d_name[0] > '9') continue;
        errno = 0; oid = strtoul(entry->d_name, &end, 10);
        snprintf(canonical, sizeof(canonical), "%lu", oid);
        if (errno || *end || !oid || oid > PG_UINT32_MAX || strcmp(canonical, entry->d_name))
        { valid = false; break; }
        for (i = 0; i < count && filesets[i].shard_oid != (Oid)oid; i++) {}
        snprintf(path, sizeof(path), "%s/%s", root, entry->d_name);
        if (i == count)
        {
            size_t archive;
            for (archive = 0; archive < retired_count && archives[archive] != (Oid)oid; archive++) {}
            if (archive == retired_count) { valid = false; break; }
        }
        if (lstat(path, &st) || !S_ISDIR(st.st_mode))
        { valid = false; break; }
        seen++;
    }
    if (closedir(directory)) valid = false;
    return valid && seen == count + retired_count;
}

static bool
native_clean_inventory(const ShardManagedDatabaseProofV1 *binding,
                       const ShardFileSet *filesets, size_t count,
                       const ShardRetiredReplicaV1 *retired, size_t retired_count)
{
    return binding && native_clean_startup(binding->system_identifier) &&
           native_used_inventory(binding, filesets, count, retired, retired_count);
}

bool
ShardSchemaCreateInstalled(void)
{
    const ShardNativeStorageIOV1 *io =
        *find_rendezvous_variable("partdist_native_storage_io_v1");
    const ShardNativeCleanRecoveryIOV2 *recovery =
        *find_rendezvous_variable("partdist_native_clean_recovery_io_v2");

    const ShardNativeCrashRecoveryIOV3 *crash =
        *find_rendezvous_variable("partdist_native_crash_recovery_io_v3");

    /* This profile uses native committed identities and immutable layouts,
     * independently of the older mutable-FSI worker provider. Observe the
     * callbacks actually bound in this backend, including the shared task
     * registry; symbol presence alone is insufficient. Each operation must
     * still obtain and verify its own typed native authorization. */
    return registry &&
        *find_rendezvous_variable("partdist_initial_schema_storage_v1") == (void *)initial_schema_storage &&
        *find_rendezvous_variable("partdist_original_schema_storage_v1") == (void *)original_schema_storage &&
        *find_rendezvous_variable("partdist_verified_pristine_checkpoint_v1") == &initial_checkpoint_provider &&
        *find_rendezvous_variable("partdist_native_committed_layout_v1") == (void *)native_committed_layout &&
        io && io->version == 1 && io->bytes == sizeof(*io) &&
        io->build == BuildShardFileSet && io->registration == RegisterShardFileSet &&
        io->checkpoint == ReadPartWALCheckpointDurable &&
        recovery && recovery->version == 2 && recovery->bytes == sizeof(*recovery) &&
        recovery->startup_clean == native_clean_startup && recovery->inventory == native_clean_inventory &&
        crash && crash->version == 3 && crash->bytes == sizeof(*crash) &&
        crash->startup == native_crash_startup && crash->window == native_wal_window &&
        crash->verify == PartWALVerifyNativeWindow && crash->inventory == native_used_inventory &&
        crash->seal == native_wal_seal && crash->learner_image == PartDistVerifyLearnerCrashImage;
}

void
ShardSchemaCreateInit(void)
{
    static const ShardNativeStorageIOV1 io = {1, sizeof(ShardNativeStorageIOV1),
        BuildShardFileSet, RegisterShardFileSet, ReadPartWALCheckpointDurable};
    static const ShardNativeCleanRecoveryIOV2 recovery = {2, sizeof(ShardNativeCleanRecoveryIOV2),
        native_clean_startup, native_clean_inventory};
    static const ShardNativeCrashRecoveryIOV3 crash = {3, sizeof(ShardNativeCrashRecoveryIOV3),
        native_crash_startup, native_wal_window, PartWALVerifyNativeWindow,
        native_used_inventory, native_wal_seal, PartDistVerifyLearnerCrashImage};
    *find_rendezvous_variable("partdist_initial_schema_storage_v1") = (void *)initial_schema_storage;
    *find_rendezvous_variable("partdist_original_schema_storage_v1") = (void *)original_schema_storage;
    *find_rendezvous_variable("partdist_verified_pristine_checkpoint_v1") = &initial_checkpoint_provider;
    *find_rendezvous_variable("partdist_native_committed_layout_v1") = (void *)native_committed_layout;
    *find_rendezvous_variable("partdist_verify_follower_range_v1") = (void *) PartWALVerifyFollowerRange;
    *find_rendezvous_variable("partdist_verify_present_prefix_v1") = (void *)PartWALVerifyPresentPrefix;
    *find_rendezvous_variable("partdist_native_storage_io_v1") = (void *)&io;
    *find_rendezvous_variable("partdist_native_clean_recovery_io_v2") = (void *)&recovery;
    *find_rendezvous_variable("partdist_native_crash_recovery_io_v3") = (void *)&crash;
    RegisterXactCallback(schema_xact, NULL);
}
