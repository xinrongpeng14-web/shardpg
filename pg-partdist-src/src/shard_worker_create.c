#include "postgres.h"

#include <dlfcn.h>

#include "access/htup_details.h"
#include "access/transam.h"
#include "access/relation.h"
#include "access/twophase.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "catalog/pg_class.h"
#include "catalog/pg_am_d.h"
#include "catalog/dependency.h"
#include "catalog/namespace.h"
#include "catalog/pg_extension.h"
#include "catalog/pg_type_d.h"
#include "commands/extension.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "libpq/hba.h"
#include "libpq/libpq-be.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "storage/relfilelocator.h"
#include "utils/lsyscache.h"
#include "utils/builtins.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"
#include "utils/rel.h"
#include "utils/syscache.h"
#include "utils/uuid.h"

#include "shard_worker_create.h"
#include "shard_storage_guard.h"
#include "shard_recovery_fence.h"
#include "shard_durable_io.h"
#include "shard_managed_database.h"
#include "shard_schema_create.h"
#include "partwal_sync.h"

typedef struct WorkerCreateScope
{
    bool active;
    bool prepared;
    bool reserved;
    bool observed;
    bool capture_attempted;
    bool finishing;
    bool finished;
    bool invalid;
    SubTransactionId subid;
    SubTransactionId creation_subid;
    SubTransactionId finish_subid;
    TransactionId top_xid;
    ShardWorkerCreateAuthorization auth;
    ShardWorkerCreateOwner owner;
    Oid relid;
    RelFileLocator locator;
    ShardWorkerCreateProviderV2 *provider;
    struct WorkerCreateScope *next;
} WorkerCreateScope;

static WorkerCreateScope scope;
/* Completed scopes stay transaction-local until commit/abort. */
static WorkerCreateScope *finished_scopes;


static const Oid worker_receipt_types[27] = {
        UUIDOID, UUIDOID, UUIDOID, UUIDOID, UUIDOID, UUIDOID,
        INT8OID, INT8OID, INT8OID, INT8OID, INT8OID, INT8OID,
        INT8OID, INT8OID, INT8OID, OIDOID, OIDOID, OIDOID, OIDOID,
        OIDOID, BYTEAOID, TEXTOID, TEXTOID, XIDOID, INT4OID, TEXTOID, TEXTOID
    };

static void
worker_receipt_values(const WorkerCreateScope *item, TransactionId creation_xid,
                      Datum values[27])
{
    bytea *digest = palloc(VARHDRSZ + sizeof(item->auth.control_digest));

    SET_VARSIZE(digest, VARHDRSZ + sizeof(item->auth.control_digest));
    memcpy(VARDATA(digest), item->auth.control_digest, sizeof(item->auth.control_digest));
    values[0] = UUIDPGetDatum(&item->auth.operation);
    values[1] = UUIDPGetDatum(&item->auth.cluster);
    values[2] = UUIDPGetDatum(&item->auth.database);
    values[3] = UUIDPGetDatum(&item->auth.allocation);
    values[4] = UUIDPGetDatum(&item->auth.source_incarnation);
    values[5] = UUIDPGetDatum(&item->auth.target_incarnation);
    values[6] = Int64GetDatum((int64) item->auth.shard_id);
    values[7] = Int64GetDatum((int64) item->auth.data_group);
    values[8] = Int64GetDatum((int64) item->auth.group_generation);
    values[9] = Int64GetDatum((int64) item->auth.target_local_incarnation);
    values[10] = Int64GetDatum((int64) item->auth.source_system_identifier);
    values[11] = Int64GetDatum((int64) item->auth.target_system_identifier);
    values[12] = Int64GetDatum((int64) item->auth.control_index);
    values[13] = Int64GetDatum((int64) item->auth.control_term);
    values[14] = Int64GetDatum(((int64) item->auth.source_node << 32) | item->auth.target_node);
    values[15] = ObjectIdGetDatum(item->auth.database_oid);
    values[16] = ObjectIdGetDatum(item->relid);
    values[17] = ObjectIdGetDatum(item->locator.spcOid);
    values[18] = ObjectIdGetDatum(item->locator.dbOid);
    values[19] = ObjectIdGetDatum(item->locator.relNumber);
    values[20] = PointerGetDatum(digest);
    values[21] = CStringGetTextDatum(item->auth.source_principal);
    values[22] = CStringGetTextDatum(item->auth.source_session_role);
    values[23] = TransactionIdGetDatum(creation_xid);
    values[24] = Int32GetDatum((int32) item->auth.source_auth_method);
    values[25] = CStringGetTextDatum(item->auth.schema);
    values[26] = CStringGetTextDatum(item->auth.relation);
}

/* The row and physical CREATE commit or roll back in the same PG
 * transaction. It is evidence of that event, not control authorization. */
static void
worker_record_creation(const WorkerCreateScope *item)
{
    Datum values[27];
    Oid extension, receipt_oid, old_user, owner;
    int old_sec;
    HeapTuple extension_tuple;
    HeapTuple relation_tuple;
    TransactionId creation_xid;
    Relation receipt_relation;
    int rc;

    extension = get_extension_oid("pg_partdist", false);
    receipt_oid = get_relname_relid("shardpg_worker_creation_receipt",
                                   get_namespace_oid("partdist", false));
    if (!OidIsValid(receipt_oid))
        ereport(ERROR, (errmsg("worker creation receipt table is missing")));
    receipt_relation = relation_open(receipt_oid, RowExclusiveLock);
    extension_tuple = SearchSysCache1(EXTENSIONOID, ObjectIdGetDatum(extension));
    if (!HeapTupleIsValid(extension_tuple))
        elog(ERROR, "pg_partdist extension identity disappeared");
    owner = ((Form_pg_extension) GETSTRUCT(extension_tuple))->extowner;
    ReleaseSysCache(extension_tuple);
    if (receipt_relation->rd_rel->relkind != RELKIND_RELATION ||
        receipt_relation->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT ||
        receipt_relation->rd_rel->relowner != owner ||
        getExtensionOfObject(RelationRelationId, receipt_oid) != extension)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("worker creation receipt table is not owned by the pg_partdist extension")));
    relation_close(receipt_relation, NoLock);
    /* Record the catalog tuple's actual creating subtransaction, not merely
     * the top XID: a worker CREATE may occur inside a savepoint. */
    relation_tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(item->relid));
    if (!HeapTupleIsValid(relation_tuple))
        elog(ERROR, "worker shard relation disappeared before its receipt");
    creation_xid = HeapTupleHeaderGetRawXmin(relation_tuple->t_data);
    if (!TransactionIdIsCurrentTransactionId(creation_xid))
    {
        ReleaseSysCache(relation_tuple);
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("worker shard catalog tuple was not created by this transaction")));
    }
    ReleaseSysCache(relation_tuple);
    worker_receipt_values(item, creation_xid, values);
    /* Only this already-authenticated backend-local path may insert. The
     * login role receives no direct table write permission. */
    GetUserIdAndSecContext(&old_user, &old_sec);
    PG_TRY();
    {
    SetUserIdAndSecContext(owner, old_sec | SECURITY_LOCAL_USERID_CHANGE |
                           SECURITY_RESTRICTED_OPERATION);
    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "could not connect SPI for worker creation receipt");
    rc = SPI_execute_with_args(
        "INSERT INTO partdist.shardpg_worker_creation_receipt "
        "(operation,cluster,database_uuid,allocation,source_incarnation,target_incarnation,"
        "shard_id,data_group,group_generation,local_incarnation,source_system_identifier,"
        "target_system_identifier,control_index,control_term,node_pair,database_oid,relation_oid,"
        "tablespace_oid,locator_database_oid,relfilenumber,control_digest,source_principal,"
        "source_session_role,creation_xid,source_auth_method,schema_name,relation_name) VALUES "
        "($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27)",
        27, (Oid *) worker_receipt_types, values, NULL, false, 0);
    if (rc != SPI_OK_INSERT || SPI_processed != 1)
        elog(ERROR, "could not insert exact worker creation receipt (SPI status %d)", rc);
    if (SPI_finish() != SPI_OK_FINISH)
        elog(ERROR, "could not finish worker creation receipt insert");
    }
    PG_FINALLY();
    {
        SetUserIdAndSecContext(old_user, old_sec);
    }
    PG_END_TRY();
}

bool
ShardWorkerCreationReceiptMatches(uint32 version, uint32 auth_size,
                                  const ShardWorkerCreateAuthorization *auth,
                                  Oid relid, const RelFileLocator *locator)
{
    WorkerCreateScope item;
    Oid extension, receipt_oid, owner, old_user;
    int old_sec, rc;
    Relation rel, receipt_relation;
    HeapTuple tuple;
    TransactionId creation_xid;
    Datum values[27];
    volatile bool matched = false;

    if (version != 2 || auth_size != sizeof(*auth) ||
        !IsTransactionState() || auth == NULL || locator == NULL || !OidIsValid(relid) ||
        auth->database_oid != MyDatabaseId || auth->target_system_identifier != GetSystemIdentifier() ||
        memchr(auth->source_principal, '\0', sizeof(auth->source_principal)) == NULL ||
        memchr(auth->source_session_role, '\0', sizeof(auth->source_session_role)) == NULL ||
        memchr(auth->schema, '\0', sizeof(auth->schema)) == NULL ||
        memchr(auth->relation, '\0', sizeof(auth->relation)) == NULL)
        return false;
    rel = relation_open(relid, AccessShareLock);
    if (rel->rd_rel->relkind != RELKIND_RELATION ||
        rel->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT ||
        strcmp(NameStr(rel->rd_rel->relname), auth->relation) != 0 ||
        !RelFileLocatorEquals(rel->rd_locator, *locator))
    {
        relation_close(rel, NoLock);
        return false;
    }
    {
        char *namespace = get_namespace_name(RelationGetNamespace(rel));
        if (namespace == NULL || strcmp(namespace, auth->schema) != 0)
        {
            if (namespace != NULL) pfree(namespace);
            relation_close(rel, NoLock);
            return false;
        }
        pfree(namespace);
    }
    relation_close(rel, NoLock);
    tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
    if (!HeapTupleIsValid(tuple))
        return false;
    if (HeapTupleHeaderXminFrozen(tuple->t_data))
    {
        ReleaseSysCache(tuple);
        return false;
    }
    creation_xid = HeapTupleHeaderGetRawXmin(tuple->t_data);
    ReleaseSysCache(tuple);
    if (!TransactionIdIsNormal(creation_xid) ||
        TransactionIdIsCurrentTransactionId(creation_xid) ||
        !TransactionIdDidCommit(creation_xid))
        return false;

    extension = get_extension_oid("pg_partdist", false);
    receipt_oid = get_relname_relid("shardpg_worker_creation_receipt",
                                   get_namespace_oid("partdist", false));
    if (!OidIsValid(receipt_oid))
        ereport(ERROR, (errmsg("worker creation receipt table is missing")));
    receipt_relation = relation_open(receipt_oid, AccessShareLock);
    tuple = SearchSysCache1(EXTENSIONOID, ObjectIdGetDatum(extension));
    if (!HeapTupleIsValid(tuple))
        elog(ERROR, "pg_partdist extension identity disappeared");
    owner = ((Form_pg_extension) GETSTRUCT(tuple))->extowner;
    ReleaseSysCache(tuple);
    if (receipt_relation->rd_rel->relkind != RELKIND_RELATION ||
        receipt_relation->rd_rel->relpersistence != RELPERSISTENCE_PERMANENT ||
        receipt_relation->rd_rel->relowner != owner ||
        getExtensionOfObject(RelationRelationId, receipt_oid) != extension)
        ereport(ERROR, (errmsg("worker creation receipt table is not owned by pg_partdist")));
    relation_close(receipt_relation, NoLock);
    memset(&item, 0, sizeof(item));
    item.auth = *auth; item.relid = relid; item.locator = *locator;
    worker_receipt_values(&item, creation_xid, values);
    GetUserIdAndSecContext(&old_user, &old_sec);
    PG_TRY();
    {
        SetUserIdAndSecContext(owner, old_sec | SECURITY_LOCAL_USERID_CHANGE |
                               SECURITY_RESTRICTED_OPERATION);
        if (SPI_connect() != SPI_OK_CONNECT)
            elog(ERROR, "could not connect SPI to check worker creation receipt");
        rc = SPI_execute_with_args(
            "SELECT xmin FROM partdist.shardpg_worker_creation_receipt WHERE "
            "operation=$1 AND cluster=$2 AND database_uuid=$3 AND allocation=$4 "
            "AND source_incarnation=$5 AND target_incarnation=$6 AND shard_id=$7 "
            "AND data_group=$8 AND group_generation=$9 AND local_incarnation=$10 "
            "AND source_system_identifier=$11 AND target_system_identifier=$12 "
            "AND control_index=$13 AND control_term=$14 AND node_pair=$15 AND database_oid=$16 "
            "AND relation_oid=$17 AND tablespace_oid=$18 AND locator_database_oid=$19 "
            "AND relfilenumber=$20 AND control_digest=$21 AND source_principal=$22 "
            "AND source_session_role=$23 AND creation_xid=$24 AND source_auth_method=$25 "
            "AND schema_name=$26 AND relation_name=$27",
            27, (Oid *) worker_receipt_types, values, NULL, true, 1);
        if (rc != SPI_OK_SELECT)
            elog(ERROR, "could not verify worker creation receipt (SPI status %d)", rc);
        if (SPI_processed == 1)
        {
            bool isnull;
            Datum xmin = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
            TransactionId receipt_xid = DatumGetTransactionId(xmin);
            matched = !isnull && TransactionIdIsNormal(receipt_xid) &&
                !TransactionIdIsCurrentTransactionId(receipt_xid) && TransactionIdDidCommit(receipt_xid);
        }
        if (SPI_finish() != SPI_OK_FINISH)
            elog(ERROR, "could not finish worker creation receipt verification");
    }
    PG_FINALLY();
    {
        SetUserIdAndSecContext(old_user, old_sec);
    }
    PG_END_TRY();
    return matched;
}
typedef void (*worker_precreate_hook_type)(Relation rel);
static worker_precreate_hook_type previous_precreate_hook;
static bool precreate_hook_installed;
typedef void (*citus_task_hook_type)(Oid relation, uint64 shard, uint32 group,
                                     List **commands);
static bool citus_task_hook_installed;

/* Authentication context is backend-local; recheck it after every callback
 * that could run SQL, rather than trusting the session observed at begin. */
static bool
worker_session_matches(const ShardWorkerCreateAuthorization *auth)
{
    const char *authenticated;
    char *role;
    bool scram, verified_cert;
    bool matches;

    if (auth == NULL || MyProcPort == NULL || MyBackendType != B_BACKEND ||
        MyClientConnectionInfo.authn_id == NULL || MyProcPort->user_name == NULL ||
        GetUserId() != GetSessionUserId() ||
        memchr(auth->source_principal, '\0', sizeof(auth->source_principal)) == NULL ||
        memchr(auth->source_session_role, '\0', sizeof(auth->source_session_role)) == NULL)
        return false;
    authenticated = MyClientConnectionInfo.authn_id;
    role = GetUserNameFromId(GetSessionUserId(), false);
    scram = MyClientConnectionInfo.auth_method == uaSCRAM &&
        strcmp(authenticated, role) == 0;
    verified_cert = MyClientConnectionInfo.auth_method == uaCert &&
        MyProcPort->ssl_in_use && MyProcPort->peer_cert_valid;
    matches = (scram || verified_cert) &&
        auth->source_auth_method == (scram ? SHARD_WORKER_AUTH_SCRAM : SHARD_WORKER_AUTH_CERT) &&
        strcmp(MyProcPort->user_name, role) == 0 &&
        strcmp(auth->source_principal, authenticated) == 0 &&
        strcmp(auth->source_session_role, role) == 0 &&
        auth->database_oid == MyDatabaseId &&
        auth->target_system_identifier == GetSystemIdentifier();
    pfree(role);
    return matches;
}

typedef struct ShardpgWorkerCreatePolicyV1
{
    uint32 version;
    int (*database_state)(void);
    citus_task_hook_type expected_hook;
} ShardpgWorkerCreatePolicyV1;

/* The provider must distinguish independently proven disabled history from
 * missing/corrupt enabled history, and validate the current database UUID. */
static int
worker_citus_database_state(void)
{
    typedef int (*DatabaseStateProvider)(Oid, ShardManagedDatabaseProofV1 *);
    void **slot = find_rendezvous_variable("partdist_verified_citus_database_state_v1");
    ShardManagedDatabaseProofV1 proof;
    pg_uuid_t zero = {{0}};
    int state;

    if (*slot == NULL || !OidIsValid(MyDatabaseId))
        return -1;
    memset(&proof, 0, sizeof(proof));
    state = ((DatabaseStateProvider) *slot)(MyDatabaseId, &proof);
    if (state == 0)
        return 0;
    if (state != 1 || proof.database_oid != MyDatabaseId ||
        proof.system_identifier != GetSystemIdentifier() ||
        proof.node_id == 0 || proof.node_id >= PG_UINT16_MAX ||
        proof.control_index == 0 || proof.control_term == 0 ||
        memcmp(&proof.request, &zero, sizeof(zero)) == 0 ||
        memcmp(&proof.cluster, &zero, sizeof(zero)) == 0 ||
        memcmp(&proof.database, &zero, sizeof(zero)) == 0 ||
        memcmp(&proof.node_incarnation, &zero, sizeof(zero)) == 0)
        return -1;
    return 1;
}

/* This runs only at the patched Citus task construction point.  The provider
 * must publish and authenticate the exact original request before returning;
 * neither the shard name nor a caller-supplied UUID grants authorization. */
static void
worker_citus_task(Oid relation, uint64 shard, uint32 group, List **commands)
{
    ShardCitusTaskProviderV1 **slot;
    ShardCitusTaskProviderV1 *provider;
    pg_uuid_t operation;
    char *uuid;

    if (!OidIsValid(relation) || shard == 0 || commands == NULL || *commands == NIL)
        ereport(ERROR, (errmsg("invalid Citus worker shard creation task")));
    if (ShardSchemaCreateTask(relation, shard, group, commands))
        return;
    slot = (ShardCitusTaskProviderV1 **)
        find_rendezvous_variable("partdist_verified_citus_create_task_v1");
    provider = *slot;
    memset(&operation, 0, sizeof(operation));
    if (provider == NULL || provider->version != 1 || provider->struct_size != sizeof(*provider) ||
        provider->authorize_task == NULL)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("Citus shard creation lacks a verified control authorization"),
                        errhint("Complete authenticated control authorization and resume the original request.")));
    if (!ShardRecoveryTryEnterTransaction())
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("node recovery has not admitted this shard creation transaction"),
                        errhint("Wait for verified recovery and retry the original request.")));
    if (!provider->authorize_task(relation, shard, group, *commands, &operation) ||
        memcmp(&operation, &(pg_uuid_t) {{0}}, sizeof(operation)) == 0)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("Citus shard creation lacks a verified control authorization"),
                        errhint("Complete authenticated control authorization and resume the original request.")));
    uuid = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&operation)));
    *commands = lcons(psprintf("SELECT partdist.worker_create_begin('%s'::uuid)", uuid),
                      *commands);
    *commands = lappend(*commands,
                        psprintf("SELECT partdist.worker_create_finish('%s'::uuid)", uuid));
    pfree(uuid);
}

static ShardpgWorkerCreatePolicyV1 citus_task_policy =
    {1, worker_citus_database_state, worker_citus_task};

/* Citus may load after pg_partdist. Never overwrite a different hook. */
void
ShardWorkerCreateEnsureCitusHook(void)
{
    citus_task_hook_type *slot = (citus_task_hook_type *)
        dlsym(RTLD_DEFAULT, "shardpg_worker_create_task_hook");
    const uint32 *version = (const uint32 *)
        dlsym(RTLD_DEFAULT, "shardpg_worker_create_task_hook_version");

    if (slot == NULL || version == NULL || *version != 2)
        return;
    if (*slot == NULL)
        *slot = worker_citus_task;
    citus_task_hook_installed = (*slot == worker_citus_task);
}

static void
worker_precreate(Relation rel)
{
    char *namespace;
    Form_pg_class row;

    ShardSchemaCreatePrecreate(rel);

    if (scope.active)
    {
        if (!worker_session_matches(&scope.auth))
            ereport(ERROR, (errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
                            errmsg("worker creation authentication context changed")));
        if (!ShardRecoveryTransactionHeld())
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("worker creation lost its node recovery transaction lease")));
        row = rel->rd_rel;
        namespace = get_namespace_name(row->relnamespace);
        if (namespace != NULL && strcmp(namespace, scope.auth.schema) == 0 &&
            strcmp(NameStr(row->relname), scope.auth.relation) == 0)
        {
            if (scope.prepared || scope.invalid || row->relkind != RELKIND_RELATION ||
                row->relam != HEAP_TABLE_AM_OID ||
                row->relpersistence != RELPERSISTENCE_PERMANENT ||
                !OidIsValid(RelationGetRelid(rel)) ||
                !OidIsValid(rel->rd_locator.spcOid) || !OidIsValid(rel->rd_locator.dbOid) ||
                !RelFileNumberIsValid(rel->rd_locator.relNumber))
                ereport(ERROR, (errmsg("invalid worker shard precreation identity")));
            scope.locator = rel->rd_locator;
            scope.relid = RelationGetRelid(rel);
            scope.creation_subid = GetCurrentSubTransactionId();
            ShardDurablePinTransaction();
            if (!ShardStorageTryCreateLock(scope.relid))
                ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                                errmsg("worker shard storage is busy"),
                                errhint("Retry the same creation request after current storage operations complete.")));
            /* No physical file or SMGR_CREATE exists yet. The provider must
             * durably bind this complete locator to the authenticated request. */
            scope.provider->before_capture(&scope.auth, scope.relid, &scope.locator);
            scope.prepared = true;
            if (!ShardWorkerCreateGetOwner(scope.relid, &scope.owner) ||
                !PartWALSyncReserveFresh(scope.relid, &scope.locator, &scope.owner))
                ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                                errmsg("worker shard physical locator is already registered or ParWAL is unavailable"),
                                errhint("Preserve the original creation request and reconcile the existing locator history.")));
            scope.reserved = true;
        }
    }
    if (previous_precreate_hook)
        previous_precreate_hook(rel);
    if (scope.active && scope.prepared && scope.relid == RelationGetRelid(rel) &&
        memcmp(&scope.locator, &rel->rd_locator, sizeof(scope.locator)) != 0)
        ereport(ERROR, (errmsg("worker shard locator changed during precreation")));
}

static void
worker_create_xact(XactEvent event, void *arg)
{
    WorkerCreateScope *item;

    if (!scope.active && finished_scopes == NULL)
        return;
    if (event == XACT_EVENT_PRE_PREPARE)
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("prepared transactions cannot contain a worker shard creation request")));
    if (event == XACT_EVENT_PRE_COMMIT)
    {
        if (scope.active)
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("worker shard creation has not been verified and finished")));
        for (item = finished_scopes; item != NULL; item = item->next)
            if (!item->finished || item->invalid)
                ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                                errmsg("a worker shard creation was invalidated before commit")));
    }
    if ((event == XACT_EVENT_ABORT || event == XACT_EVENT_COMMIT) && scope.reserved)
        PartWALSyncFinishFresh(scope.relid, &scope.owner, event == XACT_EVENT_COMMIT);
    if (event == XACT_EVENT_ABORT || event == XACT_EVENT_COMMIT)
        for (item = finished_scopes; item != NULL; item = item->next)
            if (item->reserved)
                PartWALSyncFinishFresh(item->relid, &item->owner, event == XACT_EVENT_COMMIT);
    if (event == XACT_EVENT_ABORT || event == XACT_EVENT_COMMIT ||
        event == XACT_EVENT_PREPARE)
    {
        memset(&scope, 0, sizeof(scope));
        finished_scopes = NULL;
    }
}

static void
worker_create_subxact(SubXactEvent event, SubTransactionId mySubid,
                      SubTransactionId parentSubid, void *arg)
{
    WorkerCreateScope **link = &finished_scopes;

    if (scope.active && event == SUBXACT_EVENT_ABORT_SUB && scope.reserved &&
        scope.creation_subid == mySubid)
    {
        PartWALSyncFinishFresh(scope.relid, &scope.owner, false);
        scope.reserved = false;
        scope.invalid = true;
    }
    else if (scope.active && event == SUBXACT_EVENT_COMMIT_SUB && scope.creation_subid == mySubid)
        scope.creation_subid = parentSubid;
    if (scope.active && event == SUBXACT_EVENT_ABORT_SUB && scope.subid == mySubid)
    {
        if (scope.reserved)
            PartWALSyncFinishFresh(scope.relid, &scope.owner, false);
        memset(&scope, 0, sizeof(scope));
    }
    else if (scope.active && event == SUBXACT_EVENT_ABORT_SUB)
        scope.invalid = true;
    else if (scope.active && event == SUBXACT_EVENT_COMMIT_SUB && scope.subid == mySubid)
        scope.subid = parentSubid;

    while (*link != NULL)
    {
        WorkerCreateScope *item = *link;
        if (event == SUBXACT_EVENT_ABORT_SUB && item->subid == mySubid)
        {
            if (item->reserved)
                PartWALSyncFinishFresh(item->relid, &item->owner, false);
            *link = item->next;
            pfree(item);
            continue;
        }
        if (event == SUBXACT_EVENT_ABORT_SUB &&
            (item->creation_subid == mySubid || item->finish_subid == mySubid))
        {
            if (item->reserved)
                PartWALSyncFinishFresh(item->relid, &item->owner, false);
            item->reserved = false;
            item->invalid = true;
        }
        if (event == SUBXACT_EVENT_COMMIT_SUB)
        {
            if (item->subid == mySubid) item->subid = parentSubid;
            if (item->creation_subid == mySubid) item->creation_subid = parentSubid;
            if (item->finish_subid == mySubid) item->finish_subid = parentSubid;
        }
        link = &item->next;
    }
}

void
ShardWorkerCreateInit(void)
{
    worker_precreate_hook_type *slot = (worker_precreate_hook_type *)
        dlsym(RTLD_DEFAULT, "shardpg_relation_precreate_hook");
    const uint32 *version = (const uint32 *)
        dlsym(RTLD_DEFAULT, "shardpg_relation_precreate_hook_version");
    *find_rendezvous_variable("partdist_require_worker_create_task_v1") =
        (void *) &citus_task_policy;
    *find_rendezvous_variable("partdist_worker_create_policy_v2") =
        (void *) &citus_task_policy;
    *find_rendezvous_variable("partdist_worker_creation_receipt_matches_v2") =
        (void *) ShardWorkerCreationReceiptMatches;
    if (slot != NULL && version != NULL && *version == 1)
    {
        previous_precreate_hook = *slot;
        *slot = worker_precreate;
        precreate_hook_installed = true;
    }
    ShardWorkerCreateEnsureCitusHook();
    RegisterXactCallback(worker_create_xact, NULL);
    RegisterSubXactCallback(worker_create_subxact, NULL);
}

PG_FUNCTION_INFO_V1(partdist_worker_create_capabilities);
Datum
partdist_worker_create_capabilities(PG_FUNCTION_ARGS)
{
    worker_precreate_hook_type *pgslot = (worker_precreate_hook_type *)
        dlsym(RTLD_DEFAULT, "shardpg_relation_precreate_hook");
    const uint32 *pgversion = (const uint32 *)
        dlsym(RTLD_DEFAULT, "shardpg_relation_precreate_hook_version");
    citus_task_hook_type *citusslot = (citus_task_hook_type *)
        dlsym(RTLD_DEFAULT, "shardpg_worker_create_task_hook");
    const uint32 *citusversion = (const uint32 *)
        dlsym(RTLD_DEFAULT, "shardpg_worker_create_task_hook_version");
    ShardWorkerCreateProviderV2 **slot = (ShardWorkerCreateProviderV2 **)
        find_rendezvous_variable("partdist_verified_worker_create_provider_v2");
    ShardWorkerCreateProviderV2 *p = *slot;
    void **branch = find_rendezvous_variable("partdist_verified_worker_create_branch_v2");
    void **branch_set = find_rendezvous_variable("partdist_verified_worker_create_branch_set_v3");
    void **citus_database_state = find_rendezvous_variable("partdist_verified_citus_database_state_v1");
    ShardCitusTaskProviderV1 **citus_provider = (ShardCitusTaskProviderV1 **)
        find_rendezvous_variable("partdist_verified_citus_create_task_v1");
    void **bind = find_rendezvous_variable("partdist_verified_managed_database_bind_v1");
    void **db_recovery = find_rendezvous_variable("partdist_verified_recovery_database_v1");
    void **fileset_recovery = find_rendezvous_variable("partdist_verified_recovery_fileset_v1");
    const uint32 *scram_version = (const uint32 *)
        dlsym(RTLD_DEFAULT, "shardpg_scram_plus_probe_version");
    void *scram_probe = dlsym(RTLD_DEFAULT, "shardpg_scram_plus_authenticated_v1");
    bool complete = p != NULL && p->version == 2 && p->struct_size == sizeof(*p) && p->begin != NULL &&
        p->before_capture != NULL && p->finish != NULL && p->utility_allowed != NULL;
    char *json = psprintf("{\"pg_symbol_present\":%s,\"pg_version\":%u,"
                          "\"pg_bound\":%s,\"citus_symbol_present\":%s,"
                          "\"citus_version\":%u,\"citus_slot_nonnull\":%s,"
                          "\"citus_consumer_installed\":%s,\"citus_task_provider_present\":%s,\"provider_version\":%u,"
                          "\"provider_callbacks_complete\":%s,\"branch_verifier_present\":%s,"
                          "\"branch_set_verifier_present\":%s,\"citus_database_state_provider_present\":%s,"
                          "\"db_bind_provider_present\":%s,\"recovery_database_provider_present\":%s,"
                          "\"recovery_fileset_provider_present\":%s,"
                          "\"native_immutable_schema_profile_version\":%u,"
                          "\"scram_plus_probe_version\":%u,\"scram_plus_probe_present\":%s,"
                          "\"current_authorization_proven\":false}",
                          pgslot ? "true" : "false", pgversion ? *pgversion : 0,
                          pgslot && precreate_hook_installed && *pgslot == worker_precreate ? "true" : "false",
                          citusslot ? "true" : "false", citusversion ? *citusversion : 0,
                          citusslot && *citusslot ? "true" : "false",
                          citusslot && citus_task_hook_installed && *citusslot == worker_citus_task ? "true" : "false",
                          *citus_provider && (*citus_provider)->version == 1 &&
                          (*citus_provider)->struct_size == sizeof(**citus_provider) &&
                          (*citus_provider)->authorize_task ? "true" : "false",
                          p ? p->version : 0,
                          complete ? "true" : "false", *branch ? "true" : "false",
                          *branch_set ? "true" : "false", *citus_database_state ? "true" : "false",
                          *bind ? "true" : "false", *db_recovery ? "true" : "false",
                          *fileset_recovery ? "true" : "false",
                          ShardSchemaCreateInstalled() ? 1U : 0U,
                          scram_version ? *scram_version : 0,
                          scram_version && *scram_version == 1 && scram_probe ? "true" : "false");
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(json)));
}

PG_FUNCTION_INFO_V1(partdist_worker_create_begin);
Datum
partdist_worker_create_begin(PG_FUNCTION_ARGS)
{
    pg_uuid_t *request = PG_GETARG_UUID_P(0);
    ShardWorkerCreateProviderV2 **slot;
    ShardWorkerCreateProviderV2 *provider;
    ShardWorkerCreateAuthorization auth;
    WorkerCreateScope *item;
    const char *authenticated;
    const char *session_role;
    const pg_uuid_t zero = {{0}};
    const uint8 zero_digest[32] = {0};
    bool scram;
    bool verified_cert;

    if (scope.active)
        ereport(ERROR, (errmsg("a worker shard creation request is already active")));
    for (item = finished_scopes; item != NULL; item = item->next)
        if (memcmp(&item->auth.operation, request, sizeof(*request)) == 0)
            ereport(ERROR, (errcode(ERRCODE_DUPLICATE_OBJECT),
                            errmsg("worker shard creation request is already present in this transaction"),
                            errhint("Resume the original request; do not execute its creation task twice.")));
    if (!precreate_hook_installed)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("PostgreSQL worker shard precreation hook is unavailable"),
                        errhint("Install the matching PostgreSQL patch before enabling worker creation.")));
    authenticated = MyClientConnectionInfo.authn_id;
    if (MyProcPort == NULL || MyBackendType != B_BACKEND || authenticated == NULL ||
        GetUserId() != GetSessionUserId())
        ereport(ERROR, (errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
                        errmsg("worker shard creation requires an authenticated node session"),
                        errhint("Use the registered per-node service identity without trust or SET ROLE.")));
    session_role = GetUserNameFromId(GetSessionUserId(), false);
    if (MyProcPort->user_name == NULL || strcmp(session_role, MyProcPort->user_name) != 0)
        ereport(ERROR, (errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
                        errmsg("worker shard creation session role differs from the authenticated login")));
    scram = MyClientConnectionInfo.auth_method == uaSCRAM &&
        strcmp(authenticated, session_role) == 0;
    verified_cert = MyClientConnectionInfo.auth_method == uaCert &&
        MyProcPort->ssl_in_use && MyProcPort->peer_cert_valid;
    if (!scram && !verified_cert)
        ereport(ERROR, (errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
                        errmsg("worker shard creation requires SCRAM or a verified client certificate"),
                        errhint("TLS or an unverified certificate alone does not authenticate a node.")));
    slot = (ShardWorkerCreateProviderV2 **)
        find_rendezvous_variable("partdist_verified_worker_create_provider_v2");
    provider = *slot;
    if (provider == NULL || provider->version != 2 || provider->struct_size != sizeof(*provider) || provider->begin == NULL ||
        provider->before_capture == NULL || provider->finish == NULL ||
        provider->utility_allowed == NULL)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("verified worker shard creation is unavailable"),
                        errhint("Install a compatible admission provider and complete its authenticated control authorization and durable history setup.")));
    if (!ShardRecoveryTryEnterTransaction())
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("node recovery has not admitted this worker creation transaction"),
                        errhint("Wait for verified recovery and retry the original request.")));
    memset(&auth, 0, sizeof(auth));
    if (memcmp(request, &zero, sizeof(zero)) == 0 ||
        !provider->begin(request, &auth) ||
        memcmp(&auth.operation, request, sizeof(*request)) != 0 ||
        memcmp(&auth.cluster, &zero, sizeof(zero)) == 0 ||
        memcmp(&auth.allocation, &zero, sizeof(zero)) == 0 ||
        memcmp(&auth.database, &zero, sizeof(zero)) == 0 ||
        memcmp(&auth.source_incarnation, &zero, sizeof(zero)) == 0 ||
        memcmp(&auth.target_incarnation, &zero, sizeof(zero)) == 0 ||
        memcmp(auth.control_digest, zero_digest, sizeof(zero_digest)) == 0 ||
        auth.source_node == 0 || auth.source_node >= PG_UINT16_MAX ||
        auth.target_node == 0 || auth.target_node >= PG_UINT16_MAX ||
        auth.source_auth_method != (scram ? SHARD_WORKER_AUTH_SCRAM : SHARD_WORKER_AUTH_CERT) ||
        auth.source_system_identifier == 0 ||
        auth.target_system_identifier != GetSystemIdentifier() ||
        auth.database_oid != MyDatabaseId || !OidIsValid(auth.database_oid) ||
        auth.shard_id == 0 || auth.data_group == 0 || auth.group_generation == 0 ||
        auth.target_local_incarnation == 0 || auth.control_index == 0 || auth.control_term == 0 ||
        memchr(auth.source_principal, '\0', sizeof(auth.source_principal)) == NULL ||
        strcmp(auth.source_principal, authenticated) != 0 ||
        memchr(auth.source_session_role, '\0', sizeof(auth.source_session_role)) == NULL ||
        strcmp(auth.source_session_role, session_role) != 0 ||
        !worker_session_matches(&auth) ||
        auth.schema[0] == '\0' || auth.relation[0] == '\0' ||
        memchr(auth.schema, '\0', sizeof(auth.schema)) == NULL ||
        memchr(auth.relation, '\0', sizeof(auth.relation)) == NULL)
        ereport(ERROR, (errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
                        errmsg("worker shard creation authorization is invalid or stale")));
    for (item = finished_scopes; item != NULL; item = item->next)
        if (item->auth.shard_id == auth.shard_id ||
            (strcmp(item->auth.schema, auth.schema) == 0 &&
             strcmp(item->auth.relation, auth.relation) == 0))
            ereport(ERROR, (errcode(ERRCODE_DUPLICATE_OBJECT),
                            errmsg("worker shard is already part of this transaction"),
                            errhint("Resume its original creation request instead of issuing a new one.")));
    memset(&scope, 0, sizeof(scope));
    scope.active = true;
    scope.auth = auth;
    scope.provider = provider;
    scope.subid = GetCurrentSubTransactionId();
    scope.top_xid = GetTopTransactionId();
    PG_RETURN_VOID();
}

bool
ShardWorkerCreateBeforeCapture(Oid relid)
{
    HeapTuple tuple;
    Form_pg_class row;
    char *namespace;
    char *name;
    Relation rel;

    if (!scope.active)
        return false;
    namespace = get_namespace_name(get_rel_namespace(relid));
    name = get_rel_name(relid);
    if (namespace == NULL || name == NULL || strcmp(namespace, scope.auth.schema) != 0 ||
        strcmp(name, scope.auth.relation) != 0)
        return false;
    if (!scope.prepared || scope.observed || scope.finished || scope.invalid ||
        scope.relid != relid)
        ereport(ERROR, (errmsg("worker shard creation observed more than one matching relation")));
    tuple = SearchSysCache1(RELOID, ObjectIdGetDatum(relid));
    if (!HeapTupleIsValid(tuple))
        elog(ERROR, "worker shard relation disappeared during creation");
    row = (Form_pg_class) GETSTRUCT(tuple);
    if (row->relkind != RELKIND_RELATION || row->relpersistence != RELPERSISTENCE_PERMANENT ||
        !TransactionIdIsCurrentTransactionId(HeapTupleHeaderGetRawXmin(tuple->t_data)))
    {
        ReleaseSysCache(tuple);
        ereport(ERROR, (errmsg("worker shard relation was not created by the current transaction")));
    }
    ReleaseSysCache(tuple);
    rel = relation_open(relid, AccessShareLock);
    if (memcmp(&scope.locator, &rel->rd_locator, sizeof(scope.locator)) != 0)
        ereport(ERROR, (errmsg("worker shard physical locator changed after precreation authorization")));
    relation_close(rel, NoLock);
    scope.observed = true;
    return true;
}

void
ShardWorkerCreateCaptured(Oid relid)
{
    if (!scope.active || !scope.observed || scope.relid != relid || scope.capture_attempted)
        elog(ERROR, "invalid worker shard capture state");
    /* The legacy initializer may return without registering; this records
     * only that it ran. The provider must prove strict capture in finish. */
    scope.capture_attempted = true;
}

/* No catalog access or I/O: registration may be invoked under an LWLock.
 * Do not allow any registration during the small window before the target's
 * intent is durable, including a reentrant call by a chained object hook. */
void
ShardWorkerCreateRegisterGuard(void)
{
    if (scope.active && !scope.prepared)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("ParWAL registration is blocked until the worker creation intent is durable")));
}

bool
ShardWorkerCreateGetOwner(Oid shard, ShardWorkerCreateOwner *owner)
{
    WorkerCreateScope *item = NULL;

    if (owner == NULL)
        return false;
    if (scope.active && scope.prepared && scope.relid == shard && !scope.invalid)
        item = &scope;
    else
        for (item = finished_scopes; item != NULL; item = item->next)
            if (item->prepared && item->relid == shard && !item->invalid)
                break;
    if (item == NULL)
        return false;
    memset(owner, 0, sizeof(*owner));
    owner->pid = MyProcPid;
    owner->operation = item->auth.operation;
    owner->cluster = item->auth.cluster;
    owner->target_incarnation = item->auth.target_incarnation;
    return true;
}

bool
ShardWorkerCreateSingleShardProof(const char *gid, uint64 gxid, Oid *relid)
{
    typedef bool (*VerifyBranch)(const ShardWorkerCreateAuthorization *, Oid,
                                 const RelFileLocator *, const char *, uint64);
    void **slot;
    TransactionId xid;
    WorkerCreateScope *item = finished_scopes;
    ShardWorkerCreateAuthorization expected_auth;
    RelFileLocator expected_locator;
    Oid expected_relid;

    if (relid != NULL)
        *relid = InvalidOid;
    if (gid == NULL || gid[0] == '\0' || strlen(gid) >= GIDSIZE || gxid == 0 ||
        scope.active || item == NULL || item->next != NULL || !item->observed ||
        !item->capture_attempted || !item->finished || item->invalid ||
        !IsTransactionState() || !TransactionIdIsValid(item->top_xid) ||
        GetTopTransactionIdIfAny() != item->top_xid || !worker_session_matches(&item->auth) ||
        !ShardRecoveryTransactionHeld())
        return false;
    xid = item->top_xid;
    expected_auth = item->auth;
    expected_locator = item->locator;
    expected_relid = item->relid;
    slot = find_rendezvous_variable("partdist_verified_worker_create_branch_v2");
    if (*slot == NULL ||
        !((VerifyBranch) *slot)(&expected_auth, expected_relid, &expected_locator, gid, gxid))
        return false;
    if (scope.active || finished_scopes != item || item->next != NULL ||
        item->invalid || !item->finished || !IsTransactionState() ||
        item->top_xid != xid || GetTopTransactionIdIfAny() != xid ||
        !worker_session_matches(&item->auth) || !ShardRecoveryTransactionHeld() ||
        item->relid != expected_relid ||
        !RelFileLocatorEquals(item->locator, expected_locator) ||
        memcmp(&item->auth, &expected_auth, sizeof(expected_auth)) != 0)
        return false;
    if (relid != NULL)
        *relid = item->relid;
    return true;
}

bool
ShardWorkerCreateBranchProof(const char *gid, uint64 gxid, int *count)
{
    typedef bool (*VerifyBranchSet)(const ShardWorkerCreateBranchItem *, int,
                                    const char *, uint64);
    WorkerCreateScope *item;
    ShardWorkerCreateBranchItem *items;
    TransactionId xid;
    void **slot;
    int n = 0, i, j;
    bool verified;

    if (count != NULL)
        *count = 0;
    if (gid == NULL || gid[0] == '\0' || strlen(gid) >= GIDSIZE || gxid == 0 ||
        scope.active || finished_scopes == NULL || !IsTransactionState() ||
        !ShardRecoveryTransactionHeld())
        return false;
    xid = GetTopTransactionIdIfAny();
    if (!TransactionIdIsValid(xid))
        return false;
    for (item = finished_scopes; item != NULL; item = item->next)
    {
        if (!item->observed || !item->capture_attempted || !item->finished ||
            item->invalid || item->top_xid != xid || !OidIsValid(item->relid) ||
            !worker_session_matches(&item->auth) ||
            n >= (int) (MaxAllocSize / sizeof(*items)))
            return false;
        ++n;
    }
    items = palloc0((Size) n * sizeof(*items));
    for (item = finished_scopes, i = 0; item != NULL; item = item->next, ++i)
    {
        items[i].auth = item->auth;
        items[i].relid = item->relid;
        items[i].locator = item->locator;
        for (j = 0; j < i; ++j)
            if (items[j].relid == items[i].relid ||
                items[j].auth.shard_id == items[i].auth.shard_id ||
                memcmp(&items[j].auth.operation, &items[i].auth.operation,
                       sizeof(items[i].auth.operation)) == 0 ||
                RelFileLocatorEquals(items[j].locator, items[i].locator))
            {
                pfree(items);
                return false;
            }
    }
    slot = find_rendezvous_variable("partdist_verified_worker_create_branch_set_v3");
    verified = *slot != NULL && ((VerifyBranchSet) *slot)(items, n, gid, gxid);
    if (verified && (!IsTransactionState() || scope.active ||
                     GetTopTransactionIdIfAny() != xid))
        verified = false;
    /* Provider calls must not change the backend-local transaction write set. */
    for (item = finished_scopes, i = 0; verified && item != NULL; item = item->next, ++i)
        if (i >= n || !item->finished || item->invalid || item->top_xid != xid ||
            !worker_session_matches(&item->auth) ||
            item->relid != items[i].relid ||
            !RelFileLocatorEquals(item->locator, items[i].locator) ||
            memcmp(&item->auth, &items[i].auth, sizeof(item->auth)) != 0)
            verified = false;
    if (verified && i != n)
        verified = false;
    if (verified && count != NULL)
        *count = n;
    pfree(items);
    return verified;
}

void
ShardWorkerCreateUtilityGuard(Node *utility)
{
    WorkerCreateScope *item;

    if (utility == NULL || IsA(utility, TransactionStmt))
        return;
    if (scope.active && !scope.provider->utility_allowed(&scope.auth, utility))
        ereport(ERROR, (errmsg("utility command is not allowed during worker shard creation")));
    for (item = finished_scopes; item != NULL; item = item->next)
        if (!item->provider->utility_allowed(&item->auth, utility))
            ereport(ERROR, (errmsg("utility command is not allowed while a worker shard creation is pending")));
}

PG_FUNCTION_INFO_V1(partdist_worker_create_finish);
Datum
partdist_worker_create_finish(PG_FUNCTION_ARGS)
{
    pg_uuid_t *request = PG_GETARG_UUID_P(0);
    WorkerCreateScope *item;
    if (!scope.active || !scope.observed || !scope.capture_attempted || scope.finishing || scope.finished || scope.invalid ||
        !worker_session_matches(&scope.auth) || !ShardRecoveryTransactionHeld() ||
        memcmp(&scope.auth.operation, request, sizeof(*request)) != 0)
        ereport(ERROR, (errmsg("worker shard creation scope is incomplete or does not match the request")));
    /* Allocate first: the provider may persist its receipt independently. */
    item = MemoryContextAlloc(TopTransactionContext, sizeof(*item));
    *item = scope;
    scope.finishing = true;
    worker_record_creation(item);
    scope.provider->finish(&scope.auth, scope.relid, &scope.locator);
    if (!scope.active || !scope.finishing || scope.invalid || scope.finished ||
        !worker_session_matches(&scope.auth) || !ShardRecoveryTransactionHeld() ||
        scope.relid != item->relid || scope.provider != item->provider ||
        scope.top_xid != item->top_xid || GetTopTransactionIdIfAny() != item->top_xid ||
        !RelFileLocatorEquals(scope.locator, item->locator) ||
        memcmp(&scope.auth, &item->auth, sizeof(scope.auth)) != 0)
        ereport(ERROR, (errmsg("worker shard creation scope changed while its receipt was verified")));
    scope.finishing = false;
    scope.finished = true;
    scope.finish_subid = GetCurrentSubTransactionId();
    *item = scope;
    item->next = finished_scopes;
    finished_scopes = item;
    memset(&scope, 0, sizeof(scope));
    PG_RETURN_VOID();
}
