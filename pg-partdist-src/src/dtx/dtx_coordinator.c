/*
 * First-arrival shard coordination.
 *
 * The router owns client/task sockets, never votes or sends PREPARE. It parks
 * each task socket in dtx_handoff and forwards COMMIT to the chosen shard.
 * The shard coordinator seals its own enrolment list and publishes PREPARE.
 * Each original task backend consumes that command, prepares its own native
 * transaction, and votes only from XACT_EVENT_PREPARE (after EndPrepare).
 *
 * The replicated DECISION is also the durable async delivery queue. No task
 * socket or router-local pg_dist_transaction row is required for phase two.
 */
#include "postgres.h"
#include "dtx_coordinator.h"
#include "dtx_rpc.h"
#include "dtx_participant.h"
#include "dtx_pending.h"
#include "dtx_record.h"
#include "gxid.h"
#include "partwal_sync.h"
#include "tso.h"

#include <dlfcn.h>
#include <poll.h>
#include "access/xact.h"
#include "access/xlog.h"
#include "access/transam.h"
#include "storage/procarray.h"
#include "catalog/namespace.h"
#include "catalog/dependency.h"
#include "catalog/pg_proc.h"
#include "commands/dbcommands.h"
#include "commands/extension.h"
#include "distributed/connection_management.h"
#include "distributed/remote_commands.h"
#include "distributed/transaction_management.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "libpq-fe.h"
#include "miscadmin.h"
#include "nodes/makefuncs.h"
#include "postmaster/postmaster.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/lock.h"
#include "common/hashfn.h"
#include "utils/hsearch.h"
#include "storage/latch.h"
#include "utils/builtins.h"
#include "utils/array.h"
#include "catalog/pg_type.h"
#include "utils/guc.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/varlena.h"
#include "utils/wait_event.h"

bool shardpg_first_shard_coordinator = true;
static bool branch_1pc_ready_guc = false;
static bool hooks_installed = false;
static bool router_started = false;
static bool router_transaction_ddl = false;
static void (*prepare_local_catalog)(void) = NULL;
static uint64 branch_native_fullxid = 0;
static int router_ddl_depth = 0;
static bool branch_is_ddl = false;
static bool branch_enlist_dirty = false;
static bool inside_enlist = false;
static bool handing_off = false;
static bool wake_dispatch_on_commit = false;
static int64 pending_coord_notify_dtxid = 0;
static bool in_dispatch_worker = false;
static int prepare_timeout_ms = 30000;
static char branch_gid[NAMEDATALEN];
static int64 branch_xid;
static uint64 branch_connection;
static int64 coordinator;
static int64 branch_shards[DTX_PENDING_MAX_PAIRS];
static Oid branch_partitions[DTX_PENDING_MAX_PAIRS];
static int branch_nshards;
static char coord_host[NAMEDATALEN];
static int coord_port;
static char cached_self_host[NAMEDATALEN];
static int cached_self_port = 0;
static int64 last_ready_coord = 0;
static char last_ready_host[NAMEDATALEN];
static int last_ready_port = 0;

static void router_ready_branches(void);
static void router_handoff_branches(void);
static char rpc_database[NAMEDATALEN];

static void
sync_branch_1pc_ready_guc(void)
{
    bool want = (branch_gid[0] != '\0' && !branch_is_ddl &&
                 !router_started && coordinator == 0 && !handing_off);

    if (branch_1pc_ready_guc != want && IsTransactionState())
    {
        (void) set_config_option("shardpg.branch_1pc_ready",
                                 want ? "on" : "off",
                                 PGC_INTERNAL, PGC_S_SESSION,
                                 GUC_ACTION_LOCAL, true, ERROR, false);
    }
}

typedef void (*BranchHook)(MultiConnection *, StringInfo);
typedef bool (*DelegateHook)(void);

PGDLLEXPORT void DtxDispatchWorkerMain(Datum arg);

static const char *
rpc_host(const char *host)
{
    /* Same single-host aliases as pg_raft_format_conninfo. */
    if (strcmp(host, "master") == 0 || strcmp(host, "coordinator") == 0 ||
        (strncmp(host, "worker", 6) == 0 && strspn(host + 6, "0123456789") == strlen(host + 6)))
        return "127.0.0.1";
    return host;
}

/* Always an independent, synchronous transaction. Never interpolate connection
 * options or credentials into SQL or error messages. Caller owns returned text.
 */
static char *
rpc(const char *host, int port, const char *base, const char *sql)
{
    char portstr[16];
    char options[96];
    const char *keys[] = {"dbname", "host", "port", "user", "application_name",
                          "connect_timeout", "options", NULL};
    const char *values[8];
    char *answer;
    char *socket_config = NULL;
    List *socket_dirs = NIL;

    snprintf(portstr, sizeof(portstr), "%d", port);
    snprintf(options, sizeof(options), "-c synchronous_commit=on -c statement_timeout=%d",
             prepare_timeout_ms + 10000);
    if (!rpc_database[0] && OidIsValid(MyDatabaseId) && IsTransactionState())
        strlcpy(rpc_database, get_database_name(MyDatabaseId), sizeof(rpc_database));
    values[0] = base ? base : (rpc_database[0] ? rpc_database : "postgres");
    values[1] = base ? NULL : rpc_host(host);
    /* Match pg_raft's local participant registration: a local RPC uses the
     * configured Unix socket even if loopback TCP could not bind at startup. */
    if (!base && port == PostPortNumber &&
        (strcmp(values[1], "127.0.0.1") == 0 || strcmp(values[1], "localhost") == 0))
    {
        socket_config = pstrdup(GetConfigOption("unix_socket_directories", false, false));
        if (SplitDirectoriesString(socket_config, ',', &socket_dirs) && socket_dirs != NIL)
            values[1] = (char *) linitial(socket_dirs);
    }
    values[2] = base ? NULL : portstr;
    values[3] = base ? NULL : "postgres";
    values[4] = in_dispatch_worker ? "shardpg_dtx_dispatch" : "shardpg_dtx_internal";
    values[5] = "5";
    values[6] = options;
    values[7] = NULL;
    answer = DtxRpcExecute(keys, values, sql, base != NULL, prepare_timeout_ms + 15000);
    list_free_deep(socket_dirs);
    if (socket_config) pfree(socket_config);
    return answer;
}

static char *
tso_control(const char *sql)
{
    const char *base = GetConfigOption("pg_partdist.tso_conninfo", false, false);
    if (!base || !base[0])
        ereport(ERROR, (errmsg("first-shard coordination requires a TSO connection")));
    return rpc(NULL, 0, base, sql);
}

static void
coordinator_address(int64 gsid, char *host, int *port)
{
    char *sql = psprintf("SELECT coalesce((SELECT n.port::text || ':' || n.hostname "
                         "FROM partdist.partition_map p JOIN partdist.node_map n "
                         "ON n.node_id=p.primary_node WHERE p.partition_id=" INT64_FORMAT "::oid),'')", gsid);
    char *address = tso_control(sql);
    char *separator = strchr(address, ':');

    /* A newly provisioned shard can be ready on the router while group-0
     * apply on this worker still lags. Resolve the chosen coordinator through
     * the same control service that publishes its immutable transaction route,
     * outside the business snapshot. The target still validates Raft leadership.
     * Port comes first, so hostnames/IPv6 addresses need no delimiter escaping. */
    if (!separator || !separator[1])
        ereport(ERROR, (errmsg("DTX coordinator shard has no current leader"),
                        errdetail("Coordinator shard: " INT64_FORMAT, gsid)));
    *separator = '\0';
    *port = pg_strtoint32(address);
    if (*port <= 0 || *port > 65535 || strlen(separator + 1) >= NAMEDATALEN)
        elog(ERROR, "DTX coordinator has an invalid address");
    strlcpy(host, separator + 1, NAMEDATALEN);
    pfree(address);
    pfree(sql);
}

static void
get_self_address(char *self_host, int *self_port)
{
    if (cached_self_port <= 0)
    {
        const char *node = GetConfigOption("pg_raft.node_id", false, false);
        char *sql = psprintf("SELECT hostname,port FROM partdist.node_map WHERE node_id=%d", atoi(node));
        bool isnull;

        SPI_connect();
        PushActiveSnapshot(GetTransactionSnapshot());
        if (SPI_execute(sql, true, 1) != SPI_OK_SELECT || SPI_processed != 1)
            elog(ERROR, "DTX participant has no node address");
        strlcpy(cached_self_host, SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1), NAMEDATALEN);
        cached_self_port = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull));
        if (isnull) elog(ERROR, "DTX participant has no port");
        PopActiveSnapshot();
        SPI_finish();
        pfree(sql);
    }
    strlcpy(self_host, cached_self_host, NAMEDATALEN);
    *self_port = cached_self_port;
}

/* Only a new choice needs a ready local candidate. A later branch can still
 * join a coordinator already published by another worker. The receiver checks
 * leadership again in the autonomous enrollment transaction. */
static bool
first_candidate_ready(int64 shard)
{
    typedef bool (*RoleFn)(int64, bool *, int64 *, TimestampTz *);
    static void **role;
    bool leader = false;
    int64 term;

    if (!role)
        role = find_rendezvous_variable("pg_raft_data_group_role_fn");
    return *role && ((RoleFn) *role)(shard, &leader, &term, NULL) && leader;
}

/* A promoted physical standby shares the system identifier, but belongs to a
 * different timeline. Only the original writable history may prove an abort. */
static char *
business_origin_id(void)
{
    if (RecoveryInProgress())
        return NULL;
    return psprintf(INT64_FORMAT "/%u", (int64) GetSystemIdentifier(), GetWALInsertionTimeLine());
}

PG_FUNCTION_INFO_V1(partdist_dtx_business_origin_id);
Datum
partdist_dtx_business_origin_id(PG_FUNCTION_ARGS)
{
    char *id = business_origin_id();

    if (id == NULL)
        PG_RETURN_NULL();
    PG_RETURN_TEXT_P(cstring_to_text(id));
}

static void
enlist_business(void)
{
    StringInfoData q;
    char *result;
    char self_host[NAMEDATALEN];
    int self_port;
    int i;

    if (!branch_gid[0] || !branch_nshards) return;
    get_self_address(self_host, &self_port);
    initStringInfo(&q);
    if (!coordinator)
        appendStringInfo(&q, "SELECT partdist.dtx_register_business(" INT64_FORMAT "," INT64_FORMAT "," UINT64_FORMAT ",%s,%d,ARRAY[",
                         branch_xid, branch_shards[0], branch_connection,
                         quote_literal_cstr(self_host), self_port);
    else
        appendStringInfo(&q, "SELECT partdist.dtx_enlist_native(" INT64_FORMAT "," INT64_FORMAT ",%s,%s,%d,ARRAY[",
                         branch_xid, coordinator, quote_literal_cstr(branch_gid),
                         quote_literal_cstr(self_host), self_port);
    for (i = 0; i < branch_nshards; i++)
        appendStringInfo(&q, "%s" INT64_FORMAT, i ? "," : "", branch_shards[i]);
    appendStringInfo(&q, "]::bigint[]," UINT64_FORMAT, branch_native_fullxid);
    if (!coordinator)
    {
        char *origin = business_origin_id();
        bool cand_local_leader = first_candidate_ready(branch_shards[0]);

        if (origin == NULL)
            elog(ERROR, "business branch registration requires a writable origin");
        appendStringInfo(&q, ",%s,%u::oid,%s)", quote_literal_cstr(origin), MyDatabaseId,
                         cand_local_leader ? "true" : "false");
        result = tso_control(q.data);
        coordinator = pg_strtoint64(result);
        if (coordinator <= 0) elog(ERROR, "business registration returned no coordinator");
        TsoSetCoordinator(coordinator);
        snprintf(branch_gid, sizeof(branch_gid), "shardpg_fc_" INT64_FORMAT "_" INT64_FORMAT "_" UINT64_FORMAT,
                 branch_xid, coordinator, branch_connection);
        if (cand_local_leader && coordinator == branch_shards[0])
        {
            strlcpy(coord_host, self_host, sizeof(coord_host));
            coord_port = self_port;
        }
        else
            coordinator_address(coordinator, coord_host, &coord_port);
    }
    else
    {
        appendStringInfoChar(&q, ')');
        result = rpc(coord_host, coord_port, NULL, q.data);
        if (strcmp(result, "t") != 0) elog(ERROR, "business branch registration failed");
    }
    pfree(result);
    pfree(q.data);
    branch_enlist_dirty = false;
    sync_branch_1pc_ready_guc();
}


static void
enlist(void)
{
    StringInfoData q;
    char *result;
    char self_host[NAMEDATALEN];
    int self_port;
    int i;

    if (!branch_is_ddl) { enlist_business(); return; }
    if (!branch_gid[0] || !branch_nshards) return;
    get_self_address(self_host, &self_port);

    /* The route is published only AFTER the candidate has admitted this
     * participant. A failed admission must never win the first-arrival race.
     * The TSO serializes publication; the chosen shard owns participants/votes. */
    initStringInfo(&q);
    appendStringInfo(&q, "SELECT partdist.dtx_register_first_native(" INT64_FORMAT "," INT64_FORMAT "," UINT64_FORMAT ",%s,%d,ARRAY[",
                     branch_xid, branch_shards[0], branch_connection,
                     quote_literal_cstr(self_host), self_port);
    for (i = 0; i < branch_nshards; i++)
        appendStringInfo(&q, "%s" INT64_FORMAT, i ? "," : "", branch_shards[i]);
    appendStringInfo(&q, "]::bigint[]," UINT64_FORMAT ")", branch_native_fullxid);
    result = tso_control(q.data);
    coordinator = pg_strtoint64(result);
    pfree(result);
    pfree(q.data);
    if (coordinator <= 0) elog(ERROR, "DTX registration returned no coordinator");
    TsoSetCoordinator(coordinator);
    snprintf(branch_gid, sizeof(branch_gid), "shardpg_fc_" INT64_FORMAT "_" INT64_FORMAT "_" UINT64_FORMAT,
             branch_xid, coordinator, branch_connection);
    coordinator_address(coordinator, coord_host, &coord_port);
    sync_branch_1pc_ready_guc();
}

typedef struct CoordGsidCacheEntry
{
    Oid   oid;
    int64 gsid;
} CoordGsidCacheEntry;

static HTAB *coord_gsid_cache = NULL;

static void
enlist_relation(Oid oid)
{
    int64 gsid = 0;
    int i;
    CoordGsidCacheEntry *ce;
    bool found = false;
    if (!OidIsValid(oid)) return;
    if (coord_gsid_cache == NULL)
    {
        HASHCTL ctl;
        MemSet(&ctl, 0, sizeof(ctl));
        ctl.keysize = sizeof(Oid);
        ctl.entrysize = sizeof(CoordGsidCacheEntry);
        ctl.hcxt = TopMemoryContext;
        coord_gsid_cache = hash_create("coord_gsid_cache", 64, &ctl,
                                       HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
    }
    ce = (CoordGsidCacheEntry *) hash_search(coord_gsid_cache, &oid, HASH_FIND, &found);
    if (found)
        gsid = ce->gsid;
    else
    {
        char *sql = psprintf("SELECT global_shard_id FROM partdist.shard_identity WHERE local_oid=%u::oid", oid);
        bool isnull;
        SPI_connect();
        if (SPI_execute(sql, true, 1) == SPI_OK_SELECT && SPI_processed == 1)
        {
            Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
            if (!isnull) gsid = DatumGetInt64(d);
        }
        SPI_finish();
        pfree(sql);
        if (gsid > 0 || (!router_transaction_ddl && router_ddl_depth == 0 && !creating_extension))
        {
            ce = (CoordGsidCacheEntry *) hash_search(coord_gsid_cache, &oid, HASH_ENTER, &found);
            ce->gsid = gsid;
        }
    }
    if (gsid <= 0) return;
    for (i = 0; i < branch_nshards; i++)
        if (branch_shards[i] == gsid) return;
    if (branch_nshards == DTX_PENDING_MAX_PAIRS)
        elog(ERROR, "DTX participant shard limit exceeded");
    branch_partitions[branch_nshards] = oid;
    branch_shards[branch_nshards++] = gsid;
    /*
     * Defer business coordinator route registration until dtx_branch_ready()
     * (when router confirms multi-participant 2PC is needed). Single-participant
     * transactions commit via 1PC without creating TSO route or coord rows.
     */
    branch_enlist_dirty = true;
}

void
DtxEnlistPlan(PlannedStmt *plan)
{
    ListCell *lc;
    if (!branch_gid[0] && router_transaction_ddl && router_ddl_depth == 0 && plan != NULL &&
        (plan->commandType == CMD_INSERT || plan->commandType == CMD_UPDATE ||
         plan->commandType == CMD_DELETE || plan->commandType == CMD_MERGE))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                       errmsg("business writes cannot join a distributed DDL transaction"),
                       errhint("Commit or roll back the DDL transaction before writing business rows.")));
    if (!branch_gid[0] || branch_is_ddl || inside_enlist || plan == NULL) return;
    inside_enlist = true;
    PG_TRY();
    {
        foreach(lc, plan->rtable)
        {
            RangeTblEntry *rte = lfirst_node(RangeTblEntry, lc);
            if (rte->rtekind == RTE_RELATION) enlist_relation(rte->relid);
        }
    }
    PG_FINALLY();
    { inside_enlist = false; }
    PG_END_TRY();
}

int
DtxBranchPartitions(const Oid **partitions)
{
    *partitions = branch_partitions;
    /* DDL votes protect native catalog PREPARE; the anchor replicates the
     * coordinator decision, not a synthetic business-row PREPARE marker. */
    return branch_gid[0] && !branch_is_ddl ? branch_nshards : 0;
}

PG_FUNCTION_INFO_V1(partdist_dtx_branch_begin);
Datum
partdist_dtx_branch_begin(PG_FUNCTION_ARGS)
{
    char *gid = text_to_cstring(PG_GETARG_TEXT_PP(0));
    int64 id;
    unsigned long long connection;
    long long ignored_id, ignored_coord;
    if (branch_gid[0] || !DtxidFromGid(gid, &id) || id != TsoCurrentGxid() ||
        strlen(gid) >= sizeof(branch_gid) ||
        sscanf(gid, "shardpg_fc_%lld_%lld_%llu", &ignored_id, &ignored_coord, &connection) != 3)
        elog(ERROR, "invalid or duplicate DTX branch context");
    strlcpy(branch_gid, gid, sizeof(branch_gid));
    branch_xid = id;
    branch_connection = (uint64) connection;
    branch_native_fullxid = U64FromFullTransactionId(GetTopFullTransactionId());
    sync_branch_1pc_ready_guc();
    PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(partdist_dtx_branch_set_ddl);
Datum
partdist_dtx_branch_set_ddl(PG_FUNCTION_ARGS)
{
    const char *node = GetConfigOption("pg_raft.node_id", false, false);
    char *q;
    bool isnull;
    if (!branch_gid[0] || branch_nshards || coordinator)
        elog(ERROR, "DDL context must precede participant registration");
    q = psprintf("SELECT group_id FROM partdist.dtx_ddl_shard WHERE owner_node=%d AND anchor_oid IS NOT NULL", atoi(node));
    SPI_connect();
    if (SPI_execute(q, true, 1) != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "DDL metadata shard is not initialized on this worker");
    branch_shards[0] = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
    if (isnull || branch_shards[0] <= 0) elog(ERROR, "invalid DDL metadata shard");
    SPI_finish();
    pfree(q);
    branch_nshards = 1;
    branch_is_ddl = true;
    sync_branch_1pc_ready_guc();
    inside_enlist = true;
    PG_TRY(); { enlist(); }
    PG_FINALLY(); { inside_enlist = false; }
    PG_END_TRY();
    PG_RETURN_VOID();
}

/* DDL context is lexical, surviving shardpg_create's internal transaction
 * boundaries without changing a session GUC or affecting unrelated sessions. */
bool
DtxUtilityEnter(Node *stmt)
{
    int node_id;
    int router_id;
    Oid ns;
    char *r;
    if (!shardpg_first_shard_coordinator || branch_gid[0] || creating_extension ||
        stmt == NULL || !(IsA(stmt, CreateStmt) || IsA(stmt, DropStmt) ||
                          IsA(stmt, CreateSchemaStmt) || IsA(stmt, IndexStmt) ||
                          IsA(stmt, CreateFunctionStmt) || IsA(stmt, AlterFunctionStmt)))
        return false;
    node_id = atoi(GetConfigOption("pg_raft.node_id", false, false));
    router_id = atoi(GetConfigOption("pg_raft.coordinator_node_id", false, false));
    if (node_id != router_id) return false;
    /* Extension upgrade scripts create their own local service tables. They
     * must not recursively bootstrap a service whose SQL is being installed. */
    if (IsA(stmt, CreateStmt))
    {
        const char *schema = ((CreateStmt *) stmt)->relation->schemaname;
        if (schema && strcmp(schema, "partdist") == 0) return false;
    }
    if (router_started && !router_transaction_ddl)
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                       errmsg("distributed DDL cannot join an existing business transaction"),
                       errhint("Commit or roll back the business transaction before running DDL.")));
    ns = get_namespace_oid("partdist", true);
    if (!OidIsValid(ns) || !OidIsValid(get_relname_relid("dtx_ddl_shard", ns)))
        return false; /* extension installation itself has no DDL service yet */
    if (router_ddl_depth == 0)
    {
        r = rpc("127.0.0.1", PostPortNumber, NULL, "SELECT partdist.dtx_ddl_ensure()");
        if (strcmp(r, "t") != 0) elog(ERROR, "DDL metadata shards are not ready");
        pfree(r);
    }
    router_ddl_depth++;
    return true;
}

void
DtxUtilityLeave(void)
{
    Assert(router_ddl_depth > 0);
    router_ddl_depth--;
}

/* Citus exposes catalog-changing commands as SELECT functions, so they never
 * enter ProcessUtility. Give them the same metadata-shard protocol as CREATE.
 * An explicit block supplies the top-level COMMIT where the router's own
 * catalog transaction can be natively PREPARED, too. Classify the operation,
 * never a cached socket: metadata connections may later execute business SQL.
 */
bool
DtxMetadataEnter(PlannedStmt *plan)
{
    ListCell *lc;
    bool metadata = false;
    Oid citus;
    CreateStmt marker = {0};

    if (!shardpg_first_shard_coordinator || branch_gid[0] || creating_extension ||
        router_ddl_depth > 0 || plan == NULL || plan->commandType != CMD_SELECT ||
        atoi(GetConfigOption("pg_raft.node_id", false, false)) !=
        atoi(GetConfigOption("pg_raft.coordinator_node_id", false, false)))
        return false;
    citus = get_extension_oid("citus", true);
    if (!OidIsValid(citus)) return false;
    foreach(lc, plan->planTree->targetlist)
    {
        TargetEntry *te = lfirst_node(TargetEntry, lc);
        FuncExpr *fn;
        char *name;
        if (!IsA(te->expr, FuncExpr)) continue;
        fn = (FuncExpr *) te->expr;
        if (getExtensionOfObject(ProcedureRelationId, fn->funcid) != citus) continue;
        name = get_func_name(fn->funcid);
        if (strcmp(name, "citus_add_node") == 0 || strcmp(name, "master_add_node") == 0 ||
            strcmp(name, "create_distributed_table") == 0 ||
            strcmp(name, "create_reference_table") == 0 ||
            strcmp(name, "create_distributed_function") == 0)
            metadata = true;
        pfree(name);
    }
    if (!metadata) return false;
    if (!IsTransactionBlock())
        ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
            errmsg("Citus metadata functions require an explicit transaction with first-shard coordination"),
            errhint("Run BEGIN; SELECT the metadata function; COMMIT. The router catalog must participate in native PREPARE.")));
    NodeSetTag(&marker, T_CreateStmt);
    marker.relation = makeNode(RangeVar);
    return DtxUtilityEnter((Node *) &marker);
}

PG_FUNCTION_INFO_V1(partdist_dtx_branch_try_1pc);
Datum
partdist_dtx_branch_try_1pc(PG_FUNCTION_ARGS)
{
    if (!branch_gid[0] || branch_is_ddl || router_started || coordinator != 0)
        PG_RETURN_BOOL(false);
    branch_gid[0] = '\0';
    branch_xid = coordinator = 0;
    branch_nshards = 0;
    branch_enlist_dirty = false;
    branch_native_fullxid = 0;
    sync_branch_1pc_ready_guc();
    PG_RETURN_BOOL(true);
}

PG_FUNCTION_INFO_V1(partdist_dtx_branch_ready);
Datum
partdist_dtx_branch_ready(PG_FUNCTION_ARGS)
{
    int n;
    Oid *oids;
    int i;
    if (!branch_gid[0]) elog(ERROR, "missing DTX branch context");
    inside_enlist = true;
    PG_TRY();
    {
        /* A worker may itself have dispatched tasks. Finish their enrolment
         * before our upstream router can seal the global participant set. */
        router_ready_branches();
        n = branch_is_ddl ? 0 : PartWALTouchedCount();
        oids = palloc(sizeof(Oid) * Max(n, 1));
        if (!branch_is_ddl) n = PartWALCopyTouched(oids, n);
        for (i = 0; i < n; i++) enlist_relation(oids[i]);
        pfree(oids);
        if (!branch_nshards)
            elog(ERROR, "first-shard coordination requires a managed shard on every branch");
        if (branch_enlist_dirty || !coordinator)
            enlist();
    }
    PG_FINALLY();
    { inside_enlist = false; }
    PG_END_TRY();
    PG_RETURN_BOOL(true);
}

PG_FUNCTION_INFO_V1(partdist_dtx_branch_ready_fast);
Datum
partdist_dtx_branch_ready_fast(PG_FUNCTION_ARGS)
{
    int64  known_coord = PG_GETARG_INT64(0);
    char  *known_host = text_to_cstring(PG_GETARG_TEXT_PP(1));
    int32  known_port = PG_GETARG_INT32(2);
    bool   caller_is_tso = PG_GETARG_BOOL(3);
    int    n, i;
    Oid   *oids;
    char   self_host[NAMEDATALEN];
    int    self_port = 0;
    char  *out;

    if (!branch_gid[0])
        elog(ERROR, "missing DTX branch context");
    inside_enlist = true;
    PG_TRY();
    {
        router_ready_branches();
        n = branch_is_ddl ? 0 : PartWALTouchedCount();
        oids = palloc(sizeof(Oid) * Max(n, 1));
        if (!branch_is_ddl)
            n = PartWALCopyTouched(oids, n);
        for (i = 0; i < n; i++)
            enlist_relation(oids[i]);
        pfree(oids);
        if (!branch_nshards)
            elog(ERROR, "first-shard coordination requires a managed shard on every branch");

        if (!branch_is_ddl && !router_started)
        {
            get_self_address(self_host, &self_port);
            if (!coordinator && known_coord > 0 && known_port > 0 && known_host[0] != '\0')
            {
                char new_gid[NAMEDATALEN];
                snprintf(new_gid, sizeof(new_gid),
                         "shardpg_fc_" INT64_FORMAT "_" INT64_FORMAT "_" UINT64_FORMAT,
                         branch_xid, known_coord, branch_connection);
                if (known_port == PostPortNumber &&
                    strcmp(rpc_host(known_host), rpc_host(self_host)) == 0 &&
                    DtxCoordEnlist(branch_xid, known_coord, new_gid,
                                   self_host, self_port,
                                   branch_shards, branch_nshards,
                                   (int64) branch_native_fullxid) == 1)
                {
                    coordinator = known_coord;
                    TsoSetCoordinator(coordinator);
                    strlcpy(branch_gid, new_gid, sizeof(branch_gid));
                    strlcpy(coord_host, self_host, sizeof(coord_host));
                    coord_port = self_port;
                    branch_enlist_dirty = false;
                    sync_branch_1pc_ready_guc();
                }
                else
                {
                    coordinator = known_coord;
                    TsoSetCoordinator(coordinator);
                    strlcpy(branch_gid, new_gid, sizeof(branch_gid));
                    strlcpy(coord_host, known_host, sizeof(coord_host));
                    coord_port = known_port;
                    enlist();
                }
            }
            else if (!coordinator && known_coord == 0 && caller_is_tso &&
                     first_candidate_ready(branch_shards[0]))
            {
                char new_gid[NAMEDATALEN];
                snprintf(new_gid, sizeof(new_gid),
                         "shardpg_fc_" INT64_FORMAT "_" INT64_FORMAT "_" UINT64_FORMAT,
                         branch_xid, branch_shards[0], branch_connection);
                if (DtxCoordEnlist(branch_xid, branch_shards[0], new_gid,
                                   self_host, self_port,
                                   branch_shards, branch_nshards,
                                   (int64) branch_native_fullxid) == 1)
                {
                    coordinator = branch_shards[0];
                    TsoSetCoordinator(coordinator);
                    strlcpy(branch_gid, new_gid, sizeof(branch_gid));
                    strlcpy(coord_host, self_host, sizeof(coord_host));
                    coord_port = self_port;
                    branch_enlist_dirty = false;
                    sync_branch_1pc_ready_guc();
                }
            }
        }

        if (branch_enlist_dirty || !coordinator)
            enlist();
    }
    PG_FINALLY();
    {
        inside_enlist = false;
    }
    PG_END_TRY();

    out = psprintf(INT64_FORMAT ":%d:%s", coordinator, coord_port, coord_host);
    PG_RETURN_TEXT_P(cstring_to_text(out));
}

/* The router only parks the socket. PREPARE is a command read from the shard
 * coordinator, and must be consumed by the backend owning the open transaction.
 */
bool
DtxHandoffUtility(Node *stmt, ProcessUtilityContext context, QueryCompletion *qc)
{
    CallStmt *call;
    TimestampTz started;
    char *sql;
    if (IsA(stmt, TransactionStmt) &&
        ((TransactionStmt *) stmt)->kind == TRANS_STMT_COMMIT &&
        router_transaction_ddl && router_started)
    {
        if (context != PROCESS_UTILITY_TOPLEVEL)
            elog(ERROR, "distributed DDL COMMIT requires a top-level command");
        if (DtxCommitDdlCatalog(CurrentMemoryContext))
        {
            if (qc) SetQueryCompletion(qc, CMDTAG_COMMIT, 0);
            return true;
        }
    }
    if (!IsA(stmt, CallStmt)) return false;
    call = (CallStmt *) stmt;
    if (!call->funcexpr ||
        get_func_namespace(call->funcexpr->funcid) != get_namespace_oid("partdist", true) ||
        strcmp(get_func_name(call->funcexpr->funcid), "dtx_handoff") != 0)
        return false;
    if (context != PROCESS_UTILITY_TOPLEVEL || !branch_gid[0] || !coordinator)
        elog(ERROR, "DTX handoff requires a registered top-level branch");
    started = GetCurrentTimestamp();
    if (coord_port == PostPortNumber)
    {
        static SPIPlanPtr handoff_plan = NULL;
        Datum args[2];

        args[0] = Int64GetDatum(branch_xid);
        args[1] = CStringGetTextDatum(branch_gid);

        DtxCoordPrepareToWait(branch_xid);
        PG_TRY();
        {
            for (;;)
            {
                bool        prepare = false;
                bool        abort_requested = false;
                const char *fast_cmd = DtxCoordBranchCommand(branch_xid, branch_gid);

                if (fast_cmd != NULL)
                {
                    prepare = (strcmp(fast_cmd, "PREPARE") == 0);
                    abort_requested = (strcmp(fast_cmd, "ABORT") == 0);
                }
                else
                {
                    SPI_connect();
                    if (handoff_plan == NULL)
                    {
                        Oid argtypes[2] = {INT8OID, TEXTOID};
                        SPIPlanPtr p = SPI_prepare(
                            "SELECT CASE WHEN t.phase='COMMITTING' THEN 'PREPARE' ELSE t.phase END "
                            "FROM partdist.dtx_coord_tx t JOIN partdist.dtx_coord_branch b USING(dtxid) "
                            "WHERE t.dtxid=$1 AND b.gid=$2",
                            2, argtypes);
                        if (p != NULL && SPI_keepplan(p) == 0)
                            handoff_plan = p;
                    }
                    PushActiveSnapshot(GetLatestSnapshot());
                    if (handoff_plan != NULL &&
                        SPI_execute_plan(handoff_plan, args, NULL, true, 1) == SPI_OK_SELECT &&
                        SPI_processed == 1)
                    {
                        char *cmd = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
                        if (cmd != NULL)
                        {
                            prepare = (strcmp(cmd, "PREPARE") == 0);
                            abort_requested = (strcmp(cmd, "ABORT") == 0);
                            pfree(cmd);
                        }
                    }
                    PopActiveSnapshot();
                    SPI_finish();
                }

                if (abort_requested) elog(ERROR, "DTX coordinator aborted the transaction");
                if (prepare) break;
                if (TimestampDifferenceExceeds(started, GetCurrentTimestamp(), prepare_timeout_ms))
                    elog(ERROR, "DTX coordinator prepare command timed out");
                DtxCoordSleep(branch_xid, 4);
            }
        }
        PG_FINALLY();
        {
            DtxCoordEndWait();
        }
        PG_END_TRY();
        pfree(DatumGetPointer(args[1]));
    }
    else
    {
        int poll_us = 1000;
        sql = psprintf("SELECT partdist.dtx_branch_command(" INT64_FORMAT ",%s)",
                       branch_xid, quote_literal_cstr(branch_gid));
        for (;;)
        {
            char *command = rpc(coord_host, coord_port, NULL, sql);
            bool prepare = strcmp(command, "PREPARE") == 0;
            bool abort_requested = strcmp(command, "ABORT") == 0;
            pfree(command);
            if (abort_requested) elog(ERROR, "DTX coordinator aborted the transaction");
            if (prepare) break;
            if (TimestampDifferenceExceeds(started, GetCurrentTimestamp(), prepare_timeout_ms))
                elog(ERROR, "DTX coordinator prepare command timed out");
            CHECK_FOR_INTERRUPTS();
            pg_usleep(poll_us);
            if (poll_us < 5000)
                poll_us = Min(poll_us * 2, 5000);
        }
        pfree(sql);
    }
    handing_off = true;
    sync_branch_1pc_ready_guc();
    (void) GetTopTransactionId();
    if (router_started)
    {
        dlist_iter it;

        /* The root already sealed the complete, recursively readied set.
         * Hand descendants to that same coordinator; never coordinate a
         * second global decision from this participant's PRE_COMMIT. */
        router_handoff_branches();
        dlist_foreach(it, &InProgressTransactions)
        {
            MultiConnection *c = dlist_container(MultiConnection, transactionNode, it.cur);
            ForceConnectionCloseAtTransactionEnd(c);
        }
        CurrentCoordinatedTransactionState = COORD_TRANS_COMMITTED;
    }
    PartDistDtxNotePrepareGid(branch_gid);
    if (!PrepareTransactionBlock(branch_gid))
        elog(ERROR, "DTX branch could not enter prepare");
    if (qc) SetQueryCompletion(qc, CMDTAG_PREPARE_TRANSACTION, 0);
    return true;
}

static void
branch_callback(XactEvent event, void *arg)
{
    MemoryContext saved = CurrentMemoryContext;
    int interrupt_holdoff = InterruptHoldoffCount;
    int cancel_holdoff = QueryCancelHoldoffCount;
    if (event != XACT_EVENT_PREPARE && event != XACT_EVENT_ABORT &&
        event != XACT_EVENT_COMMIT) return;
    if (pending_coord_notify_dtxid != 0)
    {
        int64 ndtx = pending_coord_notify_dtxid;
        pending_coord_notify_dtxid = 0;
        if (event == XACT_EVENT_COMMIT)
            DtxCoordNotify(ndtx);
    }
    if (wake_dispatch_on_commit)
    {
        wake_dispatch_on_commit = false;
        if (event == XACT_EVENT_COMMIT)
            DtxWakeDispatcher();
    }
    if (branch_gid[0] && coordinator &&
        (event == XACT_EVENT_ABORT || (event == XACT_EVENT_PREPARE && handing_off)))
    {
        /* This callback cannot throw after EndPrepare. Lost votes cause timeout
         * and recovery, never a false positive vote at the coordinator. */
        PG_TRY();
        {
            int vrc = 0;

            if (!branch_is_ddl && coord_port == PostPortNumber)
                vrc = DtxCoordVote(branch_xid, branch_gid, event == XACT_EVENT_PREPARE);
            if (vrc == 0)
            {
                char *q = psprintf("SELECT partdist.dtx_vote(" INT64_FORMAT ",%s,%s)",
                                   branch_xid, quote_literal_cstr(branch_gid),
                                   event == XACT_EVENT_PREPARE ? "true" : "false");
                char *r = rpc(coord_host, coord_port, NULL, q);
                pfree(r);
                pfree(q);
            }
        }
        PG_CATCH();
        {
            MemoryContextSwitchTo(saved);
            FlushErrorState();
            /* ERROR resets these counters. AbortTransaction still owns its
             * interrupt holdoff even when a best-effort vote RPC failed. */
            InterruptHoldoffCount = interrupt_holdoff;
            QueryCancelHoldoffCount = cancel_holdoff;
        }
        PG_END_TRY();
    }
    branch_gid[0] = '\0';
    branch_xid = coordinator = 0;
    branch_nshards = 0;
    last_ready_coord = 0;
    last_ready_host[0] = '\0';
    last_ready_port = 0;
    handing_off = inside_enlist = router_started = branch_is_ddl = router_transaction_ddl = branch_enlist_dirty = false;
    branch_native_fullxid = 0;
}

void
DtxRequireRouterHooks(void)
{
    if (shardpg_first_shard_coordinator && !hooks_installed)
        ereport(ERROR, (errmsg("first-shard coordination requires Citus patch citus-0004")));
}

static void
router_begin(MultiConnection *connection, StringInfo command)
{
    int64 gxid = TsoCurrentGxid();
    uint64 branch_id;
    if (!shardpg_first_shard_coordinator || MyBackendType != B_BACKEND) return;
    /* Citus creates shared dependencies (schemas/roles) and reference-table
     * loopback copies in independent transactions before/during the coordinated
     * table transaction. Those sockets are committed and closed by Citus itself;
     * the router (coordinator_node_id) never hosts worker or DDL metadata shards. */
    if (connection != NULL && connection->port == PostPortNumber &&
        (strcmp(connection->hostname, "localhost") == 0 ||
         strcmp(connection->hostname, "127.0.0.1") == 0) &&
        atoi(GetConfigOption("pg_raft.node_id", false, false)) ==
        atoi(GetConfigOption("pg_raft.coordinator_node_id", false, false)))
        return;
    if (router_ddl_depth > 0 && !InCoordinatedTransaction()) return;
    if (gxid <= 0)
        elog(ERROR, "router must allocate gxid and start_ts before opening a shard branch");
    /* connectionId is backend-local and collides across nested routers. Use
     * the existing durable node-qualified allocator for every branch BEGIN. */
    branch_id = (uint64) GxidAllocate();
    if (snprintf(connection->remoteTransaction.preparedName, NAMEDATALEN,
                 "shardpg_fc_" INT64_FORMAT "_0_" UINT64_FORMAT, gxid, branch_id) >= NAMEDATALEN)
        elog(ERROR, "DTX branch identity exceeds the prepared GID limit");
    appendStringInfo(command, "SELECT partdist.dtx_branch_begin(%s);",
                     quote_literal_cstr(connection->remoteTransaction.preparedName));
    if (router_ddl_depth > 0)
    {
        appendStringInfoString(command, "SELECT partdist.dtx_branch_set_ddl();");
        router_transaction_ddl = true;
    }
    router_started = true;
    sync_branch_1pc_ready_guc();
}

static void
router_ready_branches(void)
{
    dlist_iter it;
    bool       is_tso = TsoIsLocalMaster();
    int64      gxid = TsoCurrentGxid();

    last_ready_coord = 0;
    last_ready_host[0] = '\0';
    last_ready_port = 0;

    if (!router_transaction_ddl && is_tso && gxid > 0)
    {
        int64 pre_coord = 0;
        if (DtxRouteLookup(gxid, &pre_coord) == 1 && pre_coord > 0)
        {
            last_ready_coord = pre_coord;
            coordinator_address(pre_coord, last_ready_host, &last_ready_port);
        }
    }

    /* Quiesce task sockets and finish enrolment in deterministic branch order
     * so the home-warehouse first branch always wins first-shard coordinator. */
    dlist_foreach(it, &InProgressTransactions)
    {
        MultiConnection *c = dlist_container(MultiConnection, transactionNode, it.cur);

        if (c->remoteTransaction.transactionFailed)
            elog(ERROR, "a distributed branch could not register with its coordinator");

        if (router_transaction_ddl)
        {
            if (!ExecuteRemoteCommandAndCheckResult(c, "SELECT partdist.dtx_branch_ready()", "t"))
                elog(ERROR, "a distributed branch could not register with its coordinator");
            continue;
        }

        {
            char     *cmd = psprintf("SELECT partdist.dtx_branch_ready_fast(" INT64_FORMAT ",%s,%d,%s)",
                                     last_ready_coord,
                                     quote_literal_cstr(last_ready_host),
                                     last_ready_port,
                                     is_tso ? "true" : "false");
            PGresult *res = NULL;
            bool      ok = false;

            if (ClearResults(c, false) &&
                ExecuteOptionalRemoteCommand(c, cmd, &res) == RESPONSE_OKAY &&
                res != NULL && PQresultStatus(res) == PGRES_TUPLES_OK &&
                PQntuples(res) == 1 && !PQgetisnull(res, 0, 0))
            {
                char *val = PQgetvalue(res, 0, 0);
                char *sep1 = strchr(val, ':');
                char *sep2 = sep1 ? strchr(sep1 + 1, ':') : NULL;

                if (sep1 && sep2 && sep2[1])
                {
                    int64 rc_coord;
                    int   rc_port;

                    *sep1 = '\0';
                    *sep2 = '\0';
                    rc_coord = pg_strtoint64(val);
                    rc_port = pg_strtoint32(sep1 + 1);
                    if (rc_coord > 0 && rc_port > 0 && strlen(sep2 + 1) < NAMEDATALEN)
                    {
                        if (last_ready_coord == 0)
                        {
                            int64 chosen = rc_coord;
                            if (is_tso && gxid > 0 && !DtxRoutePublish(gxid, rc_coord, &chosen))
                            {
                                PQclear(res);
                                pfree(cmd);
                                elog(ERROR, "DTX business route publication failed");
                            }
                            if (chosen != rc_coord)
                            {
                                PQclear(res);
                                pfree(cmd);
                                elog(ERROR, "DTX business route changed concurrently");
                            }
                            last_ready_coord = rc_coord;
                            last_ready_port = rc_port;
                            strlcpy(last_ready_host, sep2 + 1, sizeof(last_ready_host));
                        }
                        ok = true;
                    }
                }
            }
            if (res != NULL)
                PQclear(res);
            pfree(cmd);
            if (!ok || !ClearResults(c, false) || c->remoteTransaction.transactionFailed)
                elog(ERROR, "a distributed branch could not register with its coordinator");
        }
    }
}

static bool
router_reuse_handoff(MultiConnection *connection)
{
    TimestampTz started = GetCurrentTimestamp();
    PGconn *conn = connection->pgConn;

    /* Connection reuse remains opt-in while protocol fixes are validated. */
    if (atoi(GetConfigOption("shardpg.dtx_connection_cache_size", false, false)) == 0)
        return false;

    /* All PREPARE votes are already durable. Drain only the original CALL's
     * completion/ReadyForQuery, never phase-two acknowledgements. If it is
     * not immediately reusable, close it without changing the COMMIT result. */
    while (conn && PQstatus(conn) == CONNECTION_OK)
    {
        struct pollfd socket;
        if (ClearResultsIfReady(connection))
            return PQtransactionStatus(conn) == PQTRANS_IDLE;
        if (TimestampDifferenceExceeds(started, GetCurrentTimestamp(), 50)) break;
        socket.fd = PQsocket(conn);
        if (socket.fd < 0) break;
        socket.events = POLLIN;
        socket.revents = 0;
        (void) poll(&socket, 1, 5);
    }
    return false;
}

/* Shared by the root COMMIT and a participant entering native PREPARE.
 * This sends commands only; the shard coordinator collects the durable votes. */
static void
router_handoff_branches(void)
{
    dlist_iter it;

    dlist_foreach(it, &InProgressTransactions)
    {
        MultiConnection *c = dlist_container(MultiConnection, transactionNode, it.cur);
        /* From this point only the shard coordinator may decide the branch.
         * Citus's abort path must not roll it back after an ambiguous reply. */
        c->remoteTransaction.transactionState = REMOTE_TRANS_COMMITTED;
        if (!SendRemoteCommand(c, "CALL partdist.dtx_handoff()"))
            elog(ERROR, "DTX branch handoff failed");
        /* Citus sockets are nonblocking. Flush bytes, without waiting for
         * any response (the coordinator owns the vote barrier). */
        {
            TimestampTz since = GetCurrentTimestamp();
            int status;
            while ((status = PQflush(c->pgConn)) == 1)
            {
                CHECK_FOR_INTERRUPTS();
                if (TimestampDifferenceExceeds(since, GetCurrentTimestamp(), prepare_timeout_ms))
                    elog(ERROR, "DTX handoff send timed out");
                (void) WaitLatchOrSocket(MyLatch,
                    WL_LATCH_SET | WL_SOCKET_WRITEABLE | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                    PQsocket(c->pgConn), 100L, PG_WAIT_EXTENSION);
                ResetLatch(MyLatch);
            }
            if (status < 0) elog(ERROR, "DTX handoff socket failed");
        }
    }
}

static char *
rpc_coordinate_after_handoff(const char *host, int port, const char *sql)
{
    char * volatile res = NULL;

    PG_TRY();
    {
        res = rpc(host, port, NULL, sql);
    }
    PG_CATCH();
    {
        int err = geterrcode();
        if (err == ERRCODE_CONNECTION_FAILURE ||
            err == ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION ||
            err == ERRCODE_QUERY_CANCELED)
        {
            FlushErrorState();
            ereport(ERROR,
                    (errcode(ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN),
                     errmsg("DTX commit outcome is unknown after branch handoff")));
        }
        PG_RE_THROW();
    }
    PG_END_TRY();
    return res;
}

static bool
router_commit(void)
{
    dlist_iter it;
    char host[NAMEDATALEN];
    int port;
    char *sql;
    char *result;
    int64 gsid;
    volatile bool decision_confirmed = false;
    if (!router_started) return false;
    if (branch_gid[0])
        elog(ERROR, "a nested DTX participant must be handed off before PREPARE");

    /*
     * Single-participant 1PC fast path: when only one worker connection
     * participated (and not DDL, and no nested sub-branches on that worker),
     * commit natively on that worker. Worker PRE_COMMIT still allocates global
     * TSO commit_ts, updates shard_clog MVCC, and flushes/replicates PartWAL
     * through Raft — preserving full ShardPG semantics without 2PC overhead or
     * asynchronous COMMIT PREPARED lock retention.
     */
    if (!router_transaction_ddl)
    {
        MultiConnection *only_conn = NULL;
        int conn_count = 0;

        dlist_foreach(it, &InProgressTransactions)
        {
            only_conn = dlist_container(MultiConnection, transactionNode, it.cur);
            conn_count++;
        }
        if (conn_count == 1 && only_conn != NULL &&
            !only_conn->remoteTransaction.transactionFailed &&
            only_conn->pgConn != NULL &&
            ClearResults(only_conn, true) &&
            !only_conn->remoteTransaction.transactionFailed &&
            PQtransactionStatus(only_conn->pgConn) == PQTRANS_INTRANS)
        {
            const char *r1pc = PQparameterStatus(only_conn->pgConn, "shardpg.branch_1pc_ready");
            bool        can_1pc = (r1pc != NULL && strcmp(r1pc, "on") == 0);

            if (!can_1pc && r1pc == NULL)
                can_1pc = ExecuteRemoteCommandAndCheckResult(only_conn,
                    "SELECT partdist.dtx_branch_try_1pc()", "t");
            if (can_1pc)
            {
                RemoteTransactionCommit(only_conn);
                if (only_conn->remoteTransaction.transactionFailed)
                    elog(ERROR, "single-participant 1PC commit failed");
                return true;
            }
        }
    }

    router_ready_branches();
    {
        bool resolved_local = false;

        if (!router_transaction_ddl && last_ready_coord > 0 &&
            last_ready_port > 0 && last_ready_host[0] != '\0')
        {
            gsid = last_ready_coord;
            port = last_ready_port;
            strlcpy(host, last_ready_host, sizeof(host));
            resolved_local = true;
        }

        if (!resolved_local && TsoIsLocalMaster())
        {
            int64 sh_coord = 0;
            if (DtxRouteLookup(TsoCurrentGxid(), &sh_coord) == 1 && sh_coord > 0)
            {
                gsid = sh_coord;
                coordinator_address(gsid, host, &port);
                resolved_local = true;
            }
        }

        if (!resolved_local && TsoIsLocalMaster() && SPI_connect() == SPI_OK_CONNECT)
        {
            char lsql[320];

            snprintf(lsql, sizeof(lsql),
                     "SELECT r.coord_gsid, n.port, n.hostname "
                     "FROM partdist.dtx_route r "
                     "JOIN partdist.partition_map p ON p.partition_id = r.coord_gsid::oid "
                     "JOIN partdist.node_map n ON n.node_id = p.primary_node "
                     "WHERE r.gxid = " INT64_FORMAT,
                     TsoCurrentGxid());

            PushActiveSnapshot(GetLatestSnapshot());
            if (SPI_execute(lsql, true, 1) == SPI_OK_SELECT && SPI_processed == 1)
            {
                bool n1 = true, n2 = true;
                Datum d1 = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &n1);
                Datum d2 = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &n2);
                char *hval = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3);

                if (!n1 && !n2 && hval != NULL && DatumGetInt32(d2) > 0 &&
                    strlen(hval) < NAMEDATALEN)
                {
                    gsid = DatumGetInt64(d1);
                    port = DatumGetInt32(d2);
                    strlcpy(host, hval, sizeof(host));
                    resolved_local = true;
                }
                if (hval != NULL)
                    pfree(hval);
            }
            PopActiveSnapshot();
            SPI_finish();
        }

        if (!resolved_local)
        {
            sql = psprintf("SELECT coord_gsid FROM partdist.dtx_route WHERE gxid=" INT64_FORMAT,
                           TsoCurrentGxid());
            result = tso_control(sql);
            gsid = pg_strtoint64(result);
            pfree(result);
            pfree(sql);
            coordinator_address(gsid, host, &port);
        }
    }

    PG_TRY();
    {
        router_handoff_branches();
        sql = psprintf("SELECT partdist.dtx_coordinate(" INT64_FORMAT ")", TsoCurrentGxid());
        result = rpc_coordinate_after_handoff(host, port, sql);
        if (pg_strtoint64(result) <= 0) elog(ERROR, "DTX coordinator returned no commit timestamp");
        decision_confirmed = true;
        pfree(result);
        pfree(sql);
    }
    PG_FINALLY();
    {
        /* An ambiguous decision never causes a task rollback or command retry.
         * Reuse only a fully drained session after confirmed durable PREPARE. */
        dlist_foreach(it, &InProgressTransactions)
        {
            MultiConnection *c = dlist_container(MultiConnection, transactionNode, it.cur);
            if (c->remoteTransaction.transactionState == REMOTE_TRANS_COMMITTED && c->pgConn &&
                (!decision_confirmed || !router_reuse_handoff(c)))
                /* Citus still owns placement references until its end-of-xact
                 * cleanup. Closing here leaves a selected connection with a
                 * NULL PGconn visible to later work in the same callback chain.
                 * Preserve the handed-off state; close through its owner. */
                ForceConnectionCloseAtTransactionEnd(c);
        }
    }
    PG_END_TRY();
    return true;
}

/* Commit the router catalog as a genuine native PREPARED participant.
 * This runs at shardpg_create/drop's explicit transaction boundary, or when
 * intercepting a user COMMIT for a DDL-only transaction. */
bool
DtxCommitDdlCatalog(MemoryContext back_to)
{
    int64 id, coord;
    char host[NAMEDATALEN];
    int port;
    char gid[NAMEDATALEN];
    char self_host[NAMEDATALEN];
    int self_port;
    List *connections = NIL;
    ListCell *lc;
    dlist_iter it;
    char *q, *answer;
    TimestampTz started;
    bool isnull;

    if (!router_started || !router_transaction_ddl) return false;
    if (prepare_local_catalog == NULL)
        elog(ERROR, "distributed DDL requires Citus patch citus-0005-ddl-catalog-participant");
    MemoryContextSwitchTo(back_to);
    id = TsoCurrentGxid();
    router_ready_branches();
    q = psprintf("SELECT coord_gsid FROM partdist.dtx_route WHERE gxid=" INT64_FORMAT, id);
    answer = tso_control(q);
    coord = pg_strtoint64(answer);
    pfree(q); pfree(answer);
    coordinator_address(coord, host, &port);
    SPI_connect();
    if (SPI_execute("SELECT hostname,port FROM partdist.node_map WHERE node_id=current_setting('pg_raft.node_id')::integer", true, 1) != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "DDL router has no participant address");
    strlcpy(self_host, SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1), NAMEDATALEN);
    self_port = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull));
    if (isnull) elog(ERROR, "DDL router has no participant port");
    SPI_finish();
    MemoryContextSwitchTo(back_to);
    snprintf(gid, sizeof(gid), "shardpg_fc_" INT64_FORMAT "_" INT64_FORMAT "_" INT64_FORMAT,
             id, coord, PG_INT64_MAX);
    q = psprintf("SELECT partdist.dtx_enlist_native(" INT64_FORMAT "," INT64_FORMAT ",%s,%s,%d,ARRAY[" INT64_FORMAT "]::bigint[]," UINT64_FORMAT ")",
                 id, coord, quote_literal_cstr(gid), quote_literal_cstr(self_host), self_port, coord,
                 U64FromFullTransactionId(GetTopFullTransactionId()));
    answer = rpc(host, port, NULL, q);
    if (strcmp(answer, "t") != 0) elog(ERROR, "DDL catalog participant admission failed");
    pfree(q); pfree(answer);
    q = psprintf("SELECT partdist.dtx_seal(" INT64_FORMAT ")", id);
    answer = rpc(host, port, NULL, q); pfree(q); pfree(answer);
    dlist_foreach(it, &InProgressTransactions)
    {
        MultiConnection *c = dlist_container(MultiConnection, transactionNode, it.cur);
        int flushed;
        connections = lappend(connections, c);
        c->remoteTransaction.transactionState = REMOTE_TRANS_COMMITTED;
        if (!SendRemoteCommand(c, "CALL partdist.dtx_handoff()"))
            elog(ERROR, "DDL branch handoff failed");
        started = GetCurrentTimestamp();
        while ((flushed = PQflush(c->pgConn)) == 1)
        {
            CHECK_FOR_INTERRUPTS();
            if (TimestampDifferenceExceeds(started, GetCurrentTimestamp(), prepare_timeout_ms))
                elog(ERROR, "DDL branch handoff send timed out");
            pg_usleep(1000L);
        }
        if (flushed < 0) elog(ERROR, "DDL branch handoff socket failed");
    }
    prepare_local_catalog();
    strlcpy(branch_gid, gid, sizeof(branch_gid));
    branch_xid = id; coordinator = coord;
    strlcpy(coord_host, host, sizeof(coord_host)); coord_port = port;
    branch_connection = (uint64) PG_INT64_MAX;
    branch_native_fullxid = U64FromFullTransactionId(GetTopFullTransactionId());
    branch_is_ddl = handing_off = true;
    branch_nshards = 1; branch_shards[0] = coord;
    TsoSetCoordinator(coord);
    PartDistDtxNotePrepareGid(gid);
    while (ActiveSnapshotSet()) PopActiveSnapshot();
    if (!IsTransactionBlock())
    {
        BeginTransactionBlock();
        CommitTransactionCommand(); /* enter block, without committing work */
    }
    if (!PrepareTransactionBlock(gid)) elog(ERROR, "DDL catalog could not enter native PREPARE");
    CommitTransactionCommand();
    StartTransactionCommand();
    MemoryContextSwitchTo(back_to);
    q = psprintf("SELECT partdist.dtx_ddl_finish(" INT64_FORMAT "," INT64_FORMAT ")", coord, id);
    answer = rpc(host, port, NULL, q);
    if (strcmp(answer, "2") == 0)
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                       errmsg("distributed DDL was aborted by its shard coordinator")));
    if (strcmp(answer, "1") != 0) elog(ERROR, "DDL coordinator returned no durable COMMIT");
    pfree(q); pfree(answer);
    started = GetCurrentTimestamp();
    for (;;)
    {
        q = psprintf("SELECT NOT EXISTS(SELECT FROM partdist.dtx_route WHERE gxid=" INT64_FORMAT ")", id);
        answer = tso_control(q); pfree(q);
        if (strcmp(answer, "t") == 0) { pfree(answer); break; }
        pfree(answer);
        CHECK_FOR_INTERRUPTS();
        if (TimestampDifferenceExceeds(started, GetCurrentTimestamp(), prepare_timeout_ms))
            ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                errmsg("DDL COMMIT is durable but phase two completion is not yet confirmed"),
                errdetail("Retain transaction " INT64_FORMAT " and inspect its durable decision; do not replay the DDL.", id)));
        pg_usleep(10000L);
    }
    foreach(lc, connections) CloseConnection((MultiConnection *) lfirst(lc));
    return true;
}

/* SQL control-plane helpers are restricted to the extension's administrator. */
/* A native xid stays in ProcArray while active OR prepared. Test that
 * before inspecting prepared state so the active->prepared transition can
 * never be mistaken for an abort. Full xid age fences recycled native IDs. */
PG_FUNCTION_INFO_V1(partdist_dtx_branch_probe);
Datum
partdist_dtx_branch_probe(PG_FUNCTION_ARGS)
{
    char *gid = text_to_cstring(PG_GETARG_TEXT_PP(0));
    uint64 full = (uint64) PG_GETARG_INT64(1);
    uint64 next = U64FromFullTransactionId(ReadNextFullTransactionId());
    TransactionId xid = (TransactionId) full;
    char *q;
    bool prepared = false;
    bool isnull;
    if (full == 0 || full >= next || next-full >= UINT64CONST(0x80000000))
        PG_RETURN_TEXT_P(cstring_to_text("UNKNOWN"));
    if (!TransactionIdIsInProgress(xid))
        PG_RETURN_TEXT_P(cstring_to_text(TransactionIdDidCommit(xid) ? "COMMITTED" : "ABORTED"));
    q = psprintf("SELECT EXISTS(SELECT FROM pg_prepared_xacts WHERE gid=%s AND database=current_database() AND transaction::text::bigint=%u)",
                 quote_literal_cstr(gid), xid);
    SPI_connect();
    if (SPI_execute(q, true, 1) == SPI_OK_SELECT && SPI_processed == 1)
        prepared = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
    SPI_finish(); pfree(q);
    PG_RETURN_TEXT_P(cstring_to_text(prepared ? "PREPARED" : "ACTIVE"));
}

PG_FUNCTION_INFO_V1(partdist_dtx_rpc);
Datum partdist_dtx_rpc(PG_FUNCTION_ARGS)
{
    if (!superuser()) elog(ERROR, "DTX RPC requires superuser");
    PG_RETURN_TEXT_P(cstring_to_text(rpc(text_to_cstring(PG_GETARG_TEXT_PP(0)),
        PG_GETARG_INT32(1), NULL, text_to_cstring(PG_GETARG_TEXT_PP(2)))));
}

PG_FUNCTION_INFO_V1(partdist_dtx_rpc_parallel_bool);
Datum partdist_dtx_rpc_parallel_bool(PG_FUNCTION_ARGS)
{
    ArrayType          *hosts_arr = PG_GETARG_ARRAYTYPE_P(0);
    ArrayType          *ports_arr = PG_GETARG_ARRAYTYPE_P(1);
    char               *sql = text_to_cstring(PG_GETARG_TEXT_PP(2));
    Datum              *h_datums = NULL, *p_datums = NULL;
    bool               *h_nulls = NULL, *p_nulls = NULL;
    int                 nh = 0, np = 0, i;
    const char         *keys_template[] = {"dbname", "host", "port", "user",
                                           "application_name", "connect_timeout", "options", NULL};
    const char *const **keys_arr;
    const char *const **vals_arr;
    char              **port_strs;
    char              **host_strs;
    char               *socket_config = NULL;
    List               *socket_dirs = NIL;
    const char         *local_sock_dir = NULL;
    char                options[96];
    const char         *dbname;
    bool                all_ok = false;
    int                 delivered;

    if (!superuser()) elog(ERROR, "DTX RPC requires superuser");
    deconstruct_array(hosts_arr, TEXTOID, -1, false, TYPALIGN_INT, &h_datums, &h_nulls, &nh);
    deconstruct_array(ports_arr, INT4OID, 4, true, TYPALIGN_INT, &p_datums, &p_nulls, &np);
    if (nh != np || nh <= 0)
        PG_RETURN_INT32(-1);
    if (nh == 1 && !h_nulls[0] && !p_nulls[0])
    {
        char *volatile one_ans = NULL;
        bool one_ok = false;
        PG_TRY();
        {
            one_ans = rpc(TextDatumGetCString(h_datums[0]), DatumGetInt32(p_datums[0]), NULL, sql);
            one_ok = (strcmp(one_ans, "t") == 0);
            pfree(one_ans);
        }
        PG_CATCH();
        {
            FlushErrorState();
            one_ok = false;
        }
        PG_END_TRY();
        PG_RETURN_INT32(one_ok ? 1 : -1);
    }

    if (!rpc_database[0] && OidIsValid(MyDatabaseId) && IsTransactionState())
        strlcpy(rpc_database, get_database_name(MyDatabaseId), sizeof(rpc_database));
    dbname = rpc_database[0] ? rpc_database : "postgres";
    snprintf(options, sizeof(options), "-c synchronous_commit=on -c statement_timeout=%d",
             prepare_timeout_ms + 10000);
    socket_config = pstrdup(GetConfigOption("unix_socket_directories", false, false));
    if (SplitDirectoriesString(socket_config, ',', &socket_dirs) && socket_dirs != NIL)
        local_sock_dir = (const char *) linitial(socket_dirs);

    keys_arr = palloc(sizeof(const char *const *) * nh);
    vals_arr = palloc(sizeof(const char *const *) * nh);
    port_strs = palloc(sizeof(char *) * nh);
    host_strs = palloc(sizeof(char *) * nh);

    for (i = 0; i < nh; i++)
    {
        const char **v = palloc(sizeof(const char *) * 8);
        const char  *h;
        int          p;

        if (h_nulls[i] || p_nulls[i])
            PG_RETURN_INT32(-1);
        host_strs[i] = TextDatumGetCString(h_datums[i]);
        h = rpc_host(host_strs[i]);
        p = DatumGetInt32(p_datums[i]);
        if (p == PostPortNumber && local_sock_dir != NULL &&
            (strcmp(h, "127.0.0.1") == 0 || strcmp(h, "localhost") == 0))
            h = local_sock_dir;
        port_strs[i] = psprintf("%d", p);
        v[0] = dbname;
        v[1] = h;
        v[2] = port_strs[i];
        v[3] = "postgres";
        v[4] = in_dispatch_worker ? "shardpg_dtx_dispatch" : "shardpg_dtx_internal";
        v[5] = "5";
        v[6] = options;
        v[7] = NULL;
        keys_arr[i] = keys_template;
        vals_arr[i] = v;
    }

    delivered = DtxRpcExecuteParallelBool(nh, keys_arr, vals_arr, sql,
                                          prepare_timeout_ms + 15000, &all_ok);
    list_free_deep(socket_dirs);
    if (socket_config) pfree(socket_config);
    PG_RETURN_INT32(all_ok ? delivered : (-1 - delivered));
}
PG_FUNCTION_INFO_V1(partdist_dtx_tso_rpc);
Datum partdist_dtx_tso_rpc(PG_FUNCTION_ARGS)
{
    if (!superuser()) elog(ERROR, "DTX TSO RPC requires superuser");
    PG_RETURN_TEXT_P(cstring_to_text(tso_control(text_to_cstring(PG_GETARG_TEXT_PP(0)))));
}
PG_FUNCTION_INFO_V1(partdist_dtx_self);
Datum partdist_dtx_self(PG_FUNCTION_ARGS)
{
    if (!superuser()) elog(ERROR, "DTX self RPC requires superuser");
    PG_RETURN_TEXT_P(cstring_to_text(rpc("127.0.0.1", PostPortNumber, NULL,
        text_to_cstring(PG_GETARG_TEXT_PP(0)))));
}
PG_FUNCTION_INFO_V1(partdist_dtx_commit_ts);
Datum partdist_dtx_commit_ts(PG_FUNCTION_ARGS)
{
    int64 ts = PartDistTsoDtxDecisionTs();
    if (ts <= 0) elog(ERROR, "DTX requires a TSO commit timestamp");
    PG_RETURN_INT64(ts);
}
PG_FUNCTION_INFO_V1(partdist_dtx_pending_exists);
Datum partdist_dtx_pending_exists(PG_FUNCTION_ARGS)
{
    PG_RETURN_BOOL(DtxPendingContainsDtxid(PG_GETARG_INT64(0)));
}

PG_FUNCTION_INFO_V1(partdist_dtx_coord_notify);
Datum partdist_dtx_coord_notify(PG_FUNCTION_ARGS)
{
    int64 dtxid = PG_GETARG_INT64(0);
    if (dtxid > 0)
    {
        if (IsTransactionState())
            pending_coord_notify_dtxid = dtxid;
        else
            DtxCoordNotify(dtxid);
    }
    PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(partdist_dtx_coord_wait);
Datum partdist_dtx_coord_wait(PG_FUNCTION_ARGS)
{
    int64 dtxid = PG_GETARG_INT64(0);
    int32 timeout_ms = PG_GETARG_INT32(1);
    DtxCoordWait(dtxid, timeout_ms);
    PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(partdist_dtx_wait_votes);
Datum partdist_dtx_wait_votes(PG_FUNCTION_ARGS)
{
    int64           dtxid = PG_GETARG_INT64(0);
    int32           timeout_ms = PG_GETARG_INT32(1);
    static SPIPlanPtr votes_plan = NULL;
    Datum           arg = Int64GetDatum(dtxid);
    TimestampTz     started = GetCurrentTimestamp();
    char            out[16];

    if (timeout_ms <= 0)
        timeout_ms = 30000;
    strlcpy(out, "WAIT", sizeof(out));

    DtxCoordPrepareToWait(dtxid);
    PG_TRY();
    {
        for (;;)
        {
            const char *fast_v = DtxCoordVotesStatus(dtxid);

            if (fast_v != NULL)
            {
                strlcpy(out, fast_v, sizeof(out));
            }
            else if (SPI_connect() == SPI_OK_CONNECT)
            {
                if (votes_plan == NULL)
                {
                    Oid argtype = INT8OID;
                    SPIPlanPtr p = SPI_prepare(
                        "SELECT CASE WHEN count(*)=0 THEN 'WAIT' "
                        "            WHEN bool_or(vote IS FALSE) THEN 'ABORT' "
                        "            WHEN count(*)=count(vote) AND bool_and(vote) THEN 'READY' "
                        "            ELSE 'WAIT' END "
                        "FROM partdist.dtx_coord_branch WHERE dtxid=$1",
                        1, &argtype);
                    if (p != NULL && SPI_keepplan(p) == 0)
                        votes_plan = p;
                }
                PushActiveSnapshot(GetLatestSnapshot());
                if (votes_plan != NULL &&
                    SPI_execute_plan(votes_plan, &arg, NULL, true, 1) == SPI_OK_SELECT &&
                    SPI_processed == 1)
                {
                    char *v = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
                    if (v != NULL)
                    {
                        strlcpy(out, v, sizeof(out));
                        pfree(v);
                    }
                }
                PopActiveSnapshot();
                SPI_finish();
            }

            if (strcmp(out, "READY") == 0 || strcmp(out, "ABORT") == 0)
                break;
            if (TimestampDifferenceExceeds(started, GetCurrentTimestamp(), timeout_ms))
            {
                strlcpy(out, "TIMEOUT", sizeof(out));
                break;
            }
            DtxCoordSleep(dtxid, 5);
        }
    }
    PG_FINALLY();
    {
        DtxCoordEndWait();
    }
    PG_END_TRY();

    PG_RETURN_TEXT_P(cstring_to_text(out));
}

PG_FUNCTION_INFO_V1(partdist_dtx_votes_latest);
Datum partdist_dtx_votes_latest(PG_FUNCTION_ARGS)
{
    int64       dtxid = PG_GETARG_INT64(0);
    const char *fast_v = DtxCoordVotesStatus(dtxid);
    char       *sql;
    char        out[16];

    if (fast_v != NULL)
        PG_RETURN_TEXT_P(cstring_to_text(fast_v));

    sql = psprintf(
        "SELECT CASE WHEN count(*)=0 THEN 'WAIT' "
        "            WHEN bool_or(vote IS FALSE) THEN 'ABORT' "
        "            WHEN count(*)=count(vote) AND bool_and(vote) THEN 'READY' "
        "            ELSE 'WAIT' END "
        "FROM partdist.dtx_coord_branch WHERE dtxid=" INT64_FORMAT,
        dtxid);

    strlcpy(out, "WAIT", sizeof(out));
    if (SPI_connect() == SPI_OK_CONNECT)
    {
        PushActiveSnapshot(GetLatestSnapshot());
        if (SPI_execute(sql, true, 1) == SPI_OK_SELECT && SPI_processed == 1)
        {
            char *v = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1);
            if (v != NULL)
            {
                strlcpy(out, v, sizeof(out));
                pfree(v);
            }
        }
        PopActiveSnapshot();
        SPI_finish();
    }
    pfree(sql);
    PG_RETURN_TEXT_P(cstring_to_text(out));
}

void
DtxScheduleDecision(int64 dtxid, int verdict, int64 commit_ts)
{
    /* Let a fresh dispatcher snapshot see the decision before sending a hint. */
    if (IsTransactionState())
        wake_dispatch_on_commit = true;
    else
        DtxWakeDispatcher();
}

/* Close every branch stream, including read-only participants. No new TSO
 * timestamp is allocated here. Shard clog slots were already finalized by
 * dtx_apply_decision; these markers close the native parent/subtransaction tree
 * and the DTX in-doubt records using the SAME authoritative commit timestamp. */
void
DtxFinishPrepared(const char *gid, bool committed)
{
    long long xid64, coord64;
    unsigned long long branch;
    char host[NAMEDATALEN];
    int port;
    char *q, *result, *marker;
    int64 cts = 0;
    int expected_verdict = committed ? 1 : 2;
    int recent_verdict;
    bool have_verdict = false;
    TransactionId native_xid;
    uint32 len;
    Oid parts[DTX_PENDING_MAX_PAIRS];
    int n, i;
    bool isnull;

    LOCKTAG finish_tag;
    SET_LOCKTAG_ADVISORY(finish_tag, MyDatabaseId,
                        hash_bytes((const unsigned char *)gid,strlen(gid)), 0, 4);
    if (LockAcquire(&finish_tag, ExclusiveLock, false, true) == LOCKACQUIRE_NOT_AVAIL)
        ereport(ERROR,(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                       errmsg("DTX branch finish already in progress")));
    if (sscanf(gid, "shardpg_fc_%lld_%lld_%llu", &xid64, &coord64, &branch) != 3)
        elog(ERROR, "invalid first-shard prepared identifier");
    if (DtxPendingContainsDtxid(xid64))
        elog(ERROR, "DTX verdict has not reached all local shard quorums");

    recent_verdict = DtxRecentVerdictByDtxid(xid64, &cts);
    if (recent_verdict != 0)
    {
        if (recent_verdict != expected_verdict)
            elog(ERROR, "DTX prepared finish conflicts with terminal decision");
        if (!committed || cts > 0)
            have_verdict = true;
    }

    SPI_connect();
    PushActiveSnapshot(GetTransactionSnapshot());
    if (!have_verdict)
    {
        q = psprintf("SELECT verdict, commit_ts FROM ("
                     "  SELECT verdict, commit_ts, 1 AS pri FROM partdist.dtx_decision WHERE dtxid=%lld "
                     "  UNION ALL "
                     "  SELECT verdict, commit_ts, 2 AS pri FROM partdist.dtx_pair_receipt WHERE dtxid=%lld "
                     ") s ORDER BY pri LIMIT 1",
                     xid64, xid64);
        if (SPI_execute(q, true, 1) == SPI_OK_SELECT && SPI_processed == 1)
        {
            int local_v = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[0],
                                                      SPI_tuptable->tupdesc, 1, &isnull));
            int64 local_cts = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
                                                          SPI_tuptable->tupdesc, 2, &isnull));
            if (local_v != expected_verdict)
                elog(ERROR, "DTX prepared finish conflicts with terminal decision");
            cts = committed ? local_cts : 0;
            if (!committed || cts > 0)
            {
                have_verdict = true;
                DtxRecentRemember(xid64, xid64, expected_verdict, cts);
            }
        }
        pfree(q);
    }
    q = psprintf("SELECT transaction::text::bigint FROM pg_prepared_xacts WHERE gid=%s "
                 "AND database=current_database()", quote_literal_cstr(gid));
    if (SPI_execute(q, true, 1) != SPI_OK_SELECT || SPI_processed != 1)
        ereport(ERROR, (errcode(ERRCODE_UNDEFINED_OBJECT), errmsg("prepared transaction no longer exists")));
    native_xid = (TransactionId) DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
                                             SPI_tuptable->tupdesc, 1, &isnull));
    pfree(q);
    q = psprintf("SELECT si.local_oid FROM partdist.dtx_participant p "
                 "CROSS JOIN LATERAL unnest(p.gsids) g "
                 "JOIN partdist.shard_identity si ON si.global_shard_id=g "
                 "JOIN partdist.partition_map pm ON pm.partition_id=g "
                 "WHERE p.gid=%s AND pm.primary_node=current_setting('pg_raft.node_id')::integer",
                 quote_literal_cstr(gid));
    /* After ownership transfer, promotion closes in-doubt records before it
     * publishes the route. The fenced former leader must release its native
     * prepared transaction without proposing more data into the moved group. */
    if (SPI_execute(q, true, 0) != SPI_OK_SELECT ||
        SPI_processed > DTX_PENDING_MAX_PAIRS)
        elog(ERROR, "invalid DTX participant partition set");
    n = (int) SPI_processed;
    for (i = 0; i < n; i++)
        parts[i] = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[i],
                                                SPI_tuptable->tupdesc, 1, &isnull));
    pfree(q);
    PopActiveSnapshot();
    SPI_finish();

    if (!have_verdict)
    {
        coordinator_address(coord64, host, &port);
        q = psprintf("SELECT commit_ts FROM partdist.dtx_decision WHERE dtxid=%lld AND verdict=%d",
                     xid64, expected_verdict);
        result = rpc(host, port, NULL, q);
        cts = pg_strtoint64(result);
        pfree(q);
        pfree(result);
        if (!committed || cts > 0)
            DtxRecentRemember(xid64, xid64, expected_verdict, committed ? cts : 0);
    }
    if (committed && cts <= 0) elog(ERROR, "DTX commit has no authoritative timestamp");
    marker = PartWALBuildVerdictMarker(0, committed ? cts : 0, &len);
    for (i = 0; i < n; i++)
    {
        AppendDtxRecord(parts[i], committed ? DTX_COMMIT : DTX_ABORT,
                        xid64, coord64, committed ? cts : 0, 0, NULL, 0, native_xid);
        PartWALAppendMarkerFor(parts[i], native_xid,
                               committed ? XLOG_XACT_COMMIT : XLOG_XACT_ABORT, marker, len);
        PartWALNoteTouchedPartition(parts[i]);
    }
    pfree(marker);
    PartWALFlush(InvalidXLogRecPtr, false);
}

/* Separate from the TSO lease heartbeat: an unavailable participant must never
 * delay lease renewal. Recovery continues even if the original router exits. */
void
DtxDispatchWorkerMain(Datum arg)
{
    in_dispatch_worker = true;
    pqsignal(SIGTERM, SignalHandlerForShutdownRequest);
    pqsignal(SIGHUP, SignalHandlerForConfigReload);
    BackgroundWorkerUnblockSignals();
    BackgroundWorkerInitializeConnection("postgres", NULL, 0);
    for (;;)
    {
        uint32 generation = DtxDispatchGeneration();
        int burst;
        volatile int delivered = 0;

        CHECK_FOR_INTERRUPTS();
        if (ShutdownRequestPending) proc_exit(0);
        if (ConfigReloadPending)
        {
            ConfigReloadPending = false;
            ProcessConfigFile(PGC_SIGHUP);
        }
        /* Dispatch yields after local SQL writes so a subsequent autonomous
         * request cannot wait for its caller's uncommitted rows. Drain busy
         * work in bounded bursts of separately committed transactions. */
        for (burst = 0; burst < 64; burst++)
        {
            delivered = 0;
            CHECK_FOR_INTERRUPTS();
            if (ShutdownRequestPending) proc_exit(0);
            PG_TRY();
            {
                bool isnull;

                StartTransactionCommand();
                PushActiveSnapshot(GetTransactionSnapshot());
                SPI_connect();
                if (SPI_execute("SELECT partdist.dtx_dispatch()", false, 1) == SPI_OK_SELECT && SPI_processed == 1)
                {
                    Datum value = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
                    if (!isnull) delivered = DatumGetInt32(value);
                }
                SPI_finish();
                PopActiveSnapshot();
                CommitTransactionCommand();
            }
            PG_CATCH();
            {
                MemoryContextSwitchTo(TopMemoryContext);
                FlushErrorState();
                AbortCurrentTransaction();
            }
            PG_END_TRY();
            if (delivered <= 0) break;
        }
        DtxWaitForDecision(generation);
    }
}

void
DtxCoordinatorInit(void)
{
    BranchHook *begin = (BranchHook *) dlsym(RTLD_DEFAULT, "remote_transaction_branch_hook");
    DelegateHook *delegate = (DelegateHook *) dlsym(RTLD_DEFAULT, "remote_transaction_delegate_hook");
    BackgroundWorker worker;
    DtxRpcDefineGUCs();
    prepare_local_catalog = (void (*)(void)) dlsym(RTLD_DEFAULT, "ShardpgPrepareLocalCatalog");
    DefineCustomBoolVariable("shardpg.first_shard_coordinator",
        "First-arrival shard drives prepare and asynchronous commit.", NULL,
        &shardpg_first_shard_coordinator, true, PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomBoolVariable("shardpg.branch_1pc_ready",
        "Internal GUC_REPORT flag indicating single-branch 1PC eligibility on worker.", NULL,
        &branch_1pc_ready_guc, false, PGC_INTERNAL,
        GUC_REPORT | GUC_NOT_IN_SAMPLE | GUC_DISALLOW_IN_FILE,
        NULL, NULL, NULL);
    DefineCustomIntVariable("shardpg.prepare_timeout_ms", "Coordinator prepare timeout.", NULL,
        &prepare_timeout_ms, 30000, 100, 600000, PGC_SIGHUP, GUC_UNIT_MS, NULL, NULL, NULL);
    if (begin && delegate)
    {
        *begin = router_begin;
        *delegate = router_commit;
        hooks_installed = true;
    }
    RegisterXactCallback(branch_callback, NULL);
    memset(&worker, 0, sizeof(worker));
    worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
    worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
    worker.bgw_restart_time = 1;
    strlcpy(worker.bgw_library_name, "pg_partdist", BGW_MAXLEN);
    strlcpy(worker.bgw_function_name, "DtxDispatchWorkerMain", BGW_MAXLEN);
    strlcpy(worker.bgw_name, "pg_partdist asynchronous commit", BGW_MAXLEN);
    strlcpy(worker.bgw_type, "pg_partdist asynchronous commit", BGW_MAXLEN);
    RegisterBackgroundWorker(&worker);
}
