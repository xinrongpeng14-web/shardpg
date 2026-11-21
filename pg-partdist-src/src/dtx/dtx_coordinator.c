/*
 * First-arrival shard coordination.
 *
 * The router owns client/task sockets, never votes or sends PREPARE. It parks
 * each task socket in dtx_handoff and forwards COMMIT to the chosen shard.
 * The shard coordinator seals its own enrolment list and publishes PREPARE.
 * Each original task backend consumes that command and prepares its own native
 * transaction. Legacy branches vote after EndPrepare. Sealed branches supply
 * held native-image receipts collected independently by the shard coordinator.
 * A driver with local state seals its original connection inventory, prepares
 * locally through the core hooks, then asks that same coordinator to decide.
 *
 * The replicated DECISION is also the durable async delivery queue. No task
 * socket or router-local pg_dist_transaction row is required for phase two.
 */
#include "postgres.h"
#include "shard_schema_create.h"
#include "dtx_coordinator.h"
#include "dtx_participant.h"
#include "dtx_pending.h"
#include "dtx_native_prepared.h"
#include "dtx_record.h"
#include "global_mvcc.h"
#include "partwal_sync.h"
#include "partition_wal_header.h"
#include "tso.h"
#include "shard_xid.h"
#include "shard_managed_database.h"

#include <dlfcn.h>
#include <errno.h>
#include "access/xact.h"
#include "access/transam.h"
#include "access/twophase_rmgr.h"
#include "access/xlog.h"
#include "catalog/namespace.h"
#include "commands/dbcommands.h"
#include "distributed/connection_management.h"
#include "distributed/remote_commands.h"
#include "distributed/transaction_management.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "libpq-fe.h"
#include "miscadmin.h"
#include "nodes/parsenodes.h"
#include "parser/parser.h"
#include "postmaster/postmaster.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lock.h"
#include "storage/proc.h"
#include "tcop/tcopprot.h"
#include "utils/backend_status.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/jsonb.h"
#include "utils/json.h"
#include "utils/lsyscache.h"
#include "utils/memutils.h"
#include "utils/numeric.h"
#include "utils/resowner.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/uuid.h"
#include "utils/wait_event.h"

bool shardpg_first_shard_coordinator = true;
static bool hooks_installed = false;
static bool router_started = false;
static bool inside_enlist = false;
static bool handing_off = false;
/* Granted only by the parsed, standalone fixed metadata command. Unlike a
 * function-local GUC this survives its return until the native commit hook,
 * and is cleared at every transaction end. It is never a session switch. */
static bool metadata_native_commit = false;
typedef struct DtxDriverSealScope
{
    bool active;
    bool sealed_protocol,preparing,prepared_prefix;
    int64 gxid;
    char gid[NAMEDATALEN];
    unsigned char digest[32];
    Oid shards[DTX_PENDING_MAX_PAIRS];
    int nshards;
    unsigned char *manifest;
    Size manifest_bytes;
    uint64 coord,start_ts,transport;
    uint16 node_tag;
    TransactionId *children;
    int nchildren;
} DtxDriverSealScope;
static DtxDriverSealScope driver_seal;
static struct
{
    bool active;
    Oid shard;
    uint8 info,flags;
    uint64 transport,plsn;
    char *bytes;
    uint32 length;
} driver_prepare_record;
static bool branch_native_protocol;
/* Original task-connection inventory. It is a locator, not a PREPARE vote.
 * Once returned, this backend may only hand off or abort that transaction. */
static bool branch_inventory_frozen;
static char *branch_inventory_json;
static uint16 branch_inventory_node;

typedef enum NativeDriverPhase
{
    NATIVE_DRIVER_SELECTED,
    NATIVE_DRIVER_COLLECTING,
    NATIVE_DRIVER_SEALED,
    NATIVE_DRIVER_REMOTES_PREPARED,
    NATIVE_DRIVER_LOCAL_PREPARED,
    NATIVE_DRIVER_FINISHING
} NativeDriverPhase;

typedef struct NativeDriverRemote
{
    MultiConnection *original;
    char gid[NAMEDATALEN];
    uint32 node, database_oid;
    uint64 system_id;
    int nshards;
    uint64 shards[DTX_PENDING_MAX_PAIRS];
} NativeDriverRemote;

typedef struct NativeDriverContext
{
    MemoryContext memory;
    NativeDriverPhase phase;
    const char *operation;
    int64 gxid, coordinator;
    uint64 native_xid, connection, system_id;
    uint32 node;
    Oid database_oid;
    pg_uuid_t request;
    bool manifest_bound;
    unsigned char manifest_digest[32];
    char gid[NAMEDATALEN], host[128], request_text[37];
    int port, nremote, nlocal;
    Oid local_parts[DTX_PENDING_MAX_PAIRS];
    int64 local_shards[DTX_PENDING_MAX_PAIRS];
    NativeDriverRemote remotes[DTX_DRIVER_MAX_BRANCHES-1];
} NativeDriverContext;

static NativeDriverContext *native_driver;
static bool native_driver_hooks_installed;
static int native_driver_select(char *, Size);
static int native_driver_prepare(const char *);
static int native_driver_finish(const char *);
static void native_driver_reset(void);
static bool native_driver_runtime_ready(void);


/* Native participant identity belongs to the authenticated Raft/DB binding.
 * ParWAL's historical high-16-bit writer tag is a separate namespace (for
 * example a Citus group id). Never renumber existing physical records or use
 * that tag as the sealed participant/node address. */
static uint32
native_local_node_id(void)
{
    ShardManagedDatabaseProofV1 binding={0};
    void **slot=find_rendezvous_variable("partdist_verified_recovery_database_v1");
    if(!slot || !*slot || ((int (*)(ShardManagedDatabaseProofV1 *))*slot)(&binding)!=1 ||
       binding.database_oid!=MyDatabaseId || binding.system_identifier!=GetSystemIdentifier() ||
       !binding.node_id || binding.node_id>=PG_UINT16_MAX)
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("VACU native participant has no matching committed node/database binding")));
    return binding.node_id;
}

static bool
driver_seal_enter(const char *gid, int64 gxid, const unsigned char digest[32],
                   const Oid *shards, int nshards,
                   const unsigned char *manifest, Size manifest_bytes,bool require_driver)
{
    typedef bool (*VerifyDriverSealFn)(const char *, int64, const unsigned char *,
                                       const Oid *, int);
    void **slot;
    unsigned nonzero = 0;
    uint64 connection, parsed_gxid, parsed_coord;
    int i,matched=-1,nchildren;
    uint32 native_node;
    TransactionId *children;
    DtxDriverWireInfo *decoded;
    MemoryContext previous;

    if (!gid || !gid[0] || strlen(gid) >= NAMEDATALEN || gxid <= 0 || !digest ||
        !manifest || !manifest_bytes || manifest_bytes > DTX_DRIVER_WIRE_MAX ||
        nshards < 0 || nshards > DTX_PENDING_MAX_PAIRS || (nshards && !shards) ||
        !IsTransactionState() || IsSubTransaction() || gxid != TsoCurrentGxid() ||
        !enableFsync || ConfigReloadPending || !DtxNativePreparedFinishInstalled() || TsoPeekStartTs()<=0)
        return false;
    if (!DtxDriverGidParse(gid, &parsed_gxid, &parsed_coord, &connection) ||
        parsed_gxid != (uint64)gxid)
        return false;
    for (i = 0; i < 32; i++) nonzero |= digest[i];
    if (!nonzero) return false;
    for (i = 0; i < nshards; i++)
        if (!OidIsValid(shards[i]) || (i && shards[i] <= shards[i-1])) return false;
    decoded = palloc0(sizeof(*decoded));
    DtxDriverWireValidate(manifest, manifest_bytes, decoded);
    if (decoded->kind != DTX_DRIVER_PREPARE_SET || decoded->gxid != (uint64)gxid ||
        decoded->coord_group != parsed_coord ||
        memcmp(decoded->digest, digest, 32))
    {
        pfree(decoded);
        return false;
    }
    native_node=native_local_node_id();
    for(i=0;i<decoded->branch_count;i++)
        if(decoded->branches[i].node==native_node && decoded->branches[i].system_id==GetSystemIdentifier() &&
           decoded->branches[i].database_oid==MyDatabaseId && !strcmp(decoded->branches[i].gid,gid))
        {
            if(matched>=0) {pfree(decoded);return false;}
            matched=i;
        }
    if(matched<0 || (require_driver && !decoded->branches[matched].is_driver) ||
       decoded->branches[matched].shard_count!=nshards || (nshards && PartDistLocalNodeId()>32767))
    {pfree(decoded);return false;}
    pfree(decoded);
    /* Drain every original DATA record before activating the sealed guard.
     * This keeps touched accounting for the later complete PREPARE quorum. */
    if(!driver_seal.active) PartWALFlushPrepareData();
    slot = find_rendezvous_variable("partdist_verified_driver_seal_scope_v1");
    if (!slot || !*slot || !((VerifyDriverSealFn) *slot)(gid, gxid, digest, shards, nshards))
        return false;
    if (driver_seal.active)
        return driver_seal.gxid == gxid && !strcmp(driver_seal.gid, gid) &&
               !memcmp(driver_seal.digest, digest, 32) && driver_seal.nshards == nshards &&
               driver_seal.manifest_bytes == manifest_bytes &&
               !memcmp(driver_seal.manifest, manifest, manifest_bytes) &&
               (!nshards || !memcmp(driver_seal.shards, shards, sizeof(Oid) * nshards));
    driver_seal.gxid = gxid;
    strlcpy(driver_seal.gid, gid, sizeof(driver_seal.gid));
    memcpy(driver_seal.digest, digest, 32);
    if (nshards) memcpy(driver_seal.shards, shards, sizeof(Oid) * nshards);
    driver_seal.nshards = nshards;
    previous = MemoryContextSwitchTo(TopTransactionContext);
    driver_seal.manifest = palloc(manifest_bytes);
    memcpy(driver_seal.manifest, manifest, manifest_bytes);
    driver_seal.manifest_bytes = manifest_bytes;
    nchildren=xactGetCommittedChildren(&children);
    if(nchildren<0 || (Size)nchildren>MaxAllocSize/sizeof(TransactionId)) elog(ERROR,"invalid sealed native child inventory");
    driver_seal.nchildren=nchildren;
    if(nchildren) {driver_seal.children=palloc(nchildren*sizeof(TransactionId));memcpy(driver_seal.children,children,nchildren*sizeof(TransactionId));}
    driver_seal.coord=parsed_coord;driver_seal.start_ts=TsoPeekStartTs();
    driver_seal.node_tag=(uint16)PartDistLocalNodeId();
    driver_seal.transport=MakeGlobalXid(driver_seal.node_tag,GetTopTransactionId());
    MemoryContextSwitchTo(previous);
    driver_seal.active = driver_seal.sealed_protocol = true;
    return true;
}

bool
DtxDriverSealEnter(const char *gid,int64 gxid,const unsigned char digest[32],
                   const Oid *shards,int nshards,const unsigned char *manifest,Size bytes)
{
    return driver_seal_enter(gid,gxid,digest,shards,nshards,manifest,bytes,true);
}

void
DtxDriverPrepareRecordEnd(bool entered)
{
    if(!entered) return;
    if(driver_prepare_record.bytes) pfree(driver_prepare_record.bytes);
    memset(&driver_prepare_record,0,sizeof(driver_prepare_record));
}

void
DtxDriverPrepareBegin(const char *gid,const Oid *parts,int count)
{
    int i,j;
    if(!driver_seal.active) return;
    if(!gid || strcmp(gid,driver_seal.gid) || driver_seal.preparing || count!=driver_seal.nshards ||
       driver_seal.gxid!=TsoCurrentGxid() || driver_seal.coord!=(uint64)TsoCurrentCoordGsid())
        elog(ERROR,"sealed native PREPARE lost its original branch or complete shard inventory");
    for(i=0;i<count;i++)
    {
        for(j=0;j<driver_seal.nshards;j++) if(parts[i]==driver_seal.shards[j]) break;
        if(j==driver_seal.nshards) elog(ERROR,"sealed native PREPARE added another shard");
        for(j=0;j<i;j++)if(parts[i]==parts[j]) elog(ERROR,"sealed native PREPARE repeated a shard");
    }
    driver_seal.preparing=true;
}

void
DtxDriverPrepareEnd(void)
{
    DtxDriverPrepareRecordEnd(driver_prepare_record.active);
    driver_seal.preparing=false;
}

void
DtxDriverPrepareSucceeded(void)
{
    if(driver_seal.active && driver_seal.preparing) driver_seal.prepared_prefix=true;
}

void
DtxDriverAbort(void)
{
    /* Called only by native XACT_EVENT_ABORT, before its ordinary abort drain.
     * Keep protocol identity until branch_callback suppresses the old vote. */
    DtxDriverPrepareEnd();driver_seal.active=false;
    /* The ordinary abort drain must be able to write its ABORT marker. The
     * original transaction has already failed and cannot grow its write set. */
    branch_inventory_frozen = false;
    branch_inventory_json = NULL;
    branch_inventory_node = 0;
}

bool
DtxDriverPrepareRecordEnter(Oid shard,uint8 info,uint8 flags,uint64 transport,const char *bytes,uint32 len)
{
    int i;
    if(!driver_seal.active) return false;
    if(!driver_seal.preparing || driver_prepare_record.active || transport!=driver_seal.transport || !bytes ||
       driver_seal.gxid!=TsoCurrentGxid() || !enableFsync || ConfigReloadPending)
        elog(ERROR,"sealed native marker lacks its original PREPARE stage");
    for(i=0;i<driver_seal.nshards;i++)if(driver_seal.shards[i]==shard)break;
    if(i==driver_seal.nshards) elog(ERROR,"sealed native marker belongs to another shard");
    if(flags==PARTWAL_FLAG_DTX && info==DTX_PREPARE)
    {
        DtxRecordPayload payload;
        if(len!=DtxPayloadSize(0)) elog(ERROR,"sealed logical PREPARE has an invalid size");
        memcpy(&payload,bytes,sizeof(payload));
        if(payload.dtxid!=(uint64)driver_seal.gxid || payload.coord_gsid!=(int64)driver_seal.coord ||
           payload.commit_ts || payload.verdict || payload.nparticipants)
            elog(ERROR,"sealed logical PREPARE changed its original identity");
    }
    else if(flags==PARTWAL_FLAG_MARKER && info==XLOG_XACT_PREPARE)
    {
        const TxnMarkerPayload *marker=(const TxnMarkerPayload *)bytes;
        uint32 allowed=PARTWAL_MARKER_STS_IS_TSO|PARTWAL_MARKER_HAS_SHARD_XID|PARTWAL_MARKER_HAS_ALLOC_WM;
        if(len<sizeof(*marker) || marker->commit_ts || marker->start_ts!=driver_seal.start_ts ||
           marker->nsubxacts!=(uint32)driver_seal.nchildren || (marker->flags&~allowed) ||
           !(marker->flags&PARTWAL_MARKER_STS_IS_TSO) || len!=TxnMarkerPayloadSizeEx(marker->nsubxacts,marker->flags) ||
           (marker->nsubxacts && memcmp(TxnMarkerSubxacts(marker),driver_seal.children,sizeof(TransactionId)*marker->nsubxacts)) ||
           ((marker->flags&PARTWAL_MARKER_HAS_SHARD_XID) &&
             *TxnMarkerShardXidPtr(marker)!=ShardXidMineForShard(shard)))
            elog(ERROR,"sealed physical PREPARE changed its native transaction tree or shard identity");
    }
    else elog(ERROR,"only exact native PREPARE records may follow a participant seal");
    driver_prepare_record.bytes=palloc(len);memcpy(driver_prepare_record.bytes,bytes,len);
    driver_prepare_record.length=len;driver_prepare_record.shard=shard;driver_prepare_record.info=info;
    driver_prepare_record.flags=flags;driver_prepare_record.transport=transport;driver_prepare_record.active=true;
    return true;
}

/* Register after StartPrepare and before EndPrepare. The original PG image
 * retains the complete consensus seal even for a catalog-only driver with no
 * shard xid pairs. SQL indexes and auxiliary files are not its recovery source. */
void
DtxDriverSealAtPrepare(void)
{
    if (!driver_seal.active)
        return;
    if (!driver_seal.manifest || !driver_seal.manifest_bytes || !driver_seal.prepared_prefix ||
        !enableFsync || ConfigReloadPending || !DtxNativePreparedFinishInstalled() ||
        driver_seal.gxid != TsoCurrentGxid() || !TransactionIdIsNormal(GetTopTransactionIdIfAny()))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("VACU driver native PREPARE lost its original sealed context")));
    RegisterTwoPhaseRecord(TWOPHASE_RM_SHARD_ID, DTX_NATIVE_DRIVER_SEAL_INFO,
                            driver_seal.manifest, (uint32)driver_seal.manifest_bytes);
}

bool
DtxDriverCaptureAllowed(Oid shard, uint64 plsn, uint64 orig_lsn,
                        uint8 rmid, uint8 info, uint8 flags,
                        uint64 record_gxid, const char *bytes, uint32 len)
{
    if (!driver_seal.active)
    {
        if (!branch_inventory_frozen)
            return true;
        if (record_gxid && (GxidNodeId(record_gxid) != branch_inventory_node ||
            !TransactionIdIsCurrentTransactionId(GxidLocalXid(record_gxid))))
            return true;
        return false;
    }
    /* PG16's current-XID lookup reads backend-private transaction arrays only.
     * Other transactions can be drained by this backend's group flush. */
    if(record_gxid && (GxidNodeId(record_gxid)!=driver_seal.node_tag ||
       !TransactionIdIsCurrentTransactionId(GxidLocalXid(record_gxid)))) return true;
    if(!driver_prepare_record.active || !driver_seal.preparing || !plsn || orig_lsn || rmid!=RM_XACT_ID ||
       flags!=driver_prepare_record.flags || info!=driver_prepare_record.info ||
       shard!=driver_prepare_record.shard || record_gxid!=driver_prepare_record.transport ||
       len!=driver_prepare_record.length || !bytes || memcmp(bytes,driver_prepare_record.bytes,len) ||
       (driver_prepare_record.plsn && driver_prepare_record.plsn!=plsn))
        return false;
    driver_prepare_record.plsn=plsn;
    return true;
}

void
DtxDriverGuardPlan(PlannedStmt *plan)
{
    if ((driver_seal.active || branch_inventory_frozen) && plan &&
        (plan->commandType != CMD_SELECT || plan->hasModifyingCTE || plan->rowMarks != NIL))
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                        errmsg("VACU driver write set is already sealed"),
                        errdetail("The original transaction inventory is frozen."),
                        errhint("Retain the original request and resolve its existing coordinator record; do not add writes after sealing.")));
}

void
DtxDriverGuardUtility(Node *stmt)
{
    if (branch_inventory_frozen && !driver_seal.active)
    {
        if (stmt && IsA(stmt, TransactionStmt) &&
            ((TransactionStmt *)stmt)->kind == TRANS_STMT_ROLLBACK)
            return;
        if (stmt && IsA(stmt, CallStmt))
        {
            CallStmt *call = (CallStmt *)stmt;
            if (call->funcexpr && call->funcexpr->args == NIL &&
                get_func_namespace(call->funcexpr->funcid) == get_namespace_oid("partdist", true) &&
                !strcmp(get_func_name(call->funcexpr->funcid), "dtx_handoff"))
                return;
        }
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                        errmsg("VACU branch inventory is already frozen"),
                        errhint("Hand off this original transaction or roll it back; do not change its participant set.")));
    }
    if (driver_seal.active)
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                        errmsg("VACU driver utility cannot run after the write set is sealed"),
                        errdetail("The original prepared transaction is %s.", driver_seal.gid),
                        errhint("Retain the original request; no post-seal utility may change the participant set.")));
}
/* This is a private backend scope, never a SQL-settable permission. The
 * PREPARE callback advances the phase before clearing the transaction seal,
 * so Citus can safely release its original execution resources afterwards. */
static bool
router_local_prepare_authorized(void)
{
    NativeDriverContext *d = native_driver;
    if (!d || d->database_oid != MyDatabaseId || d->system_id != GetSystemIdentifier() ||
        XidFromFullTransactionId(FullTransactionIdFromU64(d->native_xid)) != GetTopTransactionIdIfAny())
        return false;
    if (d->phase == NATIVE_DRIVER_LOCAL_PREPARED)
        return true;
    return d->phase == NATIVE_DRIVER_REMOTES_PREPARED && driver_seal.active &&
           driver_seal.prepared_prefix && driver_seal.gxid == d->gxid &&
           !strcmp(driver_seal.gid, d->gid);
}
static int prepare_timeout_ms = 30000;
static int coordinate_timeout_ms = 180000;
static char branch_gid[NAMEDATALEN];
static int64 branch_xid;
static uint64 branch_connection;
static int64 coordinator;
static int64 branch_shards[DTX_PENDING_MAX_PAIRS];
static Oid branch_partitions[DTX_PENDING_MAX_PAIRS];
static int branch_nshards;
#define DTX_NODE_HOST_LEN 128
static char coord_host[DTX_NODE_HOST_LEN];
static int coord_port;
static char rpc_database[NAMEDATALEN];

typedef void (*BranchHook)(MultiConnection *, StringInfo);
typedef bool (*DelegateHook)(void);
typedef void (*RollbackDrainHook)(void);

PGDLLEXPORT void DtxDispatchWorkerMain(Datum arg);

static void
copy_node_host(char *destination, const char *host)
{
    /* Node addresses are not PostgreSQL identifiers. Match the registered
     * endpoint's 127-byte limit and never truncate or rewrite DNS names. */
    if (!host || !host[0] || strlen(host) >= DTX_NODE_HOST_LEN)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("DTX node address must contain 1..127 bytes"),
                        errhint("Check the registered node endpoint; hostnames are used exactly as configured.")));
    strlcpy(destination, host, DTX_NODE_HOST_LEN);
}

/* Keep the original deadline. For the fixed vote SELECT, expiry bounds an
 * observation. For every state-changing request the outcome remains unknown. */
static bool
rpc_wait(PGconn *conn, int events, TimestampTz started, int timeout_ms,
         const char *stage, bool vote_observation)
{
    CHECK_FOR_INTERRUPTS();
    if (TimestampDifferenceExceeds(started, GetCurrentTimestamp(), timeout_ms))
    {
        if (vote_observation)
            return false;
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                        errmsg("DTX control %s timed out", stage),
                        errhint("A sent request may already have committed. Inspect the original transaction before retrying.")));
    }
    if (PQsocket(conn) < 0)
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                        errmsg("DTX control %s lost its connection", stage)));
    (void) WaitLatchOrSocket(MyLatch,
        WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH | events,
        PQsocket(conn), 50L, PG_WAIT_EXTENSION);
    ResetLatch(MyLatch);
    CHECK_FOR_INTERRUPTS();
    return true;
}

/* A connection is private to one call/poll loop. Each command must finish an
 * independent transaction before this socket can be reused. Never share it
 * across callers or reconnect/reissue after an ambiguous response. */
static PGconn *
rpc_connect(const char *host, int port, const char *base, int timeout_ms)
{
    char portstr[16];
    char options[96];
    const char *keys[] = {"dbname", "host", "port", "user", "application_name",
                          "connect_timeout", "options", NULL};
    const char *values[8];
    PGconn *conn;
    TimestampTz started = GetCurrentTimestamp();

    snprintf(portstr, sizeof(portstr), "%d", port);
    snprintf(options, sizeof(options), "-c synchronous_commit=on -c statement_timeout=%d",
             timeout_ms);
    if (!rpc_database[0] && OidIsValid(MyDatabaseId) && IsTransactionState())
        strlcpy(rpc_database, get_database_name(MyDatabaseId), sizeof(rpc_database));
    values[0] = base ? base : (rpc_database[0] ? rpc_database : "postgres");
    values[1] = base ? NULL : host;
    values[2] = base ? NULL : portstr;
    values[3] = base ? NULL : "postgres";
    values[4] = "shardpg_dtx_internal";
    values[5] = "5";
    values[6] = options;
    values[7] = NULL;
    conn = PQconnectStartParams(keys, values, base != NULL);
    if (conn == NULL)
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY),
                        errmsg("DTX control connection allocation failed")));
    PG_TRY();
    {
        PostgresPollingStatusType status;

        while ((status = PQconnectPoll(conn)) != PGRES_POLLING_OK)
        {
            if (status == PGRES_POLLING_FAILED)
            {
                /* Conninfo parse errors can contain credentials. */
                const char *detail = base ? "Check the configured TSO endpoint, authentication, and server logs."
                                          : PQerrorMessage(conn);
                ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                                errmsg("DTX control connection failed"),
                                errdetail_internal("%s", detail)));
            }
            rpc_wait(conn, status == PGRES_POLLING_WRITING ?
                     WL_SOCKET_WRITEABLE : WL_SOCKET_READABLE,
                     started, Min(timeout_ms, 5000), "connection establishment", false);
        }
        if (PQsetnonblocking(conn, 1) != 0)
            ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                            errmsg("DTX control cannot enable bounded socket I/O")));
    }
    PG_CATCH();
    {
        PQfinish(conn);
        PG_RE_THROW();
    }
    PG_END_TRY();
    return conn;
}

static char *
rpc_execute(PGconn *conn, const char *sql, TimestampTz started, int timeout_ms,
            bool vote_observation)
{
    char *answer = NULL;
    char *error = NULL;
    int count = 0;
    int flush;

    if (PQtransactionStatus(conn) != PQTRANS_IDLE || !PQsendQuery(conn, sql))
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                        errmsg("DTX control request could not be sent on an idle connection")));
    while ((flush = PQflush(conn)) == 1)
        if (!rpc_wait(conn, WL_SOCKET_WRITEABLE, started, timeout_ms, "request send", vote_observation))
            return NULL;
    if (flush < 0)
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                        errmsg("DTX control request send failed; outcome is unknown")));
    for (;;)
    {
        PGresult *res;
        ExecStatusType status;

        if (!PQconsumeInput(conn))
            ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                            errmsg("DTX control response connection failed; outcome is unknown")));
        if (PQisBusy(conn))
        {
            if (!rpc_wait(conn, WL_SOCKET_READABLE, started, timeout_ms, "response wait",
                          vote_observation && error == NULL))
                return NULL;
            continue;
        }
        res = PQgetResult(conn);
        if (res == NULL)
            break;
        count++;
        status = PQresultStatus(res);
        if (status == PGRES_COMMAND_OK ||
            (status == PGRES_TUPLES_OK && PQntuples(res) == 1 &&
             PQnfields(res) == 1 && !PQgetisnull(res, 0, 0)))
        {
            if (answer == NULL)
                answer = pstrdup(status == PGRES_COMMAND_OK ? "t" : PQgetvalue(res, 0, 0));
        }
        else if (error == NULL)
            error = pstrdup(PQresultErrorMessage(res)[0] ? PQresultErrorMessage(res) :
                            "Expected exactly one scalar result or command completion.");
        PQclear(res);
        /* COPY would require a different protocol to reach ReadyForQuery. */
        if (status == PGRES_COPY_IN || status == PGRES_COPY_OUT || status == PGRES_COPY_BOTH)
            ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                            errmsg("DTX control request cannot use COPY")));
    }
    /* A SELECT row is not a commit acknowledgement. Preserve errors arriving
     * after that row and require the complete ReadyForQuery transaction end. */
    if (error != NULL || answer == NULL || count != 1 ||
        PQstatus(conn) != CONNECTION_OK || PQtransactionStatus(conn) != PQTRANS_IDLE)
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                        errmsg("DTX control request failed"),
                        errdetail_internal("%s", error ? error :
                            "The single independent transaction did not finish; outcome is unknown.")));
    return answer;
}

/* Always an independent, synchronously committed transaction. */
static char *
rpc_with_budget(const char *host, int port, const char *base, const char *sql,
                int timeout_ms)
{
    TimestampTz started = GetCurrentTimestamp();
    PGconn *conn = rpc_connect(host, port, base, timeout_ms);
    char *answer = NULL;

    PG_TRY();
    {
        answer = rpc_execute(conn, sql, started, timeout_ms, false);
    }
    PG_FINALLY();
    {
        PQfinish(conn);
    }
    PG_END_TRY();
    return answer;
}

/* Repeated reads use fresh autonomous transactions on one scoped connection.
 * The fixed SQL is generated internally, never an arbitrary session script. */
static char *
rpc_poll(const char *host, int port, const char *sql, int timeout_ms,
         const char *waiting, bool vote_observation)
{
    TimestampTz started = GetCurrentTimestamp();
    PGconn *conn = rpc_connect(host, port, NULL, timeout_ms);
    char *answer = NULL;

    PG_TRY();
    {
        for (;;)
        {
            answer = rpc_execute(conn, sql, started, timeout_ms, vote_observation);
            /* Only dtx_votes is an observation with no side effects. Its
             * budget can expire while waiting for a reply as well as between
             * polls. In either case the original coordinator must reach its
             * ordinary durable decision arbitration. Discard this socket:
             * its last SELECT may still have a reply in flight. */
            if (answer == NULL)
            {
                answer = pstrdup("TIMEOUT");
                break;
            }
            /* Only the original task's command poll accepts WAIT_QUORUM.
             * Its connection, transaction and original deadline stay fixed. */
            if (strcmp(answer, waiting) != 0 &&
                !(strcmp(waiting, "OPEN") == 0 && strcmp(answer, "WAIT_QUORUM") == 0))
                break;
            pfree(answer);
            answer = NULL;
            if (TimestampDifferenceExceeds(started, GetCurrentTimestamp(), timeout_ms))
            {
                answer = pstrdup("TIMEOUT");
                break;
            }
            (void) WaitLatch(MyLatch,
                WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH, 10L, PG_WAIT_EXTENSION);
            ResetLatch(MyLatch);
            CHECK_FOR_INTERRUPTS();
        }
    }
    PG_FINALLY();
    {
        PQfinish(conn);
    }
    PG_END_TRY();
    return answer;
}

static char *
rpc(const char *host, int port, const char *base, const char *sql)
{
    return rpc_with_budget(host, port, base, sql, prepare_timeout_ms + 10000);
}

static void
coordinate_error_context(void *arg)
{
    int64 *ids = (int64 *) arg;

    errcontext("VACU transaction " INT64_FORMAT ", coordinator shard " INT64_FORMAT
               ": the decision may already be durable; determine the original transaction outcome before retrying business writes",
               ids[0], ids[1]);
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
    typedef bool (*GroupServiceReady)(int64, int64 *);
    GroupServiceReady ready = (GroupServiceReady)
        *find_rendezvous_variable("pg_raft_data_group_service_ready_fn");
    int64 term = 0;
    char *sql;
    bool isnull;

    /* A worker may already serve this exact first shard in the new term
     * while its SQL partition_map still names the demoted worker. Use the
     * local certified leader's registered endpoint in that case. This selects
     * only the socket: enlistment, PREPARE voting and decision arbitration
     * still check their own original group and leadership independently. */
    if (ready && ready(gsid, &term) && term > 0)
        sql = pstrdup("SELECT hostname,port FROM partdist.node_map "
                      "WHERE node_id=current_setting('pg_raft.node_id')::integer");
    else
        sql = psprintf("SELECT n.hostname,n.port FROM partdist.partition_map p "
                       "JOIN partdist.node_map n ON n.node_id=p.primary_node "
                       "WHERE p.partition_id=" INT64_FORMAT "::oid", gsid);
    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "DTX cannot open SPI");
    PushActiveSnapshot(GetTransactionSnapshot());
    if (SPI_execute(sql, true, 1) != SPI_OK_SELECT || SPI_processed != 1)
        ereport(ERROR, (errmsg("DTX coordinator shard has no current leader")));
    copy_node_host(host, SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1));
    *port = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull));
    if (isnull || *port <= 0 || *port > 65535)
        elog(ERROR, "DTX coordinator has no port");
    PopActiveSnapshot();
    SPI_finish();
    pfree(sql);
}

static void
enlist(void)
{
    StringInfoData q;
    char *result;
    char self_host[DTX_NODE_HOST_LEN];
    int self_port;
    int i;

    if (!branch_gid[0]) return;
    if (!coordinator)
    {
        char *sql;
        if (!branch_nshards)
            sql = psprintf("SELECT coord_gsid FROM partdist.dtx_route WHERE gxid=" INT64_FORMAT,
                           branch_xid);
        else
            sql = psprintf("SELECT partdist.dtx_route_claim(" INT64_FORMAT "," INT64_FORMAT ")",
                           branch_xid, branch_shards[0]);
        result = tso_control(sql);
        coordinator = pg_strtoint64(result);
        pfree(result);
        pfree(sql);
        TsoSetCoordinator(coordinator);
        snprintf(branch_gid, sizeof(branch_gid), "shardpg_fc_" INT64_FORMAT "_" INT64_FORMAT "_" UINT64_FORMAT,
                 branch_xid, coordinator, branch_connection);
        coordinator_address(coordinator, coord_host, &coord_port);
    }
    /* A branch can cover several shards on one worker. It contributes one vote,
     * but records all its shard IDs; clog pairs remain local to each shard. */
    {
        const char *node = GetConfigOption("pg_raft.node_id", false, false);
        char *sql = psprintf("SELECT hostname,port FROM partdist.node_map WHERE node_id=%d", atoi(node));
        bool isnull;
        SPI_connect();
        PushActiveSnapshot(GetTransactionSnapshot());
        if (SPI_execute(sql, true, 1) != SPI_OK_SELECT || SPI_processed != 1)
            elog(ERROR, "DTX participant has no node address");
        copy_node_host(self_host, SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1));
        self_port = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull));
        if (isnull || self_port <= 0 || self_port > 65535)
            elog(ERROR, "DTX participant has no valid port");
        PopActiveSnapshot();
        SPI_finish();
        pfree(sql);
    }
    initStringInfo(&q);
    appendStringInfo(&q, "SELECT partdist.dtx_enlist(" INT64_FORMAT "," INT64_FORMAT ",%s,%s,%d,ARRAY[",
                     branch_xid, coordinator, quote_literal_cstr(branch_gid),
                     quote_literal_cstr(self_host), self_port);
    for (i = 0; i < branch_nshards; i++)
        appendStringInfo(&q, "%s" INT64_FORMAT, i ? "," : "", branch_shards[i]);
    appendStringInfoString(&q, "]::bigint[])");
    result = rpc(coord_host, coord_port, NULL, q.data);
    pfree(result);
    pfree(q.data);
}

static void
enlist_relation(Oid oid)
{
    char *sql;
    bool isnull;
    int64 gsid = 0;
    int i;
    if (!OidIsValid(oid)) return;
    sql = psprintf("SELECT global_shard_id FROM partdist.shard_identity WHERE local_oid=%u::oid", oid);
    SPI_connect();
    if (SPI_execute(sql, true, 1) == SPI_OK_SELECT && SPI_processed == 1)
    {
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        if (!isnull) gsid = DatumGetInt64(d);
    }
    SPI_finish();
    pfree(sql);
    if (gsid <= 0) return;
    for (i = 0; i < branch_nshards; i++)
        if (branch_shards[i] == gsid) return;
    if (branch_inventory_frozen)
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                        errmsg("VACU cannot add a shard after returning its original branch inventory")));
    if (branch_nshards == DTX_PENDING_MAX_PAIRS)
        elog(ERROR, "DTX participant shard limit exceeded");
    branch_partitions[branch_nshards] = oid;
    branch_shards[branch_nshards++] = gsid;
    enlist();
}

void
DtxEnlistPlan(PlannedStmt *plan)
{
    ListCell *lc;
    DtxDriverGuardPlan(plan);
    if (!branch_gid[0] || inside_enlist || plan == NULL) return;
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
    return branch_gid[0] ? branch_nshards : 0;
}

/* COPY has no executor relation table. Enlist its real local relation before
 * executing it, including an empty COPY, so selector reads never create the
 * first-shard route or invent a participant during native COMMIT. */
void
DtxEnlistUtility(Node *stmt)
{
    CopyStmt *copy;
    Oid relation;
    if (!branch_gid[0] || inside_enlist || !stmt || !IsA(stmt, CopyStmt))
        return;
    copy = (CopyStmt *)stmt;
    if (!copy->is_from || !copy->relation)
        return;
    relation = RangeVarGetRelid(copy->relation, AccessShareLock, false);
    inside_enlist = true;
    PG_TRY(); { enlist_relation(relation); }
    PG_FINALLY(); { inside_enlist = false; }
    PG_END_TRY();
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
    PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(partdist_dtx_branch_ready);
Datum
partdist_dtx_branch_ready(PG_FUNCTION_ARGS)
{
    int n;
    Oid *oids;
    int i;
    if (!branch_gid[0]) elog(ERROR, "missing DTX branch context");
    if (branch_inventory_frozen)
        PG_RETURN_BOOL(true);
    inside_enlist = true;
    PG_TRY();
    {
        n = PartWALTouchedCount();
        oids = palloc(sizeof(Oid) * Max(n, 1));
        n = PartWALCopyTouched(oids, n);
        for (i = 0; i < n; i++) enlist_relation(oids[i]);
        pfree(oids);
        if (!branch_nshards)
            elog(ERROR, "first-shard coordination requires a managed shard on every branch");
        enlist();
    }
    PG_FINALLY();
    { inside_enlist = false; }
    PG_END_TRY();
    /* Replicate the captured DATA while the original branch is still open.
     * PRE_PREPARE retains the touched set and must independently replicate
     * the PREPARE marker before publishing a vote. */
    PartWALFlush(InvalidXLogRecPtr, false);
    PG_RETURN_BOOL(true);
}

static int
branch_shard_compare(const void *left, const void *right)
{
    int64 a = *(const int64 *)left, b = *(const int64 *)right;
    return a < b ? -1 : a > b;
}

/* Called on the executed ORIGINAL Citus socket after SET CONSTRAINTS ALL
 * IMMEDIATE, never on a new verifier connection. Repeated reads return the
 * same complete inventory. Native adoption still independently checks its
 * identity, admitted storage and committed manifest before PREPARE. */
PG_FUNCTION_INFO_V1(partdist_dtx_branch_inventory);
Datum
partdist_dtx_branch_inventory(PG_FUNCTION_ARGS)
{
    StringInfoData json;
    int64 sorted[DTX_PENDING_MAX_PAIRS];
    int node;
    int physical_tag = PartDistLocalNodeId();
    int i;
    MemoryContext previous;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("original branch inventory requires the internal administrator")));
    node=native_local_node_id();
    if (!IsTransactionBlock() || IsSubTransaction() || !branch_gid[0] ||
        branch_xid <= 0 || branch_xid != TsoCurrentGxid() || handing_off ||
        driver_seal.active || node <= 0 || physical_tag < 0 || physical_tag > 32767)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("branch inventory requires the original open VACU task transaction")));
    if (branch_inventory_frozen)
        PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(branch_inventory_json)));
    if (!dlist_is_empty(&InProgressTransactions))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("branch inventory cannot omit nested outgoing Citus transactions"),
                        errhint("Retain the original transaction; nested distributed branch inventory is not supported by this entry.")));
    (void) partdist_dtx_branch_ready(fcinfo);
    if (coordinator <= 0 || !branch_nshards)
        elog(ERROR, "original branch inventory lost its coordinator or managed shards");
    memcpy(sorted, branch_shards, sizeof(int64) * branch_nshards);
    qsort(sorted, branch_nshards, sizeof(int64), branch_shard_compare);
    initStringInfo(&json);
    appendStringInfoString(&json, "{\"gid\":");
    escape_json(&json, branch_gid);
    appendStringInfo(&json, ",\"gxid\":" INT64_FORMAT ",\"coordinator\":" INT64_FORMAT
                     ",\"node\":%d,\"system_identifier\":\"" UINT64_FORMAT
                     "\",\"database_oid\":%u,\"shards\":[",
                     branch_xid, coordinator, node, GetSystemIdentifier(), MyDatabaseId);
    for (i = 0; i < branch_nshards; i++)
    {
        if (sorted[i] <= 0 || (i && sorted[i] == sorted[i-1]))
            elog(ERROR, "original branch inventory contains invalid or duplicate shards");
        appendStringInfo(&json, "%s" INT64_FORMAT, i ? "," : "", sorted[i]);
    }
    appendStringInfoString(&json, "]}");
    previous = MemoryContextSwitchTo(TopTransactionContext);
    branch_inventory_json = pstrdup(json.data);
    MemoryContextSwitchTo(previous);
    branch_inventory_node = (uint16)physical_tag;
    branch_inventory_frozen = true;
    pfree(json.data);
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(branch_inventory_json)));
}

/* The router only parks the socket. PREPARE is a command read from the shard
 * coordinator, and must be consumed by the backend owning the open transaction.
 */
bool
DtxHandoffUtility(Node *stmt, ProcessUtilityContext context, QueryCompletion *qc)
{
    CallStmt *call;
    char *sql;
    char *command;
    bool prepare;
    bool abort;
    pg_uuid_t *native_request=NULL;
    if (!IsA(stmt, CallStmt)) return false;
    call = (CallStmt *) stmt;
    if (!call->funcexpr ||
        get_func_namespace(call->funcexpr->funcid) != get_namespace_oid("partdist", true) ||
        strcmp(get_func_name(call->funcexpr->funcid), "dtx_handoff") != 0)
        return false;
    if (context != PROCESS_UTILITY_TOPLEVEL || !branch_gid[0] || !coordinator)
        elog(ERROR, "DTX handoff requires a registered top-level branch");
    sql = psprintf("SELECT partdist.dtx_branch_command(" INT64_FORMAT ",%s)",
                   branch_xid, quote_literal_cstr(branch_gid));
    command = rpc_poll(coord_host, coord_port, sql, prepare_timeout_ms, "OPEN", false);
    prepare = strcmp(command, "PREPARE") == 0;
    abort = strcmp(command, "ABORT") == 0;
    if(!strncmp(command,"NATIVE_",strlen("NATIVE_")))
    {
        branch_native_protocol=true;
        prepare=!strncmp(command,"NATIVE_PREPARE:",strlen("NATIVE_PREPARE:"));
        abort=!strncmp(command,"NATIVE_ABORT:",strlen("NATIVE_ABORT:"));
        if(prepare)
            native_request=DatumGetUUIDP(DirectFunctionCall1(uuid_in,CStringGetDatum(command+strlen("NATIVE_PREPARE:"))));
        else if(!abort)
            ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),errmsg("original branch already requires native receipt or outcome recovery"),
                           errhint("Retain its original GID and request; do not prepare another transaction or repeat business writes.")));
    }
    pfree(command);
    pfree(sql);
    if (abort) elog(ERROR, "DTX coordinator aborted the transaction");
    if (!prepare) elog(ERROR, "DTX coordinator prepare command timed out or was invalid");
    handing_off = true;
    (void) GetTopTransactionId();
    if(native_request)
    {
        void **slot=find_rendezvous_variable("partdist_dtx_seal_authority_v1");
        const DtxSealAuthorityV1 *authority=slot?*slot:NULL;
        if(!authority || authority->api_version!=1 || authority->struct_bytes!=sizeof(*authority) || !authority->adopt ||
           !authority->adopt(branch_gid,branch_xid,coordinator,branch_partitions,branch_shards,branch_nshards,native_request->data))
            ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),errmsg("original branch could not adopt its native committed participant manifest")));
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
    bool sealed=branch_native_protocol || driver_seal.sealed_protocol;
    if (event == XACT_EVENT_PREPARE && native_driver)
    {
        if (native_driver->phase != NATIVE_DRIVER_REMOTES_PREPARED ||
            !driver_seal.active || !driver_seal.prepared_prefix ||
            driver_seal.gxid != native_driver->gxid || strcmp(driver_seal.gid, native_driver->gid))
            elog(PANIC, "native driver PREPARE lost its original committed participant seal");
        native_driver->phase = NATIVE_DRIVER_LOCAL_PREPARED;
    }
    if (event == XACT_EVENT_PREPARE || event == XACT_EVENT_ABORT ||
        event == XACT_EVENT_COMMIT || event == XACT_EVENT_PARALLEL_ABORT ||
        event == XACT_EVENT_PARALLEL_COMMIT)
        metadata_native_commit = false;
    if (event == XACT_EVENT_PREPARE || event == XACT_EVENT_ABORT ||
        event == XACT_EVENT_COMMIT || event == XACT_EVENT_PARALLEL_ABORT ||
        event == XACT_EVENT_PARALLEL_COMMIT)
        memset(&driver_seal, 0, sizeof(driver_seal));
    if (event != XACT_EVENT_PREPARE && event != XACT_EVENT_ABORT &&
        event != XACT_EVENT_COMMIT) return;
    branch_inventory_frozen = false;
    branch_inventory_json = NULL;
    branch_inventory_node = 0;
    if (!sealed && branch_gid[0] && coordinator &&
        (event == XACT_EVENT_ABORT || (event == XACT_EVENT_PREPARE && handing_off)))
    {
        /* This callback cannot throw after EndPrepare. Lost votes cause timeout
         * and recovery, never a false positive vote at the coordinator. */
        PG_TRY();
        {
            char *q = psprintf("SELECT partdist.dtx_vote(" INT64_FORMAT ",%s,%s)",
                               branch_xid, quote_literal_cstr(branch_gid),
                               event == XACT_EVENT_PREPARE ? "true" : "false");
            char *r = rpc(coord_host, coord_port, NULL, q);
            pfree(r);
            pfree(q);
        }
        PG_CATCH();
        { MemoryContextSwitchTo(saved); FlushErrorState(); }
        PG_END_TRY();
    }
    branch_gid[0] = '\0';
    branch_xid = coordinator = 0;
    branch_nshards = 0;
    branch_native_protocol=false;
    handing_off = inside_enlist = router_started = false;
    if (event == XACT_EVENT_ABORT && native_driver)
        native_driver_reset();
}

void
DtxRequireRouterHooks(void)
{
    if (shardpg_first_shard_coordinator && !hooks_installed)
        ereport(ERROR, (errmsg("first-shard coordination requires Citus patch citus-0004")));
}

/* A running server can expose the result of hook discovery to cluster
 * preflight. Version numbers alone cannot show whether Citus exports the
 * required branch and delegation hooks. This is read-only and does not
 * reveal connection settings or credentials. */
PG_FUNCTION_INFO_V1(partdist_dtx_router_hooks_ready);
Datum
partdist_dtx_router_hooks_ready(PG_FUNCTION_ARGS)
{
    PG_RETURN_BOOL(hooks_installed);
}

/* A router with no local transaction state has no local PG changes to lose
 * after the shard coordinator chooses COMMIT. All its actual participants
 * still use the ordinary VACU PREPARE and durable decision path. An assigned
 * native XID is deliberately conservative: catalog writes, ordinary-table
 * writes and local row locks cannot silently join that stateless protocol. */
static bool
router_local_state_requires_prepare(void)
{
    return TransactionIdIsValid(GetTopTransactionIdIfAny()) ||
           PartWALTouchedCount() > 0 || branch_gid[0] != '\0' || driver_seal.active;
}

/* Report the same live hook contract checked by the original driver. Per-group
 * recovery, a sealed manifest and individual PREPARE proofs are checked later. */
PG_FUNCTION_INFO_V1(partdist_dtx_driver_protocol_status);
Datum
partdist_dtx_driver_protocol_status(PG_FUNCTION_ARGS)
{
    bool kernel = dlsym(RTLD_DEFAULT, "shardpg_select_driver_hook") != NULL &&
                  dlsym(RTLD_DEFAULT, "shardpg_prepare_remote_hook") != NULL &&
                  dlsym(RTLD_DEFAULT, "shardpg_finish_driver_hook") != NULL;
    bool citus = dlsym(RTLD_DEFAULT, "remote_transaction_local_prepare_hook") != NULL;
    const uint32 *cleanup = dlsym(RTLD_DEFAULT, "shardpg_driver_prepare_cleanup_version");
    char *json;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("VACU driver status requires superuser")));
    json = psprintf("{\"api_version\":1,\"kernel_hook_slots_present\":%s,"
                    "\"citus_scoped_hook_present\":%s,\"citus_driver_cleanup_version\":%u,\"native_driver_hooks_installed\":%s,\"native_prepared_image_ready\":%s,\"native_prepared_scope_ready\":%s,\"native_prepared_finish_ready\":%s,\"native_prepared_finish_policy_version\":%u,\"driver_prepare_ready\":%s,"
                    "\"stateless_driver_ready\":%s,\"local_transaction_requires_prepare\":%s,"
                    "\"remote_commits_blocked\":%s}", kernel ? "true" : "false",
                    citus ? "true" : "false", cleanup ? *cleanup : 0,
                    native_driver_hooks_installed ? "true" : "false", DtxNativePreparedSupported() ? "true" : "false",
                    DtxNativePreparedScopeSupported() ? "true" : "false",
                    DtxNativePreparedFinishInstalled() ? "true" : "false",
                    DtxNativePreparedFinishSupported() ? 1U : 0U,
                    native_driver_runtime_ready() ? "true" : "false",
                    hooks_installed ? "true" : "false",
                    router_local_state_requires_prepare() ? "true" : "false",
                    hooks_installed ? "false" : "true");
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(json)));
}

/*
 * Node addition has autonomous, independently committed administrative
 * effects.  The one management statement is deliberately a narrow API:
 *     SELECT * FROM shardpg.add_node(<literal or parameter>, <literal or parameter>)
 * or the fixed metadata reconciliation step shardpg.sync_node_metadata with
 * the same two endpoint arguments, or replica preparation with a shard and
 * two fixed endpoints. None accepts arbitrary SQL. This parser only enforces
 * a fresh top-level management call; it does not enable native commit.
 *
 * Parsing the original SQL prevents a caller from hiding it in a writable
 * CTE, wrapper function, COPY, join, multiple statements, or an expression
 * which executes user code after the autonomous transaction commits. Bound
 * parameters are values, not expressions. This is not a security boundary
 * against a malicious superuser or an untrusted native extension.
 */
static bool
standalone_add_node_query(const char *query, bool metadata_command)
{
    List       *stmts;
    RawStmt    *raw;
    SelectStmt *sel;
    ResTarget  *target;
    ColumnRef  *column;
    RangeFunction *range;
    List       *pair;
    FuncCall   *call;
    ListCell   *lc;
    int         expected_args;

    if (query == NULL || query[0] == '\0')
        return false;
    stmts = raw_parser(query, RAW_PARSE_DEFAULT);
    if (list_length(stmts) != 1 || !IsA(linitial(stmts), RawStmt))
        return false;
    raw = linitial_node(RawStmt, stmts);
    if (!IsA(raw->stmt, SelectStmt))
        return false;
    sel = castNode(SelectStmt, raw->stmt);
    if (sel->op != SETOP_NONE || sel->all || sel->distinctClause ||
        sel->intoClause || sel->whereClause || sel->groupClause ||
        sel->groupDistinct || sel->havingClause || sel->windowClause ||
        sel->valuesLists || sel->sortClause || sel->limitOffset ||
        sel->limitCount || sel->lockingClause || sel->withClause ||
        sel->larg || sel->rarg || list_length(sel->targetList) != 1 ||
        list_length(sel->fromClause) != (metadata_command ? 0 : 1))
        return false;
    target = linitial_node(ResTarget, sel->targetList);
    if (target->name || target->indirection)
        return false;
    if (metadata_command)
    {
        if (!IsA(target->val, FuncCall))
            return false;
        call = castNode(FuncCall, target->val);
    }
    else
    {
        if (!IsA(target->val, ColumnRef))
            return false;
        column = castNode(ColumnRef, target->val);
        /* The fixed maintenance RPC transports one column. Selecting the
         * management result's detail field is as restrictive as SELECT *:
         * no expressions, user functions, aliases, joins or extra clauses. */
        if (list_length(column->fields) != 1 ||
            !(IsA(linitial(column->fields), A_Star) ||
              (IsA(linitial(column->fields), String) &&
               strcmp(strVal(linitial(column->fields)), "detail") == 0)))
            return false;
        if (!IsA(linitial(sel->fromClause), RangeFunction))
            return false;
        range = linitial_node(RangeFunction, sel->fromClause);
        if (range->lateral || range->ordinality || range->is_rowsfrom ||
            range->alias || range->coldeflist || list_length(range->functions) != 1)
            return false;
        pair = (List *) linitial(range->functions);
        if (list_length(pair) != 2 || lsecond(pair) != NULL ||
            !IsA(linitial(pair), FuncCall))
            return false;
        call = linitial_node(FuncCall, pair);
    }
    if (list_length(call->funcname) != 2 ||
        !IsA(linitial(call->funcname), String) ||
        !IsA(lsecond(call->funcname), String) ||
        strcmp(strVal(linitial(call->funcname)), metadata_command ? "partdist" : "shardpg") != 0 ||
        (metadata_command ? strcmp(strVal(lsecond(call->funcname)), "node_metadata_command") != 0 :
            (strcmp(strVal(lsecond(call->funcname)), "add_node") != 0 &&
             strcmp(strVal(lsecond(call->funcname)), "remove_node") != 0 &&
             strcmp(strVal(lsecond(call->funcname)), "set_node_name") != 0 &&
             strcmp(strVal(lsecond(call->funcname)), "sync_node_metadata") != 0 &&
             strcmp(strVal(lsecond(call->funcname)), "sync_replica_route") != 0 &&
             strcmp(strVal(lsecond(call->funcname)), "prepare_replica_move") != 0 &&
             strcmp(strVal(lsecond(call->funcname)), "switch_replica_move") != 0 &&
             strcmp(strVal(lsecond(call->funcname)), "cleanup_replica_move") != 0 &&
             strcmp(strVal(lsecond(call->funcname)), "resume_table_onboarding") != 0 &&
             strcmp(strVal(lsecond(call->funcname)), "activate_table") != 0)) ||
        call->agg_order || call->agg_filter ||
        call->over || call->agg_within_group || call->agg_star ||
        call->agg_distinct || call->func_variadic)
        return false;
    if (metadata_command)
        expected_args = 6;
    else if (!strcmp(strVal(lsecond(call->funcname)), "prepare_replica_move"))
        expected_args = 5;
    else if (!strcmp(strVal(lsecond(call->funcname)), "set_node_name"))
        expected_args = 3;
    else if (!strcmp(strVal(lsecond(call->funcname)), "sync_replica_route") ||
             !strcmp(strVal(lsecond(call->funcname)), "switch_replica_move") ||
             !strcmp(strVal(lsecond(call->funcname)), "cleanup_replica_move") ||
             !strcmp(strVal(lsecond(call->funcname)), "resume_table_onboarding") ||
             !strcmp(strVal(lsecond(call->funcname)), "activate_table"))
        expected_args = 1;
    else
        expected_args = 2;
    if (list_length(call->args) != expected_args)
        return false;
    foreach(lc, call->args)
    {
        Node *arg = (Node *) lfirst(lc);
        if (!IsA(arg, A_Const) && !IsA(arg, ParamRef))
            return false;
    }
    return true;
}

PG_FUNCTION_INFO_V1(partdist_dtx_assert_standalone_add);
Datum
partdist_dtx_assert_standalone_add(PG_FUNCTION_ARGS)
{
    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("adding a ShardPG node requires a superuser")));
    if (IsTransactionBlock() || IsSubTransaction() ||
        TransactionIdIsValid(GetTopTransactionIdIfAny()) || router_started ||
        branch_gid[0] || PartWALTouchedCount() > 0 ||
        !standalone_add_node_query(debug_query_string, false))
        ereport(ERROR,
                (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                 errmsg("cluster management requires a standalone top-level statement"),
                 errhint("Use a single SELECT * FROM shardpg.add_node(host, port), shardpg.remove_node(host, port), shardpg.set_node_name(host, port, name), shardpg.sync_node_metadata(host, port), shardpg.sync_replica_route(group_id), shardpg.resume_table_onboarding(operation_id), shardpg.activate_table(table_name), shardpg.prepare_replica_move(shard, source_host, source_port, target_host, target_port), shardpg.switch_replica_move(operation_key), or shardpg.cleanup_replica_move(operation_key) with literal or bound values, outside any transaction block; do not combine it with other statements or data operations.")));
    PG_RETURN_VOID();
}

/* Physical branch repair still uses ordinary VACU/Raft decision history.
 * This guard grants no native-Citus metadata exception or routing bypass. */
PG_FUNCTION_INFO_V1(partdist_dtx_assert_standalone_recovery);
Datum
partdist_dtx_assert_standalone_recovery(PG_FUNCTION_ARGS)
{
    if(!superuser())
        ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("branch recovery requires superuser")));
    if(IsTransactionBlock() || IsSubTransaction() ||
       TransactionIdIsValid(GetTopTransactionIdIfAny()) || router_started ||
       branch_gid[0] || PartWALTouchedCount()>0)
        ereport(ERROR,(errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
            errmsg("branch recovery requires a fresh standalone transaction")));
    if (PG_NARGS() == 1)
    {
        int64 group = PG_ARGISNULL(0) ? 0 : PG_GETARG_INT64(0);
        LOCKTAG repair_lock;

        if (group <= 0)
            ereport(ERROR,(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                errmsg("branch recovery requires a positive data group")));
        /* Serialize verification through append and final confirmation, not
         * merely the CLOG update. Otherwise two callers can both observe a
         * missing terminal and append it twice. Share the existing group
         * recovery namespace with reprovision_demoted; no network wait takes
         * a consensus transition lock, and PostgreSQL releases this lock on
         * error, cancellation, transaction end or backend exit. */
        SET_LOCKTAG_ADVISORY(repair_lock, MyDatabaseId,
            (uint32) ((uint64) group >> 32), (uint32) group, 0x5352);
        if (LockAcquire(&repair_lock, ExclusiveLock, false, true) == LOCKACQUIRE_NOT_AVAIL)
            ereport(ERROR,(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                errmsg("another replica recovery is active for data group %lld", (long long) group),
                errhint("Retry the same branch identity after the active recovery finishes; do not repeat business writes.")));
    }
    PG_RETURN_VOID();
}

/* Independent metadata exceptions cannot be embedded into a business
 * transaction or followed by arbitrary SQL in the same statement batch. */
PG_FUNCTION_INFO_V1(partdist_dtx_assert_metadata_command);
Datum
partdist_dtx_assert_metadata_command(PG_FUNCTION_ARGS)
{
    if (!superuser() || IsTransactionBlock() || IsSubTransaction() ||
        TransactionIdIsValid(GetTopTransactionIdIfAny()) || router_started ||
        branch_gid[0] || PartWALTouchedCount() > 0 ||
        !standalone_add_node_query(debug_query_string, true))
        ereport(ERROR,
                (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                 errmsg("fixed metadata command requires its own standalone fresh connection"),
                 errhint("Use shardpg.sync_node_metadata through the coordinator; do not call its internal command from business transactions, wrappers or multi-statement batches.")));
    metadata_native_commit = true;
    PG_RETURN_VOID();
}

static bool
metadata_native_commit_allowed(void)
{
    if (ShardSchemaCreateNativeCommit())
    {
        if (router_started || branch_gid[0])
            elog(ERROR, "empty schema publication unexpectedly enlisted a VACU data branch");
        return true;
    }
    if (!metadata_native_commit)
        return false;
    if (!superuser() || router_started || branch_gid[0] || PartWALTouchedCount() > 0)
        ereport(ERROR,
                (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                 errmsg("fixed metadata command unexpectedly enlisted business data"),
                 errhint("Keep the operation pending; this exception cannot commit managed shard data outside VACU.")));
    return true;
}

static void
router_begin(MultiConnection *connection, StringInfo command)
{
    int64 gxid = TsoCurrentGxid();
    if (ShardSchemaCreateNativeCommit())
        return;
    if (driver_seal.active || branch_inventory_frozen)
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                        errmsg("VACU cannot open a remote branch after sealing"),
                        errdetail("The original prepared transaction is %s.", driver_seal.gid),
                        errhint("Resolve the original request without adding a participant.")));
    if (native_driver && (native_driver->phase != NATIVE_DRIVER_SELECTED ||
                          connection->connectionId == native_driver->connection))
        ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                        errmsg("native driver cannot change its original executed connection inventory")));
    if (!shardpg_first_shard_coordinator || MyBackendType != B_BACKEND) return;
    if (gxid <= 0)
        elog(ERROR, "router must allocate gxid and start_ts before opening a shard branch");
    snprintf(connection->remoteTransaction.preparedName, NAMEDATALEN,
             "shardpg_fc_" INT64_FORMAT "_0_" UINT64_FORMAT, gxid, connection->connectionId);
    appendStringInfo(command, "SELECT partdist.dtx_branch_begin(%s);",
                     quote_literal_cstr(connection->remoteTransaction.preparedName));
    router_started = true;
}

/* All task commands below use the ORIGINAL execution socket. Unlike a
 * control RPC it must remain INTRANS until handoff reaches ReadyForQuery. */
static void
task_command_start(MultiConnection *task, const char *sql, TimestampTz started,
                   int timeout_ms)
{
    PGconn *conn = task->pgConn;
    int flush;
    if (!conn || task->remoteTransaction.transactionFailed ||
        PQstatus(conn) != CONNECTION_OK || PQtransactionStatus(conn) != PQTRANS_INTRANS ||
        PQsetnonblocking(conn,1) != 0 ||
        !PQsendQuery(conn, sql))
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                        errmsg("native driver original task connection is unavailable")));
    while ((flush = PQflush(conn)) == 1)
        rpc_wait(conn, WL_SOCKET_WRITEABLE, started, timeout_ms, "original task send", false);
    if (flush < 0)
        elog(ERROR, "native driver task send failed; original outcome is unknown");
}

static char *
task_command_finish(MultiConnection *task, bool handoff, bool require_value, TimestampTz started,
                    int timeout_ms)
{
    PGconn *conn = task->pgConn;
    char *answer = NULL, *failure = NULL;
    int count = 0;

    for (;;)
    {
        PGresult *res;
        ExecStatusType status;
        if (!PQconsumeInput(conn))
            elog(ERROR, "native driver task response was lost; original outcome is unknown");
        if (PQisBusy(conn))
        {
            rpc_wait(conn, WL_SOCKET_READABLE, started, timeout_ms, "original task response", false);
            continue;
        }
        res = PQgetResult(conn);
        if (!res) break;
        count++; status = PQresultStatus(res);
        if ((!require_value && status == PGRES_COMMAND_OK) || (status == PGRES_TUPLES_OK &&
            PQntuples(res) == 1 && PQnfields(res) == 1 && !PQgetisnull(res,0,0)))
        {
            if (!answer) answer = pstrdup(status == PGRES_COMMAND_OK ? "t" : PQgetvalue(res,0,0));
        }
        else if (!failure)
            failure = pstrdup(PQresultErrorMessage(res)[0] ? PQresultErrorMessage(res) : "Invalid original task response.");
        PQclear(res);
        if (status == PGRES_COPY_IN || status == PGRES_COPY_OUT || status == PGRES_COPY_BOTH)
            elog(ERROR, "native driver control cannot enter COPY on an original task");
    }
    if (failure || !answer || count != 1 || PQstatus(conn) != CONNECTION_OK ||
        PQtransactionStatus(conn) != (handoff ? PQTRANS_IDLE : PQTRANS_INTRANS))
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                        errmsg("native driver original task did not finish its requested stage"),
                        errdetail_internal("%s", failure ? failure : "ReadyForQuery did not confirm the original transaction state; preserve its outcome.")));
    return answer;
}

static char *
native_task_command(MultiConnection *task, const char *sql, bool handoff,
                    TimestampTz started)
{
    task_command_start(task, sql, started, prepare_timeout_ms);
    return task_command_finish(task, handoff, false, started, prepare_timeout_ms);
}

static JsonbValue *
native_driver_field(Jsonb *object, const char *key)
{
    JsonbValue *value;
    if (!object || !JB_ROOT_IS_OBJECT(object) ||
        !(value = getKeyJsonValueFromContainer(&object->root, key, strlen(key), NULL)))
        elog(ERROR, "native driver reply is missing field %s", key);
    return value;
}

static Jsonb *
native_driver_object(Jsonb *parent, const char *key)
{
    Jsonb *object = JsonbValueToJsonb(native_driver_field(parent,key));
    if (!JB_ROOT_IS_OBJECT(object)) elog(ERROR, "native driver reply field %s is not an object", key);
    return object;
}

static char *
native_driver_text(Jsonb *object, const char *key)
{
    JsonbValue *value = native_driver_field(object,key);
    if (value->type != jbvString || value->val.string.len <= 0 ||
        memchr(value->val.string.val,'\0',value->val.string.len))
        elog(ERROR, "native driver reply field %s is not a nonempty string", key);
    return pnstrdup(value->val.string.val,value->val.string.len);
}

static int64
native_driver_number(JsonbValue *value)
{
    char *text;
    int64 number;
    if (value->type != jbvNumeric) elog(ERROR, "native driver reply requires an exact positive integer");
    text = DatumGetCString(DirectFunctionCall1(numeric_out,NumericGetDatum(value->val.numeric)));
    number = pg_strtoint64(text); pfree(text);
    if (number <= 0) elog(ERROR, "native driver reply requires a positive integer");
    return number;
}

static void
native_driver_reset(void)
{
    NativeDriverContext *d = native_driver;
    native_driver = NULL;
    if (d) MemoryContextDelete(d->memory);
}

/* Selector reads an already chosen route only. It never prepares a branch,
 * seals consensus history, or creates an outcome. COPY enlists its original
 * relation in the utility path, so it also has a route before this point. */
static int
native_driver_select(char *gid, Size capacity)
{
    MemoryContext memory, previous;
    NativeDriverContext *d;
    char *sql, *reply;
    int64 coord;
    uint32 nonce;
    int tries;
    dlist_iter it;
    if (!router_started || !shardpg_first_shard_coordinator || MyBackendType != B_BACKEND ||
        !router_local_state_requires_prepare())
        return 0;
    if (native_driver)
        elog(ERROR, "native driver selection cannot replace an existing original request");
    if (metadata_native_commit)
        ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                        errmsg("fixed metadata command unexpectedly enlisted business data"),
                        errhint("Keep the management operation pending; its native-commit exception cannot acquire a business driver.")));
    if (!native_driver_runtime_ready() || ConfigReloadPending ||
        IsSubTransaction() || branch_gid[0] || TsoCurrentGxid() <= 0 || TsoPeekStartTs() <= 0)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("native driver requires its original top-level VACU transaction and matching durable runtime")));
    sql = psprintf("SELECT coalesce((SELECT coord_gsid FROM partdist.dtx_route WHERE gxid=" INT64_FORMAT "),0)", TsoCurrentGxid());
    reply = tso_control(sql); coord = pg_strtoint64(reply); pfree(sql); pfree(reply);
    if (coord <= 0)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("native driver has no original first-shard route"),
                        errhint("Check original branch registration, including COPY utility hooks; no PREPARE or decision was requested.")));
    for (tries = 0; tries < 16; tries++)
    {
        bool collision = false;
        if (!pg_strong_random(&nonce,sizeof(nonce))) elog(ERROR, "cannot allocate original native driver identity");
        nonce |= UINT32_C(0x80000000);
        dlist_foreach(it,&InProgressTransactions)
        {
            MultiConnection *c = dlist_container(MultiConnection,transactionNode,it.cur);
            if (c->connectionId == (uint64)nonce) collision = true;
        }
        if (!collision) break;
    }
    if (tries == 16) elog(ERROR, "native driver identity collides with original task connections");
    memory = AllocSetContextCreate(TopMemoryContext,"VACU original native driver",ALLOCSET_DEFAULT_SIZES);
    previous = MemoryContextSwitchTo(memory);
    d = palloc0(sizeof(*d)); d->memory = memory; native_driver = d;
    MemoryContextSwitchTo(previous);
    d->gxid = TsoCurrentGxid(); d->coordinator = coord; d->connection = nonce;
    d->node = native_local_node_id(); d->system_id = GetSystemIdentifier(); d->database_oid = MyDatabaseId;
    d->native_xid = U64FromFullTransactionId(GetTopFullTransactionId());
    if (!d->node || !pg_strong_random(d->request.data,sizeof(d->request.data)))
        elog(ERROR, "native driver requires a valid original node and request UUID");
    d->request.data[6] = (d->request.data[6] & 0x0f) | 0x40;
    d->request.data[8] = (d->request.data[8] & 0x3f) | 0x80;
    strlcpy(d->request_text,DatumGetCString(DirectFunctionCall1(uuid_out,UUIDPGetDatum(&d->request))),sizeof(d->request_text));
    if (snprintf(d->gid,sizeof(d->gid),"shardpg_fc_" INT64_FORMAT "_" INT64_FORMAT "_" UINT64_FORMAT,
                 d->gxid,d->coordinator,d->connection) >= sizeof(d->gid) || strlen(d->gid) >= capacity)
        elog(ERROR, "native driver original GID exceeds the protocol limit");
    coordinator_address(coord,d->host,&d->port);
    strlcpy(gid,d->gid,capacity);
    return 1;
}

/* Each control request has its own committed transaction; all use this one
 * original UUID and the remaining outer budget. No sent request is replayed
 * merely because a connection timed out or a response disappeared. */
static int
native_driver_remaining(TimestampTz started)
{
    long seconds;
    int microseconds;
    int64 remaining;
    TimestampDifference(started,GetCurrentTimestamp(),&seconds,&microseconds);
    remaining = (int64)coordinate_timeout_ms - (int64)seconds*1000 - microseconds/1000;
    if (remaining <= 0)
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("native driver original request budget expired; outcome is unknown")));
    return (int)remaining;
}

static char *
native_driver_control(NativeDriverContext *d, const char *operation, const char *sql, TimestampTz started)
{
    char *reply;

    d->operation = operation;
    reply = rpc_with_budget(d->host,d->port,NULL,sql,native_driver_remaining(started));
    d->operation = NULL;
    return reply;
}

static void
native_driver_remote_inventory(NativeDriverContext *d, MultiConnection *task,
                               TimestampTz started)
{
    NativeDriverRemote *remote;
    Jsonb *inventory, *array;
    JsonbValue *shards;
    char *reply, *gid, *sid, canonical[32], *end;
    unsigned long long parsed_sid;
    uint64 xid, coord, connection;
    int i;
    if (d->nremote >= DTX_DRIVER_MAX_BRANCHES-1 || task->connectionId == d->connection)
        elog(ERROR, "native driver connection inventory exceeds its original identity bounds");
    reply = native_task_command(task,"SET CONSTRAINTS ALL IMMEDIATE",false,started); pfree(reply);
    reply = native_task_command(task,"SELECT partdist.dtx_branch_inventory()",false,started);
    inventory = DatumGetJsonbP(DirectFunctionCall1(jsonb_in,CStringGetDatum(reply))); pfree(reply);
    if (!JB_ROOT_IS_OBJECT(inventory) || JsonContainerSize(&inventory->root) != 7)
        elog(ERROR, "original branch returned an incomplete or incompatible inventory");
    gid = native_driver_text(inventory,"gid"); sid = native_driver_text(inventory,"system_identifier");
    if (!DtxDriverGidParse(gid,&xid,&coord,&connection) || xid != (uint64)d->gxid ||
        coord != (uint64)d->coordinator || connection != task->connectionId ||
        native_driver_number(native_driver_field(inventory,"gxid")) != d->gxid ||
        native_driver_number(native_driver_field(inventory,"coordinator")) != d->coordinator)
        elog(ERROR, "original branch inventory changed its executed GID or coordinator");
    remote = &d->remotes[d->nremote];
    for (i = 0; i < d->nremote; i++)
        if (!strcmp(d->remotes[i].gid,gid)) elog(ERROR, "original branch inventory contains a duplicate GID");
    {
        int64 node = native_driver_number(native_driver_field(inventory,"node"));
        int64 database = native_driver_number(native_driver_field(inventory,"database_oid"));
        if (node > 32767 || database > UINT32_MAX) elog(ERROR, "original branch inventory has invalid PG identity bounds");
        remote->node = (uint32)node; remote->database_oid = (uint32)database;
    }
    errno = 0; parsed_sid = strtoull(sid,&end,10);
    snprintf(canonical,sizeof(canonical),UINT64_FORMAT,(uint64)parsed_sid);
    if (errno || *end || !parsed_sid || strcmp(canonical,sid)) elog(ERROR, "original branch system identifier is invalid");
    remote->system_id = (uint64)parsed_sid;
    strlcpy(remote->gid,gid,sizeof(remote->gid)); remote->original = task;
    shards = native_driver_field(inventory,"shards"); array = JsonbValueToJsonb(shards);
    if (!JB_ROOT_IS_ARRAY(array) || JB_ROOT_IS_SCALAR(array) ||
        !(remote->nshards = JsonContainerSize(&array->root)) || remote->nshards > DTX_PENDING_MAX_PAIRS)
        elog(ERROR, "original branch shard inventory is incomplete or too large");
    for (i = 0; i < remote->nshards; i++)
    {
        remote->shards[i] = (uint64)native_driver_number(getIthJsonbValueFromContainer(&array->root,i));
        if (i && remote->shards[i] <= remote->shards[i-1]) elog(ERROR, "original branch shard inventory is not canonical");
    }
    d->nremote++;
}

static void
native_driver_local_inventory(NativeDriverContext *d)
{
    bool pushed = false;
    int n = PartWALTouchedCount(), i, j;
    if (n > DTX_PENDING_MAX_PAIRS) elog(ERROR, "native driver local shard inventory is too large");
    if (n > 0)
        PartWALFlush(InvalidXLogRecPtr, false);
    d->nlocal = PartWALCopyTouched(d->local_parts,n);
    if (d->nlocal > n) elog(ERROR, "native driver local shard inventory changed during capture");
    if (SPI_connect() != SPI_OK_CONNECT) elog(ERROR, "cannot inspect native driver local shard mappings");
    PG_TRY();
    {
        if (!ActiveSnapshotSet()) { PushActiveSnapshot(GetTransactionSnapshot()); pushed = true; }
        for (i = 0; i < d->nlocal; i++)
        {
            Oid types[1] = {OIDOID}; Datum values[1] = {ObjectIdGetDatum(d->local_parts[i])}; bool isnull;
            Datum value;
            if (SPI_execute_with_args("SELECT global_shard_id FROM partdist.shard_identity WHERE local_oid=$1",
                1,types,values,NULL,true,2) != SPI_OK_SELECT || SPI_processed != 1)
                elog(ERROR, "native driver touched shard has no exact global mapping");
            value = SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull);
            if (isnull || (d->local_shards[i] = DatumGetInt64(value)) <= 0)
                elog(ERROR, "native driver touched shard has an invalid global mapping");
        }
    }
    PG_FINALLY(); { if (pushed) PopActiveSnapshot(); SPI_finish(); } PG_END_TRY();
    /* Adoption binds each local/global pair; canonical local OID order is
     * independent from the separately sorted global wire shard array. */
    for (i = 1; i < d->nlocal; i++)
        for (j = i; j > 0 && d->local_parts[j] < d->local_parts[j-1]; j--)
        {
            Oid oid = d->local_parts[j]; int64 shard = d->local_shards[j];
            d->local_parts[j] = d->local_parts[j-1]; d->local_shards[j] = d->local_shards[j-1];
            d->local_parts[j-1] = oid; d->local_shards[j-1] = shard;
        }
}

static DtxDriverWireInfo *
native_driver_wire(Jsonb *record, const char *field)
{
    char *hex = native_driver_text(record,field);
    Size length = strlen(hex);
    unsigned char *frame;
    DtxDriverWireInfo *manifest = palloc0(sizeof(*manifest));
    if (!length || (length & 1) || length > DTX_DRIVER_WIRE_MAX*2 || strspn(hex,"0123456789abcdef") != length)
        elog(ERROR, "native driver reply has an invalid canonical manifest");
    frame = palloc(length/2);
    if (hex_decode(hex,length,(char *)frame) != length/2) elog(ERROR, "native driver manifest is truncated");
    DtxDriverWireValidate(frame,length/2,manifest);
    return manifest;
}

/* The reply comes directly from the independent native producer, never from
 * a SQL projection row. Compare it with the original complete executed set. */
static Jsonb *
native_driver_reply(NativeDriverContext *d, const char *reply)
{
    Jsonb *inspection = DatumGetJsonbP(DirectFunctionCall1(jsonb_in,CStringGetDatum(reply)));
    Jsonb *state = native_driver_object(inspection,"driver_state");
    DtxDriverWireInfo *manifest = native_driver_wire(state,"manifest_frame");
    int i, j;
    if (manifest->kind != DTX_DRIVER_PREPARE_SET || manifest->gxid != (uint64)d->gxid ||
        manifest->coord_group != (uint64)d->coordinator || manifest->driver_node != d->node ||
        manifest->driver_system_id != d->system_id || manifest->driver_database_oid != d->database_oid ||
        strcmp(manifest->driver_gid,d->gid) || memcmp(manifest->request_uuid,d->request.data,16) ||
        manifest->branch_count != d->nremote+1 ||
        (d->manifest_bound && memcmp(d->manifest_digest,manifest->digest,32)))
        elog(ERROR, "native driver manifest differs from its original executed transaction");
    for (i = 0; i < manifest->branch_count; i++)
    {
        DtxDriverBranch *branch = &manifest->branches[i];
        if (branch->is_driver)
        {
            if (strcmp(branch->gid,d->gid) || !branch->local_nonshard_writes || branch->shard_count != d->nlocal)
                elog(ERROR, "native driver manifest changed its original local state");
            for (j = 0; j < d->nlocal; j++)
            {
                int k;
                for (k = 0; k < d->nlocal; k++) if (manifest->shards[branch->shard_offset+k] == (uint64)d->local_shards[j]) break;
                if (k == d->nlocal) elog(ERROR, "native driver manifest lost an original local shard");
            }
        }
        else
        {
            NativeDriverRemote *remote = NULL;
            for (j = 0; j < d->nremote; j++) if (!strcmp(branch->gid,d->remotes[j].gid)) { remote = &d->remotes[j]; break; }
            if (!remote || branch->node != remote->node || branch->system_id != remote->system_id ||
                branch->database_oid != remote->database_oid || branch->local_nonshard_writes ||
                branch->shard_count != remote->nshards ||
                memcmp(manifest->shards+branch->shard_offset,remote->shards,sizeof(uint64)*remote->nshards))
                elog(ERROR, "native driver manifest changed an original executed remote branch");
        }
    }
    memcpy(d->manifest_digest,manifest->digest,32); d->manifest_bound = true;
    return inspection;
}

static void
native_driver_original_receipt(NativeDriverContext *d, Jsonb *inspection)
{
    Jsonb *votes = native_driver_object(native_driver_object(inspection,"driver_state"),"votes");
    int i;
    for (i = 0; i <= d->nremote; i++)
    {
        char key[16]; JsonbValue *entry; DtxDriverWireInfo *vote;
        snprintf(key,sizeof(key),"%d",i);
        entry = getKeyJsonValueFromContainer(&votes->root,key,strlen(key),NULL);
        if (!entry || entry->type == jbvNull) continue;
        vote = native_driver_wire(JsonbValueToJsonb(entry),"frame");
        if (vote->kind != DTX_DRIVER_PREPARED_VOTE || vote->branch_count != 1 ||
            vote->gxid != (uint64)d->gxid || vote->coord_group != (uint64)d->coordinator ||
            memcmp(vote->seal,d->manifest_digest,32) || memcmp(vote->request_uuid,d->request.data,16))
            elog(ERROR, "native driver receipt differs from its original committed manifest");
        if (vote->branches[0].is_driver && !strcmp(vote->branches[0].gid,d->gid))
        {
            if (vote->native_xid != d->native_xid)
                elog(ERROR, "native driver receipt identifies a different original native full XID");
            return;
        }
    }
    elog(ERROR, "native driver has no receipt for its original prepared full XID");
}

static void
native_driver_error_context(void *arg)
{
    NativeDriverContext *d = arg;
    if (d->operation)
        errcontext("VACU %s on first-shard endpoint %s:%d", d->operation, d->host, d->port);
    errcontext("Original VACU driver %s, request %s, gxid " INT64_FORMAT ", coordinator " INT64_FORMAT
               ". Preserve this request and inspect native history; do not repeat business writes after an unknown result.",
               d->gid,d->request_text,d->gxid,d->coordinator);
}

static int
native_driver_prepare(const char *gid)
{
    NativeDriverContext *d = native_driver;
    dlist_iter it;
    TimestampTz started = GetCurrentTimestamp();
    StringInfoData remote_json, sql;
    int64 local_sorted[DTX_PENDING_MAX_PAIRS];
    char *request, *reply;
    int i, j;
    ErrorContextCallback callback;
    if (!d || d->phase != NATIVE_DRIVER_SELECTED || !gid || strcmp(gid,d->gid) ||
        d->gxid != TsoCurrentGxid() || d->database_oid != MyDatabaseId ||
        d->native_xid != U64FromFullTransactionId(GetTopFullTransactionId()))
        elog(ERROR, "native driver preparation lost its original transaction scope");
    d->phase = NATIVE_DRIVER_COLLECTING;
    callback.callback = native_driver_error_context; callback.arg = d;
    callback.previous = error_context_stack; error_context_stack = &callback;
    PG_TRY();
    {
        dlist_foreach(it,&InProgressTransactions)
        {
            MultiConnection *task = dlist_container(MultiConnection,transactionNode,it.cur);
            native_driver_remote_inventory(d,task,started);
        }
        if (!d->nremote) elog(ERROR, "native driver has no original executed remote branches");
        native_driver_local_inventory(d);
        initStringInfo(&remote_json); appendStringInfoChar(&remote_json,'[');
        for (i = 0; i < d->nremote; i++)
        {
            NativeDriverRemote *remote = &d->remotes[i];
            if (i) appendStringInfoChar(&remote_json,',');
            appendStringInfoString(&remote_json,"{\"gid\":"); escape_json(&remote_json,remote->gid);
            appendStringInfoString(&remote_json,",\"hostname\":"); escape_json(&remote_json,remote->original->hostname);
            appendStringInfo(&remote_json,",\"port\":%d,\"shards\":[",remote->original->port);
            for (j = 0; j < remote->nshards; j++) appendStringInfo(&remote_json,"%s" UINT64_FORMAT,j ? "," : "",remote->shards[j]);
            appendStringInfoString(&remote_json,"]}");
        }
        appendStringInfoChar(&remote_json,']');
        memcpy(local_sorted,d->local_shards,sizeof(int64)*d->nlocal);
        qsort(local_sorted,d->nlocal,sizeof(int64),branch_shard_compare);
        request = DatumGetCString(DirectFunctionCall1(uuid_out,UUIDPGetDatum(&d->request)));
        initStringInfo(&sql);
        appendStringInfo(&sql,"SELECT partdist.pg_raft_dtx_driver_seal(" INT64_FORMAT "," INT64_FORMAT ",%u,%s,ARRAY[",
                         d->coordinator,d->gxid,d->node,quote_literal_cstr(d->gid));
        for (i = 0; i < d->nlocal; i++) appendStringInfo(&sql,"%s" INT64_FORMAT,i ? "," : "",local_sorted[i]);
        appendStringInfo(&sql,"]::bigint[],true,%s::jsonb,%s::uuid)",quote_literal_cstr(remote_json.data),quote_literal_cstr(request));
        reply = native_driver_control(d,"manifest seal",sql.data,started);
        (void)native_driver_reply(d,reply); pfree(reply);
        d->phase = NATIVE_DRIVER_SEALED;
        /* Bind only this original driver, then let the native authority read
         * and adopt the committed seal. SQL mapping rows grant no authority. */
        strlcpy(branch_gid,d->gid,sizeof(branch_gid)); branch_xid = d->gxid;
        coordinator = d->coordinator; branch_connection = d->connection; branch_nshards = d->nlocal;
        memcpy(branch_partitions,d->local_parts,sizeof(Oid)*d->nlocal);
        memcpy(branch_shards,d->local_shards,sizeof(int64)*d->nlocal);
        strlcpy(coord_host,d->host,sizeof(coord_host)); coord_port = d->port;
        branch_native_protocol = true; TsoSetCoordinator(d->coordinator);
        {
            void **slot = find_rendezvous_variable("partdist_dtx_seal_authority_v1");
            const DtxSealAuthorityV1 *authority = slot ? *slot : NULL;
            if (!authority || authority->api_version != 1 || authority->struct_bytes != sizeof(*authority) ||
                !authority->adopt || !authority->adopt(d->gid,d->gxid,d->coordinator,
                    d->local_parts,d->local_shards,d->nlocal,d->request.data))
                elog(ERROR, "original native driver could not adopt its committed complete participant seal");
        }
        /* Wait for every original PREPARE ReadyForQuery before opening any
         * held source verifier. EndPrepare callbacks still hold their GXACT. */
        for (i = 0; i < d->nremote; i++)
        {
            MultiConnection *task = d->remotes[i].original;
            task->remoteTransaction.transactionState = REMOTE_TRANS_COMMITTED;
            reply = native_task_command(task,"CALL partdist.dtx_handoff()",true,started); pfree(reply);
        }
        for (i = 0; i < d->nremote; i++)
        {
            resetStringInfo(&sql);
            appendStringInfo(&sql,"SELECT partdist.pg_raft_dtx_branch_vote(" INT64_FORMAT "," INT64_FORMAT ",%s,%s::uuid)",
                             d->coordinator,d->gxid,quote_literal_cstr(d->remotes[i].gid),quote_literal_cstr(request));
            reply = native_driver_control(d,"branch vote",sql.data,started);
            (void)native_driver_reply(d,reply); pfree(reply);
        }
        PartDistDtxNotePrepareGid(d->gid);
        d->phase = NATIVE_DRIVER_REMOTES_PREPARED;
    }
    PG_FINALLY();
    {
        error_context_stack = callback.previous;
        for (i = 0; i < d->nremote; i++)
        {
            MultiConnection *task = d->remotes[i].original;
            if (task && task->pgConn && task->remoteTransaction.transactionState == REMOTE_TRANS_COMMITTED)
                ShutdownConnection(task);
            /* Citus frees these at XACT_EVENT_PREPARE. Keep only copies. */
            d->remotes[i].original = NULL;
        }
    }
    PG_END_TRY();
    return 1;
}

/* Runs after the original native transaction and GXACT ownership have been
 * released. Every write below is an independent request under the same UUID.
 * An error preserves prepared branches and never requests ABORT. */
static int
native_driver_finish(const char *gid)
{
    NativeDriverContext *d = native_driver;
    MemoryContext previous;
    ResourceOwner previous_owner = CurrentResourceOwner;
    ResourceOwner volatile finish_owner = NULL;
    volatile bool finished = false;
    TimestampTz started = GetCurrentTimestamp();
    ErrorContextCallback callback;
    char *request, *sql, *reply;
    Jsonb *inspection, *terminal;
    int64 cts;
    uint64 next_xid;
    if (!d || d->phase != NATIVE_DRIVER_LOCAL_PREPARED || !gid || strcmp(gid,d->gid) || IsTransactionState())
        elog(ERROR, "native driver finish requires its released original prepared transaction");
    previous = MemoryContextSwitchTo(d->memory);
    callback.callback = native_driver_error_context; callback.arg = d;
    callback.previous = error_context_stack; error_context_stack = &callback;
    d->phase = NATIVE_DRIVER_FINISHING;
    PG_TRY();
    {
        /* PREPARE released the original transaction owner. Wire validation
         * uses PostgreSQL's resource-owned SHA-256 contexts here while each
         * consensus operation runs on its own autonomous connection. */
        finish_owner = ResourceOwnerCreate(NULL, "VACU native driver finish");
        CurrentResourceOwner = finish_owner;
        request = DatumGetCString(DirectFunctionCall1(uuid_out,UUIDPGetDatum(&d->request)));
        sql = psprintf("SELECT partdist.pg_raft_dtx_driver_vote(" INT64_FORMAT "," INT64_FORMAT ",%s::uuid)",
                       d->coordinator,d->gxid,quote_literal_cstr(request));
        reply = native_driver_control(d,"driver vote",sql,started);
        inspection = native_driver_reply(d,reply); native_driver_original_receipt(d,inspection);
        sql = psprintf("SELECT partdist.pg_raft_dtx_driver_choose_commit(" INT64_FORMAT "," INT64_FORMAT ",%s::uuid)",
                       d->coordinator,d->gxid,quote_literal_cstr(request));
        reply = native_driver_control(d,"commit choice",sql,started); (void)native_driver_reply(d,reply);
        sql = psprintf("SELECT partdist.pg_raft_dtx_driver_final(" INT64_FORMAT "," INT64_FORMAT ",1,%s::uuid)",
                       d->coordinator,d->gxid,quote_literal_cstr(request));
        reply = native_driver_control(d,"final decision",sql,started); inspection = native_driver_reply(d,reply);
        terminal = native_driver_object(native_driver_object(inspection,"driver_state"),"terminal");
        if (native_driver_number(native_driver_field(terminal,"verdict")) != DTX_VERDICT_COMMIT)
            elog(ERROR, "native driver final did not confirm COMMIT");
        cts = native_driver_number(native_driver_field(terminal,"commit_ts"));
        sql = psprintf("SELECT partdist.dtx_finish_decision(" INT64_FORMAT "," INT64_FORMAT ",1," INT64_FORMAT ")",
                       d->gxid,d->coordinator,cts);
        reply = rpc_poll("127.0.0.1",PostPortNumber,sql,native_driver_remaining(started),"f",false);
        /* Positive canonical FINAL plus the ORIGINAL native XID's actual PG
         * CLOG completion is required. Missing SQL rows or GIDs alone are not
         * completion evidence, including after concurrent async delivery. */
        next_xid = U64FromFullTransactionId(ReadNextFullTransactionId());
        if (strcmp(reply,"t") || GetSystemIdentifier() != d->system_id ||
            next_xid < d->native_xid || next_xid-d->native_xid >= INT32_MAX ||
            !TransactionIdDidCommit(XidFromFullTransactionId(FullTransactionIdFromU64(d->native_xid))))
            ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
                            errmsg("native driver COMMIT is durable but original local completion is not confirmed")));
        finished = true;
    }
    PG_FINALLY();
    {
        error_context_stack = callback.previous;
        if (finish_owner != NULL)
        {
            ResourceOwnerRelease(finish_owner, RESOURCE_RELEASE_BEFORE_LOCKS, finished, true);
            ResourceOwnerRelease(finish_owner, RESOURCE_RELEASE_LOCKS, finished, true);
            ResourceOwnerRelease(finish_owner, RESOURCE_RELEASE_AFTER_LOCKS, finished, true);
            CurrentResourceOwner = previous_owner;
            ResourceOwnerDelete(finish_owner);
        }
        MemoryContextSwitchTo(previous);
        native_driver_reset();
    }
    PG_END_TRY();
    return 1;
}

static bool
router_commit(void)
{
    dlist_iter it;
    char host[DTX_NODE_HOST_LEN];
    int port;
    char *sql;
    char *result;
    int64 gsid;
    TimestampTz ready_started;
    if (!router_started) return false;
    /* Preserve the native-driver guard for every transaction with local
     * state. A stateless router can delegate: it has no local business or
     * catalog commit to disagree with the participants' durable decision. */
    if (router_local_state_requires_prepare())
        ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("VACU remote commit with local transaction state requires durable local driver preparation"),
             errdetail("Native driver preparation was not selected for this original transaction; remote delegation cannot replace its local PREPARE."),
             errhint("Preserve the transaction outcome and upgrade only after the local PREPARE and recovery protocol is verified; no remote commit decision was requested by this path.")));
    /* Quiesce task sockets and finish enrolment, including COPY/empty branches.
     * These are execution acknowledgements, not PREPARE votes. */
    ready_started = GetCurrentTimestamp();
    dlist_foreach(it, &InProgressTransactions)
    {
        MultiConnection *c = dlist_container(MultiConnection, transactionNode, it.cur);
        task_command_start(c, "SELECT partdist.dtx_branch_ready()", ready_started,
                           coordinate_timeout_ms);
    }
    dlist_foreach(it, &InProgressTransactions)
    {
        MultiConnection *c = dlist_container(MultiConnection, transactionNode, it.cur);
        char *ready = task_command_finish(c, false, true, ready_started, coordinate_timeout_ms);
        if (strcmp(ready, "t") != 0)
            ereport(ERROR,
                    (errmsg("a distributed branch returned an invalid registration result"),
                     errdetail("Node %s:%d did not confirm shard registration.", c->hostname, c->port)));
        pfree(ready);
    }
    sql = psprintf("SELECT coord_gsid FROM partdist.dtx_route WHERE gxid=" INT64_FORMAT,
                   TsoCurrentGxid());
    result = tso_control(sql);
    gsid = pg_strtoint64(result);
    pfree(result);
    pfree(sql);
    coordinator_address(gsid, host, &port);

    PG_TRY();
    {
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
        sql = psprintf("SELECT partdist.dtx_coordinate(" INT64_FORMAT ")", TsoCurrentGxid());
        {
            ErrorContextCallback callback;
            int64 ids[2] = {TsoCurrentGxid(), gsid};
            int budget = Max(coordinate_timeout_ms,
                             prepare_timeout_ms + 3 * (prepare_timeout_ms + 10000) + 10000);

            /* This parent spans PREPARE, irrevocable COMMIT selection, TSO
             * allocation and timestamp attachment. Giving it the same
             * prepare+10s timeout as ONE child request cancels normal work
             * after COMMIT was selected. Keep the prepare/vote deadline and
             * each child's bounded request unchanged; allocate a separate
             * outer budget. Expiry remains UNKNOWN, never an ABORT verdict.
             * The minimum accommodates the nested normal-path requests;
             * slower deployments can explicitly size the outer budget. */
            callback.callback = coordinate_error_context;
            callback.arg = ids;
            callback.previous = error_context_stack;
            error_context_stack = &callback;
            PG_TRY(coordinate_request);
            {
                result = rpc_with_budget(host, port, NULL, sql, budget);
            }
            PG_FINALLY(coordinate_request);
            {
                error_context_stack = callback.previous;
            }
            PG_END_TRY(coordinate_request);
        }
        if (pg_strtoint64(result) <= 0) elog(ERROR, "DTX coordinator returned no commit timestamp");
        pfree(result);
        pfree(sql);
    }
    PG_FINALLY();
    {
        /* Do not wait for phase-two acknowledgements or reuse parked sockets. */
        dlist_foreach(it, &InProgressTransactions)
        {
            MultiConnection *c = dlist_container(MultiConnection, transactionNode, it.cur);
            if (c->remoteTransaction.transactionState == REMOTE_TRANS_COMMITTED && c->pgConn)
                ShutdownConnection(c);
        }
    }
    PG_END_TRY();
    return true;
}

/* SQL control-plane helpers are restricted to the extension's administrator. */
PG_FUNCTION_INFO_V1(partdist_dtx_rpc);
Datum partdist_dtx_rpc(PG_FUNCTION_ARGS)
{
    if (!superuser()) elog(ERROR, "DTX RPC requires superuser");
    PG_RETURN_TEXT_P(cstring_to_text(rpc(text_to_cstring(PG_GETARG_TEXT_PP(0)),
        PG_GETARG_INT32(1), NULL, text_to_cstring(PG_GETARG_TEXT_PP(2)))));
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
PG_FUNCTION_INFO_V1(partdist_dtx_wait_votes);
Datum partdist_dtx_wait_votes(PG_FUNCTION_ARGS)
{
    int64 xid = PG_GETARG_INT64(0);
    int timeout_ms = PG_GETARG_INT32(1);
    char *sql;
    char *answer;

    if (!superuser()) elog(ERROR, "DTX vote wait requires superuser");
    if (xid <= 0 || timeout_ms < 1 || timeout_ms > prepare_timeout_ms)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("DTX vote wait requires the original transaction and remaining prepare budget")));
    sql = psprintf("SELECT partdist.dtx_votes(" INT64_FORMAT ")", xid);
    answer = rpc_poll("127.0.0.1", PostPortNumber, sql, timeout_ms, "WAIT", true);
    pfree(sql);
    PG_RETURN_TEXT_P(cstring_to_text(answer));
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

void
DtxScheduleDecision(int64 dtxid, int verdict, int64 commit_ts)
{
    /* DECISION is already durable in the coordinator Raft group. Polling it
     * survives process/node failure; never do participant RPCs on this path. */
}

/* The shard verdict is replicated before native completion. Its marker also
 * closes the physical parent's enhanced-clog tree (prepared children resolve
 * through that parent). Re-appending here would use a stale route/leadership
 * and create a second, possibly untimestamped terminal after the real verdict.
 * Check the original native branch against committed RDL + exact ParWAL +
 * its fsynced clog slot; then let PostgreSQL finish its original PREPARE.
 * A read-only branch has no clog slot: its fixed helper asks the identity-bound
 * current leader to close that same physical parent and verifies the result. */
void
DtxFinishPrepared(const char *gid, bool committed)
{
    Oid types[3] = {TEXTOID, INT8OID, BOOLOID};
    Datum args[3];
    volatile bool pushed = false;
    volatile bool verified = false;

    args[0] = CStringGetTextDatum(gid);
    args[1] = Int64GetDatum((int64) native_local_node_id());
    args[2] = BoolGetDatum(committed);
    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "cannot verify native prepared branch completion");
    PG_TRY();
    {
        bool isnull;
        if (!ActiveSnapshotSet())
        {
            PushActiveSnapshot(GetTransactionSnapshot());
            pushed = true;
        }
        if (SPI_execute_with_args(
                "SELECT partdist.native_prepared_verdict_verified($1,$2,$3)",
                3, types, args, NULL, false, 1) == SPI_OK_SELECT && SPI_processed == 1)
        {
            Datum value = SPI_getbinval(SPI_tuptable->vals[0],
                                       SPI_tuptable->tupdesc, 1, &isnull);
            verified = !isnull && DatumGetBool(value);
        }
    }
    PG_FINALLY();
    {
        if (pushed) PopActiveSnapshot();
        SPI_finish();
    }
    PG_END_TRY();
    if (!verified)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
            errmsg("native prepared branch lacks a verified durable terminal verdict"),
            errdetail("The canonical VACU decision, original physical PREPARE and every local shard terminal must agree before native completion."),
            errhint("Retain this prepared transaction and retry ordinary decision delivery/recovery after its shard replicas catch up.")));
}

/* PREPARE cannot wake Citus metadata synchronization: its catalog writes are
 * still invisible. Notify only after ordinary native completion succeeded.
 * This bounded local latch wakeup performs no SQL or network I/O. */
void
DtxFinishPreparedNotify(const char *gid, bool committed)
{
    typedef void (*NotifyFn)(Oid);
    const uint32 *version;
    NotifyFn notify;
    uint64 xid, coord, connection;

    if (!committed || !gid || !DtxDriverGidParse(gid, &xid, &coord, &connection))
        return;
    version = (const uint32 *)dlsym(RTLD_DEFAULT, "shardpg_driver_prepare_cleanup_version");
    notify = (NotifyFn)dlsym(RTLD_DEFAULT, "ShardpgDriverPreparedCommitNotify");
    if (version && *version == 1 && notify)
        notify(MyDatabaseId);
}

/* Separate from the TSO lease heartbeat: an unavailable participant must never
 * delay lease renewal. Recovery continues even if the original router exits. */
void
DtxDispatchWorkerMain(Datum arg)
{
    /* This worker executes SQL and can wait on locks retained by PREPARE.
     * A loop-only shutdown flag cannot interrupt such a wait, making fast
     * shutdown wait forever. Use the ordinary database-backend SIGTERM path:
     * abort only the in-flight delivery transaction; the replicated decision
     * and durable pending journal remain available for restart/retry. */
    pqsignal(SIGTERM, die);
    pqsignal(SIGHUP, SignalHandlerForConfigReload);
    BackgroundWorkerUnblockSignals();
    BackgroundWorkerInitializeConnection("postgres", NULL, 0);
    for (;;)
    {
        volatile long retry_delay_ms = 5000L;
        CHECK_FOR_INTERRUPTS();
        if (ShutdownRequestPending) proc_exit(0);
        if (ConfigReloadPending)
        {
            ConfigReloadPending = false;
            ProcessConfigFile(PGC_SIGHUP);
        }
        PG_TRY();
        {
            pgstat_report_activity(STATE_RUNNING, "SELECT partdist.dtx_dispatch()");
            StartTransactionCommand();
            if (LockTimeout <= 0 || LockTimeout > 1000)
                (void) set_config_option("lock_timeout", "1000", PGC_USERSET,
                                         PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
            PushActiveSnapshot(GetTransactionSnapshot());
            SPI_connect();
            if (SPI_execute("SELECT partdist.dtx_dispatch()", false, 0) == SPI_OK_SELECT &&
                SPI_processed == 1 && SPI_tuptable != NULL)
            {
                bool isnull;
                Datum delivered = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
                if (!isnull && DatumGetInt32(delivered) > 0)
                    retry_delay_ms = 1000L;
            }
            SPI_finish();
            PopActiveSnapshot();
            CommitTransactionCommand();
            pgstat_report_activity(STATE_IDLE, NULL);
        }
        PG_CATCH();
        {
            ErrorData *error;
            MemoryContextSwitchTo(TopMemoryContext);
            error = CopyErrorData();
            FlushErrorState();
            AbortCurrentTransaction();
            retry_delay_ms = 5000L;
            pgstat_report_activity(STATE_IDLE, NULL);
            /* Retain the original durable decision for retry, but do not
             * silently hide an unavailable proof, endpoint or SQL failure. */
            ereport(LOG, (errmsg("VACU asynchronous decision delivery awaits retry (SQLSTATE %s): %s",
                                 unpack_sql_state(error->sqlerrcode), error->message)));
            FreeErrorData(error);
        }
        PG_END_TRY();
        /* A dispatch scans and validates every local leader's durable
         * transaction history, even before the first business transaction.
         * Five idle nodes doing that every second can starve AppendEntries
         * and node recovery. Back off after an empty/error pass; keep the
         * short interval when actual deliveries made progress. This changes
         * retry latency only, never a decision, vote, ACK or pending receipt. */
        (void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                         retry_delay_ms, PG_WAIT_EXTENSION);
        ResetLatch(MyLatch);
    }
}

/* A preload after ours can replace a hook without removing its symbol.
 * Require the actual providers before both reporting and using the protocol. */
typedef int (*SelectHook)(char *, Size);
typedef int (*DriverStepHook)(const char *);

static bool
native_driver_runtime_ready(void)
{
    BranchHook *begin = dlsym(RTLD_DEFAULT, "remote_transaction_branch_hook");
    DelegateHook *delegate = dlsym(RTLD_DEFAULT, "remote_transaction_delegate_hook");
    DelegateHook *local = dlsym(RTLD_DEFAULT, "remote_transaction_local_prepare_hook");
    SelectHook *select = dlsym(RTLD_DEFAULT, "shardpg_select_driver_hook");
    DriverStepHook *prepare = dlsym(RTLD_DEFAULT, "shardpg_prepare_remote_hook");
    DriverStepHook *finish = dlsym(RTLD_DEFAULT, "shardpg_finish_driver_hook");
    const DtxSealAuthorityV1 *seal = *find_rendezvous_variable("partdist_dtx_seal_authority_v1");

    RollbackDrainHook *rollback = dlsym(RTLD_DEFAULT, "shardpg_explicit_rollback_drain_hook");

    return rollback && *rollback == PartWALDrainExplicitRollback &&
           native_driver_hooks_installed && shardpg_first_shard_coordinator &&
           pg_partdist_dtx_2pc_enabled && enableFsync &&
           begin && *begin == router_begin && delegate && *delegate == router_commit &&
           local && *local == router_local_prepare_authorized &&
           select && *select == native_driver_select && prepare && *prepare == native_driver_prepare &&
           finish && *finish == native_driver_finish &&
           seal && seal->api_version == 1 && seal->struct_bytes == sizeof(*seal) && seal->adopt &&
           DtxNativePreparedScopeSupported() && DtxNativePreparedFinishInstalled();
}

void
DtxCoordinatorInit(void)
{
    BranchHook *begin = (BranchHook *) dlsym(RTLD_DEFAULT, "remote_transaction_branch_hook");
    DelegateHook *delegate = (DelegateHook *) dlsym(RTLD_DEFAULT, "remote_transaction_delegate_hook");
    DelegateHook *local_prepare = (DelegateHook *) dlsym(RTLD_DEFAULT, "remote_transaction_local_prepare_hook");
    SelectHook *select_driver = (SelectHook *)dlsym(RTLD_DEFAULT,"shardpg_select_driver_hook");
    DriverStepHook *prepare_driver = (DriverStepHook *)dlsym(RTLD_DEFAULT,"shardpg_prepare_remote_hook");
    DriverStepHook *finish_driver = (DriverStepHook *)dlsym(RTLD_DEFAULT,"shardpg_finish_driver_hook");
    const uint32 *cleanup = (const uint32 *)dlsym(RTLD_DEFAULT,"shardpg_driver_prepare_cleanup_version");
    BackgroundWorker worker;
    void **metadata_rv = find_rendezvous_variable("partdist_metadata_native_commit_v1");
    static const DtxSealReceiverV1 receiver={1,sizeof(DtxSealReceiverV1),driver_seal_enter};
    RollbackDrainHook *rollback = dlsym(RTLD_DEFAULT, "shardpg_explicit_rollback_drain_hook");

    if (rollback)
    {
        if (*rollback && *rollback != PartWALDrainExplicitRollback)
            elog(ERROR, "cannot replace an existing explicit rollback drain hook");
        *rollback = PartWALDrainExplicitRollback;
    }
    DtxNativePreparedInstallFinishHook();
    *find_rendezvous_variable("partdist_dtx_seal_receiver_v1")=(void *)&receiver;
    *metadata_rv = (void *) metadata_native_commit_allowed;
    *find_rendezvous_variable("partdist_dtx_driver_capture_guard_v1") = (void *) DtxDriverCaptureAllowed;
    DefineCustomBoolVariable("shardpg.first_shard_coordinator",
        "First-arrival shard drives prepare and asynchronous commit.", NULL,
        &shardpg_first_shard_coordinator, true, PGC_SUSET, 0, NULL, NULL, NULL);
    DefineCustomIntVariable("shardpg.prepare_timeout_ms", "Coordinator prepare timeout.", NULL,
        &prepare_timeout_ms, 30000, 100, 600000, PGC_SIGHUP, GUC_UNIT_MS, NULL, NULL, NULL);
    DefineCustomIntVariable("shardpg.coordinate_timeout_ms",
        "Outer VACU coordination request budget, including prepare and durable decision completion.",
        "Does not extend the prepare vote deadline or turn an unknown result into an abort. The effective budget also covers the nested control requests.",
        &coordinate_timeout_ms, 180000, 1000, 3600000, PGC_SIGHUP, GUC_UNIT_MS, NULL, NULL, NULL);
    if (begin && delegate)
    {
        *begin = router_begin;
        *delegate = router_commit;
        hooks_installed = true;
    }
    if (local_prepare)
        *local_prepare = router_local_prepare_authorized;
    if (select_driver && prepare_driver && finish_driver && local_prepare && cleanup && *cleanup == 1 &&
        DtxNativePreparedFinishInstalled())
    {
        if ((*select_driver && *select_driver != native_driver_select) ||
            (*prepare_driver && *prepare_driver != native_driver_prepare) ||
            (*finish_driver && *finish_driver != native_driver_finish))
            elog(ERROR, "native VACU driver cannot replace an existing transaction hook provider");
        *select_driver = native_driver_select;
        *prepare_driver = native_driver_prepare;
        *finish_driver = native_driver_finish;
        native_driver_hooks_installed = true;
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
