/* Backend-local connections for autonomous, durable DTX control requests.
 * Reuse only fully drained, idle sessions. Never replay a submitted request:
 * loss of its reply does not prove that a quorum decision failed. */
#include "postgres.h"
#include "dtx_rpc.h"
#include <poll.h>
#include "access/xact.h"
#include "libpq-fe.h"
#include "miscadmin.h"
#include "postmaster/postmaster.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "utils/errcodes.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

#define DTX_RPC_MAX_CONNECTIONS 32
#define DTX_RPC_MAX_PARAMS 16

typedef struct DtxRpcConnection
{
    PGconn *conn;
    char *values[DTX_RPC_MAX_PARAMS];
    int nparams;
    bool expand_dbname;
    bool busy;
    uint64 used;
} DtxRpcConnection;

static DtxRpcConnection connections[DTX_RPC_MAX_CONNECTIONS];
static int cache_size = 0;
static uint64 use_counter;
static bool exit_registered;
static bool xact_cb_registered;

static void
rpc_close(DtxRpcConnection *entry)
{
    int i;
    if (entry->conn) PQfinish(entry->conn);
    for (i = 0; i < entry->nparams; i++)
        if (entry->values[i]) pfree(entry->values[i]);
    memset(entry, 0, sizeof(*entry));
}

static bool
rpc_is_dispatch_session(void)
{
    const char *app = GetConfigOption("application_name", true, false);
    return app != NULL && strcmp(app, "shardpg_dtx_dispatch") == 0;
}

static bool
rpc_is_nested_internal_session(void)
{
    const char *app = GetConfigOption("application_name", true, false);
    return app != NULL &&
           (strcmp(app, "shardpg_dtx_internal") == 0 ||
            strcmp(app, "shardpg_dtx_pair") == 0);
}

static int
effective_cache_size(void)
{
    if (cache_size <= 0)
        return 0;
    if (rpc_is_dispatch_session())
        return Min(cache_size, 4);
    if (rpc_is_nested_internal_session())
        return 1;
    return cache_size;
}

static void
rpc_xact_callback(XactEvent event, void *arg)
{
    int free_procs;
    int threshold;
    int i;

    if (event != XACT_EVENT_COMMIT && event != XACT_EVENT_ABORT &&
        event != XACT_EVENT_PREPARE)
        return;
    /* Keep the singleton dispatcher's peer session warm so Phase-2
     * COMMIT PREPARED lock release never stalls on connection setup. */
    if (rpc_is_dispatch_session())
        return;

    threshold = rpc_is_nested_internal_session()
        ? Max(48, MaxConnections / 3)
        : Max(24, MaxConnections / 5);
    if (!HaveNFreeProcs(threshold, &free_procs))
    {
        for (i = 0; i < DTX_RPC_MAX_CONNECTIONS; i++)
            if (!connections[i].busy && connections[i].conn)
                rpc_close(&connections[i]);
    }
}

static void
rpc_exit(int code, Datum arg)
{
    int i;
    for (i = 0; i < DTX_RPC_MAX_CONNECTIONS; i++) rpc_close(&connections[i]);
}

void
DtxRpcDefineGUCs(void)
{
    DefineCustomIntVariable("shardpg.dtx_connection_cache_size",
        "Maximum idle autonomous DTX connections per backend (0 disables reuse).",
        "Submitted requests are never retried automatically. Only idle sessions are cached.",
        &cache_size, 0, 0, DTX_RPC_MAX_CONNECTIONS, PGC_SUSET, 0, NULL, NULL, NULL);
}

static bool
rpc_matches(DtxRpcConnection *entry, const char *const *values, int nparams,
            bool expand_dbname)
{
    int i;
    if (!entry->conn || entry->busy || entry->nparams != nparams ||
        entry->expand_dbname != expand_dbname) return false;
    for (i = 0; i < nparams; i++)
        if ((entry->values[i] == NULL) != (values[i] == NULL) ||
            (values[i] && strcmp(entry->values[i], values[i]) != 0)) return false;
    return true;
}

static bool
rpc_idle(PGconn *conn)
{
    PGresult *res;
    if (!conn || PQstatus(conn) != CONNECTION_OK ||
        PQtransactionStatus(conn) != PQTRANS_IDLE || !PQconsumeInput(conn) ||
        PQisBusy(conn)) return false;
    res = PQgetResult(conn);
    if (res) { PQclear(res); return false; }
    return PQstatus(conn) == CONNECTION_OK;
}

static DtxRpcConnection *
rpc_acquire(const char *const *keys, const char *const *values, bool expand_dbname,
            DtxRpcConnection *transient)
{
    DtxRpcConnection *entry = NULL;
    int eff_cache = effective_cache_size();
    int i, nparams = 0;
    while (keys[nparams]) nparams++;
    if (nparams > DTX_RPC_MAX_PARAMS) elog(ERROR, "too many DTX connection parameters");
    if (!exit_registered)
    {
        before_shmem_exit(rpc_exit, (Datum) 0);
        exit_registered = true;
    }
    if (!xact_cb_registered)
    {
        RegisterXactCallback(rpc_xact_callback, NULL);
        xact_cb_registered = true;
    }
    for (i = 0; i < DTX_RPC_MAX_CONNECTIONS; i++)
    {
        DtxRpcConnection *candidate = &connections[i];
        if (i >= eff_cache && !candidate->busy) rpc_close(candidate);
        if (i < eff_cache && rpc_matches(candidate, values, nparams, expand_dbname))
        {
            if (rpc_idle(candidate->conn))
            {
                candidate->busy = true;
                candidate->used = ++use_counter;
                return candidate;
            }
            rpc_close(candidate); /* reconnect BEFORE submitting any SQL */
        }
    }
    for (i = 0; i < eff_cache; i++)
    {
        DtxRpcConnection *candidate = &connections[i];
        if (!candidate->busy && (!entry || !candidate->conn || candidate->used < entry->used))
            entry = candidate;
        if (entry && !entry->conn) break;
    }
    if (!entry) entry = transient; /* reentrant calls never share an active socket */
    rpc_close(entry);
    entry->conn = PQconnectdbParams(keys, values, expand_dbname);
    if (!entry->conn || PQstatus(entry->conn) != CONNECTION_OK ||
        PQsetnonblocking(entry->conn, 1) != 0)
    {
        rpc_close(entry);
        ereport(ERROR, (errcode(ERRCODE_SQLCLIENT_UNABLE_TO_ESTABLISH_SQLCONNECTION),
                        errmsg("DTX control connection failed")));
    }
    entry->nparams = nparams;
    entry->expand_dbname = expand_dbname;
    for (i = 0; i < nparams; i++)
        if (values[i]) entry->values[i] = MemoryContextStrdup(TopMemoryContext, values[i]);
    entry->busy = true;
    entry->used = ++use_counter;
    return entry;
}

static void
rpc_wait(PGconn *conn, int events, TimestampTz started, int timeout_ms)
{
    CHECK_FOR_INTERRUPTS();
    if (TimestampDifferenceExceeds(started, GetCurrentTimestamp(), timeout_ms))
        ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE),
            errmsg("DTX control request timed out"),
            errdetail("The request may have committed. Inspect its durable outcome before retrying.")));
    (void) WaitLatchOrSocket(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH | events,
                            PQsocket(conn), 100L, PG_WAIT_EXTENSION);
    ResetLatch(MyLatch);
}

char *
DtxRpcExecute(const char *const *keys, const char *const *values,
              const char *sql, bool expand_dbname, int timeout_ms)
{
    DtxRpcConnection transient = {0};
    DtxRpcConnection *entry = rpc_acquire(keys, values, expand_dbname, &transient);
    PGconn *conn = entry->conn;
    PGresult *volatile res = NULL;
    char *answer = NULL;
    TimestampTz started = GetCurrentTimestamp();
    int nresults = 0;

    PG_TRY();
    {
        int status;
        if (!PQsendQuery(conn, sql))
            ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("DTX control request send failed")));
        while ((status = PQflush(conn)) == 1)
            rpc_wait(conn, WL_SOCKET_WRITEABLE, started, timeout_ms);
        if (status < 0)
            ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("DTX control request send failed")));
        for (;;)
        {
            while (PQisBusy(conn))
            {
                rpc_wait(conn, WL_SOCKET_READABLE, started, timeout_ms);
                if (!PQconsumeInput(conn))
                    ereport(ERROR, (errcode(ERRCODE_CONNECTION_FAILURE), errmsg("DTX control request reply lost")));
            }
            res = PQgetResult(conn);
            if (!res) break;
            if (PQresultStatus(res) != PGRES_COMMAND_OK &&
                (PQresultStatus(res) != PGRES_TUPLES_OK || PQntuples(res) != 1 ||
                 PQnfields(res) != 1 || PQgetisnull(res, 0, 0)))
            {
                const char *state = PQresultErrorField(res, PG_DIAG_SQLSTATE);
                int code = state && strlen(state) == 5 ?
                    MAKE_SQLSTATE(state[0],state[1],state[2],state[3],state[4]) : ERRCODE_CONNECTION_FAILURE;
                ereport(ERROR, (errcode(code), errmsg("DTX control request failed"),
                    errdetail_internal("%s", PQresultErrorMessage(res))));
            }
            if (++nresults != 1) elog(ERROR, "DTX control request must contain one command");
            answer = pstrdup(PQresultStatus(res) == PGRES_COMMAND_OK ? "t" : PQgetvalue(res, 0, 0));
            PQclear(res);
            res = NULL;
        }
        if (nresults != 1 || PQstatus(conn) != CONNECTION_OK ||
            PQtransactionStatus(conn) != PQTRANS_IDLE)
            elog(ERROR, "DTX control request did not finish its autonomous transaction");
        entry->busy = false;
        if (entry == &transient || effective_cache_size() == 0) rpc_close(entry);
    }
    PG_CATCH();
    {
        if (res) PQclear(res);
        rpc_close(entry); /* no retry: the server may already have committed */
        PG_RE_THROW();
    }
    PG_END_TRY();
    return answer;
}

static bool
rpc_send_one_async(const char *const *keys, const char *const *values,
                   const char *sql, DtxRpcConnection *transient,
                   DtxRpcConnection **entry_out)
{
    DtxRpcConnection * volatile entry = NULL;
    bool ok = false;

    *entry_out = NULL;
    PG_TRY();
    {
        entry = rpc_acquire(keys, values, false, transient);
        if (!PQsendQuery(entry->conn, sql))
        {
            rpc_close(entry);
            entry = NULL;
        }
        else
        {
            *entry_out = entry;
            ok = true;
        }
    }
    PG_CATCH();
    {
        FlushErrorState();
        if (entry != NULL)
            rpc_close(entry);
        *entry_out = NULL;
        ok = false;
    }
    PG_END_TRY();
    return ok;
}

int
DtxRpcExecuteParallelBool(int ntargets,
                          const char *const * (*keys_arr),
                          const char *const * (*values_arr),
                          const char *sql, int timeout_ms,
                          bool *all_ok_out)
{
    DtxRpcConnection transients[DTX_RPC_MAX_CONNECTIONS];
    DtxRpcConnection *entries[DTX_RPC_MAX_CONNECTIONS];
    bool              done[DTX_RPC_MAX_CONNECTIONS];
    bool              ok_each[DTX_RPC_MAX_CONNECTIONS];
    int               nresults[DTX_RPC_MAX_CONNECTIONS];
    int               pending = 0;
    int               delivered = 0;
    bool              all_ok = true;
    TimestampTz       started = GetCurrentTimestamp();
    int               i;

    *all_ok_out = true;
    if (ntargets <= 0)
        return 0;
    if (ntargets > DTX_RPC_MAX_CONNECTIONS)
        elog(ERROR, "too many parallel DTX targets");

    memset(transients, 0, sizeof(transients));
    for (i = 0; i < ntargets; i++)
    {
        entries[i] = NULL;
        done[i] = true;
        ok_each[i] = false;
        nresults[i] = 0;
    }

    PG_TRY();
    {
        for (i = 0; i < ntargets; i++)
        {
            if (rpc_send_one_async(keys_arr[i], values_arr[i], sql,
                                   &transients[i], &entries[i]))
            {
                done[i] = false;
                pending++;
            }
            else
            {
                all_ok = false;
            }
        }

        while (pending > 0)
        {
            struct pollfd pfds[DTX_RPC_MAX_CONNECTIONS];
            int           nfds = 0;

            CHECK_FOR_INTERRUPTS();
            if (TimestampDifferenceExceeds(started, GetCurrentTimestamp(), timeout_ms))
            {
                all_ok = false;
                break;
            }

            for (i = 0; i < ntargets; i++)
            {
                PGconn *conn;
                int     fl;

                if (done[i] || entries[i] == NULL)
                    continue;
                conn = entries[i]->conn;
                fl = PQflush(conn);
                if (fl < 0)
                {
                    rpc_close(entries[i]);
                    entries[i] = NULL;
                    done[i] = true;
                    pending--;
                    all_ok = false;
                    continue;
                }
                if (!PQconsumeInput(conn))
                {
                    rpc_close(entries[i]);
                    entries[i] = NULL;
                    done[i] = true;
                    pending--;
                    all_ok = false;
                    continue;
                }
                while (!PQisBusy(conn))
                {
                    PGresult *res = PQgetResult(conn);
                    if (res == NULL)
                    {
                        if (nresults[i] == 1 && PQstatus(conn) == CONNECTION_OK &&
                            PQtransactionStatus(conn) == PQTRANS_IDLE)
                        {
                            entries[i]->busy = false;
                            if (entries[i] == &transients[i] || effective_cache_size() == 0)
                                rpc_close(entries[i]);
                            entries[i] = NULL;
                        }
                        else
                        {
                            ok_each[i] = false;
                            all_ok = false;
                            rpc_close(entries[i]);
                            entries[i] = NULL;
                        }
                        done[i] = true;
                        pending--;
                        break;
                    }
                    if (PQresultStatus(res) == PGRES_TUPLES_OK &&
                        PQntuples(res) == 1 && PQnfields(res) == 1 &&
                        !PQgetisnull(res, 0, 0))
                    {
                        nresults[i]++;
                        if (nresults[i] == 1 && strcmp(PQgetvalue(res, 0, 0), "t") == 0)
                            ok_each[i] = true;
                        else
                        {
                            ok_each[i] = false;
                            all_ok = false;
                        }
                    }
                    else
                    {
                        nresults[i]++;
                        ok_each[i] = false;
                        all_ok = false;
                    }
                    PQclear(res);
                }
                if (!done[i] && entries[i] != NULL)
                {
                    int sock = PQsocket(conn);
                    if (sock >= 0)
                    {
                        pfds[nfds].fd = sock;
                        pfds[nfds].events = POLLIN | ((fl == 1) ? POLLOUT : 0);
                        pfds[nfds].revents = 0;
                        nfds++;
                    }
                }
            }

            if (pending > 0 && nfds > 0)
                (void) poll(pfds, nfds, 10);
        }

        for (i = 0; i < ntargets; i++)
        {
            if (entries[i] != NULL)
            {
                rpc_close(entries[i]);
                entries[i] = NULL;
                all_ok = false;
            }
            if (ok_each[i])
                delivered++;
            else
                all_ok = false;
        }
    }
    PG_CATCH();
    {
        for (i = 0; i < ntargets; i++)
            if (entries[i] != NULL)
                rpc_close(entries[i]);
        PG_RE_THROW();
    }
    PG_END_TRY();

    *all_ok_out = all_ok;
    return delivered;
}
