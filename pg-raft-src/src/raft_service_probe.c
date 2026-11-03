/* Read-only service connectivity using the postmaster's inherited libpq
 * environment. A management client's password cannot prove this path works. */
#include "pg_raft.h"
#include "access/xlog.h"
#include "libpq-fe.h"
#include "miscadmin.h"
#include "postmaster/postmaster.h"
#include "storage/latch.h"
#include "utils/builtins.h"
#include "utils/timestamp.h"
#include "utils/wait_event.h"

PG_FUNCTION_INFO_V1(pg_raft_service_connectivity);

static bool
service_probe_wait(PGconn *conn, bool write, TimestampTz start, int timeout_ms)
{
    int socket = PQsocket(conn);

    CHECK_FOR_INTERRUPTS();
    if (socket < 0 || TimestampDifferenceExceeds(start, GetCurrentTimestamp(), timeout_ms))
        return false;
    (void) WaitLatchOrSocket(MyLatch,
                            WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH |
                            (write ? WL_SOCKET_WRITEABLE : WL_SOCKET_READABLE),
                            socket, 100L, PG_WAIT_EXTENSION);
    ResetLatch(MyLatch);
    CHECK_FOR_INTERRUPTS();
    return true;
}

static const char *
service_connect_reason(PGconn *conn)
{
    const char *message = PQerrorMessage(conn);

    if (PQconnectionNeedsPassword(conn))
        return "password_missing";
    if (strstr(message, "password authentication failed") ||
        strstr(message, "no pg_hba.conf entry") || strstr(message, "pg_hba.conf rejects"))
        return "authentication_rejected";
    if (strstr(message, "Connection refused"))
        return "connection_refused";
    if (strstr(message, "SSL") || strstr(message, "certificate"))
        return "tls_failure";
    return "connection_failed";
}

Datum
pg_raft_service_connectivity(PG_FUNCTION_ARGS)
{
    PGconn *conn;
    PGresult *volatile result = NULL;
    char conninfo[512], query[256];
    const char *stage = "service_self_connect";
    const char *reason = "connection_failed";
    bool connected = false, complete = false, identity_ok = false;
    int results = 0;
    int timeout_ms = Min(Max(pg_raft_self_connect_timeout_s * 1000, 5000), 30000);
    TimestampTz start = GetCurrentTimestamp();
    char *json;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("pg_raft: service connectivity probe requires superuser")));
    pg_raft_format_conninfo("127.0.0.1", PostPortNumber, conninfo, sizeof(conninfo));
    conn = PQconnectStart(conninfo);
    if (conn == NULL)
        ereport(ERROR, (errcode(ERRCODE_OUT_OF_MEMORY), errmsg("pg_raft: cannot allocate service probe connection")));
    PG_TRY();
    {
        for (;;)
        {
            PostgresPollingStatusType poll = PQconnectPoll(conn);

            if (poll == PGRES_POLLING_OK)
            {
                connected = true;
                break;
            }
            if (poll == PGRES_POLLING_FAILED)
            {
                reason = service_connect_reason(conn);
                break;
            }
            if (!service_probe_wait(conn, poll == PGRES_POLLING_WRITING, start, timeout_ms))
            {
                reason = "timeout";
                break;
            }
        }
        if (connected)
        {
            stage = "service_self_identity";
            reason = "query_failed";
            snprintf(query, sizeof(query),
                     "SELECT system_identifier::text='%llu' AND "
                     "current_setting('pg_raft.node_id')='%d' AND "
                     "current_setting('port')='%d' FROM pg_control_system()",
                     (unsigned long long) GetSystemIdentifier(), pg_raft_node_id, PostPortNumber);
            if (PQsetnonblocking(conn, 1) == 0 && PQsendQuery(conn, query) == 1)
            {
                int flushed;

                while ((flushed = PQflush(conn)) == 1)
                {
                    if (!service_probe_wait(conn, true, start, timeout_ms))
                        break;
                }
                if (flushed == 0)
                {
                    for (;;)
                    {
                        if (PQconsumeInput(conn) != 1)
                            break;
                        if (PQisBusy(conn))
                        {
                            if (!service_probe_wait(conn, false, start, timeout_ms))
                            {
                                reason = "timeout";
                                break;
                            }
                            continue;
                        }
                        result = PQgetResult(conn);
                        if (result == NULL)
                        {
                            complete = true;
                            break;
                        }
                        results++;
                        identity_ok = results == 1 && PQresultStatus(result) == PGRES_TUPLES_OK &&
                                      PQntuples(result) == 1 && PQnfields(result) == 1 &&
                                      !PQgetisnull(result, 0, 0) && !strcmp(PQgetvalue(result, 0, 0), "t");
                        reason = PQresultStatus(result) == PGRES_TUPLES_OK ? "identity_mismatch" : "query_failed";
                        PQclear(result);
                        result = NULL;
                    }
                }
                else if (flushed == 1)
                    reason = "timeout";
            }
        }
    }
    PG_FINALLY();
    {
        if (result != NULL)
            PQclear(result);
        PQfinish(conn);
    }
    PG_END_TRY();
    if (complete && results == 1 && identity_ok)
        reason = "ok";
    /* Never return raw conninfo/libpq errors or any credential contents. */
    json = psprintf("{\"ok\":%s,\"stage\":\"%s\",\"reason\":\"%s\","
                    "\"node_id\":%d,\"port\":%d,\"uses_server_credentials\":true}",
                    complete && results == 1 && identity_ok ? "true" : "false",
                    stage, reason, pg_raft_node_id, PostPortNumber);
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(json)));
}
