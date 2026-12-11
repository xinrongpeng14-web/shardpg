/* Fault injection for prepare_store_batch.py. LD_PRELOAD into a disposable
 * postmaster. Drop exactly one successful combined INSERT result, after PG
 * has committed the autonomous transaction. No production code calls this. */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include "libpq-fe.h"

static int drop_next_result;

int
PQsendQuery(PGconn *conn, const char *sql)
{
    static int (*send_query)(PGconn *, const char *);
    const char *app = PQparameterStatus(conn, "application_name");

    if (!send_query)
        send_query = dlsym(RTLD_NEXT, "PQsendQuery");
    drop_next_result = app && strcmp(app, "shardpg_raft_store") == 0 &&
        strstr(sql, "INSERT INTO partdist.raft_log") == sql &&
        strstr(sql, "(710042,") && strstr(sql, "(710043,");
    return send_query(conn, sql);
}

PGresult *
PQgetResult(PGconn *conn)
{
    static PGresult *(*get_result)(PGconn *);
    const char *marker = getenv("SHARDPG_TEST_DROP_STORE_ACK");
    PGresult *res;

    if (!get_result)
        get_result = dlsym(RTLD_NEXT, "PQgetResult");
    res = get_result(conn);
    if (res && drop_next_result && PQresultStatus(res) == PGRES_COMMAND_OK)
    {
        drop_next_result = 0;
        if (marker && unlink(marker) == 0)
        {
            PQclear(res);
            return PQmakeEmptyPGresult(conn, PGRES_FATAL_ERROR);
        }
    }
    return res;
}
