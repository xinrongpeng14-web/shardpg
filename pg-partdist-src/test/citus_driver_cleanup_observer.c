/* Citus lifecycle fixture only, never installed in the production extension.
 * Real distributed SQL creates the connections; real PG PREPARE parks them.
 * This fixture cannot replace any installed production authorization hook.
 * It is not a VACU vote, data-group admission or business acceptance test. */
#include "postgres.h"
#include "access/xact.h"
#include "distributed/connection_management.h"
#include "distributed/remote_transaction.h"
#include "distributed/transaction_management.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/jsonb.h"

PG_MODULE_MAGIC;
static TransactionId original_xid;

static bool
authorized(void)
{
    return TransactionIdIsValid(original_xid) &&
           original_xid == GetTopTransactionIdIfAny();
}

PG_FUNCTION_INFO_V1(test_citus_park_original);
Datum
test_citus_park_original(PG_FUNCTION_ARGS)
{
    bool park = PG_GETARG_BOOL(0);
    char *prefix = text_to_cstring(PG_GETARG_TEXT_PP(1));
    StringInfoData out;
    dlist_iter it;
    int count = 0;

    if (!superuser() || !IsTransactionBlock() || IsSubTransaction() ||
        strlen(prefix) > 32 || strspn(prefix, "abcdefghijklmnopqrstuvwxyz0123456789_") != strlen(prefix) ||
        !prefix[0] || shardpg_driver_prepare_cleanup_version != 1 ||
        (remote_transaction_local_prepare_hook && remote_transaction_local_prepare_hook != authorized))
        elog(ERROR, "Citus lifecycle fixture requires its isolated original transaction and no production hook");
    original_xid = GetTopTransactionId();
    remote_transaction_local_prepare_hook = authorized;
    initStringInfo(&out); appendStringInfoChar(&out, '[');
    dlist_foreach(it, &InProgressTransactions)
    {
        MultiConnection *c = dlist_container(MultiConnection, transactionNode, it.cur);
        char *gid = psprintf("%s_" UINT64_FORMAT, prefix, c->connectionId);
        if (!c->pgConn || PQtransactionStatus(c->pgConn) != PQTRANS_INTRANS ||
            c->remoteTransaction.transactionFailed)
            elog(ERROR, "fixture original connection has no healthy open transaction");
        if (park)
        {
            PGresult *result;
            char *sql = psprintf("PREPARE TRANSACTION %s", quote_literal_cstr(gid));
            c->remoteTransaction.transactionState = REMOTE_TRANS_COMMITTED;
            result = PQexec(c->pgConn, sql);
            if (!result || PQresultStatus(result) != PGRES_COMMAND_OK ||
                PQtransactionStatus(c->pgConn) != PQTRANS_IDLE)
                elog(ERROR, "fixture native remote PREPARE failed");
            PQclear(result); pfree(sql);
            ShutdownConnection(c);
        }
        if (count++) appendStringInfoChar(&out, ',');
        escape_json(&out, gid); pfree(gid);
    }
    if (!count) elog(ERROR, "fixture must observe actual executed Citus branches");
    appendStringInfoChar(&out, ']');
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(out.data)));
}

PG_FUNCTION_INFO_V1(test_citus_lifecycle_state);
Datum
test_citus_lifecycle_state(PG_FUNCTION_ARGS)
{
    StringInfoData out;
    dlist_iter it;
    int count = 0;
    dlist_foreach(it, &InProgressTransactions) count++;
    initStringInfo(&out);
    appendStringInfo(&out, "{\"connections\":%d,\"cleanup_version\":%u}", count,
                     shardpg_driver_prepare_cleanup_version);
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(out.data)));
}
