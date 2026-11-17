/* Read-only disposable wrapper, linked with the unchanged production parser.
 * The live control-node test separately exercises its actual journal path. */
#include "postgres.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/jsonb.h"
#include "raft_control_data_history.h"

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(shardpg_test_control_reference);

Datum
shardpg_test_control_reference(PG_FUNCTION_ARGS)
{
    bool hit = false, valid;
    if (!superuser())
        elog(ERROR, "control-history parser observer requires the fixture superuser");
    valid = raft_control_data_reference(text_to_cstring(PG_GETARG_TEXT_PP(0)),
                                        text_to_cstring(PG_GETARG_TEXT_PP(1)), PG_GETARG_INT32(2), &hit);
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(psprintf(
        "{\"valid\":%s,\"referenced\":%s}", valid ? "true" : "false", hit ? "true" : "false"))));
}
