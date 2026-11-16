#include "postgres.h"
#include <errno.h>
#include <stdlib.h>

#include "access/xact.h"
#include "access/xlog.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "commands/dbcommands.h"
#include "executor/spi.h"
#include "catalog/pg_type_d.h"
#include "utils/builtins.h"
#include "utils/jsonb.h"
#include "utils/uuid.h"

#include "shard_durable_io.h"
#include "shard_managed_database.h"

/* Read the exact independently committed RDL binding through pg_raft's fixed
 * verifier. The transactional managed_database_identity row is deliberately
 * not consulted: it may have rolled back, be missing, or be an old projection. */
static bool
verified_control_binding(const pg_uuid_t *request, ShardManagedDatabaseProofV1 *proof)
{
    Oid type = UUIDOID;
    Datum argument = UUIDPGetDatum(request);
    bool isnull;
    int column;
    Datum values[9];

    if (SPI_connect() != SPI_OK_CONNECT)
        elog(ERROR, "managed database binding cannot connect to SPI");
    PG_TRY();
    {
        if (SPI_execute_with_args(
            "WITH p AS MATERIALIZED (SELECT partdist.pg_raft_database_binding($1) j) "
            "SELECT (j->>'request')::uuid,(j->>'cluster')::uuid,(j->>'database')::uuid,"
            "(j->>'node_incarnation')::uuid,(j->>'database_oid')::oid,(j->>'node_id')::integer,"
            "(j->>'system_identifier')::numeric,(j->>'control_index')::bigint,(j->>'control_term')::bigint FROM p",
            1, &type, &argument, NULL, false, 1) != SPI_OK_SELECT || SPI_processed != 1)
            elog(ERROR, "committed managed database binding verifier returned no result");
        for (column = 0; column < 9; column++)
        {
            values[column] = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                                           column + 1, &isnull);
            if (isnull)
                elog(ERROR, "committed managed database binding proof has a null field");
        }
        memcpy(&proof->request, DatumGetUUIDP(values[0]), sizeof(pg_uuid_t));
        memcpy(&proof->cluster, DatumGetUUIDP(values[1]), sizeof(pg_uuid_t));
        memcpy(&proof->database, DatumGetUUIDP(values[2]), sizeof(pg_uuid_t));
        memcpy(&proof->node_incarnation, DatumGetUUIDP(values[3]), sizeof(pg_uuid_t));
        proof->database_oid = DatumGetObjectId(values[4]);
        proof->node_id = DatumGetInt32(values[5]);
        /* PostgreSQL system identifiers are uint64 and can exceed int64. */
        {
            char *text = DatumGetCString(DirectFunctionCall1(numeric_out, values[6]));
            char *end, *digit;
            if (!*text)
                elog(ERROR, "empty committed database system identifier");
            for (digit = text; *digit; digit++)
                if (*digit < '0' || *digit > '9')
                    elog(ERROR, "invalid committed database system identifier");
            errno = 0;
            proof->system_identifier = strtoull(text, &end, 10);
            if (errno || *end || !proof->system_identifier)
                elog(ERROR, "committed database system identifier is invalid");
        }
        proof->control_index = DatumGetInt64(values[7]);
        proof->control_term = DatumGetInt64(values[8]);
    }
    PG_FINALLY(); { SPI_finish(); } PG_END_TRY();
    return true;
}

void
ShardManagedDatabaseInit(void)
{
    void **slot = find_rendezvous_variable("partdist_verified_managed_database_bind_v1");
    *slot = (void *)verified_control_binding;
}

void
ShardManagedDatabaseDropGuard(Oid database_oid)
{
    /* 0: proven unrelated; 1: exact committed retirement plus cleanup.
     * Any other value, missing provider or unknown identity is a refusal. */
    typedef int (*VerifyDrop)(Oid, const char *);
    void **slot;
    char *name;
    int decision;

    if (!OidIsValid(database_oid))
        return;
    name = get_database_name(database_oid);
    slot = find_rendezvous_variable("partdist_verified_managed_database_drop_v1");
    if (name == NULL || *slot == NULL)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("database DROP requires verified managed-database history"),
                        errhint("Restore the control and local binding provider, or complete verified retirement before retrying.")));
    decision = ((VerifyDrop)*slot)(database_oid, name);
    if (decision != 0 && decision != 1)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_IN_USE),
                        errmsg("database %u is managed or its retirement cannot be verified", database_oid),
                        errhint("Preserve its files and complete the exact committed retirement and cleanup.")));
}

PG_FUNCTION_INFO_V1(partdist_verified_managed_database_binding);
Datum
partdist_verified_managed_database_binding(PG_FUNCTION_ARGS)
{
    typedef bool (*VerifyBinding)(const pg_uuid_t *, ShardManagedDatabaseProofV1 *);
    pg_uuid_t *request = PG_GETARG_UUID_P(0);
    ShardManagedDatabaseProofV1 p;
    pg_uuid_t zero = {{0}};
    void **slot = find_rendezvous_variable("partdist_verified_managed_database_bind_v1");
    char *request_text, *cluster_text, *database_text, *incarnation_text, *json;

    if (*slot == NULL)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("verified managed database binding is unavailable"),
                        errhint("Establish the authenticated committed DB_BIND and matching local identity before retrying.")));
    if (memcmp(request, &zero, sizeof(zero)) == 0 || !IsTransactionState())
        ereport(ERROR, (errmsg("managed database binding requires a nonzero request in a transaction")));
    ShardDurablePinTransaction();
    if (!fullPageWrites || synchronous_commit < SYNCHRONOUS_COMMIT_LOCAL_FLUSH)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("managed database binding requires full_page_writes and synchronous local commit")));
    memset(&p, 0, sizeof(p));
    if (!((VerifyBinding)*slot)(request, &p) ||
        memcmp(&p.request, request, sizeof(*request)) != 0 ||
        memcmp(&p.cluster, &zero, sizeof(zero)) == 0 ||
        memcmp(&p.database, &zero, sizeof(zero)) == 0 ||
        memcmp(&p.node_incarnation, &zero, sizeof(zero)) == 0 ||
        p.database_oid != MyDatabaseId || p.node_id == 0 || p.node_id >= PG_UINT16_MAX ||
        p.system_identifier != GetSystemIdentifier() || p.control_index == 0 || p.control_term == 0 ||
        p.control_index > PG_INT64_MAX || p.control_term > PG_INT64_MAX)
        ereport(ERROR, (errcode(ERRCODE_INVALID_AUTHORIZATION_SPECIFICATION),
                        errmsg("managed database binding identity or committed authorization does not match")));
    request_text = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&p.request)));
    cluster_text = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&p.cluster)));
    database_text = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&p.database)));
    incarnation_text = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&p.node_incarnation)));
    json = psprintf("{\"request\":\"%s\",\"cluster\":\"%s\",\"database\":\"%s\","
                    "\"node_incarnation\":\"%s\",\"database_oid\":%u,\"node_id\":%u,"
                    "\"system_identifier\":\"%llu\",\"control_index\":%llu,\"control_term\":%llu}",
                    request_text, cluster_text, database_text, incarnation_text,
                    p.database_oid, p.node_id, (unsigned long long)p.system_identifier,
                    (unsigned long long)p.control_index, (unsigned long long)p.control_term);
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(json)));
}
