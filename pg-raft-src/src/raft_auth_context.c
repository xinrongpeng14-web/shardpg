/*
 * Read-only observation of the current PostgreSQL client authentication.
 *
 * This does not authenticate a Raft peer, identify a coordinator, check the
 * node ledger, or prove a current authorization. In particular a locally
 * committed ledger prefix might be behind a revocation. Use it only as input
 * to a separate, freshness-checked control protocol.
 */
#include "postgres.h"

#include "fmgr.h"
#include "lib/stringinfo.h"
#include "libpq/hba.h"
#include "libpq/libpq-be.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/jsonb.h"

PG_FUNCTION_INFO_V1(pg_raft_connection_auth_observation);
Datum
pg_raft_connection_auth_observation(PG_FUNCTION_ARGS)
{
    const char *authn = MyClientConnectionInfo.authn_id;
    const char *method = NULL;
    const char *session_role = GetUserNameFromId(GetSessionUserId(), false);
    const char *current_role = GetUserNameFromId(GetUserId(), false);
    bool client = MyProcPort != NULL && MyBackendType == B_BACKEND;
    bool scram = false;
    bool role_match = false;
    bool ssl = false;
    bool peer_cert = false;
    StringInfoData out;

    /* auth_method is deliberately ignored when authn_id is NULL: PostgreSQL
     * marks it undefined for trust and other unauthenticated connections. */
    if (client && authn != NULL)
    {
        method = hba_authname(MyClientConnectionInfo.auth_method);
        scram = MyClientConnectionInfo.auth_method == uaSCRAM;
        role_match = strcmp(authn, session_role) == 0;
    }
    if (client)
    {
        ssl = MyProcPort->ssl_in_use;
        peer_cert = MyProcPort->ssl_in_use && MyProcPort->peer_cert_valid;
    }
    initStringInfo(&out);
    appendStringInfoString(&out, "{\"state\":\"connection_observed\",\"session_role\":");
    escape_json(&out, session_role);
    appendStringInfoString(&out, ",\"current_role\":");
    escape_json(&out, current_role);
    appendStringInfoString(&out, ",\"authentication_method\":");
    if (method != NULL) escape_json(&out, method); else appendStringInfoString(&out, "null");
    appendStringInfoString(&out, ",\"authenticated_identity\":");
    if (client && authn != NULL) escape_json(&out, authn); else appendStringInfoString(&out, "null");
    appendStringInfo(&out,
                     ",\"client_connection\":%s,\"authenticated\":%s,\"scram_hba\":%s,"
                     "\"identity_matches_session_role\":%s,\"tls\":%s,\"peer_certificate_verified\":%s,"
                     "\"current_authorization_proven\":false}",
                     client ? "true" : "false", client && authn != NULL ? "true" : "false",
                     scram ? "true" : "false", role_match ? "true" : "false",
                     ssl ? "true" : "false", peer_cert ? "true" : "false");
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(out.data)));
}
