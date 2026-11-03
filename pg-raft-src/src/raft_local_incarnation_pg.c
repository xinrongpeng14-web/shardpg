#include "postgres.h"

#include "pg_raft.h"
#include "raft_cluster_identity.h"
#include "raft_local_incarnation.h"

#include <errno.h>
#include <string.h>

#include "access/xlog.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/jsonb.h"

PG_FUNCTION_INFO_V1(pg_raft_local_incarnation_status);

/* This is local file evidence, not an admission or voting decision. */
Datum
pg_raft_local_incarnation_status(PG_FUNCTION_ARGS)
{
    int64 group_id = PG_GETARG_INT64(0);
    RliIdentity identity;
    RliRecord record;
    StringInfoData json;
    char cluster_uuid[37];
    char request_uuid[37];
    int found;

    if (group_id <= 0)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("local replica incarnation status requires a positive data group ID"),
                 errhint("The bootstrap control group has a separate immutable identity.")));
    if (DataDir == NULL || pg_raft_node_id <= 0 ||
        pg_raft_node_id >= 65535)
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("local Raft node identity is not configured")));

    memset(&identity, 0, sizeof(identity));
    identity.system_identifier = GetSystemIdentifier();
    identity.node_id = (uint32_t) pg_raft_node_id;
    if (!pg_raft_cluster_identity(identity.cluster_uuid))
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("local Raft cluster identity is missing, damaged, or foreign"),
                 errhint("Stop this node and verify the immutable cluster identity; do not initialize a new identity in existing PGDATA.")));

    found = rli_try_get(DataDir, &identity, (uint64_t) group_id, &record);
    if (found < 0)
    {
        int saved_errno = errno;

        if (saved_errno == EAGAIN)
            ereport(ERROR,
                    (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                     errmsg("local replica incarnation history is being updated"),
                     errhint("Retry this read after the concurrent identity operation finishes; no file repair is indicated by lock contention.")));
        ereport(ERROR,
                (errcode(saved_errno == EILSEQ ? ERRCODE_DATA_CORRUPTED :
                         ERRCODE_IO_ERROR),
                 errmsg("local replica incarnation history cannot be trusted for group %lld: %s",
                        (long long) group_id, strerror(saved_errno)),
                 errhint("Keep this replica out of voting and admission. Check the three local incarnation files and use exact-backup offline repair only when its preconditions are met.")));
    }

    rci_format_uuid(identity.cluster_uuid, cluster_uuid);
    initStringInfo(&json);
    appendStringInfo(&json,
                     "{\"group_id\":%lld,\"node_id\":%u,\"cluster_uuid\":\"%s\",\"system_identifier\":\"%llu\"",
                     (long long) group_id, identity.node_id, cluster_uuid,
                     (unsigned long long) identity.system_identifier);
    if (found == 0)
        appendStringInfoString(&json, ",\"status\":\"never_seen\"}");
    else
    {
        rci_format_uuid(record.request_id, request_uuid);
        appendStringInfo(&json,
                         ",\"status\":\"present\",\"state\":\"%s\",\"group_generation\":%llu,\"local_incarnation\":%llu,\"sequence\":%llu,\"request_id\":\"%s\",\"authorization_group_id\":%llu,\"authorization_index\":%llu,\"authorization_term\":%llu}",
                         record.state == RLI_STATE_ACTIVE ? "active" :
                         record.state == RLI_STATE_STAGING ? "staging" : "retired",
                         (unsigned long long) record.group_generation,
                         (unsigned long long) record.local_incarnation,
                         (unsigned long long) record.sequence, request_uuid,
                         (unsigned long long) record.authorization_group_id,
                         (unsigned long long) record.authorization_index,
                         (unsigned long long) record.authorization_term);
    }
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(json.data)));
}
