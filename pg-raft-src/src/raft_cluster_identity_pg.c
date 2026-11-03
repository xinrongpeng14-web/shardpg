#include "pg_raft.h"
#include "raft_cluster_identity.h"

#include "access/xlog.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "utils/builtins.h"

PG_FUNCTION_INFO_V1(pg_raft_cluster_uuid);
PG_FUNCTION_INFO_V1(pg_raft_bootstrap_voters_sql);

static bool
read_identity(unsigned char uuid[16], uint32 voters[RCI_MAX_BOOTSTRAP_VOTERS],
              uint32 *n_voters)
{
    static int checked_pid;
    static int checked_node;
    static uint64 checked_sid;
    uint64 sid;
    int rc;

    if (DataDir == NULL || pg_raft_node_id <= 0 || pg_raft_node_id >= 65535)
        return false;
    sid=GetSystemIdentifier();
    if (checked_pid == MyProcPid && checked_node == pg_raft_node_id &&
        checked_sid == sid)
        rc=rci_read_nosync(DataDir,sid,(uint32)pg_raft_node_id,
                           uuid,voters,n_voters);
    else
        rc=rci_read(DataDir,sid,(uint32)pg_raft_node_id,
                    uuid,voters,n_voters);
    if (rc != 0)
    {
        checked_pid=0;
        return false;
    }
    checked_pid=MyProcPid;
    checked_node=pg_raft_node_id;
    checked_sid=sid;
    return true;
}

bool
pg_raft_cluster_bootstrap(unsigned char uuid[16], int out[32], int *n_voters)
{
    uint32 voters[RCI_MAX_BOOTSTRAP_VOTERS], count, i;
    if (uuid == NULL || out == NULL || n_voters == NULL ||
        !read_identity(uuid,voters,&count))
        return false;
    for (i=0; i<count; i++) out[i]=(int)voters[i];
    *n_voters=(int)count;
    return true;
}

bool
pg_raft_cluster_identity(unsigned char out[16])
{
    int voters[RCI_SUPPORTED_BOOTSTRAP_VOTERS], n_voters;
    return pg_raft_cluster_bootstrap(out,voters,&n_voters);
}

bool
pg_raft_bootstrap_voters(int *out, int *n_voters)
{
    unsigned char uuid[16];
    return pg_raft_cluster_bootstrap(uuid,out,n_voters);
}

bool
pg_raft_group_generation(int64 group_id, uint64 *out)
{
    if (group_id < 0 || out == NULL)
        return false;
    *out = (uint64) group_id + 1;
    return true;
}

Datum
pg_raft_cluster_uuid(PG_FUNCTION_ARGS)
{
    unsigned char uuid[16];
    char text[37];

    if (!pg_raft_cluster_identity(uuid))
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: local cluster identity is missing, damaged, or belongs to another node"),
                 errhint("Stop this node; verify its PostgreSQL system identifier and Raft node number. Never create a new identity in existing PGDATA.")));
    rci_format_uuid(uuid,text);
    PG_RETURN_TEXT_P(cstring_to_text(text));
}

Datum
pg_raft_bootstrap_voters_sql(PG_FUNCTION_ARGS)
{
    StringInfoData text;
    int voters[RCI_MAX_BOOTSTRAP_VOTERS], n_voters, i;

    if (!pg_raft_bootstrap_voters(voters,&n_voters))
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: local bootstrap voter certificate is missing, damaged, or foreign"),
                 errhint("Use the common genesis voter list during explicit node initialization. Do not infer voters from pg_raft.peers.")));
    initStringInfo(&text);
    for (i=0; i<n_voters; i++)
    {
        if (i) appendStringInfoChar(&text,',');
        appendStringInfo(&text,"%d",voters[i]);
    }
    PG_RETURN_TEXT_P(cstring_to_text(text.data));
}
