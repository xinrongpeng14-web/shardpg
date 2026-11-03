/* Node-wide history is independent of per-group hardstate/seen files.
 * No runtime path creates the history. pg_raft_initdb creates it only after
 * its own successful initdb of a previously nonexistent directory.
 * A whole PGDATA clone/rollback is outside the local detection boundary.
 */
#include "pg_raft.h"
#include "raft_seen_index.h"
#include "access/xlog.h"
#include "miscadmin.h"
#include "storage/fd.h"
#include "storage/lwlock.h"
#include <errno.h>

int
pg_raft_history_status(int64 group_id)
{
    LWLock *lock = &GetNamedLWLockTranche("pg_raft_history")[0].lock;
    unsigned char incarnation[16];
    uint64 sid = GetSystemIdentifier();
    RaftSeenIndex *volatile history = NULL;
    volatile int result = -1;
    int i;

    if (group_id <= 0 || !enableFsync || pg_raft_node_id <= 0 ||
        pg_raft_node_id >= PG_UINT16_MAX)
        return -1;
    for (i = 0; i < 8; i++)
    {
        incarnation[i] = (unsigned char) (sid >> (8 * i));
        incarnation[8 + i] =
            (unsigned char) ((uint64) pg_raft_node_id >> (8 * i));
    }
    LWLockAcquire(lock, LW_EXCLUSIVE);
    PG_TRY();
    {
        history = rsi_open(DataDir, sid, incarnation, 0);
        if (history != NULL)
            result = rsi_contains(history, (uint64) group_id);
    }
    PG_FINALLY();
    {
        rsi_close(history);
        LWLockRelease(lock);
    }
    PG_END_TRY();
    return result;
}

bool
pg_raft_history_check(int64 group_id, bool new_group, bool hardstate_exists)
{
    LWLock *lock = &GetNamedLWLockTranche("pg_raft_history")[0].lock;
    unsigned char incarnation[16];
    uint64 sid = GetSystemIdentifier();
    RaftSeenIndex *volatile history = NULL;
    volatile bool ok = false;
    int i;

    if (!enableFsync)
    {
        elog(WARNING, "pg_raft: fsync must be enabled before this node participates in consensus");
        return false;
    }

    /* A new initdb has a new PostgreSQL system identifier. Bind the local
     * node number too, so changing pg_raft.node_id cannot adopt its history. */
    for (i = 0; i < 8; i++)
    {
        incarnation[i] = (unsigned char) (sid >> (8 * i));
        incarnation[8 + i] = (unsigned char) ((uint64) pg_raft_node_id >> (8 * i));
    }
    LWLockAcquire(lock, LW_EXCLUSIVE);
    PG_TRY();
    {
        int known;

        history = rsi_open(DataDir, sid, incarnation, 0);
        if (history == NULL)
            ereport(WARNING,
                    (errmsg("pg_raft: node history is missing, damaged, or belongs to another node: %m"),
                     errhint("Do not recreate an empty history in an existing PGDATA. A new node must be initialized with pg_raft_initdb; legacy data requires verified offline migration.")));
        else if ((known = rsi_contains(history, (uint64) group_id)) < 0)
            elog(WARNING, "pg_raft: cannot validate history of group %lld: %m", (long long) group_id);
        else if (known)
        {
            ok = hardstate_exists;
            if (!ok)
                elog(WARNING, "pg_raft: historical group %lld has lost hardstate; empty reinitialization refused",
                     (long long) group_id);
        }
        else if (new_group && !hardstate_exists)
        {
            ok = rsi_record(history, (uint64) group_id) == 0;
            if (!ok)
                elog(WARNING, "pg_raft: cannot durably register new group %lld: %m", (long long) group_id);
        }
        else
            elog(WARNING, "pg_raft: group %lld has no trusted local history; implicit adoption refused",
                 (long long) group_id);
    }
    PG_FINALLY();
    {
        rsi_close(history);
        LWLockRelease(lock);
    }
    PG_END_TRY();
    return ok;
}

/* Only the explicit allocation-proven bootstrap calls this while its local
 * incarnation is durably STAGING. A staged replica cannot vote or append as
 * leader, so an interrupted first creation may find its group ID recorded
 * but its empty hardstate not yet written. This does not authorize generic
 * hardstate recreation: normal restart still uses pg_raft_history_check and
 * rejects a missing historical file. */
bool
pg_raft_history_prepare_staged(int64 group_id)
{
    LWLock *lock = &GetNamedLWLockTranche("pg_raft_history")[0].lock;
    unsigned char incarnation[16];
    uint64 sid = GetSystemIdentifier();
    RaftSeenIndex *volatile history = NULL;
    volatile bool ok = false;
    int i;

    if (group_id <= 0 || !enableFsync || pg_raft_node_id <= 0 ||
        pg_raft_node_id >= PG_UINT16_MAX)
        return false;
    for (i = 0; i < 8; i++)
    {
        incarnation[i] = (unsigned char) (sid >> (8 * i));
        incarnation[8 + i] =
            (unsigned char) ((uint64) pg_raft_node_id >> (8 * i));
    }
    LWLockAcquire(lock, LW_EXCLUSIVE);
    PG_TRY();
    {
        int known;

        history = rsi_open(DataDir, sid, incarnation, 0);
        if (history != NULL &&
            (known = rsi_contains(history, (uint64) group_id)) >= 0)
            ok = known || rsi_record(history, (uint64) group_id) == 0;
    }
    PG_FINALLY();
    {
        rsi_close(history);
        LWLockRelease(lock);
    }
    PG_END_TRY();
    if (!ok)
        elog(WARNING, "pg_raft: cannot prepare staged history for group %lld: %m",
             (long long) group_id);
    return ok;
}
