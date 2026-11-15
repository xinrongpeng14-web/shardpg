#include "postgres.h"

#include "storage/lock.h"
#include "miscadmin.h"
#include "access/xact.h"
#include "fmgr.h"

#include "shard_storage_guard.h"

#define SHARD_STORAGE_MAX_FENCES 1024
typedef struct StorageFenceEntry
{
    Oid shard;
    SubTransactionId subid;
} StorageFenceEntry;
static StorageFenceEntry fences[SHARD_STORAGE_MAX_FENCES];

static void
shard_storage_xact(XactEvent event, void *arg)
{
    if (event == XACT_EVENT_ABORT || event == XACT_EVENT_COMMIT ||
        event == XACT_EVENT_PREPARE || event == XACT_EVENT_PARALLEL_ABORT ||
        event == XACT_EVENT_PARALLEL_COMMIT)
        memset(fences, 0, sizeof(fences));
}

static void
shard_storage_subxact(SubXactEvent event, SubTransactionId subid,
                      SubTransactionId parent, void *arg)
{
    int i;
    for (i = 0; i < SHARD_STORAGE_MAX_FENCES; i++)
        if (fences[i].subid == subid)
        {
            if (event == SUBXACT_EVENT_ABORT_SUB)
                memset(&fences[i], 0, sizeof(fences[i]));
            else if (event == SUBXACT_EVENT_COMMIT_SUB)
                fences[i].subid = parent;
        }
}

void
ShardStorageGuardInit(void)
{
    void **try_slot = find_rendezvous_variable("partdist_shard_storage_try_fence_v1");
    void **held_slot = find_rendezvous_variable("partdist_shard_storage_fence_held_v1");
    *try_slot = (void *) ShardStorageTryTransactionWriteLock;
    *held_slot = (void *) ShardStorageTransactionWriteHeld;
    RegisterXactCallback(shard_storage_xact, NULL);
    RegisterSubXactCallback(shard_storage_subxact, NULL);
}

bool
ShardStorageTransactionWriteHeld(Oid shard)
{
    int i;
    if (!OidIsValid(shard))
        return false;
    for (i = 0; i < SHARD_STORAGE_MAX_FENCES; i++)
        if (fences[i].shard == shard)
            return true;
    return false;
}

/* A zero database field makes this node-wide: pg_parwal is keyed by shard OID,
 * not database. Ordinary SQL advisory locks use the actual database OID. */
static void
shard_storage_locktag(LOCKTAG *tag, Oid shard)
{
    SET_LOCKTAG_ADVISORY(*tag, 0, UINT32_C(0x53485047), shard,
                         UINT16_C(0x5354));
}

/* Transaction lock: released by PostgreSQL on commit, abort or backend exit. */
bool
ShardStorageTryCreateLock(Oid shard)
{
    LOCKTAG tag;
    if (!OidIsValid(shard) || !IsTransactionState())
        return false;
    shard_storage_locktag(&tag, shard);
    return LockAcquire(&tag, ExclusiveLock, false, true) != LOCKACQUIRE_NOT_AVAIL;
}

/* Use when verification and publication span multiple calls in one PG
 * transaction. Transaction/subtransaction cleanup is managed by PostgreSQL. */
bool
ShardStorageTryTransactionWriteLock(Oid shard)
{
    LOCKTAG tag;
    SubTransactionId subid;
    int i, free_slot = -1;
    LockAcquireResult result;
    if (!OidIsValid(shard) || !IsTransactionState())
        return false;
    subid = GetCurrentSubTransactionId();
    for (i = 0; i < SHARD_STORAGE_MAX_FENCES; i++)
    {
        if (fences[i].shard == shard && fences[i].subid == subid)
            return true;
        if (!OidIsValid(fences[i].shard) && free_slot < 0)
            free_slot = i;
    }
    if (free_slot < 0)
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                        errmsg("too many shard storage transaction fences")));
    shard_storage_locktag(&tag, shard);
    result = LockAcquire(&tag, ShareLock, false, true);
    if (result == LOCKACQUIRE_NOT_AVAIL)
        return false;
    fences[free_slot].shard = shard;
    fences[free_slot].subid = subid;
    return true;
}

/* Session locks also work in background workers without a transaction. Every
 * successful acquisition must be released in PG_FINALLY after the full I/O. */
bool
ShardStorageTryWriteLock(Oid shard)
{
    LOCKTAG tag;
    volatile LockAcquireResult result = LOCKACQUIRE_NOT_AVAIL;
    if (!OidIsValid(shard))
        return false;
    shard_storage_locktag(&tag, shard);
    /* PG16's nonwaiting advisory path grants locally without a later
     * interrupt check or WAL operation. Defer cancellation until our caller
     * can install its PG_FINALLY; do not release any preexisting nested lock
     * when acquisition fails before granting this new level. */
    HOLD_INTERRUPTS();
    PG_TRY();
    {
        result = LockAcquire(&tag, ShareLock, true, true);
    }
    PG_FINALLY();
    {
        RESUME_INTERRUPTS();
    }
    PG_END_TRY();
    return result != LOCKACQUIRE_NOT_AVAIL;
}

bool
ShardStorageReleaseWriteLock(Oid shard)
{
    LOCKTAG tag;
    shard_storage_locktag(&tag, shard);
    return LockRelease(&tag, ShareLock, true);
}
