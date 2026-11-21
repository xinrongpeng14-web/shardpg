#include "postgres.h"

#include "access/xact.h"
#include "access/xlog.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/lock.h"

#include "demux_worker.h"
#include "shard_recovery_fence.h"

/* Fixed node-wide namespace, distinct from per-shard storage/fileset locks. */
#define RECOVERY_FENCE_MAX_SUBXACTS 1024
static SubTransactionId transaction_fences[RECOVERY_FENCE_MAX_SUBXACTS];
static bool exclusive_held;
static ShardManagedDatabaseProofV1 exclusive_binding;
static int session_depth;

static void
recovery_fence_tag(LOCKTAG *tag)
{
    SET_LOCKTAG_ADVISORY(*tag, 0, UINT32_C(0x53485047),
                         UINT32_C(0x52454356), UINT16_C(0x4e47));
}

static bool
recovery_gate_ready(void)
{
    bool ready;
    if (DemuxState == NULL || DemuxState->lock == NULL)
        return false;
    LWLockAcquire(DemuxState->lock, LW_SHARED);
    ready = DemuxState->node_recovery_ready;
    LWLockRelease(DemuxState->lock);
    return ready;
}

bool
ShardRecoveryTransactionHeld(void)
{
    int i;
    for (i = 0; i < RECOVERY_FENCE_MAX_SUBXACTS; ++i)
        if (transaction_fences[i] != InvalidSubTransactionId)
            return true;
    return false;
}

bool
ShardRecoveryTryEnterTransaction(void)
{
    LOCKTAG tag;
    SubTransactionId subid;
    LockAcquireResult result;
    int i, free_slot = -1;

    if (!IsTransactionState() || exclusive_held || session_depth != 0)
        return false;
    /* A parent transaction's lease remains valid in its children.  This is
     * also how already-admitted work can finish while recovery drains it. */
    if (ShardRecoveryTransactionHeld())
        return true;
    subid = GetCurrentSubTransactionId();
    for (i = 0; i < RECOVERY_FENCE_MAX_SUBXACTS; ++i)
    {
        if (transaction_fences[i] == subid)
            return true;
        if (transaction_fences[i] == InvalidSubTransactionId && free_slot < 0)
            free_slot = i;
    }
    if (free_slot < 0 || !recovery_gate_ready())
        return false;
    recovery_fence_tag(&tag);
    result = LockAcquire(&tag, ShareLock, false, true);
    if (result == LOCKACQUIRE_NOT_AVAIL)
        return false;
    /* Closing the gate may race the first observation. The shared lock now
     * excludes a recovery mutation; a closed gate is never newly entered. */
    if (!recovery_gate_ready())
    {
        (void) LockRelease(&tag, ShareLock, false);
        return false;
    }
    transaction_fences[free_slot] = subid;
    return true;
}

bool
ShardRecoveryTryEnterSession(void)
{
    LOCKTAG tag;
    volatile LockAcquireResult result = LOCKACQUIRE_NOT_AVAIL;
    volatile bool keep = false;

    /* Avoid mixing session and transaction owners on a prepared lock tag. */
    if (IsTransactionState() || exclusive_held || ShardRecoveryTransactionHeld() ||
        session_depth == INT_MAX || !recovery_gate_ready())
        return false;
    recovery_fence_tag(&tag);
    HOLD_INTERRUPTS();
    PG_TRY();
    {
        result = LockAcquire(&tag, ShareLock, true, true);
        if (result != LOCKACQUIRE_NOT_AVAIL)
        {
            if (recovery_gate_ready())
            {
                ++session_depth;
                keep = true;
            }
            else
                (void) LockRelease(&tag, ShareLock, true);
        }
    }
    PG_CATCH();
    {
        if (result != LOCKACQUIRE_NOT_AVAIL && !keep)
            (void) LockRelease(&tag, ShareLock, true);
        RESUME_INTERRUPTS();
        PG_RE_THROW();
    }
    PG_END_TRY();
    RESUME_INTERRUPTS();
    return keep;
}

bool
ShardRecoveryExclusiveHeld(const ShardManagedDatabaseProofV1 *binding)
{
    typedef bool (*VerifyScope)(const ShardManagedDatabaseProofV1 *);
    void **slot = find_rendezvous_variable("partdist_verified_node_recovery_scope_v1");
    const ShardManagedDatabaseProofV1 *held = &exclusive_binding;

    if (!exclusive_held || binding == NULL || *slot == NULL ||
        memcmp(&binding->request, &held->request, sizeof(binding->request)) != 0 ||
        memcmp(&binding->cluster, &held->cluster, sizeof(binding->cluster)) != 0 ||
        memcmp(&binding->database, &held->database, sizeof(binding->database)) != 0 ||
        memcmp(&binding->node_incarnation, &held->node_incarnation, sizeof(binding->node_incarnation)) != 0 ||
        binding->database_oid != held->database_oid || binding->node_id != held->node_id ||
        binding->system_identifier != held->system_identifier ||
        binding->control_index != held->control_index || binding->control_term != held->control_term)
        return false;
    return ((VerifyScope) *slot)(binding);
}

bool
ShardRecoveryLeaveSession(void)
{
    LOCKTAG tag;
    bool released;
    if (session_depth <= 0)
        return false;
    recovery_fence_tag(&tag);
    released = LockRelease(&tag, ShareLock, true);
    if (released)
        --session_depth;
    return released;
}

bool
ShardRecoveryTryBeginExclusive(const ShardManagedDatabaseProofV1 *binding)
{
    typedef bool (*VerifyScope)(const ShardManagedDatabaseProofV1 *);
    void **slot = find_rendezvous_variable("partdist_verified_node_recovery_scope_v1");
    LOCKTAG tag;
    volatile LockAcquireResult result = LOCKACQUIRE_NOT_AVAIL;
    volatile bool keep = false;

    if (binding == NULL || *slot == NULL || exclusive_held || session_depth != 0 ||
        ShardRecoveryTransactionHeld() || DemuxState == NULL ||
        DemuxState->lock == NULL || binding->database_oid != MyDatabaseId ||
        binding->system_identifier != GetSystemIdentifier() ||
        !((VerifyScope) *slot)(binding))
        return false;
    /* Closing first excludes new managed entrants. Existing shared holders
     * may finish, including prepared transactions; no recovery mutation may
     * start until the conditional exclusive acquisition succeeds. */
    LWLockAcquire(DemuxState->lock, LW_EXCLUSIVE);
    DemuxState->node_recovery_ready = false;
    LWLockRelease(DemuxState->lock);
    recovery_fence_tag(&tag);
    HOLD_INTERRUPTS();
    PG_TRY();
    {
        result = LockAcquire(&tag, ExclusiveLock, true, true);
        if (result != LOCKACQUIRE_NOT_AVAIL && ((VerifyScope) *slot)(binding))
        {
            exclusive_binding = *binding;
            exclusive_held = true;
            keep = true;
        }
        else if (result != LOCKACQUIRE_NOT_AVAIL)
            (void) LockRelease(&tag, ExclusiveLock, true);
    }
    PG_CATCH();
    {
        if (result != LOCKACQUIRE_NOT_AVAIL && !keep)
            (void) LockRelease(&tag, ExclusiveLock, true);
        RESUME_INTERRUPTS();
        PG_RE_THROW();
    }
    PG_END_TRY();
    RESUME_INTERRUPTS();
    return keep;
}

bool
ShardRecoveryEndExclusive(void)
{
    LOCKTAG tag;
    bool released;
    if (!exclusive_held)
        return false;
    recovery_fence_tag(&tag);
    released = LockRelease(&tag, ExclusiveLock, true);
    if (released)
    {
        exclusive_held = false;
        memset(&exclusive_binding, 0, sizeof(exclusive_binding));
    }
    return released;
}

static void
recovery_fence_xact(XactEvent event, void *arg)
{
    if (event == XACT_EVENT_ABORT || event == XACT_EVENT_COMMIT ||
        event == XACT_EVENT_PREPARE || event == XACT_EVENT_PARALLEL_ABORT ||
        event == XACT_EVENT_PARALLEL_COMMIT)
        memset(transaction_fences, 0, sizeof(transaction_fences));
}

static void
recovery_fence_subxact(SubXactEvent event, SubTransactionId subid,
                       SubTransactionId parent, void *arg)
{
    int i;
    for (i = 0; i < RECOVERY_FENCE_MAX_SUBXACTS; ++i)
        if (transaction_fences[i] == subid)
        {
            if (event == SUBXACT_EVENT_ABORT_SUB)
                transaction_fences[i] = InvalidSubTransactionId;
            else if (event == SUBXACT_EVENT_COMMIT_SUB)
                transaction_fences[i] = parent;
        }
}

void
ShardRecoveryFenceInit(void)
{
    *find_rendezvous_variable("partdist_node_recovery_ready_v1") = (void *)recovery_gate_ready;
    *find_rendezvous_variable("partdist_recovery_try_transaction_v1") =
        (void *) ShardRecoveryTryEnterTransaction;
    *find_rendezvous_variable("partdist_recovery_transaction_held_v1") =
        (void *) ShardRecoveryTransactionHeld;
    *find_rendezvous_variable("partdist_recovery_try_session_v1") =
        (void *) ShardRecoveryTryEnterSession;
    *find_rendezvous_variable("partdist_recovery_leave_session_v1") =
        (void *) ShardRecoveryLeaveSession;
    *find_rendezvous_variable("partdist_recovery_exclusive_held_v1") =
        (void *) ShardRecoveryExclusiveHeld;
    *find_rendezvous_variable("partdist_recovery_try_exclusive_v1") =
        (void *) ShardRecoveryTryBeginExclusive;
    *find_rendezvous_variable("partdist_recovery_end_exclusive_v1") =
        (void *) ShardRecoveryEndExclusive;
    RegisterXactCallback(recovery_fence_xact, NULL);
    RegisterSubXactCallback(recovery_fence_subxact, NULL);
}
