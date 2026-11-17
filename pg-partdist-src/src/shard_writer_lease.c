#include "postgres.h"

#include "access/xact.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/lock.h"
#include "utils/memutils.h"

#include "shard_writer_lease.h"
#include "partition_wal_writer.h"

#define WRITER_LEASE_MAX_SUBXACTS 64
struct ShardWriterLease
{
    Oid shard;
    RelFileNumber file;
    pg_uuid_t request;
    uint64 epoch;
    uint64 verified_plsn;
    const ShardWriterAuthorityV2 *authority;
    bool poisoned;
    void *writer;
    SubTransactionId touched[WRITER_LEASE_MAX_SUBXACTS];
    struct ShardWriterLease *next;
};

static ShardWriterLease *active_leases;

static void
writer_lease_tag(LOCKTAG *tag, Oid shard)
{
    SET_LOCKTAG_ADVISORY(*tag, 0, UINT32_C(0x53485047), shard, UINT16_C(0x574c));
}

ShardWriterLease *
ShardWriterLeaseAcquire(Oid shard, RelFileNumber file)
{
    void **slot = find_rendezvous_variable("partdist_verified_writer_authority_v2");
    const ShardWriterAuthorityV2 *authority = *slot;
    ShardWriterLease *lease, *item;
    LOCKTAG tag;
    volatile uint64 epoch = 0, plsn = 0;
    uint64 pin_epoch = 0, pin_plsn = 0;
    pg_uuid_t pin_request = {{0}};
    const pg_uuid_t zero_request = {{0}};
    volatile bool pinned = false, locked = false, registered = false, interrupts_held = false;

    if (!OidIsValid(shard) || authority == NULL || authority->version != 2 ||
        authority->bytes != sizeof(*authority) || !authority->pin ||
        !authority->held || !authority->unpin || !authority->recover)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("verified writer authority is unavailable for partition %u", shard),
                        errhint("Resume its original node/group recovery and durable log reconciliation.")));
    for (item = active_leases; item != NULL; item = item->next)
        if (item->shard == shard)
            ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                            errmsg("this backend already owns a writer for partition %u", shard),
                            errhint("Finish or recover the existing writer before retrying.")));
    lease = MemoryContextAllocZero(TopMemoryContext, sizeof(*lease));
    writer_lease_tag(&tag, shard);
    PG_TRY();
    {
        HOLD_INTERRUPTS();
        interrupts_held = true;
        if (!authority->pin(shard, file, &pin_request, &pin_epoch, &pin_plsn))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("partition %u has no current verified writer scope", shard)));
        pinned = true;
        lease->request = pin_request;
        epoch = pin_epoch;
        plsn = pin_plsn;
        if (epoch == 0 || memcmp(&pin_request, &zero_request, sizeof(pin_request)) == 0)
            ereport(ERROR, (errmsg("partition %u writer authority supplied an invalid epoch", shard)));
        if (LockAcquire(&tag, ExclusiveLock, true, true) == LOCKACQUIRE_NOT_AVAIL)
            ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                            errmsg("another writer owns partition %u", shard),
                            errhint("Retry the same request after the current writer completes.")));
        locked = true;
        interrupts_held = false;
        RESUME_INTERRUPTS();
        if (!authority->held(shard, file, &pin_request, epoch, plsn))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("partition %u writer authority changed during acquisition", shard)));
        lease->shard = shard;
        lease->file = file;
        lease->request = pin_request;
        lease->epoch = epoch;
        lease->verified_plsn = plsn;
        lease->authority = authority;
        lease->next = active_leases;
        active_leases = lease;
        registered = true;
        ShardWriterLeaseTouch(lease);
    }
    PG_CATCH();
    {
        if (registered)
            active_leases = lease->next;
        if (locked) (void) LockRelease(&tag, ExclusiveLock, true);
        if (interrupts_held) RESUME_INTERRUPTS();
        if (pinned) authority->unpin(shard, file, &lease->request, epoch, plsn);
        pfree(lease);
        PG_RE_THROW();
    }
    PG_END_TRY();
    return lease;
}

bool
ShardWriterLeaseHeld(const ShardWriterLease *lease)
{
    void **slot = find_rendezvous_variable("partdist_verified_writer_authority_v2");
    const ShardWriterLease *item;
    if (!lease || lease->poisoned || *slot != lease->authority)
        return false;
    for (item = active_leases; item != NULL && item != lease; item = item->next)
        ;
    return item != NULL && lease->authority->held(lease->shard, lease->file, &lease->request,
                                                  lease->epoch, lease->verified_plsn);
}

void
ShardWriterLeaseBind(ShardWriterLease *lease, void *writer)
{
    if (!lease || !writer || lease->writer || !ShardWriterLeaseHeld(lease))
        ereport(ERROR, (errmsg("cannot bind writer to its verified lease")));
    lease->writer = writer;
}

void *
ShardWriterLeaseFindWriter(Oid shard, RelFileNumber file, const pg_uuid_t *request)
{
    ShardWriterLease *item;
    if (!request) return NULL;
    for (item = active_leases; item != NULL; item = item->next)
        if (item->shard == shard && item->file == file &&
            memcmp(&item->request, request, sizeof(*request)) == 0)
            return item->writer;
    return NULL;
}

uint64
ShardWriterLeaseVerifiedPlsn(const ShardWriterLease *lease)
{
    return lease ? lease->verified_plsn : 0;
}

void
ShardWriterLeaseTouch(ShardWriterLease *lease)
{
    SubTransactionId current;
    int i, free_slot = -1;
    if (!lease || !ShardWriterLeaseHeld(lease))
        ereport(ERROR, (errmsg("cannot use an unverified or poisoned writer lease")));
    if (!IsTransactionState())
        return;
    current = GetCurrentSubTransactionId();
    for (i = 0; i < WRITER_LEASE_MAX_SUBXACTS; i++)
    {
        if (lease->touched[i] == current)
            return;
        if (lease->touched[i] == InvalidSubTransactionId && free_slot < 0)
            free_slot = i;
    }
    if (free_slot < 0)
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                        errmsg("writer lease has too many active subtransactions")));
    lease->touched[free_slot] = current;
}

void
ShardWriterLeasePoison(ShardWriterLease *lease)
{
    if (lease) lease->poisoned = true;
}

bool
ShardWriterLeaseRecover(ShardWriterLease *lease, uint64 *plsn, XLogRecPtr *wal_lsn)
{
    void **slot = find_rendezvous_variable("partdist_verified_writer_authority_v2");
    uint64 epoch = 0, recovered = 0;
    XLogRecPtr wal = InvalidXLogRecPtr;

    if (!lease || !lease->poisoned || !plsn || !wal_lsn || *slot != lease->authority ||
        !IsTransactionState())
        return false;
    if (!lease->authority->recover(lease->shard, lease->file, &lease->request, lease->epoch,
                                   lease->verified_plsn, &epoch, &recovered, &wal) ||
        epoch == 0 || !lease->authority->held(lease->shard, lease->file, &lease->request, epoch, recovered))
        return false;
    lease->epoch = epoch;
    lease->verified_plsn = recovered;
    lease->poisoned = false;
    *plsn = recovered;
    *wal_lsn = wal;
    return true;
}

bool
ShardWriterLeaseRelease(ShardWriterLease *lease)
{
    ShardWriterLease **entry;
    LOCKTAG tag;
    if (!lease || lease->poisoned)
        return false;
    for (entry = &active_leases; *entry != NULL && *entry != lease; entry = &(*entry)->next)
        ;
    if (*entry == NULL)
        return false;
    writer_lease_tag(&tag, lease->shard);
    HOLD_INTERRUPTS();
    if (!LockRelease(&tag, ExclusiveLock, true))
    {
        RESUME_INTERRUPTS();
        return false;
    }
    *entry = lease->next;
    lease->authority->unpin(lease->shard, lease->file, &lease->request, lease->epoch, lease->verified_plsn);
    pfree(lease);
    RESUME_INTERRUPTS();
    return true;
}

static void
writer_lease_discard(ShardWriterLease *lease)
{
    if (lease->writer) AbandonPartitionWALWriter((PartitionWALWriter *)lease->writer);
    else ShardWriterLeaseForget(lease);
}

void
ShardWriterLeaseForget(ShardWriterLease *lease)
{
    ShardWriterLease **entry;
    LOCKTAG tag;
    if (!lease) return;
    for (entry = &active_leases; *entry && *entry != lease; entry = &(*entry)->next) {}
    if (!*entry) return;
    *entry = lease->next;
    writer_lease_tag(&tag, lease->shard);
    (void)LockRelease(&tag, ExclusiveLock, true);
    lease->authority->unpin(lease->shard, lease->file, &lease->request, lease->epoch, lease->verified_plsn);
    pfree(lease);
}

static void
writer_lease_xact(XactEvent event, void *arg)
{
    ShardWriterLease *item;
    int i;
    if (event == XACT_EVENT_PRE_PREPARE && active_leases != NULL)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("a live partition WAL writer prevents PREPARE"),
                        errhint("Finish and synchronize all writers before preparing the transaction.")));
    if (event == XACT_EVENT_PRE_COMMIT)
        for (item = active_leases; item != NULL; item = item->next)
            for (i = 0; i < WRITER_LEASE_MAX_SUBXACTS; i++)
                if (item->touched[i] != InvalidSubTransactionId)
                    ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                                    errmsg("a live partition WAL writer prevents transaction commit"),
                                    errhint("Synchronize and close every writer before committing.")));
    if (event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT)
        while (active_leases) writer_lease_discard(active_leases);
    if (event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT ||
        event == XACT_EVENT_COMMIT || event == XACT_EVENT_PARALLEL_COMMIT)
        ReleaseAbandonedPartitionWALWriters();
}

static void
writer_lease_subxact(SubXactEvent event, SubTransactionId subid,
                     SubTransactionId parent, void *arg)
{
    ShardWriterLease *item;
    int i;
    if (event == SUBXACT_EVENT_ABORT_SUB)
    {
        ShardWriterLease *next;
        for (item = active_leases; item; item = next)
        {
            next = item->next;
            for (i = 0; i < WRITER_LEASE_MAX_SUBXACTS; i++)
                if (item->touched[i] == subid) { writer_lease_discard(item); break; }
        }
        return;
    }
    for (item = active_leases; item != NULL; item = item->next)
        for (i = 0; i < WRITER_LEASE_MAX_SUBXACTS; i++)
            if (item->touched[i] == subid)
            {
                if (event == SUBXACT_EVENT_ABORT_SUB)
                {
                    item->poisoned = true;
                    item->touched[i] = InvalidSubTransactionId;
                }
                else if (event == SUBXACT_EVENT_COMMIT_SUB)
                {
                    int j;
                    bool parent_exists = false;
                    for (j = 0; j < WRITER_LEASE_MAX_SUBXACTS; j++)
                        if (j != i && item->touched[j] == parent)
                        {
                            parent_exists = true;
                            break;
                        }
                    item->touched[i] = parent_exists ? InvalidSubTransactionId : parent;
                }
            }
}

void
ShardWriterLeaseInit(void)
{
    RegisterXactCallback(writer_lease_xact, NULL);
    RegisterSubXactCallback(writer_lease_subxact, NULL);
}
