#ifndef SHARD_WRITER_LEASE_H
#define SHARD_WRITER_LEASE_H

#include "postgres.h"
#include "access/xlogdefs.h"
#include "storage/relfilelocator.h"
#include "utils/uuid.h"

/* Authority must already hold a non-revocable node/group scope and have
 * reconciled exact RDL, IGC/FGI, checkpoint and physical segments before
 * pin is called. pin/held/unpin are backend-local and must not wait or use
 * SPI: callers may already hold PartWALCtl. pin must release any partially
 * acquired scope on false or ERROR; unpin must never ERROR. Process
 * death requires the next pin to repeat durable reconciliation before
 * issuing a new token. */
typedef struct ShardWriterAuthorityV2
{
    uint32 version;
    uint32 bytes;
    bool (*pin)(Oid shard, RelFileNumber file, pg_uuid_t *request,
                uint64 *epoch, uint64 *verified_plsn);
    bool (*held)(Oid shard, RelFileNumber file, const pg_uuid_t *request,
                 uint64 epoch, uint64 verified_plsn);
    void (*unpin)(Oid shard, RelFileNumber file, const pg_uuid_t *request,
                  uint64 epoch, uint64 verified_plsn);
    /* Called only outside PartWALCtl/group locks. It must reconcile and sync
     * every outstanding IGC/FGI/RDL record, atomically transfer the pin to
     * the returned token, and preserve the old pin on false or ERROR. */
    bool (*recover)(Oid shard, RelFileNumber file, const pg_uuid_t *request, uint64 old_epoch,
                    uint64 old_plsn, uint64 *new_epoch, uint64 *new_plsn,
                    XLogRecPtr *new_wal_lsn);
} ShardWriterAuthorityV2;

typedef struct ShardWriterLease ShardWriterLease;
extern ShardWriterLease *ShardWriterLeaseAcquire(Oid shard, RelFileNumber file);
extern bool ShardWriterLeaseHeld(const ShardWriterLease *lease);
extern void ShardWriterLeaseBind(ShardWriterLease *lease, void *writer);
extern void *ShardWriterLeaseFindWriter(Oid shard, RelFileNumber file,
                                        const pg_uuid_t *request);
extern void ShardWriterLeaseTouch(ShardWriterLease *lease);
extern uint64 ShardWriterLeaseVerifiedPlsn(const ShardWriterLease *lease);
extern void ShardWriterLeasePoison(ShardWriterLease *lease);
extern bool ShardWriterLeaseRecover(ShardWriterLease *lease, uint64 *plsn,
                                    XLogRecPtr *wal_lsn);
extern bool ShardWriterLeaseRelease(ShardWriterLease *lease);
/* Discard only volatile ownership after error. Durable RDL/ingress and
 * physical files remain for mandatory reconciliation before another writer. */
extern void ShardWriterLeaseForget(ShardWriterLease *lease);
extern void ShardWriterLeaseInit(void);

#endif
