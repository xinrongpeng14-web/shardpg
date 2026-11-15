#ifndef SHARD_STORAGE_GUARD_H
#define SHARD_STORAGE_GUARD_H

#include "postgres.h"

/* All storage users must participate before this guard can authorize worker
 * creation. These conditional locks never wait while holding an LWLock. */
extern bool ShardStorageTryCreateLock(Oid shard);
extern bool ShardStorageTryTransactionWriteLock(Oid shard);
extern bool ShardStorageTransactionWriteHeld(Oid shard);
extern void ShardStorageGuardInit(void);
extern bool ShardStorageTryWriteLock(Oid shard);
extern bool ShardStorageReleaseWriteLock(Oid shard);

#endif
