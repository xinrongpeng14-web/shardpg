#ifndef SHARD_EMPTY_RECOVERY_H
#define SHARD_EMPTY_RECOVERY_H

#include "shard_managed_database_protocol.h"
#include "access/xlogdefs.h"

/* A native proof of NEVER owning a data replica, not an empty directory
 * heuristic. begin returns 1 with an exclusive node recovery scope, 0 when
 * data history requires ordinary full recovery, or -1 for unknown authority.
 * held is backend-local/nonblocking; finish rechecks independent history
 * after durable demux progress, and may perform bounded control RPCs. end
 * always releases only this backend's scope and must not throw. Neither
 * metadata-only files nor absence of files can supply this proof. */
typedef struct ShardEmptyRecoveryV1
{
    uint32 version, bytes;
    int (*begin)(const ShardManagedDatabaseProofV1 *);
    bool (*held)(const ShardManagedDatabaseProofV1 *);
    bool (*finish)(const ShardManagedDatabaseProofV1 *, XLogRecPtr);
    void (*end)(void);
} ShardEmptyRecoveryV1;

#endif
