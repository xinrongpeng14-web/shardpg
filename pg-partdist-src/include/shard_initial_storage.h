#ifndef SHARD_INITIAL_STORAGE_H
#define SHARD_INITIAL_STORAGE_H

#include "postgres.h"
#include "shard_managed_database_protocol.h"

/* Native Raft bootstrap supplies this only after verifying the committed
 * allocation, complete node history, committed catalog inputs and exclusive
 * relation/storage fences. There is no SQL constructor for this authority.
 * allow_create is restricted to a group absent from trusted RLI history and
 * from all consensus files/slots; a missing historical directory is an error. */
typedef struct ShardInitialStorageAuthorizationV1
{
    uint32 version, bytes;
    ShardManagedDatabaseProofV1 database;
    uint64 group_id, generation, allocation_index, allocation_term;
    pg_uuid_t allocation;
    Oid relation, relfilenumber;
    bool allow_create;
} ShardInitialStorageAuthorizationV1;

typedef bool (*ShardInitialStorageProviderV1)(const ShardInitialStorageAuthorizationV1 *);

#endif
