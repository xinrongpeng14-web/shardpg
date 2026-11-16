#ifndef SHARD_MANAGED_DATABASE_H
#define SHARD_MANAGED_DATABASE_H

#include "postgres.h"
#include "utils/uuid.h"

/* Filled only by a provider that proves the committed control binding and
 * matching local RLI history. Input SQL is never that proof. */
typedef struct ShardManagedDatabaseProofV1
{
    pg_uuid_t request, cluster, database, node_incarnation;
    Oid database_oid;
    uint32 node_id;
    uint64 system_identifier, control_index, control_term;
} ShardManagedDatabaseProofV1;

/* Recovery rendezvous ABI: int (*)(ShardManagedDatabaseProofV1 *).
 * -1 = unknown/corrupt, 0 = independently proven never enabled,
 * 1 = exact authenticated committed binding with every field filled.
 * An absent provider is -1; fileset absence is never proof of state 0. */

/* Citus task rendezvous: int (*)(Oid, ShardManagedDatabaseProofV1 *), named
 * partdist_verified_citus_database_state_v1.  Its 0/1/-1 meanings are as
 * above for the requested database, including its durable database UUID,
 * committed control history and local identity.  Missing provider is -1. */

/* Called from PostgreSQL's database DROP object hook, before file removal.
 * A provider must prove either unrelated identity or a committed retirement
 * and cleanup while preventing concurrent rebinding. */
extern void ShardManagedDatabaseDropGuard(Oid database_oid);
extern void ShardManagedDatabaseInit(void);

#endif
