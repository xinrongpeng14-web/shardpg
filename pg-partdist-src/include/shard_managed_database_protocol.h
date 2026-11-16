#ifndef SHARD_MANAGED_DATABASE_PROTOCOL_H
#define SHARD_MANAGED_DATABASE_PROTOCOL_H

#include "postgres.h"
#include "utils/uuid.h"

/* Shared rendezvous ABI, also consumed by pg_raft before a worker connects
 * to any database. Keep catalog access out of that provider. A proof selects
 * a database; it does not authorize physical recovery or publish readiness. */
typedef struct ShardManagedDatabaseProofV1
{
    pg_uuid_t request, cluster, database, node_incarnation;
    Oid database_oid;
    uint32 node_id;
    uint64 system_identifier, control_index, control_term;
} ShardManagedDatabaseProofV1;

#endif
