#ifndef SHARD_MANAGED_RELATION_H
#define SHARD_MANAGED_RELATION_H

#include "postgres.h"
#include "storage/relfilelocator.h"
#include "utils/uuid.h"

/* Exact identity of one local relation and the control evidence used to
 * classify it.  A negative result is authoritative only if its provider
 * independently proves the ordinary classification and pins that evidence
 * against concurrent activation for the transaction. */
typedef struct ShardManagedRelationProofV1
{
    uint32 version;
    uint32 struct_size;
    pg_uuid_t request;
    pg_uuid_t cluster;
    pg_uuid_t database;
    pg_uuid_t allocation;
    pg_uuid_t node_incarnation;
    Oid database_oid;
    Oid relation_oid;
    Oid shard_oid;
    RelFileLocator locator;
    uint64 citus_shard_id;
    uint64 data_group;
    uint64 group_generation;
    uint64 local_incarnation;
    uint64 system_identifier;
    uint64 control_index;
    uint64 control_term;
    uint64 configuration_index;
    uint64 configuration_term;
    uint64 commit_index;
    uint64 applied_index;
    uint32 node_id;
    uint8 control_digest[32];
    uint8 configuration_digest[32];
    uint8 classification_digest[32];
} ShardManagedRelationProofV1;

/* Rendezvous: partdist_verified_managed_relation_v1.
 * Return -1 for missing, stale or corrupt evidence; 0 only for a proven
 * ordinary relation; 1 only for an exact committed managed relation.
 * A caller first obtains the PG relation lock and resolves a candidate shard,
 * then conditionally takes that shard's registration/storage fences and
 * rechecks the complete proof and current locator. The provider must pin the
 * classification and relevant control/configuration authority for the PG
 * transaction, use nonblocking transition acquisition, and fail closed when
 * it cannot do so.  Absence from a local catalog is never a negative proof. */
/* Caller and provider must both validate version == 1 and struct_size ==
 * sizeof(ShardManagedRelationProofV1); mismatches are unknown. */
typedef int (*ShardManagedRelationProviderV1)(Oid database_oid, Oid relation_oid,
                                               const RelFileLocator *locator,
                                               ShardManagedRelationProofV1 *proof);

#endif
