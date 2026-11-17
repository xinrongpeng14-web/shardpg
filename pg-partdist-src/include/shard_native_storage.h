#ifndef SHARD_NATIVE_STORAGE_H
#define SHARD_NATIVE_STORAGE_H

#include "postgres.h"
#include "shard_fileset.h"
#include "shard_managed_database_protocol.h"

/* This describes an already committed schema, not this transaction's DDL.
 * Only the native RLI/allocation or authenticated learner-import issuer may
 * construct it. The partdist reader independently checks the original schema
 * receipt and persists the complete immutable local layout before capture.
 * Changing a certified layout still requires the mutable FSI protocol. */
typedef struct ShardNativeStorageOriginV1
{
    uint32 version, bytes;
    ShardManagedDatabaseProofV1 database;
    uint64 group, generation, incarnation, authorization_group, index, term;
    pg_uuid_t request;
    uint32 source_node;
    Oid relation, relfilenumber;
} ShardNativeStorageOriginV1;

typedef bool (*ShardNativeLayoutReaderV1)(const ShardNativeStorageOriginV1 *,
                                         const ShardFileSet *, bool initialize_learner);

struct PartWALCheckpointFile;
typedef struct ShardNativeStorageIOV1
{
    uint32 version, bytes;
    int (*build)(Oid, ShardFileSet *);
    void (*registration)(const ShardFileSet *);
    bool (*checkpoint)(Oid, struct PartWALCheckpointFile *);
} ShardNativeStorageIOV1;

typedef struct ShardNativeFileSetProviderV1
{
    uint32 version, bytes;
    bool (*begin)(const ShardFileSet *);
    bool (*held)(const ShardFileSet *);
    void (*end)(void);
} ShardNativeFileSetProviderV1;

#endif
