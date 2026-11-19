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
/* A read-only comparison of already present records from one verified RDL
 * prefix. This interface never appends, advances a cursor or grants a vote. */
typedef struct PartWALVerifyRecord
{
    uint64 plsn;
    XLogRecPtr orig_lsn;
    uint64 gxid;
    uint8 rmid, info, flags;
    uint32 len;
    char *data;
} PartWALVerifyRecord;

typedef bool (*ShardVerifyPresentPrefixV1)(Oid, const PartWALVerifyRecord *, int, uint64, uint64 *);
extern bool PartWALVerifyPresentPrefix(Oid relation, const PartWALVerifyRecord *records,
                                       int count, uint64 foreign_through, uint64 *replayed_through);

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

/* Used-node recovery for a verified clean PG shutdown. Foreign ParWAL
 * orig_lsn is never a cursor into this node's PG WAL. The native issuer must
 * validate its complete RLI/RDL/baseline/MVCC inventory under an exclusive
 * node scope before returning 1; these callbacks alone grant no readiness.
 * Unclean PG startup requires a separate crash-recovery implementation. */
typedef struct ShardRetiredReplicaV1
{
    uint64 group;
    pg_uuid_t request;
} ShardRetiredReplicaV1;

typedef struct ShardNativeCleanRecoveryIOV2
{
    uint32 version, bytes;
    bool (*startup_clean)(uint64 system_identifier);
    bool (*inventory)(const ShardManagedDatabaseProofV1 *, const ShardFileSet *, size_t,
                      const ShardRetiredReplicaV1 *, size_t);
} ShardNativeCleanRecoveryIOV2;

typedef struct ShardNativeCleanRecoveryV1
{
    uint32 version, bytes;
    int (*begin)(const ShardManagedDatabaseProofV1 *);
    bool (*held)(const ShardManagedDatabaseProofV1 *);
    bool (*finish)(const ShardManagedDatabaseProofV1 *, XLogRecPtr);
    void (*end)(void);
} ShardNativeCleanRecoveryV1;

#endif
