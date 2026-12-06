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

/* Scheduling feedback for the abort helper. This carries no storage permit. */
typedef void (*ShardAbortCaptureClaimedFn)(Oid relation);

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

extern bool PartWALOriginalPlainAbort(Oid shard, TransactionId sxid, const PartWALVerifyRecord *hot);

/* Caller holds the current native writer and the physical drain lock. */
extern bool PartWALVerifyPeerDrainedHOT(Oid relation, const PartWALVerifyRecord *original,
                                        int count, uint64 tip);
typedef bool (*ShardVerifyFollowerRangeV1)(Oid, uint64, const PartWALVerifyRecord *, int);
extern bool PartWALVerifyFollowerRange(Oid relation, uint64 after, const PartWALVerifyRecord *records, int count);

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

/* A crash window starts at a durable marker produced under the previous
 * complete node recovery fence. Both ends refer to this PostgreSQL system.
 * The consumer must prove every matching WAL record against the locally
 * authored, committed RDL and the independently checked physical prefix. */
typedef struct ShardNativeWalWindow
{
    XLogRecPtr start, first_end, end;
    uint64 sealed_sequence;
    uint8 nonce[16];
} ShardNativeWalWindow;

typedef struct ShardNativeWalCut
{
    uint64 group, generation, incarnation, index, term, plsn;
    Oid relation;
} ShardNativeWalCut;

typedef bool (*ShardNativeWalMatch)(void *, XLogRecPtr, uint8, uint8,
                                    const char *, uint32);

typedef struct ShardNativeCrashRecoveryIOV3
{
    uint32 version, bytes;
    bool (*startup)(uint64);
    bool (*window)(const ShardManagedDatabaseProofV1 *, uint64, ShardNativeWalCut *, size_t,
                   ShardNativeWalWindow *);
    bool (*verify)(const ShardNativeWalWindow *, const ShardFileSet *, ShardNativeWalMatch, void *);
    bool (*inventory)(const ShardManagedDatabaseProofV1 *, const ShardFileSet *, size_t,
                      const ShardRetiredReplicaV1 *, size_t);
    bool (*seal)(const ShardManagedDatabaseProofV1 *, uint64, const ShardNativeWalCut *, size_t);
    bool (*learner_image)(const ShardManagedDatabaseProofV1 *, Oid, uint64, uint64);
} ShardNativeCrashRecoveryIOV3;

extern bool PartDistVerifyLearnerCrashImage(const ShardManagedDatabaseProofV1 *, Oid, uint64, uint64);

extern bool PartWALVerifyNativeWindow(const ShardNativeWalWindow *, const ShardFileSet *,
                                      ShardNativeWalMatch, void *);

typedef struct ShardNativeCleanRecoveryV1
{
    uint32 version, bytes;
    int (*begin)(const ShardManagedDatabaseProofV1 *);
    bool (*held)(const ShardManagedDatabaseProofV1 *);
    bool (*finish)(const ShardManagedDatabaseProofV1 *, XLogRecPtr);
    void (*end)(void);
} ShardNativeCleanRecoveryV1;

#endif
