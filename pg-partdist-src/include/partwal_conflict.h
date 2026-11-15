/* Durable, per-partition intent for a Raft conflict replacement. */
#ifndef PARTWAL_CONFLICT_H
#define PARTWAL_CONFLICT_H

#include "postgres.h"

#define PARTWAL_CONFLICT_PENDING 1
#define PARTWAL_CONFLICT_RESOLVED 2
#define PARTWAL_CONFLICT_RESTORE_OLD 1
#define PARTWAL_CONFLICT_COMMIT_NEW 2
#define PARTWAL_REPLAY_INFLIGHT_FILENAME "replay_inflight"

typedef struct PartWALConflictIntent
{
    uint32 magic;
    uint32 version;
    Oid partition_id;
    uint32 state;
    uint64 group_id;
    uint64 conflict_index;
    uint64 keep_plsn;
    uint64 old_term;
    uint64 replacement_term;
    uint64 final_plsn;
    uint32 resolution;
    uint32 checksum;
} PartWALConflictIntent;

typedef struct PartWALPrefixInventory
{
    uint64 prefix_count;
    uint64 physical_max_plsn;
} PartWALPrefixInventory;

extern bool PartWALConflictRead(Oid partition_id, PartWALConflictIntent *out);
/* Caller holds the partition conflict lock; absent is not historical proof. */
extern bool PartWALConflictReadDurable(Oid partition_id, PartWALConflictIntent *out);
extern void PartWALConflictEnsureAppendAllowed(Oid partition_id);
/* Session-scoped per-partition lock: replay holds ShareLock through its
 * checkpoint; conflict mutation holds ExclusiveLock through intent/trim.
 * Callers MUST release it in PG_FINALLY, including after a caught ERROR. */
extern void PartWALConflictReplayLock(Oid partition_id, bool exclusive);
extern void PartWALConflictReplayUnlock(Oid partition_id, bool exclusive);
/* Never wait while a caller holds a Raft transition lock. On false no lock is
 * held; the original operation must release transition and retry. */
extern bool PartWALConflictReplayTryExclusive(Oid partition_id);
extern bool PartWALConflictReplayTryShared(Oid partition_id);
extern void PartWALReplayAttemptBegin(Oid partition_id, uint64 applied_plsn,
                                      uint64 target_plsn);
extern void PartWALReplayAttemptComplete(Oid partition_id,
                                         uint64 applied_plsn);
extern void PartWALConflictCheckApplyBoundary(Oid partition_id,
                                                uint64 keep_plsn);
/* For uncompacted streams only: verify that the physical prefix is exactly
 * PLSN 1..keep, with no duplicate/orphan PLSN. The Raft caller must still
 * verify every corresponding RDL record's exact bytes separately. */
extern PartWALPrefixInventory PartWALConflictVerifyPrefix(Oid partition_id,
                                                            uint64 keep_plsn);
extern void PartWALConflictRecoveryBegin(void);
extern void PartWALConflictRecoveryEnd(void);
extern void PartWALConflictStage(Oid partition_id, uint64 group_id,
                                 uint64 conflict_index, uint64 keep_plsn,
                                 uint64 old_term, uint64 replacement_term,
                                 PartWALConflictIntent *out);
extern void PartWALConflictResolve(Oid partition_id, uint64 group_id,
                                   uint64 conflict_index,
                                   uint64 old_term, uint64 replacement_term,
                                   uint32 resolution, uint64 expected_final_plsn,
                                   PartWALConflictIntent *out);

#ifdef SHARDPG_FAULT_TESTING
/* Disposable-container-only stage failure injection. */
extern int shardpg_test_partwal_conflict_fault;
#endif

#endif
