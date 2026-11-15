#ifndef SHARD_FILESET_INTENT_H
#define SHARD_FILESET_INTENT_H

#include "postgres.h"
#include "shard_fileset.h"

/* The durable group/control provider must bind this entire transition to an
 * independent committed history before authorize() returns. Local checksums
 * and absence of the intent file do not prove that historical files have not
 * been rolled back or lost. */
typedef struct ShardFileSetIntentProofV1
{
    uint8 cluster_uuid[16];
    uint8 database_uuid[16];
    uint8 allocation_uuid[16];
    uint8 node_incarnation[16];
    uint8 operation_uuid[16];
    uint64 system_identifier;
    uint64 group_id;
    uint64 group_generation;
    uint64 local_incarnation;
    uint64 anchor_index;
    uint64 anchor_term;
    uint32 node_id;
    uint32 database_oid;
    uint8 transition_digest[32];
} ShardFileSetIntentProofV1;

typedef struct ShardFileSetIntentV1
{
    uint32 magic;
    uint32 version;
    uint32 bytes;
    uint32 checksum;
    uint64 top_full_xid;
    uint64 sub_full_xid;
    uint32 old_present;
    uint32 reserved;
    ShardFileSet before;
    ShardFileSet after;
    ShardFileSetIntentProofV1 proof;
} ShardFileSetIntentV1;

enum ShardFileSetIntentOutcomeV1
{
    SHARD_FILESET_INTENT_UNKNOWN = 0,
    SHARD_FILESET_INTENT_COMMITTED = 1,
    SHARD_FILESET_INTENT_ABORT_RECONCILED = 2,
    SHARD_FILESET_INTENT_CURRENT_TRANSACTION = 3
};

/* Backend-private rendezvous provider; no SQL argument is authority.
 * begin_guard must conditionally establish a fresh, independently verified
 * identity/epoch and prevent its revocation until end_guard. It covers the
 * entire local read, recovery, file update and shared mapping publication;
 * it must not wait for locks while the caller holds storage/registration
 * fences. Both begin_guard and begin_resolution must be bounded, nonblocking
 * local operations: any remote evidence must already have been obtained and
 * kept fresh by the calling protocol. They run with interrupts held until
 * the caller registers its cleanup. Failure or ERROR must release anything acquired. Providers unable
 * to hold that scope safely must refuse the operation. end_guard must not
 * ERROR and nested resolution callbacks must respect the same lock order.
 * begin_inventory establishes a fresh authoritative node-wide inventory and
 * conditionally holds its non-revocable scope across both passes of startup
 * enumeration and publication. It must be nonblocking and clean up on
 * failure/ERROR. inventory_note records every canonical numeric directory;
 * complete_inventory must independently prove the exact expected set,
 * including whether a missing root is permitted because the node has no
 * history. Unexpected, duplicate, retired-but-unresolved or missing shards
 * must fail. begin_inventory must also keep service/capture fenced throughout
 * startup; fileset_stage_ready records only that this phase finished and
 * must not release the global fence. A separate orchestrator may release the
 * fence only after Raft and all other recovery phases are proven complete.
 * Error or process exit must leave recovery fenced, even if some mappings
 * were published. Creation/retirement cannot interleave until end_inventory,
 * which must not ERROR. Nested begin_guard must be compatible with this scope.
 * check_current must use fresh committed history to validate the exact
 * durable file (or proven absence), not a cached/local copy. If a committed
 * anchor exists but its local intent is missing, it returns the complete exact
 * anchored intent in missing and sets has_missing; callers verify it again
 * under begin_resolution before reconstructing the local intent. authorize
 * must durably anchor the transition, including the
 * xid and both complete file sets, and fill only proof. begin_resolution must
 * prove the same anchor and the exact PG transaction outcome while holding
 * its backend-private transition proof until end_resolution(). A committed
 * outcome also requires independent proof that the matching PG commit WAL
 * is durable and replayable; pg_xact_status observes logical status and is
 * not that proof. An abort may
 * return ABORT_RECONCILED only after all old/new mappings, in-flight capture,
 * writer cursors and rollback effects have been safely reconciled.
 * complete_resolution must durably and idempotently commit the exact final
 * outcome before the local intent can be removed; a lost reply remains
 * unknown and must be checked by retrying the same operation UUID. A false
 * or ERROR from begin_resolution must release any locks it acquired;
 * end_resolution must only release the matching scope and must not ERROR.
 * The anchored canonical transition excludes checksum and its own anchor
 * index/term and transition_digest itself; it binds all other proof/identity
 * fields and both complete file sets. The digest is produced only by the
 * canonical big-endian ShardFileSetIntentDigestV1 encoder. */
typedef struct ShardFileSetIntentProviderV1
{
    uint32 version;
    uint32 bytes;
    bool (*begin_guard)(Oid shard_oid);
    void (*end_guard)(void);
    bool (*begin_inventory)(void);
    bool (*inventory_note)(Oid shard_oid);
    bool (*complete_inventory)(bool root_missing);
    bool (*fileset_stage_ready)(void);
    void (*end_inventory)(void);
    bool (*check_current)(Oid shard_oid, const ShardFileSet *current,
                          bool present, ShardFileSetIntentV1 *missing,
                          bool *has_missing);
    bool (*authorize)(ShardFileSetIntentV1 *intent);
    bool (*begin_resolution)(const ShardFileSetIntentV1 *intent, int *outcome);
    bool (*complete_resolution)(const ShardFileSetIntentV1 *intent, int outcome);
    void (*end_resolution)(void);
} ShardFileSetIntentProviderV1;

#define SHARD_FILESET_INTENT_MAGIC UINT32_C(0x46534931)
#define SHARD_FILESET_INTENT_VERSION UINT32_C(1)

/* SHA-256 over: ASCII "FSI1", version:u32, top/sub full xid:u64,
 * old_present:u32, before and after file sets. Each set is magic/shard/nrels
 * as u32 followed by exactly 32 records of spc/db/rel:u32 + role/ord:u8 +
 * reserved:u16. Next come cluster/database/allocation/node-incarnation/
 * operation UUIDs (16 bytes each), system/group/generation/local-incarnation:
 * u64 and node/db:u32.
 * All integers are big-endian. Anchor index/term, CRC and digest are excluded;
 * bytes and reserved are independently fixed by format validation. */
extern bool ShardFileSetIntentDigestV1(const ShardFileSetIntentV1 *intent,
                                       uint8 digest[32]);
extern void ShardFileSetIntentInit(void);

#endif
