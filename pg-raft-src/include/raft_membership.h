/*
 * Unintegrated membership/snapshot and slot-lifecycle primitives.
 * This header is NOT a consensus protocol or a durable incarnation allocator.
 * No caller may enable membership changes based solely on these helpers.
 */
#ifndef RAFT_MEMBERSHIP_H
#define RAFT_MEMBERSHIP_H

#include <stddef.h>
#include <stdint.h>

#define RAFT_MEMBERSHIP_MAX_PEERS 32U
#define RAFT_MEMBERSHIP_CHANGE_ID_LEN 16U
#define RAFT_MEMBERSHIP_MAX_BLOB (96U + 3U * RAFT_MEMBERSHIP_MAX_PEERS * 4U)
#define RAFT_GROUP_TOMBSTONE_BLOB_SIZE 76U
#define RAFT_CONTROL_SNAPSHOT_MAX_BYTES (16U * 1024U * 1024U)
#define RAFT_SLOT_MAX_PINS 128U

typedef enum RaftMembershipPhase
{
    RAFT_MEMBERSHIP_STABLE = 1,
    RAFT_MEMBERSHIP_JOINT = 2
} RaftMembershipPhase;

/* cluster_uuid is the immutable common cluster-incarnation UUID, obtained
 * from a trusted persistent bootstrap manifest and checked on every RPC,
 * journal and snapshot. Zero is invalid. group_generation is the durable
 * group incarnation agreed across nodes. It MUST come from an independently
 * authenticated, durably committed group
 * allocation; control group bootstrap needs a separate durable cluster
 * manifest. A hash of a node's system identifier and node ID is NOT valid.
 * This structure validates representation only, not the allocation proof. */
typedef struct RaftGroupIdentity
{
    unsigned char cluster_uuid[16];
    uint64_t group_id;
    uint64_t group_generation;
} RaftGroupIdentity;

/* Snapshot of a COMMITTED configuration. Arrays must be sorted ascending,
 * duplicate-free IDs 1..65534; old/new voter overlap is allowed, learners
 * must be disjoint from both voter sets, and their union is limited to 32.
 * cfg_index/term describe the committed CONFIG itself, not the snapshot base.
 * The caller MUST prove committed provenance and cfg_index <= snapshot index.
 * Slot generation is deliberately absent: it is process-local ABA protection,
 * not the durable group incarnation represented here.
 *
 * change_id is an opaque UUID byte sequence. Zero is permitted for a stable
 * bootstrap configuration; joint configurations require nonzero. This field
 * is NOT a complete history of request IDs and cannot prove old retry IDs
 * have never been used. Persistent idempotency needs an independent ledger. */
typedef struct RaftMembershipConfig
{
    RaftGroupIdentity identity;
    uint64_t config_index;
    uint64_t config_term;
    uint32_t phase;
    uint16_t old_count;
    uint16_t new_count;
    uint16_t learner_count;
    uint16_t reserved;
    unsigned char change_id[RAFT_MEMBERSHIP_CHANGE_ID_LEN];
    uint32_t old_voters[RAFT_MEMBERSHIP_MAX_PEERS];
    uint32_t new_voters[RAFT_MEMBERSHIP_MAX_PEERS];
    uint32_t learners[RAFT_MEMBERSHIP_MAX_PEERS];
} RaftMembershipConfig;

/* 0 = representation valid, -1 = invalid (errno). Validation alone does not
 * establish identity authority, durable commit, or joint quorum safety. */
int raft_membership_identity_validate(const RaftGroupIdentity *id);
int raft_membership_config_validate(const RaftMembershipConfig *cfg);
int raft_membership_encode_snapshot(const RaftMembershipConfig *cfg,
                                    unsigned char *out, size_t cap, size_t *out_len);
int raft_membership_decode_snapshot(const void *buf, size_t len,
                                    RaftMembershipConfig *out);
/* Validates context identity and index/term bounds only. Callers must still
 * prove this is the last COMMITTED configuration at the snapshot boundary. */
int raft_membership_validate_snapshot_context(const RaftMembershipConfig *cfg,
                                               const RaftGroupIdentity *expected,
                                               uint64_t snapshot_index,
                                               uint64_t snapshot_term);

/* RSN2 ties the snapshot boundary, both opaque control-plane JSON arrays and
 * a strictly checked configuration blob together. The outer RDL provides
 * independent durable framing. Decoding returns borrowed byte views, valid
 * only while buf is retained. No UTF-8 or JSON parser is provided; callers
 * must parse and validate both JSON arrays and atomically install them at the
 * same applied index. Configuration provenance (the last committed config at
 * this exact boundary) must also be proven by the caller. Input/output memory
 * for encode must not overlap; a size query uses out=NULL, cap=0. */
typedef struct RaftControlSnapshotView
{
    const unsigned char *node_map;
    size_t node_map_len;
    const unsigned char *partition_map;
    size_t partition_map_len;
    RaftMembershipConfig config;
} RaftControlSnapshotView;

int raft_control_snapshot_encode(uint64_t snapshot_index, uint64_t snapshot_term,
                                 const void *node_map, size_t node_map_len,
                                 const void *partition_map, size_t partition_map_len,
                                 const RaftMembershipConfig *config,
                                 const RaftGroupIdentity *expected_identity,
                                 unsigned char *out, size_t cap, size_t *out_len);
int raft_control_snapshot_decode(const void *buf, size_t len,
                                 const RaftGroupIdentity *expected_identity,
                                 uint64_t snapshot_index, uint64_t snapshot_term,
                                 RaftControlSnapshotView *out);

/* Vote/ACK membership calculations use only this immutable configuration.
 * A successful quorum calculation still requires the caller to prove each
 * unique response is durable, belongs to the current term/config generation,
 * and was not issued by a stale or unauthenticated node. acked is strictly
 * sorted, duplicate-free, valid node IDs; nonvoter responses are ignored. */
int raft_membership_is_voter(const RaftMembershipConfig *cfg, uint32_t node_id);
int raft_membership_has_quorum(const RaftMembershipConfig *cfg,
                               const uint32_t *acked, size_t count);

/* Candidate index supported by majorities of both voter sets in a joint
 * configuration. Progress entries must be sorted by unique node_id and
 * match_index must represent a verified, durable ACK from this term and
 * configuration generation. Missing voters have progress zero; learner
 * progress is ignored. The caller must still apply Raft's current-term
 * commit rule, verify log continuity, and durably persist the commit. */
typedef struct RaftMembershipProgress
{
    uint32_t node_id;
    uint64_t match_index;
} RaftMembershipProgress;
int raft_membership_commit_candidate(const RaftMembershipConfig *cfg,
                                     const RaftMembershipProgress *progress,
                                     size_t count, uint64_t *candidate);

/* These check only record-shape transitions; they do not append/persist or
 * establish a committed leader, learner readiness, or idempotent request
 * history. Each new operation needs a distinct nonzero change_id. */
typedef enum RaftMembershipChangeKind
{
    RAFT_MEMBERSHIP_PROMOTE = 1,
    RAFT_MEMBERSHIP_REMOVE = 2
} RaftMembershipChangeKind;
int raft_membership_validate_learner_add(const RaftMembershipConfig *old_cfg,
                                         const RaftMembershipConfig *new_cfg,
                                         uint32_t learner);
int raft_membership_validate_joint_change(const RaftMembershipConfig *stable,
                                          const RaftMembershipConfig *joint,
                                          uint32_t target, RaftMembershipChangeKind kind);
int raft_membership_validate_joint_final(const RaftMembershipConfig *joint,
                                         const RaftMembershipConfig *stable);

/* In-memory replay primitive only. The caller must derive every input from a
 * durable, identity-bound journal and separately prove the initial committed
 * configuration. It serializes changes, tracks the committed log floor, and
 * rolls an uncommitted configuration back on conflict truncation. It does not
 * prove a learner baseline, an ACK, a request ledger, slot lifetime or a vote.
 * Recovery starts at the verified snapshot/genesis boundary, not at the
 * journal's final commit cursor: replay entries in index order and advance
 * the machine's commit floor as each known committed prefix is reached. */
typedef enum RaftMembershipEvent
{
    RAFT_MEMBERSHIP_EVENT_LEARNER_ADD = 1,
    RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT = 2,
    RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT = 3,
    RAFT_MEMBERSHIP_EVENT_FINAL = 4
} RaftMembershipEvent;

/* Cleanup BEGIN and RELEASE are journal records, not SQL row locks. The
 * identity captures the exact migration and configuration being protected.
 * A pending BEGIN fences immediately; a pending RELEASE keeps the fence until
 * it commits. Full integration must also prove the control route and source
 * cleanup receipt before permitting a RELEASE. */
typedef struct RaftCleanupFence
{
    unsigned char request[16];
    unsigned char source_incarnation[16];
    unsigned char target_incarnation[16];
    uint32_t source_node, target_node;
    uint64_t group_generation, config_index, config_term;
    uint64_t route_index, route_term;
} RaftCleanupFence;

typedef struct RaftMembershipMachine
{
    RaftMembershipConfig committed;
    RaftMembershipConfig effective;
    uint64_t log_commit_index;
    uint8_t has_pending;
    uint8_t pending_event;
    uint32_t pending_target;
    RaftCleanupFence cleanup;
    uint64_t cleanup_pending_index;
    uint8_t cleanup_active;
    uint8_t cleanup_pending; /* 0 none, 1 BEGIN, 2 RELEASE */
} RaftMembershipMachine;

int raft_membership_machine_init(RaftMembershipMachine *machine,
                                 const RaftMembershipConfig *committed,
                                 uint64_t log_commit_index);
int raft_membership_machine_append(RaftMembershipMachine *machine,
                                   RaftMembershipEvent event, uint32_t target,
                                   const RaftMembershipConfig *next);
int raft_membership_machine_commit(RaftMembershipMachine *machine,
                                   uint64_t commit_index, uint64_t last_log_index);
int raft_membership_machine_truncate(RaftMembershipMachine *machine,
                                     uint64_t new_last_index);
int raft_membership_cleanup_append(RaftMembershipMachine *machine,
                                   int release, uint64_t index,
                                   const RaftCleanupFence *fence);
int raft_membership_machine_quorum(const RaftMembershipMachine *machine,
                                   const uint32_t *acked, size_t count);

/* Slot-lifecycle helpers do no locking and are NOT YET INTEGRATED. Every call
 * on shared state requires the same external process-shared group-table lock.
 * Slot storage must survive group init/memset so slot_generation never resets
 * within one shared-memory generation. Before pinning, callers must allocate
 * backend-local cleanup records, register exit/error cleanup, and serialize
 * the shared increment with local registration while interrupts are held.
 * Group drop must mark CLOSING then wait outside spinlocks for all pins, and
 * may retire only after validating and durably committing the tombstone and
 * draining all old messages. A raw pointer, a pid timeout or generation check
 * without a held pin is never sufficient. */
typedef enum RaftSlotPhase
{
    RAFT_SLOT_FREE = 0,
    RAFT_SLOT_ACTIVE = 1,
    RAFT_SLOT_CLOSING = 2
} RaftSlotPhase;

typedef struct RaftSlotLifecycle
{
    RaftGroupIdentity identity;
    uint64_t slot_cookie;
    uint64_t slot_generation;
    uint64_t next_ticket;
    uint64_t tickets[RAFT_SLOT_MAX_PINS];
    uint32_t pin_count;
    uint32_t phase;
} RaftSlotLifecycle;

typedef struct RaftSlotPin
{
    RaftGroupIdentity identity;
    uint64_t slot_cookie;
    uint64_t slot_generation;
    uint64_t ticket;
    uint32_t active;
} RaftSlotPin;

/* This is a claim of GLOBAL group deletion, not removal of a single local
 * replica. Migrating a replica away must not globally tombstone its still-live
 * group; a later learner rejoin needs a separate local incarnation protocol.
 * The caller must verify the claim against the durable journal and committed
 * config before calling retire. A node-local tombstone cannot fence peers. */
typedef struct RaftGroupTombstoneEvidence
{
    RaftGroupIdentity identity;
    uint64_t tombstone_index;
    uint64_t tombstone_term;
    uint64_t committed_index;
} RaftGroupTombstoneEvidence;

/* Versioned encoding checks representation and CRC; it does not prove this
 * record was committed or authenticate the group/cluster identity. */
int raft_group_tombstone_validate(const RaftGroupTombstoneEvidence *evidence);
int raft_group_tombstone_encode(const RaftGroupTombstoneEvidence *evidence,
                                unsigned char *out, size_t cap, size_t *out_len);
int raft_group_tombstone_decode(const void *buf, size_t len,
                                RaftGroupTombstoneEvidence *out);

/* New shared-memory storage must start zero-filled. No re-init/reset API is
 * supplied. slot_cookie is the immutable table index + 1, unique across all
 * slots in this shared-memory instance. slot_generation increments on reuse
 * and wrap fails closed. The table must still enforce unique live group IDs. */
int raft_slot_activate(RaftSlotLifecycle *slot, const RaftGroupIdentity *id,
                       uint64_t slot_cookie);
/* out must be zero-initialized before its first use. Token copies do not
 * create extra pins; each ticket can be released exactly once. */
int raft_slot_pin(RaftSlotLifecycle *slot, const RaftGroupIdentity *id, RaftSlotPin *out);
int raft_slot_unpin(RaftSlotLifecycle *slot, RaftSlotPin *pin);
/* caller_has_pin is determined from the backend-local registry before locking;
 * true rejects close to avoid waiting on one's own outstanding pin. */
int raft_slot_begin_close(RaftSlotLifecycle *slot, const RaftGroupIdentity *id,
                          uint64_t slot_generation, int caller_has_pin);
/* 1 = drained, 0 = pins remain, -1 = wrong identity/state. Caller must use a
 * PostgreSQL condition variable or equivalent and its no-lost-wakeup pattern. */
int raft_slot_drained(const RaftSlotLifecycle *slot, const RaftGroupIdentity *id,
                      uint64_t slot_generation);
int raft_slot_retire_after_tombstone(RaftSlotLifecycle *slot,
                                     const RaftGroupTombstoneEvidence *evidence,
                                     uint64_t slot_generation);

#endif
