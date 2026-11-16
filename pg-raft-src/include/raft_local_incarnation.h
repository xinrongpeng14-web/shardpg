#ifndef RAFT_LOCAL_INCARNATION_H
#define RAFT_LOCAL_INCARNATION_H

#include <stdint.h>
#include <stddef.h>

/*
 * A node-local, durable history of each replica's incarnation. The caller
 * must verify a committed cluster allocation/member change and the local
 * physical baseline before activating a replica. Nothing in this file grants
 * voting rights or authorizes retirement by itself.
 *
 * These three files are created only by pg_raft_initdb for a NEW PGDATA:
 * pg_raft_local_incarnation.lock, .history, .witness. Runtime never creates a
 * missing component. Partial loss/corruption therefore fails closed.
 */
#define RLI_UUID_LEN 16
#define RLI_STATE_ACTIVE 1U
#define RLI_STATE_RETIRED 2U
#define RLI_STATE_STAGING 3U
/* A final record for group zero seals the entire node after all data
 * incarnations were retired. It is never a data-group incarnation. */
#define RLI_STATE_NODE_RETIRED 4U

typedef struct RliIdentity
{
    uint64_t system_identifier;
    uint32_t node_id;
    unsigned char cluster_uuid[RLI_UUID_LEN];
} RliIdentity;

typedef struct RliRecord
{
    uint64_t group_id;
    uint64_t group_generation;
    uint64_t local_incarnation;
    uint64_t sequence;
    uint64_t authorization_group_id;
    uint64_t authorization_index;
    uint64_t authorization_term;
    uint32_t state;
    unsigned char request_id[RLI_UUID_LEN];
} RliRecord;

/* Refuse any preexisting component; intended exclusively for new initdb. */
int rli_create(const char *directory, const RliIdentity *identity);

/* Return 1 if present, 0 if never used, -1 if identity/history is untrusted. */
int rli_get(const char *directory, const RliIdentity *identity,
            uint64_t group_id, RliRecord *out);

/* Runtime reader: shared nonblocking lock, with the same complete history
 * validation and controlled witness catch-up. EAGAIN means a concurrent
 * transition, not corruption. Output is untouched on absent/error. */
int rli_try_get(const char *directory, const RliIdentity *identity,
                uint64_t group_id, RliRecord *out);

/* Verify the entire node-local store without inventing a group ID. This may
 * finish a previously fsynced history replacement by advancing an older,
 * matching witness. Missing/corrupt/foreign components return -1. */
int rli_validate_store(const char *directory, const RliIdentity *identity);

/* Copy the complete canonical identity-bound history after validating and
 * synchronizing the local history/witness pair. Caller frees *bytes. This is
 * a point-in-time observation, NOT a control-quorum proof and NOT a lock:
 * callers must serialize publication and compare the current history again
 * before making the observed state effective. */
int rli_export_history(const char *directory, const RliIdentity *identity,
                       unsigned char **bytes, size_t *length, uint64_t *sequence);
/* Same synchronized, complete prefix under a shared read lock. Never repairs
 * or advances a witness; a valid but lagging witness returns EAGAIN. Suitable
 * beneath a separately held OFD read scope, which excludes RLI writers. */
int rli_export_history_shared(const char *directory, const RliIdentity *identity,
                              unsigned char **bytes, size_t *length, uint64_t *sequence);
/* Reconstruct the canonical complete history at an existing record boundary.
 * No quorum freshness or permission to publish is implied. */
int rli_export_history_prefix(const char *directory, const RliIdentity *identity,
                              uint64_t sequence, unsigned char **bytes,
                              size_t *length);
/* Same canonical prefix, without witness repair or an exclusive lock. Safe
 * under an independent OFD read pin; it grants no publication authority. */
int rli_export_history_prefix_shared(const char *directory, const RliIdentity *identity,
                                     uint64_t sequence, unsigned char **bytes,
                                     size_t *length);
/* Find an immutable historical request, not merely the latest group state.
 * 1 found, 0 absent, -1 untrusted/busy. Output is untouched unless found. */
int rli_find_request(const char *directory, const RliIdentity *identity,
                      const unsigned char request_id[16], RliRecord *out);

/* Prepare one exact canonical history successor while holding the node lock.
 * The complete predecessor must match disk; all history users are fenced
 * while this record exists. This ONLY stages; it neither commits a control
 * anchor nor authorizes publication or any replica side effect. The caller
 * must prove the active node incarnation and predecessor against a fresh
 * control majority before invoking the future publication protocol. It must
 * also establish that all old binaries have stopped: they do not understand
 * the pending file. No production caller may use this API until the complete
 * authenticated quorum, upgrade and recovery protocol is implemented. */
int rli_anchor_stage(const char *directory, const RliIdentity *identity,
                     const unsigned char node_incarnation[16],
                     const unsigned char request_id[16],
                     const unsigned char *previous, size_t previous_len,
                     const unsigned char *target, size_t target_len);

typedef struct RliAnchorPending
{
    unsigned char node_incarnation[16];
    unsigned char request_id[16];
    unsigned char *previous, *target;
    size_t previous_len, target_len;
} RliAnchorPending;

/* Returns 1 for a synchronized, validated pending image, 0 if locally
 * absent, -1 on any error. This observes local bytes only; it does not prove
 * that an absent operation is safe or that a present one was committed by a
 * fresh control quorum. Caller must free with rli_anchor_pending_free. */
int rli_anchor_inspect(const char *directory, const RliIdentity *identity,
                       RliAnchorPending *out);
void rli_anchor_pending_free(RliAnchorPending *pending);

/* Latest record for every historical group, sorted by group ID, from one
 * validated store image. Includes STAGING, RETIRED and the terminal group-zero
 * NODE_RETIRED seal; none may be rediscovered as ACTIVE. Caller frees *records.
 * On failure outputs remain NULL/0. Lock contention returns EAGAIN. */
int rli_list(const char *directory, const RliIdentity *identity,
             RliRecord **records, size_t *count);

/* 1 sealed, 0 not sealed, -1 untrusted/temporarily unavailable. The seal
 * shares the existing history/witness and lock with data admissions, so a
 * racing STAGING/ACTIVE transition cannot occur after the drain check.
 * The caller MUST independently verify committed control FINAL removal and
 * local physical cleanup before publishing it. No automatic unseal exists.
 */
int rli_node_retirement(const char *directory, const RliIdentity *identity,
                         RliRecord *out);
int rli_try_retire_node(const char *directory, const RliIdentity *identity,
                         uint64_t final_index, uint64_t final_term,
                         const unsigned char removal_request[RLI_UUID_LEN],
                         RliRecord *out);

/*
 * Durable, idempotent local transition. expected_incarnation is 0 for first
 * activation, and the currently known incarnation for retirement/rejoin.
 * A retry with the same request ID and authorization returns the same record.
 * A distinct or stale request cannot silently reuse a local incarnation.
 * A learner's STAGING state never grants a vote; STAGING -> ACTIVE requires
 * a separate request after the caller verifies durable baseline/catchup.
 */
int rli_transition(const char *directory, const RliIdentity *identity,
                   uint64_t group_id, uint64_t group_generation,
                   uint64_t expected_incarnation, uint32_t new_state,
                   uint64_t authorization_group_id,
                   uint64_t authorization_index, uint64_t authorization_term,
                   const unsigned char request_id[RLI_UUID_LEN],
                   RliRecord *out);

/* Same durable transition, but never wait on an OS record lock while a
 * PostgreSQL backend might hold other locks or need to process cancellation.
 * EAGAIN before acquiring the lock makes no transition; retry the same UUID. */
int rli_try_transition(const char *directory, const RliIdentity *identity,
                       uint64_t group_id, uint64_t group_generation,
                       uint64_t expected_incarnation, uint32_t new_state,
                       uint64_t authorization_group_id,
                       uint64_t authorization_index, uint64_t authorization_term,
                       const unsigned char request_id[RLI_UUID_LEN],
                       RliRecord *out);

/* Return 1 only for an exact, currently active incarnation; 0 for mismatch. */
int rli_validate_active(const char *directory, const RliIdentity *identity,
                        uint64_t group_id, uint64_t group_generation,
                        uint64_t local_incarnation);

/* Offline exact-backup repair for one missing/corrupt component. Both node
 * and backup must be stopped; the other two target components must match the
 * validated backup byte-for-byte. Never synthesizes lost incarnation history.
 * component is exactly "lock", "history", or "witness". */
int rli_restore_one_component(const char *directory,
                              const char *backup_directory,
                              const RliIdentity *identity,
                              const char *component);

#endif
