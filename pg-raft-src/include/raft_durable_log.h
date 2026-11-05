/*
 * Raft durable event log. Integration is responsible for serializing each
 * group's calls, binding its incarnation, and reconciling ParWAL and SQL
 * projections before granting a vote or acknowledging an append.
 *
 * A handle owns a permanent group-scoped manifest lock in a fixed, trusted
 * parent directory until close. The manifest binds group, generation, local
 * node/incarnation for data groups, and data-file basename. It must never be
 * removed or renamed by normal users.
 * All cooperating lifecycle operations must use it. Handles are not safe
 * against a privileged or noncooperating actor concurrently renaming,
 * replacing or editing that directory, manifest, or log file: inode checks
 * detect many such changes but are not a race-free security boundary. A group
 * may not use different parent directories without an external global lock.
 * Calls on a handle must be serialized; handles/fds must not cross fork.
 * Indices start at one. A snapshot event retains its exact state-machine
 * bytes and the included index/term, and can replace a committed prefix.
 * The caller remains responsible for making the state machine and ParWAL
 * consistent with those bytes before advertising restored progress.
 */
#ifndef RAFT_DURABLE_LOG_H
#define RAFT_DURABLE_LOG_H

#include <stddef.h>
#include <stdint.h>

typedef struct RaftDurableLog RaftDurableLog;

/* Immutable local admission context for a data journal. Caller must validate
 * its physical baseline/allocation/identity before installing it in a pristine
 * journal. This is metadata, not a Raft entry, vote or commit. It survives all
 * truncations, snapshots and checkpoint rotations. An identical retry is OK;
 * replacement, control-group use or first installation after any log history
 * is rejected. Opaque payload must be independently checked during recovery. */
int rdl_initial_context(RaftDurableLog *log, const void *payload, size_t len);
int rdl_get_initial_context(RaftDurableLog *log, const void **payload, size_t *len);

/* Local physical ingress, persisted BEFORE writing ParWAL. These records
 * are NOT Raft entries: they change no log index, commit cursor or quorum.
 * The caller binds each opaque capture to an admitted local identity, a
 * previously committed local leader epoch, an exact physical PLSN and bytes.
 * Recovery must validate that proof before adopting it into consensus or
 * repairing physical files. The ordinary journal lock serializes storage;
 * no consensus transition lock may be acquired under the ParWAL ring lock.
 * Checkpoint retains every unresolved capture. Full snapshots must first
 * reconcile them. Older readers reject the new event types, never ignore them.
 * Resolve only after the caller proves an exact durable descriptor or a
 * legitimate durable conflict resolution. A missing capture is idempotent;
 * a capture from another term must not be resolved by a stale retry. */
int rdl_stage_ingress(RaftDurableLog *log, uint64_t plsn, uint64_t origin_term,
                       const void *payload, size_t len);
int rdl_get_ingress(RaftDurableLog *log, uint64_t plsn, uint64_t *origin_term,
                     const void **payload, size_t *len);
int rdl_first_ingress(RaftDurableLog *log, uint64_t *plsn);
int rdl_ingress_count(RaftDurableLog *log, size_t *count);
int rdl_resolve_ingress(RaftDurableLog *log, uint64_t plsn, uint64_t origin_term);
typedef struct RdlIdentity
{
    unsigned char cluster_uuid[16];
    uint64_t group;
    uint64_t generation;
    /* Control group uses zero/zero and retains the v3 on-disk format.
     * A data group requires both values and uses v4. They must come from a
     * separately validated local replica identity, never a caller guess. */
    uint32_t node_id;
    uint64_t local_incarnation;
} RdlIdentity;

/* A caller must separately establish a genuinely new group before create;
 * A persistent manifest survives a failed or completed create. EEXIST is
 * never permission to reuse an old group; no automatic cleanup is provided. */
RaftDurableLog *rdl_create(const char *path, const RdlIdentity *identity);

/* ONLY for an independently proven first RLI STAGING incarnation that has
 * never voted and has no hardstate. Completes a partial initial manifest or
 * short header left by interrupted creation; opens a complete matching log.
 * A complete corrupt/foreign log or manifest is never rewritten. No generic
 * restore, ACTIVE replica, learner, or group rejoin may call this. */
RaftDurableLog *rdl_create_staged_resume(const char *path,
                                         const RdlIdentity *identity);

/* Open requires a preexisting file; it never infers that an absent file means
 * a new group. generation is a nonzero identity assigned by a future bootstrap
 * protocol. Both group and generation must match the stored identity exactly.
 * Returns NULL and sets errno on any failure, including corruption or a lock
 * held by another process/handle. Never auto-repairs a damaged tail. The
 * caller must supply a separately trusted durable commit floor; an existing
 * file ending cleanly before that floor is rejected. A zero floor cannot
 * establish that a cleanly removed suffix was uncommitted. The identity must
 * be independently validated: a persisted common cluster UUID and a group
 * incarnation agreed by control consensus, not node-local hashes. Existing
 * data-group v3 files cannot be opened as v4 or silently recreated: a
 * separately verified upgrade/rejoin protocol must handle them. Control
 * group v3 files remain readable with node_id/local_incarnation both zero.
 */
RaftDurableLog *rdl_open(const char *path, const RdlIdentity *identity,
                         uint64_t required_commit_floor);
/* Same validation as rdl_open. Sets *lock_busy only when an actual flock
 * could not acquire its lock, before any log recovery/mutation. An EAGAIN
 * from read/write/sync is NOT lock contention and remains an unknown I/O
 * outcome. The output is initialized on every call, including invalid input. */
RaftDurableLog *rdl_open_status(const char *path, const RdlIdentity *identity,
                               uint64_t required_commit_floor, int *lock_busy);
void rdl_close(RaftDurableLog *log);

/* Zero means the event is durably synced. -1 means failure, with errno set;
 * an event write/fsync error makes the handle permanently unusable. The file may
 * already contain the event after an error, so callers must treat its outcome
 * as unknown and reconcile after reopening, not blindly reuse an index. */
int rdl_append(RaftDurableLog *log, uint64_t index, uint64_t term,
               const void *payload, size_t payload_len);
int rdl_commit(RaftDurableLog *log, uint64_t index);
int rdl_truncate(RaftDurableLog *log, uint64_t last_index);

/* Atomically replace the event stream with an equivalent compact image:
 * retained snapshot bytes, every retained suffix entry (including ParWAL
 * bytes), committed cursor, and a checkpoint marker. The new file is synced
 * before rename and its parent directory after rename. A failure may leave
 * either complete image at the pathname; the handle is poisoned on an
 * uncertain post-rename outcome and must be reopened. Existing v3 files
 * without a marker remain readable and are upgraded on first checkpoint.
 * Older v3 readers reject the marker as an unknown record and fail closed.
 * This bounds obsolete event replay, not the size of an un-compacted live
 * suffix; callers need a safe snapshot/baseline to bound that suffix. */
int rdl_checkpoint(RaftDurableLog *log);

/* Mutations may trigger a maintenance checkpoint. A private-file write or
 * pre-rename sync failure leaves the independently synced Raft event and old
 * named file authoritative. A post-rename unknown outcome poisons the handle
 * and makes the mutation return -1 for recovery to resolve. */

/* A completed snapshot can advance the retained base. keep_tail requires an
 * existing entry at (index,term), or the current base. A replacement snapshot
 * discards an incompatible uncommitted suffix. The snapshot event and payload
 * are fsynced before the in-memory base changes. Index zero is invalid. */
int rdl_snapshot(RaftDurableLog *log, uint64_t index, uint64_t term,
                 const void *payload, size_t payload_len, int keep_tail);
int rdl_get_snapshot(RaftDurableLog *log, uint64_t *index, uint64_t *term,
                     const void **payload, size_t *payload_len);

/* A configuration-only recovery checkpoint at an already committed boundary.
 * Unlike a full state-machine snapshot, this retains every live descriptor,
 * does not advance base/commit/applied, and cannot authorize InstallSnapshot.
 * The caller must encode the committed configuration, prove its provenance
 * against the retained prefix on recovery, and retain identity/request history.
 * Repeating identical bytes at the same boundary is idempotent; a conflicting
 * value or regression is rejected. A full state snapshot clears this cache.
 * Old readers reject the new event type rather than ignoring configuration.
 * Getter returns zero boundary/length when absent. Returned bytes are borrowed.
 */
int rdl_config_snapshot(RaftDurableLog *log, uint64_t index, uint64_t term,
                        const void *payload, size_t payload_len);
int rdl_get_config_snapshot(RaftDurableLog *log, uint64_t *index, uint64_t *term,
                            const void **payload, size_t *payload_len);

/* Return -1 on a poisoned/invalid handle; index zero remains unambiguous. */
int rdl_last_index(RaftDurableLog *log, uint64_t *index);
int rdl_commit_index(RaftDurableLog *log, uint64_t *index);
int rdl_base_index(RaftDurableLog *log, uint64_t *index, uint64_t *term);
/* The returned payload belongs to the handle and is invalidated by truncation
 * or close. A missing index returns -1/ENOENT. */
int rdl_get(RaftDurableLog *log, uint64_t index, uint64_t *term,
            const void **payload, size_t *payload_len);

/* Visit at most max_entries of the committed suffix on one validated open
 * handle, starting at first (> current base). No uncommitted entry is exposed.
 * The callback gets borrowed bytes and must not mutate/close the handle or
 * longjmp; return 0 to continue, 1 to stop after this entry, or -1 with errno
 * to fail. last_visited is set to first-1 before any callback, then to each
 * successfully consumed index. No callback is made when first=commit+1.
 * This avoids repeated per-entry pathname checks; it does not authenticate
 * the SQL projection or replace committed membership/snapshot validation. */
typedef int (*RdlCommittedVisitor)(void *arg, uint64_t index, uint64_t term,
                                   const void *payload, size_t payload_len);
int rdl_visit_committed(RaftDurableLog *log, uint64_t first,
                        size_t max_entries, RdlCommittedVisitor visit,
                        void *arg, uint64_t *last_visited);

/* The same locked, ownership-checked traversal through last_index, INCLUDING
 * uncommitted entries. For prefix validation and exact retry lookup only;
 * presence here grants neither commit nor state-machine application. Opening
 * the handle still verifies and synchronizes the entire independent journal.
 * A caller unwinding out of a callback must close the handle before reuse.
 * No file/lock/cache survives the enclosing journal guard. */
int rdl_visit_entries(RaftDurableLog *log, uint64_t first,
                      size_t max_entries, RdlCommittedVisitor visit,
                      void *arg, uint64_t *last_visited);

#endif
