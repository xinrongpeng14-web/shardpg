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
typedef struct RdlInitReservation RdlInitReservation;

/* Immutable local admission context for a data journal. Caller must validate
 * its physical baseline/allocation/identity before installing it in a pristine
 * journal. This is metadata, not a Raft entry, vote or commit. It survives all
 * truncations, snapshots and checkpoint rotations. An identical retry is OK;
 * replacement, control-group use or first installation after any log history
 * is rejected. Opaque payload must be independently checked during recovery. */
int rdl_initial_context(RaftDurableLog *log, const void *payload, size_t len);
/* For a newly created original voter, publish the immutable receipt and both
 * minimum reader formats in one atomic journal replacement. An existing
 * receipt is never a request to upgrade a historical group. */
int rdl_initial_voter_context(RaftDurableLog *log, const void *payload, size_t len);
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
/* A follower append carries the complete descriptor and physical PLSN in one
 * independently synced event. Recovery exposes both the Raft entry and an
 * FGI1 ingress, or neither; it must reconcile the exact RDL entry and ParWAL
 * before resolving it. Identity is the validated v4 journal header. */
int rdl_append_follower_ingress(RaftDurableLog *log, uint64_t index,
                                uint64_t term, uint64_t plsn,
                                const void *descriptor, size_t descriptor_len);
int rdl_get_follower_ingress(RaftDurableLog *log, uint64_t plsn,
                             uint64_t *index, uint64_t *term,
                             const void **descriptor, size_t *descriptor_len);
/* Caller holds the group transition lock and has independently verified and
 * synced the exact physical record and any needed foreign fence. This storage
 * check alone is not a physical-durability proof. ENOENT means there is no
 * pending intent (never staged or already resolved); after a lost reply the
 * caller must revalidate exact RDL and physical state rather than assume. */
int rdl_resolve_follower_ingress(RaftDurableLog *log, uint64_t plsn,
                                 uint64_t index, uint64_t term,
                                 const void *descriptor, size_t descriptor_len);

/* This is a copy of an independently validated, durable PENDING physical
 * conflict stage, not authorization derived from an RPC. The caller holds
 * the group transition, verifies the physical prefix and that its tail was
 * durably trimmed, and prevents another stage replacing that proof until all
 * affected FGI records are reconciled. RDL verifies the identity/boundaries
 * below and persists the entire tuple with its abandon event. */
typedef struct RdlFollowerConflictProof
{
    unsigned char cluster_uuid[16];
    uint64_t group;
    uint64_t generation;
    uint64_t local_incarnation;
    uint64_t system_identifier;
    uint32_t node_id;
    uint32_t partition_oid;
    uint64_t conflict_index;
    uint64_t keep_plsn;
    uint64_t old_term;
    uint64_t replacement_term;
    uint64_t entry_index;
    uint64_t entry_term;
    uint32_t stage; /* exactly 1: independently verified PENDING */
} RdlFollowerConflictProof;

/* Only after the external PENDING stage is proven durable and fully trimmed.
 * This does not itself open or validate the PartWAL conflict file. */
int rdl_abandon_follower_ingress(RaftDurableLog *log, uint64_t plsn,
                                 const void *descriptor, size_t descriptor_len,
                                 const RdlFollowerConflictProof *proof);
/* A durable abandon leaves an explicit unresolved conflict fence. While it
 * exists, checkpoint/snapshot and commits at the conflict boundary fail.
 * ENOENT means no pending conflict; no return value proves physical state. */
int rdl_first_follower_conflict(RaftDurableLog *log, uint64_t *plsn,
                                 RdlFollowerConflictProof *proof);
/* Caller must revalidate the matching durable RESOLVED/COMMIT_NEW PartWAL
 * intent, every replacement RDL/physical byte, and final checkpoint under
 * the same transition lock. Storage only verifies its own identities and
 * the replacement index/term or an exact empty cut at keep; final_plsn is
 * persisted as audit evidence. No pending record returns ENOENT: retry must
 * independently revalidate the resolved physical/RDL state. */
int rdl_complete_follower_conflict(RaftDurableLog *log, uint64_t plsn,
                                    const RdlFollowerConflictProof *proof,
                                    uint64_t final_plsn);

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

/* Reserve both the permanent identity-bound manifest and the empty/short
 * data inode with exclusive OS locks. No RDL header or event is written.
 * The caller must have independent, durable first-initialization authority;
 * resume_short is allowed only for an exact, separately verified STAGING
 * request, and never for a control group. A reservation is durable evidence,
 * not proof that any existing historical state is pristine. A failure may
 * leave either file and must never be cleaned automatically. `lock_busy` is
 * set only for a real nonblocking lock conflict. */
RdlInitReservation *rdl_reserve_initial(const char *path, const RdlIdentity *identity,
                                        int resume_short, int *lock_busy);
/* On success consumes reservation and returns an ordinary journal handle;
 * on failure leaves reservation owned by caller, poisoned, for release only. */
RaftDurableLog *rdl_finish_initial(RdlInitReservation *reservation);
void rdl_release_initial(RdlInitReservation *reservation);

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
/* Optional process-local reuse of an already validated, synced view. Park
 * releases the manifest lock. Reopen reacquires it and compares identity,
 * named inodes, size and nanosecond change stamps; any change takes the full
 * recovery/sync path above. Failed writes, truncation and snapshots cannot
 * be parked. Neither API grants a physical ParWAL proof or an ACK. */
RaftDurableLog *rdl_reuse_open(RaftDurableLog **parked, const char *path,
                              const RdlIdentity *identity,
                              uint64_t required_commit_floor, int *lock_busy);
/* unchanged is set only after the SAME process reacquires both locks and
 * verifies the exact already-synced data/manifest inodes and change stamps.
 * Full recovery, replacement, truncation, fork and identity changes return
 * zero. A derived read-only view also needs its own exact identity key. */
RaftDurableLog *rdl_reuse_open_checked(RaftDurableLog **parked, const char *path,
                                      const RdlIdentity *identity,
                                      uint64_t required_commit_floor, int *lock_busy,
                                      int *unchanged);
void rdl_reuse_park(RaftDurableLog **parked, RaftDurableLog *log);
/* Retained allocation charge, NOT a durability/identity proof. UINT64_MAX
 * denotes an ineligible (poisoned/truncated/snapshotted) view. Callers with
 * multiple parked handles must enforce their aggregate budget separately.
 * The ordinary park API retains its 1 MiB per-view allocation limit. */
uint64_t rdl_reuse_charge(const RaftDurableLog *log);
void rdl_reuse_park_bounded(RaftDurableLog **parked, RaftDurableLog *log,
                             uint64_t max_retained_bytes);

/* Zero means the event is durably synced. -1 means failure, with errno set;
 * an event write/fsync error makes the handle permanently unusable. The file may
 * already contain the event after an error, so callers must treat its outcome
 * as unknown and reconcile after reopening, not blindly reuse an index. */
int rdl_append(RaftDurableLog *log, uint64_t index, uint64_t term,
               const void *payload, size_t payload_len);
int rdl_commit(RaftDurableLog *log, uint64_t index);
int rdl_truncate(RaftDurableLog *log, uint64_t last_index);

/* Persisted protocol capability. It is monotonic and bound to the journal
 * identity: v4 data voters or v3 control group, respectively. Older readers
 * reject the capability event. This API does not negotiate with peers or
 * grant voting. */
#define RDL_CAP_CLEANUP_FENCE UINT64_C(1)
/* Control-group capability only; it is not proof of a quorum upgrade. */
#define RDL_CAP_CONTROL_ANCHOR UINT64_C(2)
/* Separate control capability for authenticated managed-database binding. */
#define RDL_CAP_CONTROL_DB_BIND UINT64_C(4)
/* Data-group wire-format gate for durable driver participant/seal records. */
#define RDL_CAP_DTX_DRIVER UINT64_C(8)
/* Control-group protocol marker for authenticated node identities. */
#define RDL_CAP_CONTROL_AUTH UINT64_C(16)
int rdl_enable_capabilities(RaftDurableLog *log, uint64_t required);
int rdl_get_capabilities(RaftDurableLog *log, uint64_t *out);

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
/* Finish publication of the current typed control image. Only a checkpoint
 * for this base, recovered from the named journal or synced by this handle,
 * discharges the obligation. Retrying a published cut does not rotate it. */
int rdl_checkpoint_control_image(RaftDurableLog *log);

/* Mutations may trigger a maintenance checkpoint. A private-file write or
 * pre-rename sync failure leaves the independently synced Raft event and old
 * named file authoritative. A post-rename unknown outcome poisons the handle
 * and makes the mutation return -1 for recovery to resolve. */

/* A completed snapshot can advance the retained base. keep_tail requires an
 * existing entry at (index,term), or the current base. A replacement snapshot
 * discards an incompatible uncommitted suffix. The snapshot event and payload
 * are fsynced before the in-memory base changes. Index zero is invalid.
 * At the existing base, different payload bytes fail with EEXIST. An exact
 * retry preserves the suffix when keep_tail is set; keep_tail=0 may still
 * explicitly discard an uncommitted suffix. A matching retry that does not
 * discard a suffix returns without appending another event. Exact retries
 * preserve a later configuration checkpoint even when discarding a suffix;
 * the latter is persisted as a truncation. Older streams remain readable
 * under their original replay rules. */
int rdl_snapshot(RaftDurableLog *log, uint64_t index, uint64_t term,
                 const void *payload, size_t payload_len, int keep_tail);
/* Internal primitive of rni_control_image_install_matching. The caller must
 * independently match the full reduced checkpoint before storing it. Generic
 * snapshots have no such provenance and cannot be opened as a control image. */
int rdl_store_local_control_image(RaftDurableLog *log, const unsigned char cluster[16],
                                  uint64_t index, uint64_t term, const void *payload, size_t length);
int rdl_get_local_control_image(RaftDurableLog *log, uint64_t *index,uint64_t *term,
                                const void **payload,size_t *length);
int rdl_get_snapshot(RaftDurableLog *log, uint64_t *index, uint64_t *term,
                     const void **payload, size_t *payload_len);

/* A configuration-only recovery checkpoint at an already committed boundary.
 * Unlike a full state-machine snapshot, this retains every live descriptor,
 * does not advance base/commit/applied, and cannot authorize InstallSnapshot.
 * The caller must encode the committed configuration, prove its provenance
 * against the retained prefix on recovery, and retain identity/request history.
 * Repeating identical bytes at the same boundary is idempotent; a conflicting
 * value or regression is rejected. Installing a new full state snapshot clears
 * this cache; an exact retry of the current snapshot preserves it.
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
/* The cut retains its term even after removal of the exact descriptor. */
int rdl_term_at(RaftDurableLog *log, uint64_t index, uint64_t *term);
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


/* A data image contains a directed physical FULL..END and recovery evidence
 * for native decisions, ownership and retries. Only the independently matched
 * local image event can supply historical evidence. Ordinary rdl_get still
 * returns ENOENT for removed descriptors. */
#define RDL_DATA_IMAGE_HEADER 128U
#define RDL_DATA_IMAGE_MAX_ENTRIES 65536U
int rdl_data_evidence_ready(RaftDurableLog *log);
int rdl_evidence_get(RaftDurableLog *log,uint64_t index,uint64_t *term,
                     const void **bytes,size_t *length);
int rdl_visit_evidence(RaftDurableLog *log,uint64_t first,size_t count,
                       RdlCommittedVisitor visit,void *arg,uint64_t *visited);
int rdl_visit_committed_evidence(RaftDurableLog *log,uint64_t first,size_t count,
                                 RdlCommittedVisitor visit,void *arg,uint64_t *visited);
int rdl_build_data_image(RaftDurableLog *log,uint32_t target,const unsigned char request[16],
                         uint64_t authorization,uint64_t first,uint64_t cut,
                         uint64_t first_plsn,uint64_t end_plsn,
                         const void *config,size_t config_length,
                         unsigned char **out,size_t *length);
int rdl_install_matching_data_image(RaftDurableLog *log,const void *image,size_t length);
int rdl_checkpoint_data_image(RaftDurableLog *log);
#endif
