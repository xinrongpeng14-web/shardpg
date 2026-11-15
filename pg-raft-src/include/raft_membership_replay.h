/* Journal membership records/replay; representation checks do not prove genesis,
 * acknowledgement durability, learner baseline, or local-incarnation authority. */
#ifndef RAFT_MEMBERSHIP_REPLAY_H
#define RAFT_MEMBERSHIP_REPLAY_H
#include "raft_membership.h"

#define RAFT_MEMBERSHIP_RECORD_MAX 768U
#define RAFT_CLEANUP_RECORD_MAX 384U
#define RAFT_OP_CLEANUP_BEGIN "OP_CLEANUP_BEGIN"
#define RAFT_OP_CLEANUP_RELEASE "OP_CLEANUP_RELEASE"

typedef struct RaftMembershipReplay
{
    RaftMembershipMachine machine;
    uint64_t next_index;
    uint64_t end_index;
    uint64_t commit_index;
    uint64_t previous_term;
    uint32_t allow_cleanup_fence; /* only with validated identity-bound RDL capability */
} RaftMembershipReplay;

/* Durable request lookup scans the entire retained journal, including its
 * uncommitted suffix. A UUID is forever bound to the same exact fence. */
typedef struct RaftCleanupRequestScan
{
    RaftCleanupFence wanted;
    uint64_t begin_index;
    uint64_t release_index;
} RaftCleanupRequestScan;

/* Payload is a canonical JSON object; no caller may accept noncanonical or
 * oversized inputs. Configuration index/term must match the enclosing RDL
 * entry. A positive-size output always includes its trailing NUL. */
int raft_membership_record_encode(RaftMembershipEvent event, uint32_t target,
                                  const RaftMembershipConfig *config,
                                  char *out, size_t cap);
int raft_membership_record_decode(const char *payload, uint64_t entry_index,
                                  uint64_t entry_term, RaftMembershipEvent *event,
                                  uint32_t *target, RaftMembershipConfig *config);

/* Only an independently proven, placement-only control allocation authorizes
 * the initial index-zero configuration. Feed every RDL entry from index one,
 * including non-config entries (payload=NULL); finish is required. Compacted
 * logs cannot use this interface until a trusted snapshot is integrated. */
int raft_membership_replay_begin(RaftMembershipReplay *r,
                                 const RaftMembershipConfig *proven_genesis,
                                 uint64_t last_index, uint64_t commit_index);
/* Control genesis is independently bound to immutable UUID and voter list;
 * the caller must validate that manifest and supply its exact sorted voters. */
int raft_membership_replay_begin_control(RaftMembershipReplay *r,
                                         const RaftMembershipConfig *manifest_genesis,
                                         uint64_t last_index, uint64_t commit_index);
int raft_membership_replay_entry(RaftMembershipReplay *r, uint64_t index,
                                 uint64_t term, const char *config_payload);
/* Canonical, bounded encoding for the data-group cleanup fence. The enclosing
 * journal supplies index/term. Decoding alone is not a route or deletion proof. */
int raft_cleanup_fence_encode(int release, const RaftCleanupFence *fence,
                              char *out, size_t cap);
int raft_cleanup_fence_decode(const char *payload, int *release,
                              RaftCleanupFence *fence);
int raft_cleanup_request_scan_begin(RaftCleanupRequestScan *scan,
                                    const RaftCleanupFence *wanted);
/* Returns 1 for matching UUID with different contents; -1 for invalid history. */
int raft_cleanup_request_scan_entry(RaftCleanupRequestScan *scan, uint64_t index,
                                   const char *operation, const char *payload);
int raft_membership_replay_entry_fenced(RaftMembershipReplay *r, uint64_t index,
                                        uint64_t term, const char *operation,
                                        const char *payload);
/* Restore a configuration-only checkpoint after replay has independently
 * verified the complete prefix through that exact committed boundary. This
 * compares canonical configuration bytes, identity and term, then starts the
 * remaining replay from the checkpoint (including a committed JOINT state).
 * It cannot be used to skip provenance or install a physical/control snapshot.
 * On error the replay state is unchanged. */
int raft_membership_replay_checkpoint(RaftMembershipReplay *r,
                                      const RaftMembershipConfig *checkpoint,
                                      uint64_t index, uint64_t term);
int raft_membership_replay_finish(const RaftMembershipReplay *r,
                                  RaftMembershipMachine *out);
#endif
