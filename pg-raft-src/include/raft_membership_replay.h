/* Journal membership records/replay; representation checks do not prove genesis,
 * acknowledgement durability, learner baseline, or local-incarnation authority. */
#ifndef RAFT_MEMBERSHIP_REPLAY_H
#define RAFT_MEMBERSHIP_REPLAY_H
#include "raft_membership.h"

#define RAFT_MEMBERSHIP_RECORD_MAX 768U

typedef struct RaftMembershipReplay
{
    RaftMembershipMachine machine;
    uint64_t next_index;
    uint64_t end_index;
    uint64_t commit_index;
    uint64_t previous_term;
} RaftMembershipReplay;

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
