/* Shared control/data membership construction and evidence validation. These helpers do
 * not authenticate peers, perform consensus, or enable the capability gate. */
#ifndef RAFT_CONTROL_MEMBERSHIP_H
#define RAFT_CONTROL_MEMBERSHIP_H
#include "raft_membership.h"

/* Build a candidate only. Before journal append, the caller must verify the
 * leader term/config, committed request ledger, and (for promotion) target
 * catch-up proof under one transition boundary. FINAL reuses the joint UUID. */
int raft_control_build_change(const RaftMembershipMachine *machine,
                              RaftMembershipEvent event, uint32_t target,
                              const unsigned char request[16], uint64_t index,
                              uint64_t term, RaftMembershipConfig *out);

/* A leader removed by an uncommitted FINAL may finish replication in the
 * exact term that appended FINAL. It may neither campaign nor append new
 * work. After FINAL commits (or term changes) this exception ends. */
int raft_control_outgoing_leader_pending(const RaftMembershipMachine *machine,
                                        uint32_t leader, uint64_t term);

/* Receiver-side exception for retransmitting the exact pending FINAL or
 * announcing its commit. The sender must already have passed peer identity
 * authentication. No higher term, new command, vote or committed removal is
 * admitted; the normal durable prefix/byte checks still follow this test. */
int raft_control_outgoing_append_allowed(const RaftMembershipMachine *machine,
                                         uint32_t leader, uint64_t current_term,
                                         uint64_t request_term,
                                         uint64_t prev_index, uint64_t prev_term,
                                         uint64_t leader_commit,
                                         uint64_t entry_index, uint64_t entry_term,
                                         const char *config_payload);

/* Every field is an evidence claim, not self-authentication. The caller must
 * obtain remote fields over an identity-checked peer, obtain match_index and
 * ack_* from a durably acknowledged current-leader replication response, and
 * read local commit/last under the same transition lock used for proposing. */
typedef struct RaftControlCatchupEvidence
{
    uint32_t target_node;
    uint64_t leader_term;
    uint64_t ack_term;
    uint64_t ack_config_index;
    uint64_t ack_config_term;
    uint64_t local_last_index;
    uint64_t local_commit_index;
    uint64_t leader_match_index;
    uint64_t remote_last_index;
    uint64_t remote_commit_index;
    uint64_t remote_applied_index;
    RaftMembershipConfig remote_committed;
    RaftMembershipConfig remote_effective;
} RaftControlCatchupEvidence;
typedef struct RaftControlDurableAck RaftControlDurableAck;
/* 0 validates all representation, configuration and barrier relationships;
 * -1 refuses. It does not perform a network query, disk sync or baseline. */
int raft_control_validate_catchup(const RaftMembershipMachine *local,
                                  uint64_t expected_leader_term,
                                  const RaftControlCatchupEvidence *evidence,
                                  const RaftControlDurableAck *ack);

/* Per-peer proof candidate. Caller must only submit responses whose target
 * identity and durable RDL ACK were verified, while holding the same group
 * transition boundary used to inspect current leader term/config. */
struct RaftControlDurableAck
{
    unsigned char cluster_uuid[16];
    uint64_t group_id;
    uint64_t group_generation;
    uint64_t leader_term;
    uint64_t config_index;
    uint64_t config_term;
    uint64_t match_index;
    uint32_t peer_node;
    uint32_t valid;
    RaftMembershipConfig config;
};

/* Reject stale term/config requests and responses, nonmembers, self, invalid
 * ACKs, matches below this configuration or beyond the leader's log. This is
 * evidence for membership decisions, not a replacement for next_index used
 * while a learner is catching up from an earlier log prefix. The slot is unchanged on error;
 * same-term/config matches advance monotonically. A new config/term replaces
 * (does not inherit) old progress for the same peer. A freshly allocated slot
 * must be zero-initialized. This helper itself cannot prove fsync or identity. */
int raft_control_ack_update(RaftControlDurableAck *slot,
                            const RaftMembershipMachine *current,
                            uint32_t leader_node, uint64_t leader_term,
                            const RaftMembershipConfig *sent_config,
                            uint64_t sent_term, uint32_t peer_node,
                            uint64_t response_term, uint64_t match_index,
                            uint64_t leader_last_index, int durable_ack);

/* A bounded per-request scan state. Inputs must come in journal index order,
 * from an identity-checked un-compacted RDL; decode and durable commit cursor
 * must be validated before use. Absence in a truncated uncommitted suffix is
 * NOT a permanent reservation of that UUID across different leaders. */
typedef struct RaftControlRequestScan
{
    unsigned char request[16];
    RaftGroupIdentity identity;
    uint32_t identity_bound;
    uint64_t previous_index;
    uint64_t origin_index;
    uint64_t final_index;
    uint32_t origin_event;
    uint32_t origin_target;
    uint32_t failed;
} RaftControlRequestScan;
int raft_control_request_scan_begin(RaftControlRequestScan *scan, const unsigned char request[16]);
int raft_control_request_scan_observe(RaftControlRequestScan *scan, uint64_t index,
                                     RaftMembershipEvent event, uint32_t target,
                                     const RaftMembershipConfig *config);
/* Returns 1 matched, 0 absent (or joint exists but final not yet appended),
 * -1 inconsistent/parameter conflict. committed_out reflects only the given
 * independently validated committed floor. */
int raft_control_request_scan_result(const RaftControlRequestScan *scan,
                                     RaftMembershipEvent wanted, uint32_t target,
                                     uint64_t committed_index,
                                     uint64_t *index_out, int *committed_out);
#endif
