/* Bounded committed-prefix evidence for a control leader unknown to a lagging
 * receiver. This is NOT a quorum certificate, node authentication, a snapshot
 * installation, or permission to vote. It is used only between authenticated,
 * non-Byzantine peers with the same independently validated genesis certificate.
 * The receiver must compare its entire committed prefix before allowing exact
 * catch-up entries; all ordinary durable append/commit checks still apply. */
#ifndef RAFT_CONTROL_PREFIX_H
#define RAFT_CONTROL_PREFIX_H
#include "raft_durable_log.h"
#include "raft_node_identity.h"
#include "raft_membership_replay.h"
#define RCP_MAX_BYTES (16U * 1024U * 1024U)
#define RCP_MAX_ENTRIES 65536U
typedef struct RcpEntry
{
    uint64_t term;
    const unsigned char *bytes;
    size_t length;
} RcpEntry;
typedef struct RcpProof
{
    uint32_t leader;
    uint64_t term;
    uint64_t committed;
    uint64_t capabilities; /* must exactly match the receiver's durable RDL */
    RniNodeIdentity identity;
    RaftMembershipConfig config;
    RcpEntry *entries;
} RcpProof;
/* The image reader must verify the original descriptor-chain seal and deliver
 * exactly indexes 1..cut with the original terms, in order. */
typedef int (*RcpImageVisitor)(void *ctx,RaftDurableLog *log,uint64_t cut,uint64_t epoch,
                               RdlCommittedVisitor visitor,void *arg);
int rcp_build_with_image(RaftDurableLog *log,const RniGenesis *genesis,uint32_t leader,uint64_t term,
                         RcpImageVisitor image,void *ctx,unsigned char **bytes,size_t *length);
int rcp_matches_with_image(RaftDurableLog *log,const RcpProof *proof,int allow_format_upgrade,
                           RcpImageVisitor image,void *ctx);
/* Build copies independently durable committed RDL only, retaining every
 * descriptor from genesis. Caller holds the transition lock, binds the RDL's
 * identity, and verifies it is still the leader in this term before sending.
 * The committed tail must belong to that term. Returned bytes use malloc. */
int rcp_build(RaftDurableLog *log, const RniGenesis *genesis,
               uint32_t leader, uint64_t term, unsigned char **bytes, size_t *length);
/* Complete canonical membership and node-history replay. On success entries
 * borrow the input buffer, which must outlive the proof. rcp_release frees the
 * entry array only. Output is unchanged on failure. */
int rcp_decode(const void *bytes, size_t length, const RniGenesis *genesis,
                uint32_t leader, uint64_t term, RcpProof *out);
/* Same full prefix/configuration/retirement verification, additionally
 * reporting the exact target incarnation's state from that replay. */
int rcp_decode_target(const void *bytes, size_t length, const RniGenesis *genesis,
                       uint32_t leader, uint64_t term, const RniNodeIdentity *target,
                       int *target_state, RcpProof *out);
void rcp_release(RcpProof *proof);
/* Compare every byte through the local committed cursor. This does not mutate
 * logs or install remote state; an uncommitted conflicting tail is left for
 * the normal term-bound AppendEntries conflict protocol. */
int rcp_matches_committed(RaftDurableLog *local, const RcpProof *proof);
/* Still compares every local committed byte. Permits only a monotonic known
 * ANCHOR/DB_BIND reader-format difference, never AUTH upgrade or downgrade.
 * This does not upgrade the RDL or authorize membership. The runtime caller
 * must independently prove an exact STAGING nonvoter, serialize the change,
 * sync the new minimum format, then repeat the ordinary strict comparison. */
int rcp_matches_committed_for_format_upgrade(RaftDurableLog *local, const RcpProof *proof);
/* Scope an exception to a byte-identical entry in the proven prefix, or a
 * matching heartbeat. Never authorize later user work or a higher term. */
int rcp_allows_append(const RcpProof *proof, uint32_t leader, uint64_t term,
                       uint64_t local_committed, uint64_t prev, uint64_t prev_term,
                       uint64_t leader_commit, uint64_t index, uint64_t entry_term,
                       const char *operation, const char *payload);
#endif
