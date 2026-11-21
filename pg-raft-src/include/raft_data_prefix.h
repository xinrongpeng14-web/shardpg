/* Complete retained data-log prefix for a specific committed learner request.
 * This is transport evidence, not a physical snapshot or a vote certificate.
 * The receiver must independently validate the control allocation, authenticated
 * source incarnation, local baseline/RLI, ParWAL bytes and physical replay.
 * No output of this module alone may publish a voting replica or a route. */
#ifndef RAFT_DATA_PREFIX_H
#define RAFT_DATA_PREFIX_H
#include "raft_durable_log.h"
#include "raft_membership_replay.h"
#define RDP_MAX_BYTES (16U * 1024U * 1024U)
#define RDP_MAX_ENTRIES 65536U
typedef struct RdpEntry
{
    uint64_t term;
    const unsigned char *bytes;
    size_t length;
} RdpEntry;
typedef struct RdpProof
{
    uint32_t source, target;
    uint64_t term, committed, invitation_index, capabilities;
    unsigned char request[16];
    RaftMembershipConfig config;
    RdpEntry *entries;
} RdpProof;
/* Caller binds an open local RDL to this group/incarnation, holds its group
 * transition lock, and verifies current leadership and no pending CONFIG.
 * Only the committed prefix is copied; its tail must be in the current term.
 * Refuses compacted histories and prefixes beyond explicit transfer bounds.
 * Returned bytes are malloc-owned and have no target-local node/OID values. */
int rdp_build(RaftDurableLog *log, const RaftMembershipConfig *genesis,
               uint32_t source, uint32_t target, uint64_t term,
               const unsigned char request[16], unsigned char **bytes, size_t *length);
/* genesis comes from independently committed control allocation, never from
 * the supplied prefix. Validates every descriptor and membership transition,
 * exact latest learner invitation, and a stable committed voter/learner set.
 * Version 1 retains a zero minimum format. Version 2 carries the actual
 * known data-journal reader minimum, including retained cleanup history.
 * A fresh authenticated source response is still required before activation.
 * Entries borrow input bytes; outputs are unchanged on failure. */
int rdp_decode(const void *bytes, size_t length, const RaftMembershipConfig *genesis,
                uint32_t source, uint32_t target, uint64_t term,
                const unsigned char request[16], RdpProof *out);
/* Import into an identity-bound, never-voted STAGING learner journal only.
 * Caller proves durable local STAGING incarnation and committed empty-schema
 * origin; no live voter/ACTIVE journal may enter this path. The source proof
 * is revalidated, all existing entries must match exactly, and only a missing
 * suffix is appended. The full imported prefix is committed independently;
 * this alone is NOT a target ACK or apply proof. Physical ParWAL, baseline,
 * recovery admission and member promotion remain mandatory separate steps.
 * No truncation, snapshot, or overwrite is allowed. Failure is an unknown
 * outcome; reopen/validate and retry the same invitation and origin bytes. */
int rdp_import_staged(RaftDurableLog *log, const RaftMembershipConfig *genesis,
                      uint32_t source, uint32_t target, uint64_t term,
                      const unsigned char request[16], const void *bytes, size_t length,
                      const void *origin, size_t origin_length, uint64_t *imported);
typedef struct RdpBaselineRel
{
    uint32_t spc, db, relnum;
    uint8_t role, ord;
} RdpBaselineRel;
typedef struct RdpBaseline
{
    uint64_t base_plsn, end_plsn, base_index, end_index;
    uint32_t nrels;
    RdpBaselineRel rels[32];
} RdpBaseline;
/* First completed FULL/END targeted at this learner after its exact invitation.
 * Only call on rdp_decode-verified proof. Returns 1 complete, 0 absent/incomplete,
 * -1 malformed. Coordinates are ParWAL PLSNs, NOT Raft indices or PG WAL LSNs.
 * The plan does not claim target replay or authorize membership/route changes. */
int rdp_find_baseline(const RdpProof *proof, RdpBaseline *out);
/* Derive the remote fileset at a durable physical replay checkpoint from
 * committed FILESET_UPDATE history, keeping the immutable original baseline.
 * A newer targeted FULL for this replica requires separate re-admission and
 * is rejected. Caller separately verifies local files, exact ParWAL bytes,
 * persisted locmap, node incarnation and checkpoint. */
int rdp_mapping_at(RaftDurableLog *log,const RdpBaseline *baseline,
                   uint32_t target,uint64_t checkpoint,RdpBaseline *out);
/* One immutable recovery request for the original placement. The request is
 * an ordinary replicated descriptor, never a membership change or local
 * cursor reset. Scan includes pending entries for UUID collision/retry but a
 * baseline is usable only after the request and complete FULL/END commit.
 * Returns 0 absent, 1 same request (or request==NULL), 2 another UUID, -1 bad.
 * Caller binds local RLI/physical identity and serializes leader mutations. */
int rdp_original_payload(uint32_t target,const unsigned char request[16],char out[64]);
int rdp_original_recovery(RaftDurableLog *log,const RaftMembershipConfig *genesis,
                           uint32_t target,const unsigned char *request,
                           uint64_t *index,int *committed,RdpBaseline *baseline);
int
rdp_original_image(RaftDurableLog *log, const RaftMembershipConfig *genesis,
                   const unsigned char request[16], unsigned char **image, size_t *size);
void rdp_release(RdpProof *proof);
#endif
