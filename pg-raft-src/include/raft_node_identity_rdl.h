/* Recovery verifier, NOT a vote or peer-identity admission API. */
#ifndef RAFT_NODE_IDENTITY_RDL_H
#define RAFT_NODE_IDENTITY_RDL_H
#include "raft_node_identity.h"
#include "raft_durable_log.h"
#include "raft_membership.h"

/* Read one committed native identity event from the image or retained suffix. */
int rni_committed_identity_entry(RaftDurableLog *log,const RniGenesis *genesis,uint64_t index,
                                 uint64_t *term,char operation[32],char body[768]);

/* Export a control-state envelope with the caller's applied projection, immutable
 * genesis and the identity/membership reducer inputs at this committed cut.
 * Projection bytes are opaque here. A decoder is not a membership certificate.
 * Returned storage uses malloc and is owned by the caller. */
int rni_control_image_build(RaftDurableLog *log, const RniGenesis *genesis,
                            uint64_t index, uint64_t term,
                            const void *projection, size_t projection_length,
                            unsigned char **image, size_t *image_length);

/* Copy the actual term at each compacted index from the native frames.
 * Terms alone never establish the operation at an index. */
int rni_control_image_terms(RaftDurableLog *log, const RniGenesis *genesis,
                            uint64_t cut, uint64_t epoch, uint64_t *terms);

/* Reconstruct committed and pending control configurations through end from
 * the pinned genesis, a verified image if present, and the retained suffix. */
int rni_control_membership_at(RaftDurableLog *log,const RniGenesis *genesis,
                              uint64_t end,RaftMembershipMachine *machine);

/* Only a receiver with its own fully applied projection and committed history
 * at this cut may install this way. The original journal handle remains held
 * while comparing every byte and persisting the verified image. */
int rni_control_image_install_matching(RaftDurableLog *log,const RniGenesis *genesis,
                                       uint64_t index,uint64_t term,const void *projection,
                                       size_t projection_length,const void *candidate,size_t length);

/* Caller must validate the genesis certificate and local PGDATA identity from
 * protected, stopped/initialized storage; expected_voters are the separately
 * validated immutable bootstrap list. Caller must serialize this scan against
 * the control group's mutations with the same transition lock and bind the
 * local node incarnation to its own durable local certificate. The journal
 * open re-syncs before publication. A previously acknowledged commit floor
 * from trusted hardstate is mandatory. A nonzero base requires a typed, locally
 * verified control image with exactly the pinned genesis.
 * On success out and all cursors are published together; local_state is
 * RNI_STAGING/ACTIVE/RETIRED for the exact identity, 0 for an absent node.
 * A mismatched reused node ID returns -1. Only STAGING may enter a separately
 * verified nonvoting learner protocol; absent/retired must not be treated as
 * staging. This does not
 * authenticate a remote peer, prove CONFIG membership or prevent whole-PGDATA
 * rollback/cloning; these require independent protocols. */
int rni_ledger_recover_rdl(const char *journal_path, const RdlIdentity *rdl_identity,
                           const RniGenesis *genesis, const uint32_t *expected_voters,
                           size_t voter_count, const RniNodeIdentity *local_identity,
                           uint64_t required_commit_floor, RniNodeLedger *out,
                           uint64_t *commit_out, uint64_t *last_out, int *local_state);
/* Same complete committed-prefix verification, without evaluating a local
 * identity. The caller must then use rni_ledger_lookup and compare the real
 * PG system identifier before using any local role or peer credential. */
int rni_ledger_recover_all(const char *journal_path, const RdlIdentity *rdl_identity,
                           const RniGenesis *genesis, const uint32_t *expected_voters,
                           size_t voter_count, uint64_t required_commit_floor,
                           RniNodeLedger *out, uint64_t *commit_out, uint64_t *last_out);
/* Bounded process-local read view for repeated peer/heartbeat admission.
 * The caller still reads/validates the real local and genesis certificates
 * and serializes journal access on EVERY call. Only unchanged, independently
 * synced RDL bytes and the exact genesis/voters/local identity can reuse the
 * previous complete reducer result. All other cases use complete recovery.
 * No locks are retained between calls. The cache grants neither a vote nor
 * physical-data authority. Outputs remain untouched on failure. */
typedef struct RniLedgerRecoveryCache RniLedgerRecoveryCache;
int rni_ledger_refresh_rdl(RniLedgerRecoveryCache **cache,
                           const char *journal_path, const RdlIdentity *rdl_identity,
                           const RniGenesis *genesis, const uint32_t *expected_voters,
                           size_t voter_count, const RniNodeIdentity *local_identity,
                           uint64_t required_commit_floor, RniNodeLedger *out,
                           uint64_t *commit_out, uint64_t *last_out, int *local_state);
void rni_ledger_recovery_forget(RniLedgerRecoveryCache **cache);
/* Verify a committed OP_NODE_STATUS descriptor at its exact independent RDL
 * index, term and payload and reconstruct the identity ledger immediately
 * BEFORE that descriptor.  All preceding descriptors, including the control
 * membership proof required by each RETIRE, are checked in order.  The caller
 * must open the group-0/generation-1 RDL using an independently verified
 * cluster identity and genesis, serialize access to its journal handle, and
 * validate the JSON payload (including node_id/status) before using the
 * returned ledger to decide an application.  This function neither parses nor
 * assigns an incarnation to the status event, and a later active incarnation
 * cannot prove the origin of a legacy status event.  An event at/before the compacted base and incomplete,
 * mismatched or uncommitted history fail closed.  Output is untouched on any
 * failure.  This scan is O(index) plus retirement proofs and is not a cache or
 * an authorization, vote, physical-data or snapshot proof. */
int rni_ledger_before_status(RaftDurableLog *log, const RniGenesis *genesis,
                             uint64_t index, uint64_t term, const char *payload,
                             RniNodeLedger *out);
/* Actual append-path precondition for STAGING/address/activation. Activation
 * requires a prior durable address; the leader separately proves catch-up.
 * The caller has already
 * verified the journal identity, genesis, leader and serialized mutation. */
int rni_management_validate_append(RaftDurableLog *log, const RniGenesis *genesis,
                              uint64_t index, uint64_t term, const char *payload);
/* Exact request deduplication against independent RDL; 0/1/2 = absent/
 * committed/uncommitted, -1 = invalid or conflicting request reuse. */
int rni_management_request_lookup(RaftDurableLog *log, const char *payload, uint64_t *found);
/* Auth events use their own canonical payload but the same globally unique
 * request namespace. These functions validate/replay the complete durable
 * prefix, including uncommitted records; they do not prove SCRAM identity,
 * capability compatibility, or a stage-specific activation probe. */
int rni_auth_management_validate_append(RaftDurableLog *log, const RniGenesis *genesis,
                                        uint64_t index, uint64_t term, const char *payload);
int rni_auth_management_request_lookup(RaftDurableLog *log, const char *payload,
                                       uint64_t *found);
/* Deterministic journal checks only: pristine bootstrap, authenticated
 * pending origin, all-voter upgrade and fresh quorum remain caller duties. */
int rni_rli_anchor_validate_append(RaftDurableLog *log,const RniGenesis *genesis,
                                   uint64_t index,uint64_t term,const char *payload);
int rni_rli_anchor_request_lookup(RaftDurableLog *log,const char *payload,uint64_t *found);
int rni_database_bind_validate_append(RaftDurableLog *log,const RniGenesis *genesis,
                                      uint64_t index,uint64_t term,const char *payload);
int rni_database_bind_request_lookup(RaftDurableLog *log,const char *payload,uint64_t *found);
int rni_feature_disabled_validate_append(RaftDurableLog *log,const RniGenesis *genesis,
                                          uint64_t index,uint64_t term,const char *payload);
int rni_feature_disabled_request_lookup(RaftDurableLog *log,const char *payload,uint64_t *found);
#endif
