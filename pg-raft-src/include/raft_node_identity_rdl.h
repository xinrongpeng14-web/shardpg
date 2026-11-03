/* Recovery verifier, NOT a vote or peer-identity admission API. */
#ifndef RAFT_NODE_IDENTITY_RDL_H
#define RAFT_NODE_IDENTITY_RDL_H
#include "raft_node_identity.h"
#include "raft_durable_log.h"

/* Caller must validate the genesis certificate and local PGDATA identity from
 * protected, stopped/initialized storage; expected_voters are the separately
 * validated immutable bootstrap list. Caller must serialize this scan against
 * the control group's mutations with the same transition lock and bind the
 * local node incarnation to its own durable local certificate. The journal
 * open re-syncs before publication. A previously acknowledged commit floor
 * from trusted hardstate is mandatory. Snapshots/base>0 are not supported.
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
/* Actual append-path precondition for STAGING/address/activation. Activation
 * requires a prior durable address; the leader separately proves catch-up.
 * The caller has already
 * verified the journal identity, genesis, leader and serialized mutation. */
int rni_management_validate_append(RaftDurableLog *log, const RniGenesis *genesis,
                              uint64_t index, uint64_t term, const char *payload);
/* Exact request deduplication against independent RDL; 0/1/2 = absent/
 * committed/uncommitted, -1 = invalid or conflicting request reuse. */
int rni_management_request_lookup(RaftDurableLog *log, const char *payload, uint64_t *found);
#endif
