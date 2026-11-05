/* Durable target-local invitation receipt. This is STAGING evidence only;
 * it creates no consensus journal, physical baseline, route or voting right.
 * Caller holds the group transition lock and verifies fresh authenticated
 * source proof plus the independently committed control allocation. */
#ifndef RAFT_LEARNER_STAGE_H
#define RAFT_LEARNER_STAGE_H
#include "raft_data_prefix.h"
#include "raft_local_incarnation.h"
#include "raft_node_identity.h"
typedef struct RlsIdentity
{
    RliIdentity local;
    uint64_t group, generation, incarnation;
    RniNodeIdentity source;
    unsigned char request[16];
} RlsIdentity;
/* First call atomically publishes and syncs a complete immutable receipt.
 * Exact identity retry resynchronizes the same file and validates that its
 * original committed prefix is contained in fresh authenticated evidence.
 * A corrupt, foreign or contradictory existing receipt is never replaced.
 * Temporary files left by an interrupted first publication have no authority.
 * The caller must NEVER use absence to recreate ACTIVE or historical state.
 * Returns 0; already_existing distinguishes initial publication from retry.
 * On error outcome may be unknown; inspect/retry the SAME invitation. */
int rls_store(const char *directory, const RlsIdentity *identity,
              const RaftMembershipConfig *genesis, const void *fresh, size_t length,
              uint64_t source_term, int *already_existing, uint64_t *stored_commit);
#endif
