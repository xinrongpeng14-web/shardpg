/* Delivery history is not voting membership. Rebuild from the validated
 * genesis and COMMITTED configurations in the retained journal. Former
 * replicas must still receive FINAL after being offline at its commit.
 * A future compacting snapshot must retain this history as well. */
#ifndef RAFT_REPLICA_DELIVERY_H
#define RAFT_REPLICA_DELIVERY_H
#include "raft_membership.h"

#define RAFT_REPLICA_DELIVERY_BYTES 8192U

static inline void
raft_replica_delivery_remember(unsigned char *set, uint32_t node)
{
    if (node > 0 && node < UINT16_MAX)
        set[node / 8] |= (unsigned char)(1U << (node % 8));
}

static inline int
raft_replica_delivery_contains(const unsigned char *set, uint32_t node)
{
    return node > 0 && node < UINT16_MAX &&
           (set[node / 8] & (unsigned char)(1U << (node % 8))) != 0;
}

/* Configurations passed here have already been validated by the membership
 * state machine. This function never modifies that state machine. */
static inline void
raft_replica_delivery_config(unsigned char *set, const RaftMembershipConfig *c)
{
    uint16_t i;
    for (i = 0; i < c->old_count; i++)
        raft_replica_delivery_remember(set, c->old_voters[i]);
    for (i = 0; i < c->new_count; i++)
        raft_replica_delivery_remember(set, c->new_voters[i]);
    for (i = 0; i < c->learner_count; i++)
        raft_replica_delivery_remember(set, c->learners[i]);
}
#endif
