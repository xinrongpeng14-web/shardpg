#ifndef RAFT_PEER_AUTH_H
#define RAFT_PEER_AUTH_H

#include <stdbool.h>
#include <stdint.h>
#include "raft_node_identity.h"

/* Backend-local integration point. A provider must independently verify the
 * exact committed pair credential, endpoint identities and global uniqueness.
 * It must use an already established non-revocable backend-local scope: no SPI,
 * waits or new locks while called under a group transition. It may examine the
 * secret only during the call and must never log or retain it. A successful call
 * is not a quorum, read barrier or revocation lease. */
typedef struct RaftPairCredentialVerifierV1
{
    uint32_t version, size;
    bool (*verify)(const RniNodeIdentity *source, const RniNodeIdentity *target,
                   uint64_t ledger_index, const char *principal, const char *secret);
} RaftPairCredentialVerifierV1;

#endif
