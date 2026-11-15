/* Private companion to pg_raft_initdb; not a legacy migration utility. */
#include "raft_seen_index.h"
#include "raft_cluster_identity.h"
#include "raft_local_incarnation.h"
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

int main(int argc, char **argv)
{
    unsigned char incarnation[16];
    unsigned char cluster_uuid[16];
    uint32_t bootstrap_voters[RCI_MAX_BOOTSTRAP_VOTERS], n_voters;
    uint64_t sid, node;
    RliIdentity local_identity;
    char *end;
    RaftSeenIndex *history;
    int i;

    if (argc != 6 || rci_parse_uuid(argv[4], cluster_uuid) < 0 ||
        rci_parse_voters(argv[5], bootstrap_voters, &n_voters) < 0) return 2;
    errno = 0;
    sid = strtoull(argv[2], &end, 10);
    if (errno || argv[2][0] < '0' || argv[2][0] > '9' || *end || !sid) return 2;
    node = strtoull(argv[3], &end, 10);
    if (errno || argv[3][0] < '0' || argv[3][0] > '9' || *end || !node || node > 32767) {
        fprintf(stderr, "node ID must be 1..32767: VACU high-bit GXID recovery is not yet supported\n");
        return 2;
    }
    for (i = 0; i < (int)n_voters; i++)
        if (bootstrap_voters[i] > 32767) {
            fprintf(stderr, "bootstrap voter ID exceeds 32767: VACU high-bit GXID recovery is not yet supported\n");
            return 2;
        }
    for (i = 0; i < 8; i++)
    {
        incarnation[i] = (unsigned char) (sid >> (8 * i));
        incarnation[8 + i] = (unsigned char) (node >> (8 * i));
    }
    history = rsi_create(argv[1], sid, incarnation);
    if (!history) { perror("cannot initialize node history"); return 1; }
    rsi_close(history);
    local_identity.system_identifier = sid;
    local_identity.node_id = (uint32_t) node;
    for (i = 0; i < RLI_UUID_LEN; i++)
        local_identity.cluster_uuid[i] = cluster_uuid[i];
    if (rli_create(argv[1], &local_identity) < 0)
    {
        perror("cannot initialize local replica incarnation history; partial PGDATA retained");
        return 1;
    }
    /* The immutable identity is the final init certificate. If any earlier
     * component fails, a partial PGDATA has no identity and cannot vote. */
    if (rci_create(argv[1], sid, (uint32_t) node, cluster_uuid,
                   bootstrap_voters, n_voters) < 0)
    {
        perror("cannot initialize cluster identity; partial PGDATA retained");
        return 1;
    }
    return 0;
}
