/* Offline exact-backup repair; never creates or guesses missing history. */
#include "raft_cluster_identity.h"
#include "raft_local_incarnation.h"

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

static int parse_number(const char *text, uint64_t *out)
{
    char *end;
    unsigned long long value;
    if (!text || text[0] < '0' || text[0] > '9') return -1;
    errno = 0;
    value = strtoull(text, &end, 10);
    if (errno || *end || value == 0) return -1;
    *out = (uint64_t) value;
    return 0;
}

int main(int argc, char **argv)
{
    uint64_t sid, node;
    RliIdentity id;

    if (argc != 7 || parse_number(argv[3], &sid) < 0 ||
        parse_number(argv[4], &node) < 0 || node >= 65535 ||
        rci_parse_uuid(argv[5], id.cluster_uuid) < 0)
    {
        fprintf(stderr, "usage: pg_raft_repair_local_incarnation PGDATA BACKUP_DIR SYSTEM_ID NODE_ID CLUSTER_UUID lock|history|witness\n");
        return 2;
    }
    id.system_identifier = sid;
    id.node_id = (uint32_t) node;
    if (rli_restore_one_component(argv[1], argv[2], &id, argv[6]) < 0)
    {
        perror("local incarnation component repair refused or failed; retain target and exact backup");
        return 1;
    }
    puts("Local incarnation component restored from exact backup; verify committed config and baseline before joining.");
    return 0;
}
