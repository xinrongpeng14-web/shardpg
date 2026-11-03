/* Offline recovery of one damaged/missing local identity certificate. */
#include "raft_cluster_identity.h"

#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>

static int
parse_u64(const char *text, uint64_t *value)
{
    char *end;
    unsigned long long parsed;
    if (!text || text[0]<'0' || text[0]>'9') return -1;
    errno=0;
    parsed=strtoull(text,&end,10);
    if (errno || *end || parsed==0) return -1;
    *value=(uint64_t)parsed;
    return 0;
}

int
main(int argc, char **argv)
{
    uint64_t sid, node;
    uint32_t voters[RCI_MAX_BOOTSTRAP_VOTERS], n_voters;
    unsigned char uuid[16];

    if (argc!=7 || parse_u64(argv[3],&sid)<0 ||
        parse_u64(argv[4],&node)<0 || node>=65535 ||
        rci_parse_uuid(argv[5],uuid)<0 ||
        rci_parse_voters(argv[6],voters,&n_voters)<0)
    {
        fprintf(stderr,"usage: pg_raft_repair_cluster_identity PGDATA BACKUP_DIR SYSTEM_ID NODE_ID CLUSTER_UUID GENESIS_VOTERS\n");
        return 2;
    }
    if (rci_restore_from_backup(argv[1],argv[2],sid,(uint32_t)node,
                                uuid,voters,n_voters)<0)
    {
        perror("cluster identity repair refused or failed; retain both directories and evidence");
        return 1;
    }
    puts("Local identity restored from validated backup; validate hardstate, journal and membership before startup.");
    return 0;
}
