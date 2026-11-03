/* Offline one-component repair from a byte-identical, validated backup.
 * This intentionally never initializes history or hardstate and requires
 * operator-supplied original identity. The library refuses a live PGDATA.
 */
#include "raft_seen_index.h"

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
    unsigned char incarnation[16];
    int i;

    if (argc!=5 || parse_u64(argv[3],&sid)<0 ||
        parse_u64(argv[4],&node)<0 || node>=65535)
    {
        fprintf(stderr,"usage: pg_raft_repair_history_component PGDATA BACKUP_DIR SYSTEM_ID NODE_ID\n");
        return 2;
    }
    for (i=0; i<8; i++)
    {
        incarnation[i]=(unsigned char)(sid>>(8*i));
        incarnation[8+i]=(unsigned char)(node>>(8*i));
    }
    if (rsi_restore_one_component(argv[1],argv[2],sid,incarnation)<0)
    {
        perror("history repair refused or failed; retain both directories and evidence");
        return 1;
    }
    puts("One local history component restored from validated backup; verify group hardstate and journal before startup.");
    return 0;
}
