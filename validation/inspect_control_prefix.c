/* Test oracle: inspect actual runtime RDL bytes in stopped disposable PGDATA.
 * Does not mutate membership or generate consensus evidence. */
#include "raft_durable_log.h"
#include "raft_node_identity.h"
#include <assert.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

int main(int argc, char **argv)
{
    RniGenesis genesis;
    RdlIdentity identity = {0};
    RaftDurableLog *log;
    char path[1024], *end;
    uint64_t floor, base, base_term, last, commit, i;
    assert(argc == 3);
    errno=0; floor=strtoull(argv[2], &end, 10);
    assert(!errno && !*end && floor>0);
    assert(snprintf(path,sizeof path,"%s/postmaster.pid",argv[1])>0);
    assert(access(path,F_OK)<0 && errno==ENOENT);
    assert(!rni_genesis_read_file(argv[1], &genesis));
    memcpy(identity.cluster_uuid,genesis.cluster_uuid,16);
    identity.generation=1;
    assert(snprintf(path,sizeof path,"%s/pg_raft_durable_log.0",argv[1])>0);
    log=rdl_open(path,&identity,floor); assert(log);
    assert(!rdl_base_index(log,&base,&base_term) && !base && !base_term);
    assert(!rdl_last_index(log,&last) && !rdl_commit_index(log,&commit));
    assert(commit>=floor && commit<=last);
    printf("commit=%llu last=%llu\n",(unsigned long long)commit,(unsigned long long)last);
    for(i=1;i<=floor;i++)
    {
        uint64_t term;
        const void *bytes;
        const unsigned char *p;
        size_t n,j;
        assert(!rdl_get(log,i,&term,&bytes,&n)); p=bytes;
        printf("%llu %llu %zu ",(unsigned long long)i,(unsigned long long)term,n);
        for(j=0;j<n;j++)printf("%02x",p[j]);
        puts("");
    }
    rdl_close(log);
    return 0;
}
