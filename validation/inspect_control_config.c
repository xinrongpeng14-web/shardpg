/* Stopped disposable PGDATA oracle. No consensus mutation or forged evidence. */
#include "raft_durable_log.h"
#include "raft_node_identity_rdl.h"
#include "raft_membership_replay.h"
#include <assert.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static unsigned get32(const unsigned char *p)
{
    return (unsigned)p[0] | (unsigned)p[1]<<8 | (unsigned)p[2]<<16 | (unsigned)p[3]<<24;
}

int main(int argc, char **argv)
{
    RniGenesis genesis;
    RniNodeLedger *ledger=malloc(sizeof(*ledger));
    RdlIdentity id={0};
    RaftMembershipConfig initial={0}, cfg;
    RaftMembershipReplay replay;
    RaftMembershipMachine recovered;
    RaftDurableLog *log;
    char path[1024], *end, op[32], payload[768];
    uint64_t floor, base, bt, last, commit, ci, ct, i, term;
    uint32_t voters[]={1,2,3};
    const void *bytes;
    size_t len;

    assert(argc==3 && ledger);
    errno=0;floor=strtoull(argv[2],&end,10);assert(!errno && !*end && floor>0);
    assert(snprintf(path,sizeof(path),"%s/postmaster.pid",argv[1])>0);
    assert(access(path,F_OK)<0 && errno==ENOENT);
    assert(!rni_genesis_read_file(argv[1],&genesis));
    assert(!rni_genesis_check_bootstrap(&genesis,genesis.cluster_uuid,voters,3));
    memcpy(id.cluster_uuid,genesis.cluster_uuid,16);id.generation=1;
    assert(snprintf(path,sizeof(path),"%s/pg_raft_durable_log.0",argv[1])>0);
    log=rdl_open(path,&id,floor);assert(log);
    assert(!rdl_base_index(log,&base,&bt) && !base && !bt);
    assert(!rdl_last_index(log,&last) && !rdl_commit_index(log,&commit) && commit>=floor);
    assert(!rdl_get_config_snapshot(log,&ci,&ct,&bytes,&len) && ci>0 && ci<=commit);
    assert(!raft_membership_decode_snapshot(bytes,len,&cfg));
    memcpy(initial.identity.cluster_uuid,id.cluster_uuid,16);
    initial.identity.group_generation=1;initial.phase=RAFT_MEMBERSHIP_STABLE;
    initial.old_count=3;memcpy(initial.old_voters,voters,sizeof(voters));
    assert(!raft_membership_replay_begin_control(&replay,&initial,last,commit));
    for(i=1;i<=last;i++)
    {
        const unsigned char *p;unsigned a,b,c;
        assert(!rdl_get(log,i,&term,&bytes,&len));p=bytes;
        assert(len>=16 && !memcmp(p,"RLE1",4));
        a=get32(p+4);b=get32(p+8);c=get32(p+12);
        assert(a>0 && a<sizeof(op) && b<sizeof(payload) && !c && len==16+a+b);
        memcpy(op,p+16,a);op[a]=0;memcpy(payload,p+16+a,b);payload[b]=0;
        assert(!raft_membership_replay_entry(&replay,i,term,!strcmp(op,"OP_CONFIG")?payload:NULL));
        if(i==ci)assert(!raft_membership_replay_checkpoint(&replay,&cfg,ci,ct));
    }
    assert(!raft_membership_replay_finish(&replay,&recovered));rdl_close(log);
    assert(!rni_ledger_recover_all(path,&id,&genesis,voters,3,floor,ledger,&commit,&last));
    printf("{\"snapshot_index\":%llu,\"snapshot_term\":%llu,\"config_index\":%llu,"
           "\"config_term\":%llu,\"phase\":%u,\"commit\":%llu,\"last\":%llu,"
           "\"identity_events\":%u,\"node_count\":%u}\n",
           (unsigned long long)ci,(unsigned long long)ct,(unsigned long long)cfg.config_index,
           (unsigned long long)cfg.config_term,cfg.phase,(unsigned long long)commit,
           (unsigned long long)last,ledger->event_count,ledger->node_count);
    free(ledger);return 0;
}
