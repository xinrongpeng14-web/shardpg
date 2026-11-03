#include "raft_node_identity_rdl.h"
#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>

static uint32_t get32(const unsigned char *p) {
    unsigned i;uint32_t n=0;for(i=0;i<4;i++)n|=(uint32_t)p[i]<<(8*i);return n;
}
static int decode_entry(const void *bytes,size_t len,char op[32],char payload[768]) {
    const unsigned char *p=bytes;uint32_t a,b,c;size_t remaining;
    if(!p || len<16 || memcmp(p,"RLE1",4))goto bad;
    a=get32(p+4);b=get32(p+8);c=get32(p+12);remaining=len-16;
    if(!a || a>=32 || b>=768 || a>remaining)goto bad;
    remaining-=a;if(b>remaining)goto bad;remaining-=b;
    if(c!=remaining || c!=0 || memchr(p+16,0,a) || memchr(p+16+a,0,b))goto bad;
    memcpy(op,p+16,a);op[a]=0;memcpy(payload,p+16+a,b);payload[b]=0;
    if(!strcmp(op,"OP_PARWAL"))goto bad; /* control RDL has no physical data */
    return 0;
bad:errno=EILSEQ;return -1;
}
static int recover_rdl(const char *path,const RdlIdentity *identity,
                       const RniGenesis *genesis,const uint32_t *voters,size_t voter_count,
                       const RniNodeIdentity *local,uint64_t required_floor,RniNodeLedger *out,
                       uint64_t *commit_out,uint64_t *last_out,int *local_state) {
    RaftDurableLog *log=NULL;RniNodeLedger *tmp=NULL;RniLedgerReplay replay;
    uint64_t base,base_term,commit,last,index,term;const void *bytes;size_t len;
    int state,result=-1,saved;char op[32],payload[768];
    if(!path || !identity || !genesis || !voters || !out || !commit_out || !last_out ||
       ((local==NULL)!=(local_state==NULL)) ||
       identity->group!=0 || identity->generation!=1 || identity->node_id || identity->local_incarnation ||
       required_floor>INT64_MAX || memcmp(identity->cluster_uuid,genesis->cluster_uuid,16) ||
       rni_genesis_check_bootstrap(genesis,identity->cluster_uuid,voters,voter_count)<0)
    {errno=EINVAL;return -1;}
    tmp=malloc(sizeof(*tmp));if(!tmp)return -1;
    log=rdl_open(path,identity,required_floor);if(!log)goto done;
    if(rdl_base_index(log,&base,&base_term)<0 || base!=0 || base_term!=0 ||
       rdl_commit_index(log,&commit)<0 || rdl_last_index(log,&last)<0 ||
       commit>last || last>INT64_MAX || rni_replay_begin(&replay,tmp,genesis,base,commit)<0)
    {errno=EILSEQ;goto done;}
    for(index=1;index<=commit;index++) {
        if(rdl_get(log,index,&term,&bytes,&len)<0 || decode_entry(bytes,len,op,payload)<0 ||
           rni_replay_entry(&replay,index,term,op,payload)<0)
        {errno=EILSEQ;goto done;}
    }
    if(rni_replay_finish(&replay)<0)goto done;
    state=0;
    if(local) {state=rni_ledger_state(tmp,local);if(state<0)goto done;}
    *out=*tmp;*commit_out=commit;*last_out=last;if(local_state)*local_state=state;result=0;
done:saved=errno;if(log)rdl_close(log);free(tmp);errno=saved;return result;
}
int rni_ledger_recover_rdl(const char *path,const RdlIdentity *identity,
                           const RniGenesis *genesis,const uint32_t *voters,size_t count,
                           const RniNodeIdentity *local,uint64_t floor,RniNodeLedger *out,
                           uint64_t *commit_out,uint64_t *last_out,int *local_state) {
    if(!local || !local_state){errno=EINVAL;return -1;}
    return recover_rdl(path,identity,genesis,voters,count,local,floor,out,commit_out,last_out,local_state);
}
int rni_ledger_recover_all(const char *path,const RdlIdentity *identity,
                           const RniGenesis *genesis,const uint32_t *voters,size_t count,
                           uint64_t floor,RniNodeLedger *out,uint64_t *commit_out,uint64_t *last_out) {
    return recover_rdl(path,identity,genesis,voters,count,NULL,floor,out,commit_out,last_out,NULL);
}

/* Validation is against the complete present prefix, including uncommitted
 * events, so concurrent requests cannot reserve one identity twice. Nothing
 * from this speculative reducer is published as committed node authority. */
int rni_management_validate_append(RaftDurableLog *log,const RniGenesis *genesis,
                              uint64_t index,uint64_t term,const char *payload) {
    RniNodeLedger *ledger=NULL;RniLedgerReplay replay;RniNodeEvent event;
    uint64_t base,base_term,last,i,t;const void *bytes;size_t length;
    char op[32],body[768];int result=-1,saved;
    if(!log || !genesis || !index || index>INT64_MAX ||
       rni_event_decode(payload,index,term,&event)<0 || (event.kind!=RNI_STAGE && event.kind!=RNI_ADDRESS && event.kind!=RNI_ACTIVATE))
    {errno=EINVAL;return -1;}
    ledger=malloc(sizeof(*ledger));if(!ledger)return -1;
    if(rdl_base_index(log,&base,&base_term)<0 || base || base_term ||
       rdl_last_index(log,&last)<0 || last!=index-1 ||
       rni_replay_begin(&replay,ledger,genesis,0,index)<0)goto done;
    for(i=1;i<index;i++) {
        if(rdl_get(log,i,&t,&bytes,&length)<0 || decode_entry(bytes,length,op,body)<0 ||
           rni_replay_entry(&replay,i,t,op,body)<0)goto done;
    }
    /* A runtime activation requires a prior, durable address registration.
     * The leader additionally proves catch-up under its transition lock; a
     * follower checks this deterministic prefix prerequisite before ACK. */
    if(event.kind==RNI_ACTIVATE) {
        uint32_t slot;
        for(slot=0;slot<ledger->node_count;slot++)
            if(ledger->nodes[slot].identity.node_id==event.identity.node_id)break;
        if(slot==ledger->node_count || ledger->nodes[slot].state!=RNI_STAGING ||
           !ledger->nodes[slot].port || !rni_hostname_valid(ledger->nodes[slot].hostname))
        {errno=EINVAL;goto done;}
    }
    if(rni_replay_entry(&replay,index,term,"OP_NODE_IDENTITY",payload)<0 ||
       rni_replay_finish(&replay)<0)goto done;
    result=0;
done:saved=errno;free(ledger);errno=saved;return result;
}

/* 0 absent, 1 committed, 2 present but uncommitted, -1 invalid/conflicting.
 * Caller holds the same control transition lock as append and truncation. */
int rni_management_request_lookup(RaftDurableLog *log,const char *payload,uint64_t *found) {
    RniNodeEvent wanted,event;uint64_t base,bt,last,commit,i,term;
    const void *bytes;size_t len;char op[32],body[768];int result=0;
    if(!log || !found || rni_event_decode(payload,1,1,&wanted)<0 || (wanted.kind!=RNI_STAGE && wanted.kind!=RNI_ADDRESS && wanted.kind!=RNI_ACTIVATE))
    {errno=EINVAL;return -1;}
    if(rdl_base_index(log,&base,&bt)<0 || base || bt ||
       rdl_last_index(log,&last)<0 || last>INT64_MAX ||
       rdl_commit_index(log,&commit)<0 || commit>last) {errno=EILSEQ;return -1;}
    *found=0;
    for(i=1;i<=last;i++) {
        if(rdl_get(log,i,&term,&bytes,&len)<0 || decode_entry(bytes,len,op,body)<0)return -1;
        if(strcmp(op,"OP_NODE_IDENTITY"))continue;
        if(rni_event_decode(body,i,term,&event)<0)return -1;
        if(memcmp(event.request_id,wanted.request_id,16))continue;
        if(result || strcmp(body,payload)) {errno=EEXIST;return -1;}
        *found=i;result=i<=commit?1:2;
    }
    return result;
}
