#include "raft_control_prefix.h"
#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>

#define RCP_HEADER 64U
static uint32_t get32(const unsigned char *p) {
    uint32_t n=0;unsigned i;for(i=0;i<4;i++)n|=(uint32_t)p[i]<<(8*i);return n;
}
static uint64_t get64(const unsigned char *p) {
    uint64_t n=0;unsigned i;for(i=0;i<8;i++)n|=(uint64_t)p[i]<<(8*i);return n;
}
static void put32(unsigned char *p,uint32_t n) {unsigned i;for(i=0;i<4;i++)p[i]=(unsigned char)(n>>(8*i));}
static void put64(unsigned char *p,uint64_t n) {unsigned i;for(i=0;i<8;i++)p[i]=(unsigned char)(n>>(8*i));}
static uint32_t crc(const unsigned char *p,size_t n) {
    uint32_t c=UINT32_MAX;size_t i;unsigned j;
    for(i=0;i<n;i++){c^=p[i];for(j=0;j<8;j++)c=(c>>1)^(UINT32_C(0xedb88320)&(uint32_t)-(int32_t)(c&1));}
    return ~c;
}
static int decode_entry(const void *bytes,size_t n,char op[32],char payload[768]) {
    const unsigned char *p=bytes;uint32_t a,b;
    if(!p || n<16 || memcmp(p,"RLE1",4))goto bad;
    a=get32(p+4);b=get32(p+8);
    if(!a || a>=32 || b>=768 || get32(p+12) || n!=16U+a+b ||
       memchr(p+16,0,a) || memchr(p+16+a,0,b))goto bad;
    memcpy(op,p+16,a);op[a]=0;memcpy(payload,p+16+a,b);payload[b]=0;
    if(!strcmp(op,"OP_PARWAL"))goto bad;
    return 0;
bad:errno=EILSEQ;return -1;
}
void rcp_release(RcpProof *p) {
    if(p){free(p->entries);memset(p,0,sizeof(*p));}
}
int rcp_decode(const void *bytes,size_t length,const RniGenesis *genesis,
                uint32_t leader,uint64_t term,RcpProof *out) {
    const unsigned char *p=bytes;RcpProof tmp={0};RniNodeLedger *ledger=NULL;
    RniLedgerReplay nodes;RaftMembershipConfig initial={0};RaftMembershipReplay replay;
    RaftMembershipMachine machine;uint64_t i;size_t off=RCP_HEADER;int result=-1,saved;
    uint32_t voters[RNI_MAX_NODES];char op[32],payload[768];
    if(!p || !genesis || !out || length<RCP_HEADER+4 || length>RCP_MAX_BYTES ||
       !leader || leader>=UINT16_MAX || !term || term>INT64_MAX ||
       memcmp(p,"RCP1",4) || get32(p+4)!=1 || memcmp(p+8,genesis->cluster_uuid,16) ||
       get64(p+24)!=1 || get32(p+32)!=leader || get32(p+36) || get64(p+40)!=term ||
       get64(p+56)!=length || get32(p+length-4)!=crc(p,length-4) ||
       !genesis->count || genesis->count>RNI_MAX_NODES)goto bad;
    tmp.leader=leader;tmp.term=term;tmp.committed=get64(p+48);
    if(!tmp.committed || tmp.committed>RCP_MAX_ENTRIES)goto bad;
    for(i=0;i<genesis->count;i++)voters[i]=genesis->voters[i].node_id;
    if(rni_genesis_check_bootstrap(genesis,genesis->cluster_uuid,voters,genesis->count)<0)goto bad;
    memcpy(initial.identity.cluster_uuid,genesis->cluster_uuid,16);
    initial.identity.group_generation=1;initial.phase=RAFT_MEMBERSHIP_STABLE;
    initial.old_count=(uint16_t)genesis->count;memcpy(initial.old_voters,voters,genesis->count*sizeof(*voters));
    ledger=malloc(sizeof(*ledger));tmp.entries=calloc((size_t)tmp.committed,sizeof(*tmp.entries));
    if(!ledger || !tmp.entries)goto done;
    if(raft_membership_replay_begin_control(&replay,&initial,tmp.committed,tmp.committed)<0 ||
       rni_replay_begin(&nodes,ledger,genesis,0,tmp.committed)<0)goto bad;
    for(i=0;i<tmp.committed;i++) {
        RcpEntry *e=&tmp.entries[i];uint32_t len;
        if(length-4-off<12)goto bad;
        e->term=get64(p+off);len=get32(p+off+8);off+=12;
        if(len>length-4-off)goto bad;
        e->bytes=p+off;e->length=len;off+=len;
        if(decode_entry(e->bytes,e->length,op,payload)<0 ||
           raft_membership_replay_entry(&replay,i+1,e->term,!strcmp(op,"OP_CONFIG")?payload:NULL)<0 ||
           rni_replay_entry(&nodes,i+1,e->term,op,payload)<0)goto bad;
    }
    if(off!=length-4 || tmp.entries[tmp.committed-1].term!=term ||
       raft_membership_replay_finish(&replay,&machine)<0 || rni_replay_finish(&nodes)<0 ||
       machine.has_pending || raft_membership_is_voter(&machine.committed,leader)!=1 ||
       rni_ledger_lookup(ledger,leader,&tmp.identity)!=RNI_ACTIVE)goto bad;
    tmp.config=machine.committed;*out=tmp;memset(&tmp,0,sizeof(tmp));result=0;goto done;
bad:errno=EILSEQ;
done:saved=errno;free(ledger);rcp_release(&tmp);errno=saved;return result;
}
int rcp_build(RaftDurableLog *log,const RniGenesis *genesis,uint32_t leader,uint64_t term,
               unsigned char **bytes,size_t *length) {
    uint64_t base,bt,last,commit,i,t;const void *entry;size_t n,total=RCP_HEADER+4,off;
    unsigned char *buf;RcpProof checked={0};int saved;
    if(!log || !genesis || !bytes || !length){errno=EINVAL;return -1;}
    if(rdl_base_index(log,&base,&bt)<0 || rdl_last_index(log,&last)<0 ||
       rdl_commit_index(log,&commit)<0)return -1;
    if(base || bt || !commit || commit>last || commit>RCP_MAX_ENTRIES){errno=ERANGE;return -1;}
    for(i=1;i<=commit;i++) {
        if(rdl_get(log,i,&t,&entry,&n)<0)return -1;
        if(n>RCP_MAX_BYTES-12 || total>RCP_MAX_BYTES-12-n){errno=EFBIG;return -1;}
        total+=12+n;
    }
    buf=calloc(1,total);if(!buf)return -1;
    memcpy(buf,"RCP1",4);put32(buf+4,1);memcpy(buf+8,genesis->cluster_uuid,16);
    put64(buf+24,1);put32(buf+32,leader);put64(buf+40,term);put64(buf+48,commit);put64(buf+56,total);
    off=RCP_HEADER;
    for(i=1;i<=commit;i++) {
        if(rdl_get(log,i,&t,&entry,&n)<0)goto fail;
        put64(buf+off,t);put32(buf+off+8,(uint32_t)n);memcpy(buf+off+12,entry,n);off+=12+n;
    }
    put32(buf+total-4,crc(buf,total-4));
    if(rcp_decode(buf,total,genesis,leader,term,&checked)<0)goto fail;
    rcp_release(&checked);*bytes=buf;*length=total;return 0;
fail:saved=errno;free(buf);errno=saved;return -1;
}
int rcp_matches_committed(RaftDurableLog *log,const RcpProof *proof) {
    uint64_t base,bt,last,commit,i,t;const void *p;size_t n;
    if(!proof || !proof->entries){errno=EINVAL;return -1;}
    if(rdl_base_index(log,&base,&bt)<0 || rdl_last_index(log,&last)<0 ||
       rdl_commit_index(log,&commit)<0)return -1;
    if(base || bt || commit>last || commit>proof->committed){errno=ESTALE;return -1;}
    for(i=1;i<=commit;i++) {
        const RcpEntry *e=&proof->entries[i-1];
        if(rdl_get(log,i,&t,&p,&n)<0)return -1;
        if(t!=e->term || n!=e->length || memcmp(p,e->bytes,n)){errno=EILSEQ;return -1;}
    }
    return 0;
}
int rcp_allows_append(const RcpProof *proof,uint32_t leader,uint64_t term,
                       uint64_t local_committed,uint64_t prev,uint64_t prev_term,
                       uint64_t leader_commit,uint64_t index,uint64_t entry_term,
                       const char *operation,const char *payload) {
    char op[32],body[768];const RcpEntry *e;
    if(!proof || !proof->entries || leader!=proof->leader || term!=proof->term ||
       local_committed>proof->committed || leader_commit>proof->committed || prev>proof->committed ||
       (prev?proof->entries[prev-1].term!=prev_term:prev_term!=0))return 0;
    if(!index)return !entry_term && !operation && !payload;
    if(index!=prev+1 || index>proof->committed || !operation || !payload)return 0;
    e=&proof->entries[index-1];
    return e->term==entry_term && decode_entry(e->bytes,e->length,op,body)==0 &&
           !strcmp(op,operation) && !strcmp(body,payload);
}
