#include "raft_control_prefix.h"
#include "raft_control_membership.h"
#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <string.h>

#define RCP_HEADER 64U
#define RCP_CONTROL_CAPS (RDL_CAP_CONTROL_ANCHOR | RDL_CAP_CONTROL_DB_BIND | RDL_CAP_CONTROL_AUTH)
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

/* The durable-log handle holds the group manifest lock for its lifetime.
 * Traverse under that same handle so the journal checks its directory,
 * manifest and named file once before and once after each complete pass.
 * Unlike rdl_get per entry this avoids repeated filesystem identity lookups;
 * it does not weaken the journal's noncooperating-writer threat model or
 * replace full descriptor, membership, identity and checksum validation. */
typedef struct RcpBuildPass {
    unsigned char *bytes;
    size_t length;
    size_t offset;
} RcpBuildPass;

static int rcp_build_entry(void *arg,uint64_t index,uint64_t term,
                           const void *bytes,size_t len) {
    RcpBuildPass *pass=arg;
    (void)index;
    if(len>RCP_MAX_BYTES-12 || pass->offset>RCP_MAX_BYTES-12-len)
    {errno=EFBIG;return -1;}
    if(pass->bytes) {
        if(pass->length<4 || pass->offset>pass->length-4 ||
           12+len>pass->length-4-pass->offset)
        {errno=EILSEQ;return -1;}
        put64(pass->bytes+pass->offset,term);
        put32(pass->bytes+pass->offset+8,(uint32_t)len);
        if(len)memcpy(pass->bytes+pass->offset+12,bytes,len);
    }
    pass->offset+=12+len;
    return 0;
}

typedef struct RcpComparePass {
    const RcpProof *proof;
} RcpComparePass;

static int rcp_compare_entry(void *arg,uint64_t index,uint64_t term,
                             const void *bytes,size_t len) {
    const RcpComparePass *pass=arg;
    const RcpEntry *expected;
    if(!index || index>pass->proof->committed)
    {errno=EILSEQ;return -1;}
    expected=&pass->proof->entries[index-1];
    if(term!=expected->term || len!=expected->length ||
       (len && memcmp(bytes,expected->bytes,len)))
    {errno=EILSEQ;return -1;}
    return 0;
}

/* A retired identity may only follow its latest committed removal, under the
 * same request UUID. A later re-add invalidates an older removal even if the
 * node has since been removed again. Keep admission consistent with recovery:
 * otherwise a well-formed but invalid history could authenticate a sender. */
static int rcp_retirement_valid(const RcpProof *proof,uint64_t before,
                                const RaftMembershipMachine *machine,
                                const RniNodeLedger *ledger,const RniNodeEvent *event) {
    RaftControlRequestScan scan;uint64_t i,found,last_target_change=0;uint32_t j;int confirmed;
    char op[32],payload[768];
    if(!before || machine->has_pending || machine->committed.phase!=RAFT_MEMBERSHIP_STABLE ||
       raft_membership_is_voter(&machine->committed,event->identity.node_id)!=0 ||
       rni_ledger_state(ledger,&event->identity)!=RNI_ACTIVE ||
       raft_control_request_scan_begin(&scan,event->request_id)<0)goto bad;
    for(j=0;j<machine->committed.learner_count;j++)
        if(machine->committed.learners[j]==event->identity.node_id)goto bad;
    for(i=0;i<before;i++) {
        const RcpEntry *e=&proof->entries[i];
        if(decode_entry(e->bytes,e->length,op,payload)<0)goto bad;
        if(!strcmp(op,"OP_CONFIG")) {
            RaftMembershipConfig cfg;RaftMembershipEvent kind;uint32_t node;
            if(raft_membership_record_decode(payload,i+1,e->term,&kind,&node,&cfg)<0 ||
               raft_control_request_scan_observe(&scan,i+1,kind,node,&cfg)<0)goto bad;
            if(kind!=RAFT_MEMBERSHIP_EVENT_FINAL && node==event->identity.node_id)
                last_target_change=i+1;
        }
    }
    if(raft_control_request_scan_result(&scan,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,
                                        event->identity.node_id,before,&found,&confirmed)!=1 || !confirmed ||
       found!=last_target_change ||
       raft_control_request_scan_result(&scan,RAFT_MEMBERSHIP_EVENT_FINAL,0,
                                        before,&found,&confirmed)!=1 || !confirmed)goto bad;
    return 0;
bad:errno=EILSEQ;return -1;
}

static int decode_for_target(const void *bytes,size_t length,const RniGenesis *genesis,
                              uint32_t leader,uint64_t term,RcpProof *out,
                              const RniNodeIdentity *target,int *target_state) {
    const unsigned char *p=bytes;RcpProof tmp={0};RniNodeLedger *ledger=NULL;
    RniLedgerReplay nodes;RaftMembershipConfig initial={0};RaftMembershipReplay replay;
    RaftMembershipMachine machine;uint64_t i;size_t off=RCP_HEADER;int result=-1,saved;
    uint32_t voters[RNI_MAX_NODES], version, caps;char op[32],payload[768];
    if(!p || !genesis || !out || length<RCP_HEADER+4 || length>RCP_MAX_BYTES ||
       !leader || leader>=UINT16_MAX || !term || term>INT64_MAX ||
       memcmp(p+8,genesis->cluster_uuid,16) ||
       get64(p+24)!=1 || get32(p+32)!=leader || get64(p+40)!=term ||
       get64(p+56)!=length || get32(p+length-4)!=crc(p,length-4) ||
       !genesis->count || genesis->count>RNI_MAX_NODES)goto bad;
    version=get32(p+4);caps=get32(p+36);
    if((version==1 && (memcmp(p,"RCP1",4) || caps)) ||
       (version==2 && (memcmp(p,"RCP2",4) || !caps || (caps & ~RCP_CONTROL_CAPS))) ||
       (version!=1 && version!=2) ||
       ((caps&RDL_CAP_CONTROL_DB_BIND) && !(caps&RDL_CAP_CONTROL_ANCHOR)))goto bad;
    tmp.leader=leader;tmp.term=term;tmp.committed=get64(p+48);tmp.capabilities=caps;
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
    nodes.allow_node_auth=(caps&RDL_CAP_CONTROL_AUTH)!=0;
    nodes.allow_rli_anchor=(caps&RDL_CAP_CONTROL_ANCHOR)!=0;
    nodes.allow_database_bind=(caps&(RDL_CAP_CONTROL_DB_BIND|RDL_CAP_CONTROL_ANCHOR))==
                              (RDL_CAP_CONTROL_DB_BIND|RDL_CAP_CONTROL_ANCHOR);
    for(i=0;i<tmp.committed;i++) {
        RcpEntry *e=&tmp.entries[i];uint32_t len;
        if(length-4-off<12)goto bad;
        e->term=get64(p+off);len=get32(p+off+8);off+=12;
        if(len>length-4-off)goto bad;
        e->bytes=p+off;e->length=len;off+=len;
        if(decode_entry(e->bytes,e->length,op,payload)<0)goto bad;
        if(!strcmp(op,"OP_NODE_IDENTITY")) {
            RniNodeEvent event;
            if(rni_event_decode(payload,i+1,e->term,&event)<0 ||
               (event.kind==RNI_RETIRE &&
                rcp_retirement_valid(&tmp,i,&replay.machine,ledger,&event)<0))goto bad;
        }
        if(raft_membership_replay_entry(&replay,i+1,e->term,!strcmp(op,"OP_CONFIG")?payload:NULL)<0 ||
           rni_replay_entry(&nodes,i+1,e->term,op,payload)<0)goto bad;
    }
    if(off!=length-4 || tmp.entries[tmp.committed-1].term!=term ||
       raft_membership_replay_finish(&replay,&machine)<0 || rni_replay_finish(&nodes)<0 ||
       machine.has_pending || raft_membership_is_voter(&machine.committed,leader)!=1 ||
       rni_ledger_lookup(ledger,leader,&tmp.identity)!=RNI_ACTIVE)goto bad;
    if(target) {
        int state=rni_ledger_state(ledger,target);
        if(!target_state || state<0)goto bad;
        *target_state=state;
    }
    tmp.config=machine.committed;*out=tmp;memset(&tmp,0,sizeof(tmp));result=0;goto done;
bad:errno=EILSEQ;
done:saved=errno;free(ledger);rcp_release(&tmp);errno=saved;return result;
}

int rcp_decode(const void *bytes,size_t length,const RniGenesis *genesis,
                uint32_t leader,uint64_t term,RcpProof *out) {
    return decode_for_target(bytes,length,genesis,leader,term,out,NULL,NULL);
}

int rcp_decode_target(const void *bytes,size_t length,const RniGenesis *genesis,
                       uint32_t leader,uint64_t term,const RniNodeIdentity *target,
                       int *target_state,RcpProof *out) {
    if(!target || !target_state){errno=EINVAL;return -1;}
    return decode_for_target(bytes,length,genesis,leader,term,out,target,target_state);
}
/* Visit the verified image through the real cut and the independently durable
 * suffix through commit while holding the same journal handle. Raw readers
 * without an image verifier still reject every nonzero base. */
static int visit_prefix(RaftDurableLog *log,uint64_t base,uint64_t epoch,uint64_t commit,
                        RcpImageVisitor image,void *ctx,RdlCommittedVisitor visit,void *arg) {
    uint64_t visited=base;
    if(base>commit || (!base && epoch)){errno=EILSEQ;return -1;}
    if(base) {
        if(!image){errno=ENOTSUP;return -1;}
        if(image(ctx,log,base,epoch,visit,arg)<0)return -1;
    }
    if(commit>base &&
       rdl_visit_committed(log,base+1,(size_t)(commit-base),visit,arg,&visited)<0)return -1;
    if(visited!=commit){errno=EILSEQ;return -1;}
    return 0;
}

int rcp_build_with_image(RaftDurableLog *log,const RniGenesis *genesis,uint32_t leader,uint64_t term,
                         RcpImageVisitor image,void *ctx,unsigned char **bytes,size_t *length) {
    uint64_t base,bt,last,commit,caps;size_t total;
    unsigned char *buf;RcpProof checked={0};int saved;
    RcpBuildPass pass={NULL,0,RCP_HEADER};
    if(!log || !genesis || !bytes || !length){errno=EINVAL;return -1;}
    if(rdl_base_index(log,&base,&bt)<0 || rdl_last_index(log,&last)<0 ||
       rdl_commit_index(log,&commit)<0 || rdl_get_capabilities(log,&caps)<0)return -1;
    if((caps&~RCP_CONTROL_CAPS) ||
       ((caps&RDL_CAP_CONTROL_DB_BIND) && !(caps&RDL_CAP_CONTROL_ANCHOR)))
    {errno=ENOTSUP;return -1;}
    if(!commit || commit>last || commit>RCP_MAX_ENTRIES){errno=ERANGE;return -1;}
    if(visit_prefix(log,base,bt,commit,image,ctx,rcp_build_entry,&pass)<0)return -1;
    if(pass.offset>RCP_MAX_BYTES-4){errno=EFBIG;return -1;}
    total=pass.offset+4;
    buf=calloc(1,total);if(!buf)return -1;
    memcpy(buf,caps?"RCP2":"RCP1",4);put32(buf+4,caps?2:1);memcpy(buf+8,genesis->cluster_uuid,16);
    put64(buf+24,1);put32(buf+32,leader);put32(buf+36,(uint32_t)caps);
    put64(buf+40,term);put64(buf+48,commit);put64(buf+56,total);
    pass=(RcpBuildPass){buf,total,RCP_HEADER};
    if(visit_prefix(log,base,bt,commit,image,ctx,rcp_build_entry,&pass)<0)goto fail;
    if(pass.offset!=total-4){errno=EILSEQ;goto fail;}
    put32(buf+total-4,crc(buf,total-4));
    if(rcp_decode(buf,total,genesis,leader,term,&checked)<0)goto fail;
    rcp_release(&checked);*bytes=buf;*length=total;return 0;
fail:saved=errno;free(buf);errno=saved;return -1;
}
int rcp_build(RaftDurableLog *log,const RniGenesis *genesis,uint32_t leader,uint64_t term,
              unsigned char **bytes,size_t *length) {
    return rcp_build_with_image(log,genesis,leader,term,NULL,NULL,bytes,length);
}
int rcp_matches_with_image(RaftDurableLog *log,const RcpProof *proof,int allow_format_upgrade,
                           RcpImageVisitor image,void *ctx) {
    uint64_t base,bt,last,commit,caps;
    RcpComparePass pass={proof};
    if(!proof || !proof->entries){errno=EINVAL;return -1;}
    if(rdl_base_index(log,&base,&bt)<0 || rdl_last_index(log,&last)<0 ||
       rdl_commit_index(log,&commit)<0 || rdl_get_capabilities(log,&caps)<0)return -1;
    if(caps!=proof->capabilities) {
        uint64_t known=RDL_CAP_CONTROL_ANCHOR|RDL_CAP_CONTROL_DB_BIND;
        if(!allow_format_upgrade || (caps&~proof->capabilities) ||
           ((proof->capabilities&~caps)&~known) ||
           (proof->capabilities&RDL_CAP_CONTROL_AUTH))
        {errno=ESTALE;return -1;}
    }
    if(commit>last || commit>proof->committed){errno=ESTALE;return -1;}
    return visit_prefix(log,base,bt,commit,image,ctx,rcp_compare_entry,&pass);
}
int rcp_matches_committed(RaftDurableLog *log,const RcpProof *proof) {
    return rcp_matches_with_image(log,proof,0,NULL,NULL);
}
int rcp_matches_committed_for_format_upgrade(RaftDurableLog *log,const RcpProof *proof) {
    return rcp_matches_with_image(log,proof,1,NULL,NULL);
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
