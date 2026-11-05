#include "raft_node_identity_rdl.h"
#include "raft_membership_replay.h"
#include "raft_control_membership.h"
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

typedef struct RetirementPrefixReplay
{
    RaftMembershipReplay *membership;
    RaftControlRequestScan *request;
} RetirementPrefixReplay;

static int retirement_prefix_entry(void *arg,uint64_t index,uint64_t term,
                                   const void *bytes,size_t length)
{
    RetirementPrefixReplay *replay=arg;
    char op[32],body[768];
    RaftMembershipConfig cfg;RaftMembershipEvent kind;uint32_t node;
    if(decode_entry(bytes,length,op,body)<0 ||
       raft_membership_replay_entry(replay->membership,index,term,!strcmp(op,"OP_CONFIG")?body:NULL)<0)
        return -1;
    if(!strcmp(op,"OP_CONFIG") &&
       (raft_membership_record_decode(body,index,term,&kind,&node,&cfg)<0 ||
        raft_control_request_scan_observe(replay->request,index,kind,node,&cfg)<0))
        return -1;
    return 0;
}

/* A RETIRE event revokes peer authentication only after the exact control
 * REMOVE_JOINT/FINAL request is committed. Address/identity state alone is
 * never a membership proof. This predicate is shared by append and recovery;
 * uncommitted FINAL, unrelated UUID and later re-addition all fail closed. */
static int retirement_prefix_valid(RaftDurableLog *log,const RniGenesis *genesis,
                                   uint64_t index,const RniNodeEvent *event)
{
    RaftMembershipConfig initial={0};RaftMembershipReplay replay;
    RaftMembershipMachine machine;RaftControlRequestScan scan;
    uint64_t commit,visited,found;uint32_t j;int confirmed;
    RetirementPrefixReplay replay_context;
    if (!index || event->kind!=RNI_RETIRE || rdl_commit_index(log,&commit)<0 || commit<index-1)
        goto bad;
    memcpy(initial.identity.cluster_uuid,genesis->cluster_uuid,16);
    initial.identity.group_generation=1;initial.phase=RAFT_MEMBERSHIP_STABLE;
    initial.old_count=genesis->count;
    for(j=0;j<genesis->count;j++)initial.old_voters[j]=genesis->voters[j].node_id;
    if (raft_membership_replay_begin_control(&replay,&initial,index-1,index-1)<0 ||
        raft_control_request_scan_begin(&scan,event->request_id)<0) goto bad;
    replay_context=(RetirementPrefixReplay){&replay,&scan};
    /* One ownership-checked complete prefix traversal. Per-entry rdl_get
     * repeatedly stats the manifest and history; after the first retirement
     * that amplified every peer authentication enough to starve heartbeats.
     * No record, CRC, request UUID or committed-FINAL check is skipped. */
    if(index<=1 || index-1>SIZE_MAX ||
       rdl_visit_committed(log,1,(size_t)(index-1),retirement_prefix_entry,
                           &replay_context,&visited)<0 || visited!=index-1)
        goto bad;
    if(raft_membership_replay_finish(&replay,&machine)<0 || machine.has_pending ||
       machine.committed.phase!=RAFT_MEMBERSHIP_STABLE ||
       raft_membership_is_voter(&machine.committed,event->identity.node_id)!=0 ||
       raft_control_request_scan_result(&scan,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,event->identity.node_id,
                                        index-1,&found,&confirmed)!=1 || !confirmed ||
       raft_control_request_scan_result(&scan,RAFT_MEMBERSHIP_EVENT_FINAL,0,
                                        index-1,&found,&confirmed)!=1 || !confirmed)goto bad;
    for(j=0;j<machine.committed.learner_count;j++)
        if(machine.committed.learners[j]==event->identity.node_id)goto bad;
    return 0;
bad:errno=EILSEQ;return -1;
}

typedef struct IdentityRecovery
{
    RaftDurableLog *log;
    const RniGenesis *genesis;
    RniLedgerReplay *replay;
} IdentityRecovery;
/* The journal handle owns the manifest for the entire scan. Validate every
 * descriptor in order, and check named-file ownership once before/after the
 * scan through rdl_visit_committed. Do not reopen or stat six path components
 * for each individual entry while holding the consensus journal lock. The
 * result remains private until the complete scan and final check succeed. */
static int replay_committed_identity(void *arg, uint64_t index, uint64_t term,
                                      const void *bytes, size_t length) {
    char op[32], payload[768];
    IdentityRecovery *context=arg;
    if (decode_entry(bytes, length, op, payload) < 0) return -1;
    if (!strcmp(op,"OP_NODE_IDENTITY"))
    {
        RniNodeEvent event;
        if(rni_event_decode(payload,index,term,&event)<0)return -1;
        if(event.kind==RNI_RETIRE &&
           (rni_ledger_state(context->replay->ledger,&event.identity)!=RNI_ACTIVE ||
            retirement_prefix_valid(context->log,context->genesis,index,&event)<0))return -1;
    }
    return rni_replay_entry(context->replay, index, term, op, payload);
}
static int recover_rdl(const char *path,const RdlIdentity *identity,
                       const RniGenesis *genesis,const uint32_t *voters,size_t voter_count,
                       const RniNodeIdentity *local,uint64_t required_floor,RniNodeLedger *out,
                       uint64_t *commit_out,uint64_t *last_out,int *local_state) {
    RaftDurableLog *log=NULL;RniNodeLedger *tmp=NULL;RniLedgerReplay replay;
    uint64_t base,base_term,commit,last,visited;
    int state,result=-1,saved;IdentityRecovery recovery;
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
    recovery=(IdentityRecovery){log,genesis,&replay};
    if (commit > SIZE_MAX ||
        rdl_visit_committed(log, 1, commit ? (size_t)commit : 1,
                             replay_committed_identity, &recovery, &visited) < 0 ||
        visited != commit || rni_replay_finish(&replay) < 0) goto done;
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

static int replay_management_prefix(void *arg,uint64_t index,uint64_t term,
                                     const void *bytes,size_t length) {
    char op[32],body[768];
    if(decode_entry(bytes,length,op,body)<0)return -1;
    return rni_replay_entry((RniLedgerReplay *)arg,index,term,op,body);
}

/* Validation is against the complete present prefix, including uncommitted
 * events, so concurrent requests cannot reserve one identity twice. Nothing
 * from this speculative reducer is published as committed node authority. */
int rni_management_validate_append(RaftDurableLog *log,const RniGenesis *genesis,
                              uint64_t index,uint64_t term,const char *payload) {
    RniNodeLedger *ledger=NULL;RniLedgerReplay replay;RniNodeEvent event;
    uint64_t base,base_term,last,visited;
    int result=-1,saved;
    if(!log || !genesis || !index || index>INT64_MAX ||
       rni_event_decode(payload,index,term,&event)<0 ||
       (event.kind!=RNI_STAGE && event.kind!=RNI_ADDRESS && event.kind!=RNI_ACTIVATE && event.kind!=RNI_RETIRE))
    {errno=EINVAL;return -1;}
    ledger=malloc(sizeof(*ledger));if(!ledger)return -1;
    if(rdl_base_index(log,&base,&base_term)<0 || base || base_term ||
       rdl_last_index(log,&last)<0 || last!=index-1 ||
       rni_replay_begin(&replay,ledger,genesis,0,index)<0)goto done;
    if(rdl_visit_entries(log,1,SIZE_MAX,replay_management_prefix,&replay,&visited)<0 ||
       visited!=last)goto done;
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
    if(event.kind==RNI_RETIRE && (rni_ledger_state(ledger,&event.identity)!=RNI_ACTIVE ||
        retirement_prefix_valid(log,genesis,index,&event)<0))goto done;
    if(rni_replay_entry(&replay,index,term,"OP_NODE_IDENTITY",payload)<0 ||
       rni_replay_finish(&replay)<0)goto done;
    result=0;
done:saved=errno;free(ledger);errno=saved;return result;
}

typedef struct ManagementRequestScan {
    const RniNodeEvent *wanted;
    const char *payload;
    uint64_t found;
} ManagementRequestScan;

static int management_request_entry(void *arg,uint64_t index,uint64_t term,
                                    const void *bytes,size_t len) {
    ManagementRequestScan *scan=arg;
    RniNodeEvent event;char op[32],body[768];
    if(decode_entry(bytes,len,op,body)<0)return -1;
    if(strcmp(op,"OP_NODE_IDENTITY"))return 0;
    if(rni_event_decode(body,index,term,&event)<0)return -1;
    if(memcmp(event.request_id,scan->wanted->request_id,16))return 0;
    if(scan->found || strcmp(body,scan->payload)){errno=EEXIST;return -1;}
    scan->found=index;
    /* Continue through the entire pending suffix to reject duplicate UUIDs. */
    return 0;
}

/* 0 absent, 1 committed, 2 present but uncommitted, -1 invalid/conflicting.
 * Caller holds the same control transition lock as append and truncation. */
int rni_management_request_lookup(RaftDurableLog *log,const char *payload,uint64_t *found) {
    RniNodeEvent wanted;uint64_t base,bt,last,commit,visited;
    ManagementRequestScan scan={&wanted,payload,0};
    if(!log || !found || rni_event_decode(payload,1,1,&wanted)<0 ||
       (wanted.kind!=RNI_STAGE && wanted.kind!=RNI_ADDRESS && wanted.kind!=RNI_ACTIVATE && wanted.kind!=RNI_RETIRE))
    {errno=EINVAL;return -1;}
    if(rdl_base_index(log,&base,&bt)<0 || base || bt ||
       rdl_last_index(log,&last)<0 || last>INT64_MAX ||
       rdl_commit_index(log,&commit)<0 || commit>last) {errno=EILSEQ;return -1;}
    *found=0;
    if(rdl_visit_entries(log,1,SIZE_MAX,management_request_entry,&scan,&visited)<0 ||
       visited!=last)return -1;
    *found=scan.found;
    return scan.found ? (scan.found<=commit ? 1 : 2) : 0;
}
