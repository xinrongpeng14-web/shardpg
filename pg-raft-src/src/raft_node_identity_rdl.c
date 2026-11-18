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
    uint32_t target;
    uint64_t last_target_change;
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
    if(!strcmp(op,"OP_CONFIG")) {
        if(raft_membership_record_decode(body,index,term,&kind,&node,&cfg)<0 ||
           raft_control_request_scan_observe(replay->request,index,kind,node,&cfg)<0)
            return -1;
        if(kind!=RAFT_MEMBERSHIP_EVENT_FINAL && node==replay->target)
            replay->last_target_change=index;
    }
    return 0;
}

/* A RETIRE event revokes peer authentication only after the exact control
 * REMOVE_JOINT/FINAL request is committed. Address/identity state alone is
 * never a membership proof. This predicate is shared by append and recovery;
 * uncommitted FINAL, unrelated UUID and later re-addition all fail closed,
 * including re-add followed by another removal under a different UUID. */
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
    replay_context=(RetirementPrefixReplay){&replay,&scan,event->identity.node_id,0};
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
       found!=replay_context.last_target_change ||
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

struct RniLedgerRecoveryCache
{
    RaftDurableLog *parked;
    RniNodeLedger ledger;
    RniNodeIdentity local;
    unsigned char certificate[RNI_CERT_MAX_BYTES];
    size_t certificate_length, voter_count;
    uint32_t voters[RNI_MAX_NODES];
    uint64_t commit, last;
    int valid;
};

void rni_ledger_recovery_forget(RniLedgerRecoveryCache **cache)
{
    int saved=errno;
    if(cache && *cache) {
        rdl_close((*cache)->parked);
        free(*cache);
        *cache=NULL;
    }
    errno=saved;
}
/* Legacy logs may contain an arbitrary formerly-unknown operation with this
 * name. Replay its meaning only after the identity-bound capability marker. */
static int enable_database_bind_replay(RaftDurableLog *log,RniLedgerReplay *replay) {
    uint64_t caps;
    if(rdl_get_capabilities(log,&caps)<0)return -1;
    replay->allow_node_auth = (caps&RDL_CAP_CONTROL_AUTH) != 0;
    replay->allow_rli_anchor = (caps&RDL_CAP_CONTROL_ANCHOR) != 0;
    replay->allow_database_bind =
        (caps&(RDL_CAP_CONTROL_DB_BIND|RDL_CAP_CONTROL_ANCHOR))==
        (RDL_CAP_CONTROL_DB_BIND|RDL_CAP_CONTROL_ANCHOR);
    return 0;
}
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
                       uint64_t *commit_out,uint64_t *last_out,int *local_state,
                       RniLedgerRecoveryCache *cache) {
    RaftDurableLog *log=NULL;RniNodeLedger *tmp=NULL;RniLedgerReplay replay;
    uint64_t base,base_term,commit,last,visited,caps;
    int state,result=-1,saved,unchanged=0;IdentityRecovery recovery;
    if(!path || !identity || !genesis || !voters || !out || !commit_out || !last_out ||
       ((local==NULL)!=(local_state==NULL)) ||
       identity->group!=0 || identity->generation!=1 || identity->node_id || identity->local_incarnation ||
       required_floor>INT64_MAX || memcmp(identity->cluster_uuid,genesis->cluster_uuid,16) ||
       rni_genesis_check_bootstrap(genesis,identity->cluster_uuid,voters,voter_count)<0)
    {errno=EINVAL;return -1;}
    log=cache ? rdl_reuse_open_checked(&cache->parked,path,identity,required_floor,NULL,&unchanged) :
                rdl_open(path,identity,required_floor);
    if(!log) {if(cache)cache->valid=0;goto done;}
    if(cache && unchanged && cache->valid) {
        state=local ? rni_ledger_state(&cache->ledger,local) : 0;
        if(state<0)goto done;
        *out=cache->ledger;*commit_out=cache->commit;*last_out=cache->last;
        if(local_state)*local_state=state;
        result=0;goto done;
    }
    if(cache)cache->valid=0;
    tmp=malloc(sizeof(*tmp));if(!tmp)goto done;
    if(rdl_base_index(log,&base,&base_term)<0 || base!=0 || base_term!=0 ||
       rdl_commit_index(log,&commit)<0 || rdl_last_index(log,&last)<0 ||
       rdl_get_capabilities(log,&caps)<0 ||
       commit>last || last>INT64_MAX || rni_replay_begin(&replay,tmp,genesis,base,commit)<0)
    {errno=EILSEQ;goto done;}
    if(enable_database_bind_replay(log,&replay)<0)goto done;
    recovery=(IdentityRecovery){log,genesis,&replay};
    if (commit > SIZE_MAX ||
        rdl_visit_committed(log, 1, commit ? (size_t)commit : 1,
                             replay_committed_identity, &recovery, &visited) < 0 ||
        visited != commit || rni_replay_finish(&replay) < 0) goto done;
    state=0;
    if(local) {state=rni_ledger_state(tmp,local);if(state<0)goto done;}
    tmp->durable_capabilities=caps;
    if(cache) {cache->ledger=*tmp;cache->commit=commit;cache->last=last;cache->valid=1;}
    *out=*tmp;*commit_out=commit;*last_out=last;if(local_state)*local_state=state;result=0;
done:saved=errno;
    if(log) {if(cache && result==0)rdl_reuse_park(&cache->parked,log);else rdl_close(log);}
    if(cache && result<0)cache->valid=0;
    free(tmp);errno=saved;return result;
}
int rni_ledger_recover_rdl(const char *path,const RdlIdentity *identity,
                           const RniGenesis *genesis,const uint32_t *voters,size_t count,
                           const RniNodeIdentity *local,uint64_t floor,RniNodeLedger *out,
                           uint64_t *commit_out,uint64_t *last_out,int *local_state) {
    if(!local || !local_state){errno=EINVAL;return -1;}
    return recover_rdl(path,identity,genesis,voters,count,local,floor,out,commit_out,last_out,local_state,NULL);
}
int rni_ledger_recover_all(const char *path,const RdlIdentity *identity,
                           const RniGenesis *genesis,const uint32_t *voters,size_t count,
                           uint64_t floor,RniNodeLedger *out,uint64_t *commit_out,uint64_t *last_out) {
    return recover_rdl(path,identity,genesis,voters,count,NULL,floor,out,commit_out,last_out,NULL,NULL);
}

int rni_ledger_refresh_rdl(RniLedgerRecoveryCache **cache,const char *path,const RdlIdentity *identity,
                           const RniGenesis *genesis,const uint32_t *voters,size_t count,
                           const RniNodeIdentity *local,uint64_t floor,RniNodeLedger *out,
                           uint64_t *commit_out,uint64_t *last_out,int *local_state)
{
    unsigned char certificate[RNI_CERT_MAX_BYTES];size_t length;
    RniLedgerRecoveryCache *view;
    if(!cache || !genesis || !voters || !local || !local_state ||
       !count || count>RNI_MAX_NODES ||
       rni_genesis_encode(genesis,certificate,sizeof(certificate),&length)<0)
    {errno=EINVAL;return -1;}
    view=*cache;
    if(view && (view->certificate_length!=length || memcmp(view->certificate,certificate,length) ||
                view->voter_count!=count || memcmp(view->voters,voters,count*sizeof(*voters)) ||
                view->local.node_id!=local->node_id ||
                view->local.system_identifier!=local->system_identifier ||
                memcmp(view->local.incarnation,local->incarnation,16))) {
        /* Identity changes force reopen AND complete reducer verification. */
        rni_ledger_recovery_forget(cache);view=NULL;
    }
    if(!view) {
        view=calloc(1,sizeof(*view));if(!view)return -1;
        memcpy(view->certificate,certificate,length);view->certificate_length=length;
        memcpy(view->voters,voters,count*sizeof(*voters));view->voter_count=count;view->local=*local;
        *cache=view;
    }
    return recover_rdl(path,identity,genesis,voters,count,local,floor,out,
                        commit_out,last_out,local_state,view);
}

int rni_ledger_before_status(RaftDurableLog *log,const RniGenesis *genesis,
                             uint64_t index,uint64_t term,const char *payload,
                             RniNodeLedger *out) {
    RniNodeLedger *tmp=NULL;RniLedgerReplay replay;IdentityRecovery recovery;
    uint64_t base,base_term,commit,last,actual_term,visited;
    const void *bytes;size_t len;char actual_op[32],actual_payload[768];
    int result=-1,saved;
    if(!log || !genesis || !payload || !out || !index || index>INT64_MAX ||
       !term || term>INT64_MAX) {errno=EINVAL;return -1;}
    tmp=malloc(sizeof(*tmp));if(!tmp)return -1;
    if(rdl_base_index(log,&base,&base_term)<0 ||
       rdl_commit_index(log,&commit)<0 || rdl_last_index(log,&last)<0)goto done;
    if(base || base_term || commit>last || last>INT64_MAX || commit<index)
    {errno=EILSEQ;goto done;}
    if(rdl_get(log,index,&actual_term,&bytes,&len)<0)goto done;
    if(actual_term!=term || decode_entry(bytes,len,actual_op,actual_payload)<0 ||
       strcmp(actual_op,"OP_NODE_STATUS") || strcmp(actual_payload,payload))
    {errno=EILSEQ;goto done;}
    if(rni_replay_begin(&replay,tmp,genesis,0,index-1)<0 ||
       enable_database_bind_replay(log,&replay)<0)goto done;
    recovery=(IdentityRecovery){log,genesis,&replay};
    visited=0;
    if(index-1>SIZE_MAX) {errno=EOVERFLOW;goto done;}
    if(index>1 && rdl_visit_committed(log,1,(size_t)(index-1),
                                     replay_committed_identity,&recovery,&visited)<0)goto done;
    if(visited!=index-1 || rni_replay_finish(&replay)<0 ||
       (index>1 && replay.previous_term>term))
    {errno=EILSEQ;goto done;}
    *out=*tmp;result=0;
done:saved=errno;free(tmp);errno=saved;return result;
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
    if(enable_database_bind_replay(log,&replay)<0 ||
       rdl_visit_entries(log,1,SIZE_MAX,replay_management_prefix,&replay,&visited)<0 ||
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
    if(!strcmp(op,"OP_FEATURE_DISABLED")) {
        RniFeatureDisabledEvent disabled;
        if(rni_feature_disabled_decode(body,index,term,&disabled)<0)return -1;
        if(!memcmp(disabled.request_id,scan->wanted->request_id,16)){errno=EEXIST;return -1;}
        return 0;
    }
    if(!strcmp(op,"OP_DB_BIND")) {
        RniDatabaseBindEvent database;
        if(rni_database_bind_decode(body,index,term,&database)<0)return -1;
        if(!memcmp(database.request_id,scan->wanted->request_id,16)){errno=EEXIST;return -1;}
        return 0;
    }
    if(!strcmp(op,"OP_NODE_AUTH")) {
        RniAuthEvent auth;
        if(rni_auth_event_decode(body,index,term,&auth)<0)return -1;
        if(!memcmp(auth.request_id,scan->wanted->request_id,16)){errno=EEXIST;return -1;}
        return 0;
    }
    if(!strcmp(op,"OP_RLI_ANCHOR")) {
        RniRliAnchorEvent anchor;
        if(rni_rli_anchor_decode(body,index,term,&anchor)<0)return -1;
        if(!memcmp(anchor.request_id,scan->wanted->request_id,16)){errno=EEXIST;return -1;}
        return 0;
    }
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

int rni_auth_management_validate_append(RaftDurableLog *log,const RniGenesis *genesis,
                                         uint64_t index,uint64_t term,const char *payload) {
    RniNodeLedger *ledger=NULL;RniLedgerReplay replay;RniAuthEvent event;
    uint64_t base,base_term,last,visited;int result=-1,saved;
    if(!log || !genesis || !index || index>INT64_MAX ||
       rni_auth_event_decode(payload,index,term,&event)<0)
    {errno=EINVAL;return -1;}
    ledger=malloc(sizeof(*ledger));if(!ledger)return -1;
    if(rdl_base_index(log,&base,&base_term)<0 || base || base_term ||
       rdl_last_index(log,&last)<0 || last!=index-1 ||
       rni_replay_begin(&replay,ledger,genesis,0,index)<0)goto done;
    if(enable_database_bind_replay(log,&replay)<0 ||
       rdl_visit_entries(log,1,SIZE_MAX,replay_management_prefix,&replay,&visited)<0 ||
       visited!=last)goto done;
    /* This shared validator also runs on lagging followers receiving a
     * batch; their local commit cursor need not yet include the prior stage.
     * Only the leader may authorize ACTIVATE, after independently proving
     * the exact stage committed and the authenticated probe succeeded. */
    if(rni_replay_entry(&replay,index,term,"OP_NODE_AUTH",payload)<0 ||
       rni_replay_finish(&replay)<0)goto done;
    result=0;
done:saved=errno;free(ledger);errno=saved;return result;
}

typedef struct AuthManagementRequestScan {
    const RniAuthEvent *wanted;
    const char *payload;
    uint64_t found;
} AuthManagementRequestScan;

static int auth_management_request_entry(void *arg,uint64_t index,uint64_t term,
                                          const void *bytes,size_t len) {
    AuthManagementRequestScan *scan=arg;
    char op[32],body[768];
    if(decode_entry(bytes,len,op,body)<0)return -1;
    if(!strcmp(op,"OP_FEATURE_DISABLED")) {
        RniFeatureDisabledEvent disabled;
        if(rni_feature_disabled_decode(body,index,term,&disabled)<0)return -1;
        if(!memcmp(disabled.request_id,scan->wanted->request_id,16)){errno=EEXIST;return -1;}
        return 0;
    }
    if(!strcmp(op,"OP_DB_BIND")) {
        RniDatabaseBindEvent database;
        if(rni_database_bind_decode(body,index,term,&database)<0)return -1;
        if(!memcmp(database.request_id,scan->wanted->request_id,16)){errno=EEXIST;return -1;}
        return 0;
    }
    if(!strcmp(op,"OP_NODE_IDENTITY")) {
        RniNodeEvent identity;
        if(rni_event_decode(body,index,term,&identity)<0)return -1;
        if(!memcmp(identity.request_id,scan->wanted->request_id,16)){errno=EEXIST;return -1;}
        return 0;
    }
    if(!strcmp(op,"OP_RLI_ANCHOR")) {
        RniRliAnchorEvent anchor;
        if(rni_rli_anchor_decode(body,index,term,&anchor)<0)return -1;
        if(!memcmp(anchor.request_id,scan->wanted->request_id,16)){errno=EEXIST;return -1;}
        return 0;
    }
    if(!strcmp(op,"OP_NODE_AUTH")) {
        RniAuthEvent auth;
        if(rni_auth_event_decode(body,index,term,&auth)<0)return -1;
        if(memcmp(auth.request_id,scan->wanted->request_id,16))return 0;
        if(scan->found || strcmp(body,scan->payload)){errno=EEXIST;return -1;}
        scan->found=index;
    }
    return 0;
}

int rni_auth_management_request_lookup(RaftDurableLog *log,const char *payload,uint64_t *found) {
    RniAuthEvent wanted;uint64_t base,bt,last,commit,visited,caps;
    AuthManagementRequestScan scan={&wanted,payload,0};
    if(!log || !found || rni_auth_event_decode(payload,1,1,&wanted)<0)
    {errno=EINVAL;return -1;}
    if(rdl_get_capabilities(log,&caps)<0)return -1;
    if(!(caps&RDL_CAP_CONTROL_AUTH)){errno=ENOTSUP;return -1;}
    if(rdl_base_index(log,&base,&bt)<0 || base || bt ||
       rdl_last_index(log,&last)<0 || last>INT64_MAX ||
       rdl_commit_index(log,&commit)<0 || commit>last)
    {errno=EILSEQ;return -1;}
    *found=0;
    if(rdl_visit_entries(log,1,SIZE_MAX,auth_management_request_entry,&scan,&visited)<0 ||
       visited!=last)return -1;
    *found=scan.found;
    return scan.found ? (scan.found<=commit ? 1 : 2) : 0;
}

int rni_rli_anchor_validate_append(RaftDurableLog *log,const RniGenesis *genesis,
                                    uint64_t index,uint64_t term,const char *payload) {
    RniNodeLedger *ledger=NULL;RniLedgerReplay replay;RniRliAnchorEvent event;
    uint64_t base,base_term,last,visited,caps;int result=-1,saved;
    if(!log || !genesis || !index || index>INT64_MAX ||
       rni_rli_anchor_decode(payload,index,term,&event)<0)
    {errno=EINVAL;return -1;}
    ledger=malloc(sizeof(*ledger));if(!ledger)return -1;
    if(rdl_get_capabilities(log,&caps)<0)goto done;
    if(!(caps&RDL_CAP_CONTROL_ANCHOR)){errno=ENOTSUP;goto done;}
    if(rdl_base_index(log,&base,&base_term)<0)goto done;
    if(base || base_term){errno=ENOTSUP;goto done;}
    if(rdl_last_index(log,&last)<0)goto done;
    if(last!=index-1){errno=ESTALE;goto done;}
    if(rni_replay_begin(&replay,ledger,genesis,0,index)<0)goto done;
    if(enable_database_bind_replay(log,&replay)<0 ||
       rdl_visit_entries(log,1,SIZE_MAX,replay_management_prefix,&replay,&visited)<0 ||
       visited!=last || rni_replay_entry(&replay,index,term,"OP_RLI_ANCHOR",payload)<0 ||
       rni_replay_finish(&replay)<0)goto done;
    result=0;
done:saved=errno;free(ledger);errno=saved;return result;
}

typedef struct AnchorRequestScan {
    const RniRliAnchorEvent *wanted;
    const char *payload;
    uint64_t found;
} AnchorRequestScan;

static int anchor_request_entry(void *arg,uint64_t index,uint64_t term,
                                const void *bytes,size_t len) {
    AnchorRequestScan *scan=arg;char op[32],body[768];const unsigned char *request=NULL;
    RniNodeEvent identity;RniAuthEvent auth;RniRliAnchorEvent anchor;RniDatabaseBindEvent database;
    RniFeatureDisabledEvent disabled;
    if(decode_entry(bytes,len,op,body)<0)return -1;
    if(!strcmp(op,"OP_NODE_IDENTITY")) {
        if(rni_event_decode(body,index,term,&identity)<0)return -1;
        request=identity.request_id;
    } else if(!strcmp(op,"OP_NODE_AUTH")) {
        if(rni_auth_event_decode(body,index,term,&auth)<0)return -1;
        request=auth.request_id;
    } else if(!strcmp(op,"OP_RLI_ANCHOR")) {
        if(rni_rli_anchor_decode(body,index,term,&anchor)<0)return -1;
        request=anchor.request_id;
    } else if(!strcmp(op,"OP_DB_BIND")) {
        if(rni_database_bind_decode(body,index,term,&database)<0)return -1;
        request=database.request_id;
    } else if(!strcmp(op,"OP_FEATURE_DISABLED")) {
        if(rni_feature_disabled_decode(body,index,term,&disabled)<0)return -1;
        request=disabled.request_id;
    } else return 0;
    if(memcmp(request,scan->wanted->request_id,16))return 0;
    if(strcmp(op,"OP_RLI_ANCHOR") || scan->found || strcmp(body,scan->payload))
    {errno=EEXIST;return -1;}
    scan->found=index;return 0;
}

int rni_rli_anchor_request_lookup(RaftDurableLog *log,const char *payload,uint64_t *found) {
    RniRliAnchorEvent wanted;uint64_t base,bt,last,commit,visited;
    AnchorRequestScan scan={&wanted,payload,0};
    if(!log || !found || rni_rli_anchor_decode(payload,1,1,&wanted)<0)
    {errno=EINVAL;return -1;}
    if(rdl_base_index(log,&base,&bt)<0 || base || bt ||
       rdl_last_index(log,&last)<0 || last>INT64_MAX ||
       rdl_commit_index(log,&commit)<0 || commit>last) {errno=EILSEQ;return -1;}
    *found=0;
    if(rdl_visit_entries(log,1,SIZE_MAX,anchor_request_entry,&scan,&visited)<0 || visited!=last)return -1;
    *found=scan.found;
    return scan.found ? (scan.found<=commit ? 1 : 2) : 0;
}

int rni_database_bind_validate_append(RaftDurableLog *log,const RniGenesis *genesis,
                                       uint64_t index,uint64_t term,const char *payload) {
    RniNodeLedger *ledger=NULL;RniLedgerReplay replay;RniDatabaseBindEvent event;
    uint64_t base,bt,last,visited,caps;int result=-1,saved;
    if(!log || !genesis || !index || index>INT64_MAX ||
       rni_database_bind_decode(payload,index,term,&event)<0){errno=EINVAL;return -1;}
    ledger=malloc(sizeof(*ledger));if(!ledger)return -1;
    if(rdl_get_capabilities(log,&caps)<0)goto done;
    if((caps&(RDL_CAP_CONTROL_DB_BIND|RDL_CAP_CONTROL_ANCHOR))!=
       (RDL_CAP_CONTROL_DB_BIND|RDL_CAP_CONTROL_ANCHOR)){errno=ENOTSUP;goto done;}
    if(rdl_base_index(log,&base,&bt)<0)goto done;
    if(base || bt){errno=ENOTSUP;goto done;}
    if(rdl_last_index(log,&last)<0)goto done;
    if(last!=index-1){errno=ESTALE;goto done;}
    if(rni_replay_begin(&replay,ledger,genesis,0,index)<0 ||
       enable_database_bind_replay(log,&replay)<0 ||
       rdl_visit_entries(log,1,SIZE_MAX,replay_management_prefix,&replay,&visited)<0 ||
       visited!=last || rni_replay_entry(&replay,index,term,"OP_DB_BIND",payload)<0 ||
       rni_replay_finish(&replay)<0)goto done;
    result=0;
done:saved=errno;free(ledger);errno=saved;return result;
}

typedef struct DatabaseRequestScan {
    const RniDatabaseBindEvent *wanted;const char *payload;uint64_t found;
} DatabaseRequestScan;
static int database_request_entry(void *arg,uint64_t index,uint64_t term,
                                  const void *bytes,size_t len) {
    DatabaseRequestScan *scan=arg;char op[32],body[768];const unsigned char *request=NULL;
    RniNodeEvent identity;RniAuthEvent auth;RniRliAnchorEvent anchor;RniDatabaseBindEvent database;
    RniFeatureDisabledEvent disabled;
    if(decode_entry(bytes,len,op,body)<0)return -1;
    if(!strcmp(op,"OP_NODE_IDENTITY")) {
        if(rni_event_decode(body,index,term,&identity)<0)return -1;
        request=identity.request_id;
    } else if(!strcmp(op,"OP_NODE_AUTH")) {
        if(rni_auth_event_decode(body,index,term,&auth)<0)return -1;
        request=auth.request_id;
    } else if(!strcmp(op,"OP_RLI_ANCHOR")) {
        if(rni_rli_anchor_decode(body,index,term,&anchor)<0)return -1;
        request=anchor.request_id;
    } else if(!strcmp(op,"OP_DB_BIND")) {
        if(rni_database_bind_decode(body,index,term,&database)<0)return -1;
        request=database.request_id;
    } else if(!strcmp(op,"OP_FEATURE_DISABLED")) {
        if(rni_feature_disabled_decode(body,index,term,&disabled)<0)return -1;
        request=disabled.request_id;
    } else return 0;
    if(memcmp(request,scan->wanted->request_id,16))return 0;
    if(strcmp(op,"OP_DB_BIND") || scan->found || strcmp(body,scan->payload)){errno=EEXIST;return -1;}
    scan->found=index;return 0;
}
int rni_database_bind_request_lookup(RaftDurableLog *log,const char *payload,uint64_t *found) {
    RniDatabaseBindEvent wanted;uint64_t base,bt,last,commit,visited;
    DatabaseRequestScan scan={&wanted,payload,0};
    if(!log || !found || rni_database_bind_decode(payload,1,1,&wanted)<0){errno=EINVAL;return -1;}
    if(rdl_base_index(log,&base,&bt)<0 || base || bt || rdl_last_index(log,&last)<0 ||
       last>INT64_MAX || rdl_commit_index(log,&commit)<0 || commit>last){errno=EILSEQ;return -1;}
    *found=0;
    if(rdl_visit_entries(log,1,SIZE_MAX,database_request_entry,&scan,&visited)<0 || visited!=last)return -1;
    *found=scan.found;return scan.found ? (scan.found<=commit ? 1 : 2) : 0;
}

int rni_feature_disabled_validate_append(RaftDurableLog *log,const RniGenesis *genesis,
                                          uint64_t index,uint64_t term,const char *payload) {
    RniNodeLedger *ledger=NULL;RniLedgerReplay replay;RniFeatureDisabledEvent event;
    uint64_t base,bt,last,visited,caps;int result=-1,saved;
    if(!log || !genesis || !index || index>INT64_MAX ||
       rni_feature_disabled_decode(payload,index,term,&event)<0){errno=EINVAL;return -1;}
    ledger=malloc(sizeof(*ledger));if(!ledger)return -1;
    if(rdl_get_capabilities(log,&caps)<0)goto done;
    if((caps&(RDL_CAP_CONTROL_DB_BIND|RDL_CAP_CONTROL_ANCHOR))!=
       (RDL_CAP_CONTROL_DB_BIND|RDL_CAP_CONTROL_ANCHOR)){errno=ENOTSUP;goto done;}
    if(rdl_base_index(log,&base,&bt)<0)goto done;
    if(base || bt){errno=ENOTSUP;goto done;}
    if(rdl_last_index(log,&last)<0)goto done;
    if(last!=index-1){errno=ESTALE;goto done;}
    if(rni_replay_begin(&replay,ledger,genesis,0,index)<0 ||
       enable_database_bind_replay(log,&replay)<0 ||
       rdl_visit_entries(log,1,SIZE_MAX,replay_management_prefix,&replay,&visited)<0 ||
       visited!=last || rni_replay_entry(&replay,index,term,"OP_FEATURE_DISABLED",payload)<0 ||
       rni_replay_finish(&replay)<0)goto done;
    result=0;
done:saved=errno;free(ledger);errno=saved;return result;
}

typedef struct DisabledRequestScan {
    const RniFeatureDisabledEvent *wanted;const char *payload;uint64_t found;
} DisabledRequestScan;
static int disabled_request_entry(void *arg,uint64_t index,uint64_t term,
                                  const void *bytes,size_t len) {
    DisabledRequestScan *scan=arg;char op[32],body[768];const unsigned char *request=NULL;
    RniNodeEvent identity;RniAuthEvent auth;RniRliAnchorEvent anchor;
    RniDatabaseBindEvent database;RniFeatureDisabledEvent disabled;
    if(decode_entry(bytes,len,op,body)<0)return -1;
    if(!strcmp(op,"OP_NODE_IDENTITY")) {
        if(rni_event_decode(body,index,term,&identity)<0)return -1;
        request=identity.request_id;
    } else if(!strcmp(op,"OP_NODE_AUTH")) {
        if(rni_auth_event_decode(body,index,term,&auth)<0)return -1;
        request=auth.request_id;
    } else if(!strcmp(op,"OP_RLI_ANCHOR")) {
        if(rni_rli_anchor_decode(body,index,term,&anchor)<0)return -1;
        request=anchor.request_id;
    } else if(!strcmp(op,"OP_DB_BIND")) {
        if(rni_database_bind_decode(body,index,term,&database)<0)return -1;
        request=database.request_id;
    } else if(!strcmp(op,"OP_FEATURE_DISABLED")) {
        if(rni_feature_disabled_decode(body,index,term,&disabled)<0)return -1;
        request=disabled.request_id;
    } else return 0;
    if(memcmp(request,scan->wanted->request_id,16))return 0;
    if(strcmp(op,"OP_FEATURE_DISABLED") || scan->found || strcmp(body,scan->payload)){errno=EEXIST;return -1;}
    scan->found=index;return 0;
}
int rni_feature_disabled_request_lookup(RaftDurableLog *log,const char *payload,uint64_t *found) {
    RniFeatureDisabledEvent wanted;uint64_t base,bt,last,commit,visited;
    DisabledRequestScan scan={&wanted,payload,0};
    if(!log || !found || rni_feature_disabled_decode(payload,1,1,&wanted)<0){errno=EINVAL;return -1;}
    if(rdl_base_index(log,&base,&bt)<0 || base || bt || rdl_last_index(log,&last)<0 ||
       last>INT64_MAX || rdl_commit_index(log,&commit)<0 || commit>last){errno=EILSEQ;return -1;}
    *found=0;
    if(rdl_visit_entries(log,1,SIZE_MAX,disabled_request_entry,&scan,&visited)<0 || visited!=last)return -1;
    *found=scan.found;return scan.found ? (scan.found<=commit ? 1 : 2) : 0;
}
