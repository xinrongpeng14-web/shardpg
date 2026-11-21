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

/* A CIS1 envelope stores state-machine projection bytes and a smaller,
 * independent identity section. A run of operations neutral to node identity
 * carries only its last index and term. It cannot supply a lost Raft entry.
 * Only the private identity/retirement reducers below may consume such runs.
 * Both the unchanged local genesis and the journal's capabilities are checked
 * again on cold start. Neither the SQL projection nor a peer-supplied voter
 * list participates in recovering authority. */
#define CIS_HEADER 40U
#define CIS_FRAME 20U
#define CIS_LIMIT (16U * 1024U * 1024U)
#define CIS_MAX_INDEX 65536U
#define CIS_CAPS (RDL_CAP_CONTROL_AUTH | RDL_CAP_CONTROL_ANCHOR | RDL_CAP_CONTROL_DB_BIND)

static uint64_t cis_u64(const unsigned char *p)
{
    return get32(p) | ((uint64_t)get32(p + 4) << 32);
}
static void cis_put(unsigned char *p, uint64_t value, unsigned width)
{
    for (unsigned i = 0; i < width; ++i) {
        p[i] = (unsigned char)value;
        value >>= 8;
    }
}
static int identity_operation(const char *op)
{
    return !strcmp(op,"OP_NODE_IDENTITY") || !strcmp(op,"OP_NODE_AUTH") ||
           !strcmp(op,"OP_RLI_ANCHOR") || !strcmp(op,"OP_DB_BIND") ||
           !strcmp(op,"OP_FEATURE_DISABLED") || !strcmp(op,"OP_CONFIG");
}

typedef struct IdentityImageWriter {
    unsigned char *bytes;
    size_t length, capacity, last_frame;
    uint64_t last_index, last_term;
    int last_neutral;
} IdentityImageWriter;

static int identity_image_frame(void *arg, uint64_t index, uint64_t term,
                                const void *bytes, size_t length)
{
    IdentityImageWriter *w = arg;
    char op[32], body[768];
    size_t need;
    unsigned char *frame;
    int neutral;
    if (decode_entry(bytes,length,op,body)<0) return -1;
    if (index != w->last_index+1 || !term || term<w->last_term || term>INT64_MAX) {
        errno=EILSEQ; return -1;
    }
    if (!strcmp(op,RAFT_OP_CLEANUP_BEGIN) || !strcmp(op,RAFT_OP_CLEANUP_RELEASE)) {
        errno=EILSEQ; return -1;
    }
    neutral=!identity_operation(op);
    if (neutral && w->last_neutral && term==w->last_term) {
        cis_put(w->bytes+w->last_frame,index,8);
        w->last_index=index;
        return 0;
    }
    if (neutral) length=0;
    if (length>CIS_LIMIT-CIS_FRAME || w->length>CIS_LIMIT-CIS_FRAME-length) {
        errno=EFBIG; return -1;
    }
    need=w->length+CIS_FRAME+length;
    if (need>w->capacity) {
        size_t capacity=w->capacity ? w->capacity*2 : 1024;
        unsigned char *grown;
        if (capacity<need) capacity=need;
        if (capacity>CIS_LIMIT) capacity=CIS_LIMIT;
        grown=realloc(w->bytes,capacity);
        if (!grown) return -1;
        w->bytes=grown; w->capacity=capacity;
    }
    frame=w->bytes+w->length;
    cis_put(frame,index,8); cis_put(frame+8,term,8); cis_put(frame+16,length,4);
    if (length) memcpy(frame+CIS_FRAME,bytes,length);
    w->last_frame=w->length; w->length=need; w->last_index=index;
    w->last_term=term; w->last_neutral=neutral;
    return 0;
}

/* Prefix length is bounded at export and import, including neutral runs.
 * Ownership, checksum and file identity are checked by the locked RDL handle.
 * Validate the whole native image before publishing results to the caller. */
static int identity_image_visit(RaftDurableLog *log,const RniGenesis *genesis,
                                uint64_t base,uint64_t base_term,uint64_t upto,
                                RdlCommittedVisitor visit,void *arg)
{
    static const unsigned char neutral[] = {'R','L','E','1',1,0,0,0,0,0,0,0,0,0,0,0,'_'};
    const void *raw;
    const unsigned char *p,*end;
    unsigned char cert[RNI_CERT_MAX_BYTES];
    size_t length,cert_len, frames, projection;
    uint64_t index,term,caps,image_caps,last=0,last_term=0;
    int last_neutral=0;
    if (rdl_get_local_control_image(log,&index,&term,&raw,&length)<0 ||
        rdl_get_capabilities(log,&caps)<0) return -1;
    /* Request lookups have no caller-supplied genesis. They may read only the
     * locally compared, typed image and cannot publish identities. Recovery,
     * append validation and receipt creation always pin the external genesis. */
    if (!genesis) {
        RniGenesis stored;
        if (!raw || length<CIS_HEADER || get32((const unsigned char *)raw+4)>length-CIS_HEADER ||
            rni_genesis_decode((const unsigned char *)raw+CIS_HEADER,
                               get32((const unsigned char *)raw+4),&stored)<0 ||
            rni_genesis_encode(&stored,cert,sizeof(cert),&cert_len)<0) goto bad;
    } else if (rni_genesis_encode(genesis,cert,sizeof(cert),&cert_len)<0) return -1;
    p=raw;
    if (!p || !base || base>CIS_MAX_INDEX || index!=base || term!=base_term ||
        length<CIS_HEADER || length>CIS_LIMIT || memcmp(p,"CIS1",4) ||
        get32(p+4)!=cert_len || cis_u64(p+8)!=base || cis_u64(p+16)!=term ||
        (cis_u64(p+24) & ~caps) || (caps & ~CIS_CAPS) ||
        ((caps & RDL_CAP_CONTROL_DB_BIND) && !(caps & RDL_CAP_CONTROL_ANCHOR)) ||
        cert_len>length-CIS_HEADER || memcmp(p+CIS_HEADER,cert,cert_len)) goto bad;
    image_caps=cis_u64(p+24);
    if ((image_caps & RDL_CAP_CONTROL_DB_BIND) && !(image_caps & RDL_CAP_CONTROL_ANCHOR)) goto bad;
    frames=get32(p+32); projection=get32(p+36);
    if (!projection || frames>length-CIS_HEADER-cert_len ||
        projection!=length-CIS_HEADER-cert_len-frames) goto bad;
    p+=CIS_HEADER+cert_len; end=p+frames;
    while (p<end) {
        uint64_t to,epoch;
        size_t bytes;
        char op[32],body[768];
        if ((size_t)(end-p)<CIS_FRAME) goto bad;
        to=cis_u64(p); epoch=cis_u64(p+8); bytes=get32(p+16); p+=CIS_FRAME;
        if (to<=last || to>base || !epoch || epoch<last_term || epoch>term ||
            bytes>(size_t)(end-p)) goto bad;
        if (bytes) {
            if (to!=last+1 || decode_entry(p,bytes,op,body)<0 || !identity_operation(op)) goto bad;
            if ((!strcmp(op,"OP_NODE_AUTH") && !(image_caps & RDL_CAP_CONTROL_AUTH)) ||
                (!strcmp(op,"OP_RLI_ANCHOR") && !(image_caps & RDL_CAP_CONTROL_ANCHOR)) ||
                ((!strcmp(op,"OP_DB_BIND") || !strcmp(op,"OP_FEATURE_DISABLED")) &&
                 !(image_caps & RDL_CAP_CONTROL_DB_BIND))) goto bad;
            if (to<=upto && visit(arg,to,epoch,p,bytes)!=0) return -1;
        } else {
            if (last_neutral && epoch==last_term) goto bad;
            for (uint64_t i=last+1; i<=to && i<=upto; ++i)
                if (visit(arg,i,epoch,neutral,sizeof(neutral))!=0) return -1;
        }
        p+=bytes; last=to; last_term=epoch; last_neutral=!bytes;
    }
    if (last!=base || last_term!=term) goto bad;
    return 0;
bad:
    errno=EILSEQ; return -1;
}

static int copy_cut_term(void *arg, uint64_t index, uint64_t term,
                         const void *bytes, size_t length)
{
    uint64_t *terms = arg;
    (void)bytes;
    (void)length;
    terms[index - 1] = term;
    return 0;
}

int rni_control_image_terms(RaftDurableLog *log, const RniGenesis *genesis,
                            uint64_t cut, uint64_t epoch, uint64_t *terms)
{
    if (!log || !genesis || !terms || !cut || cut > CIS_MAX_INDEX) {
        errno = EINVAL;
        return -1;
    }
    return identity_image_visit(log, genesis, cut, epoch, cut, copy_cut_term, terms);
}

/* Only for node authorization and control membership history. Nothing in
 * this view can be returned by AppendEntries or used to apply business data. */
static int visit_identity_history(RaftDurableLog *log,const RniGenesis *genesis,
                                  uint64_t upto,int committed,RdlCommittedVisitor visit,
                                  void *arg,uint64_t *visited)
{
    uint64_t base,term;
    if (rdl_base_index(log,&base,&term)<0) return -1;
    if (base && identity_image_visit(log,genesis,base,term,upto,visit,arg)<0) return -1;
    if (upto<=base) { *visited=upto; return 0; }
    if (upto-base>SIZE_MAX) {errno=EOVERFLOW; return -1;}
    return committed ?
        rdl_visit_committed(log,base+1,(size_t)(upto-base),visit,arg,visited) :
        rdl_visit_entries(log,base+1,(size_t)(upto-base),visit,arg,visited);
}

typedef struct IdentityReceiptLookup
{
    uint64_t index,term;
    char operation[32],body[768];
} IdentityReceiptLookup;

static int copy_identity_receipt(void *arg,uint64_t index,uint64_t term,
                                 const void *bytes,size_t length)
{
    IdentityReceiptLookup *record=arg;
    if (index!=record->index) return 0;
    if (decode_entry(bytes,length,record->operation,record->body)<0 ||
        !identity_operation(record->operation)) {errno=ENODATA; return -1;}
    record->term=term;
    return 0;
}

/* Pre-connection workers must be able to select their managed database before
 * SQL recovery, from the same certified DB_BIND input as the identity ledger. */
int rni_committed_identity_entry(RaftDurableLog *log,const RniGenesis *genesis,uint64_t index,
                                 uint64_t *term,char operation[32],char body[768])
{
    uint64_t base,epoch,commit;
    const void *bytes;
    size_t length;
    IdentityReceiptLookup record={0};
    if (!log || !genesis || !term || !operation || !body || !index) {errno=EINVAL;return -1;}
    if (rdl_base_index(log,&base,&epoch)<0 || rdl_commit_index(log,&commit)<0) return -1;
    if (index>commit) {errno=ENOENT;return -1;}
    record.index=index;
    if (index<=base) {
        if (identity_image_visit(log,genesis,base,epoch,index,copy_identity_receipt,&record)<0)
            return -1;
    } else if (rdl_get(log,index,&epoch,&bytes,&length)<0 ||
               copy_identity_receipt(&record,index,epoch,bytes,length)<0) return -1;
    if (!record.term) {errno=ENOENT;return -1;}
    memcpy(operation,record.operation,sizeof(record.operation));
    memcpy(body,record.body,sizeof(record.body)); *term=record.term; return 0;
}

int rni_control_image_build(RaftDurableLog *log,const RniGenesis *genesis,
                            uint64_t index,uint64_t term,const void *projection,
                            size_t projection_length,unsigned char **image,size_t *image_length)
{
    IdentityImageWriter w={0};
    unsigned char cert[RNI_CERT_MAX_BYTES],*out;
    size_t cert_len,total;
    uint64_t visited,commit,caps;
    int saved,rc=-1;
    if (!log || !genesis || !index || index>CIS_MAX_INDEX || !term || !projection ||
        !projection_length || projection_length>CIS_LIMIT || !image || !image_length) {
        errno=EINVAL; return -1;
    }
    if (rni_genesis_encode(genesis,cert,sizeof(cert),&cert_len)<0 ||
        rdl_get_capabilities(log,&caps)<0 || rdl_commit_index(log,&commit)<0) return -1;
    if (index>commit || (caps & ~CIS_CAPS) ||
        ((caps & RDL_CAP_CONTROL_DB_BIND) && !(caps & RDL_CAP_CONTROL_ANCHOR))) {
        errno=ESTALE; return -1;
    }
    if (visit_identity_history(log,genesis,index,1,identity_image_frame,&w,&visited)<0) goto done;
    if (visited!=index || w.last_term!=term) {errno=ESTALE; goto done;}
    total=CIS_HEADER+cert_len+w.length+projection_length;
    if (total>CIS_LIMIT) {errno=EFBIG; goto done;}
    out=malloc(total);
    if (!out) goto done;
    memcpy(out,"CIS1",4); cis_put(out+4,cert_len,4);
    cis_put(out+8,index,8); cis_put(out+16,term,8); cis_put(out+24,caps,8);
    cis_put(out+32,w.length,4); cis_put(out+36,projection_length,4);
    memcpy(out+CIS_HEADER,cert,cert_len); memcpy(out+CIS_HEADER+cert_len,w.bytes,w.length);
    memcpy(out+CIS_HEADER+cert_len+w.length,projection,projection_length);
    *image=out; *image_length=total; rc=0;
done:
    saved=errno; free(w.bytes); errno=saved; return rc;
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
       visit_identity_history(log,genesis,index-1,1,retirement_prefix_entry,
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
static int verify_committed_identity(RaftDurableLog *log,const RniGenesis *genesis,
                                     uint64_t commit,RniNodeLedger *tmp)
{
    RniLedgerReplay replay;
    IdentityRecovery recovery={log,genesis,&replay};
    uint64_t visited;
    if (rni_replay_begin(&replay,tmp,genesis,0,commit)<0 ||
        enable_database_bind_replay(log,&replay)<0 ||
        visit_identity_history(log,genesis,commit,1,replay_committed_identity,&recovery,&visited)<0 ||
        visited!=commit || rni_replay_finish(&replay)<0) return -1;
    return 0;
}

static int control_config_entry(void *arg,uint64_t index,uint64_t term,
                                const void *bytes,size_t length)
{
    char op[32],body[768];
    if (decode_entry(bytes,length,op,body)<0) return -1;
    return raft_membership_replay_entry_fenced(arg,index,term,op,body);
}

/* Recover the exact membership machine including a pending suffix, without
 * promoting a learner or letting an uncommitted FINAL replace JOINT. */
int rni_control_membership_at(RaftDurableLog *log,const RniGenesis *genesis,
                              uint64_t end,RaftMembershipMachine *machine)
{
    RaftMembershipConfig initial={0};
    RaftMembershipReplay replay;
    uint32_t voters[RNI_MAX_NODES];
    uint64_t commit,last,visited;
    if (!log || !genesis || !machine || !genesis->count || genesis->count>RNI_MAX_NODES ||
        end>INT64_MAX) {errno=EINVAL; return -1;}
    for (uint32_t i=0;i<genesis->count;i++) voters[i]=genesis->voters[i].node_id;
    if (rni_genesis_check_bootstrap(genesis,genesis->cluster_uuid,voters,genesis->count)<0 ||
        rdl_commit_index(log,&commit)<0 || rdl_last_index(log,&last)<0) return -1;
    if (end>last || commit>last) {errno=ESTALE; return -1;}
    memcpy(initial.identity.cluster_uuid,genesis->cluster_uuid,16);
    initial.identity.group_generation=1;
    initial.phase=RAFT_MEMBERSHIP_STABLE;
    initial.old_count=(uint16_t)genesis->count;
    memcpy(initial.old_voters,voters,genesis->count*sizeof(*voters));
    if (raft_membership_replay_begin_control(&replay,&initial,end,commit>end ? end : commit)<0 ||
        visit_identity_history(log,genesis,end,0,control_config_entry,&replay,&visited)<0 ||
        visited!=end) return -1;
    return raft_membership_replay_finish(&replay,machine);
}

int rni_control_image_install_matching(RaftDurableLog *log,const RniGenesis *genesis,
                                       uint64_t index,uint64_t term,const void *projection,
                                       size_t projection_length,const void *candidate,size_t length)
{
    unsigned char *local;
    size_t local_length;
    int rc,saved;
    RniNodeLedger *ledger;
    RaftMembershipMachine membership;
    if (!candidate || !length || length>CIS_LIMIT) {errno=EINVAL; return -1;}
    if (rni_control_image_build(log,genesis,index,term,projection,projection_length,
                                &local,&local_length)<0) return -1;
    if (local_length!=length || memcmp(local,candidate,length)) {
        free(local); errno=ESTALE; return -1;
    }
    ledger=malloc(sizeof(*ledger));
    if (!ledger) {free(local); return -1;}
    rc=verify_committed_identity(log,genesis,index,ledger);
    saved=errno; free(ledger); errno=saved;
    if (rc==0) rc=rni_control_membership_at(log,genesis,index,&membership);
    if (rc==0) rc=rdl_store_local_control_image(log,genesis->cluster_uuid,index,term,local,local_length);
    saved=errno; free(local); errno=saved; return rc;
}

static int recover_rdl(const char *path,const RdlIdentity *identity,
                       const RniGenesis *genesis,const uint32_t *voters,size_t voter_count,
                       const RniNodeIdentity *local,uint64_t required_floor,RniNodeLedger *out,
                       uint64_t *commit_out,uint64_t *last_out,int *local_state,
                       RniLedgerRecoveryCache *cache) {
    RaftDurableLog *log=NULL;RniNodeLedger *tmp=NULL;
    uint64_t base,base_term,commit,last,caps;
    int state,result=-1,saved,unchanged=0;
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
    if(rdl_base_index(log,&base,&base_term)<0 ||
       rdl_commit_index(log,&commit)<0 || rdl_last_index(log,&last)<0 ||
       rdl_get_capabilities(log,&caps)<0 ||
       base>commit || commit>last || last>INT64_MAX)
    {errno=EILSEQ;goto done;}
    if(verify_committed_identity(log,genesis,commit,tmp)<0)goto done;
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
    if(index<=base || commit>last || last>INT64_MAX || commit<index)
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
    if(index>1 && visit_identity_history(log,genesis,index-1,1,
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
    if(rdl_base_index(log,&base,&base_term)<0 ||
       rdl_last_index(log,&last)<0 || last!=index-1 ||
       rni_replay_begin(&replay,ledger,genesis,0,index)<0)goto done;
    if(enable_database_bind_replay(log,&replay)<0 ||
       visit_identity_history(log,genesis,last,0,replay_management_prefix,&replay,&visited)<0 ||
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
    if(rdl_base_index(log,&base,&bt)<0 ||
       rdl_last_index(log,&last)<0 || last>INT64_MAX ||
       rdl_commit_index(log,&commit)<0 || commit>last) {errno=EILSEQ;return -1;}
    *found=0;
    if(visit_identity_history(log,NULL,last,0,management_request_entry,&scan,&visited)<0 ||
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
    if(rdl_base_index(log,&base,&base_term)<0 ||
       rdl_last_index(log,&last)<0 || last!=index-1 ||
       rni_replay_begin(&replay,ledger,genesis,0,index)<0)goto done;
    if(enable_database_bind_replay(log,&replay)<0 ||
       visit_identity_history(log,genesis,last,0,replay_management_prefix,&replay,&visited)<0 ||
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
    if(rdl_base_index(log,&base,&bt)<0 ||
       rdl_last_index(log,&last)<0 || last>INT64_MAX ||
       rdl_commit_index(log,&commit)<0 || commit>last)
    {errno=EILSEQ;return -1;}
    *found=0;
    if(visit_identity_history(log,NULL,last,0,auth_management_request_entry,&scan,&visited)<0 ||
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
    if(rdl_last_index(log,&last)<0)goto done;
    if(last!=index-1){errno=ESTALE;goto done;}
    if(rni_replay_begin(&replay,ledger,genesis,0,index)<0)goto done;
    if(enable_database_bind_replay(log,&replay)<0 ||
       visit_identity_history(log,genesis,last,0,replay_management_prefix,&replay,&visited)<0 ||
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
    if(rdl_base_index(log,&base,&bt)<0 ||
       rdl_last_index(log,&last)<0 || last>INT64_MAX ||
       rdl_commit_index(log,&commit)<0 || commit>last) {errno=EILSEQ;return -1;}
    *found=0;
    if(visit_identity_history(log,NULL,last,0,anchor_request_entry,&scan,&visited)<0 || visited!=last)return -1;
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
    if(rdl_last_index(log,&last)<0)goto done;
    if(last!=index-1){errno=ESTALE;goto done;}
    if(rni_replay_begin(&replay,ledger,genesis,0,index)<0 ||
       enable_database_bind_replay(log,&replay)<0 ||
       visit_identity_history(log,genesis,last,0,replay_management_prefix,&replay,&visited)<0 ||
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
    if(rdl_base_index(log,&base,&bt)<0 || rdl_last_index(log,&last)<0 ||
       last>INT64_MAX || rdl_commit_index(log,&commit)<0 || commit>last){errno=EILSEQ;return -1;}
    *found=0;
    if(visit_identity_history(log,NULL,last,0,database_request_entry,&scan,&visited)<0 || visited!=last)return -1;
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
    if(rdl_last_index(log,&last)<0)goto done;
    if(last!=index-1){errno=ESTALE;goto done;}
    if(rni_replay_begin(&replay,ledger,genesis,0,index)<0 ||
       enable_database_bind_replay(log,&replay)<0 ||
       visit_identity_history(log,genesis,last,0,replay_management_prefix,&replay,&visited)<0 ||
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
    if(rdl_base_index(log,&base,&bt)<0 || rdl_last_index(log,&last)<0 ||
       last>INT64_MAX || rdl_commit_index(log,&commit)<0 || commit>last){errno=EILSEQ;return -1;}
    *found=0;
    if(visit_identity_history(log,NULL,last,0,disabled_request_entry,&scan,&visited)<0 || visited!=last)return -1;
    *found=scan.found;return scan.found ? (scan.found<=commit ? 1 : 2) : 0;
}
