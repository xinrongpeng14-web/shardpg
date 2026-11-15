/* Unintegrated membership configuration codec and group-slot primitives. */
#include "raft_membership.h"

#include <errno.h>
#include <limits.h>
#include <stdbool.h>
#include <string.h>

#define CFG_HEADER 92U
#define CFG_TRAILER 4U
#define CFG_VERSION UINT32_C(2)
#define RSN_HEADER 48U
#define RSN_TRAILER 4U

static void put16(unsigned char *p, uint16_t v) { p[0]=(unsigned char)v; p[1]=(unsigned char)(v>>8); }
static void put32(unsigned char *p, uint32_t v) { unsigned i; for (i=0;i<4;i++) p[i]=(unsigned char)(v>>(i*8)); }
static void put64(unsigned char *p, uint64_t v) { unsigned i; for (i=0;i<8;i++) p[i]=(unsigned char)(v>>(i*8)); }
static uint16_t get16(const unsigned char *p) { return (uint16_t)((uint16_t)p[0]|((uint16_t)p[1]<<8)); }
static uint32_t get32(const unsigned char *p) { unsigned i; uint32_t v=0; for(i=0;i<4;i++)v|=(uint32_t)p[i]<<(i*8); return v; }
static uint64_t get64(const unsigned char *p) { unsigned i; uint64_t v=0; for(i=0;i<8;i++)v|=(uint64_t)p[i]<<(i*8); return v; }

/* CRC32 detects accidental corruption, not malicious modification/replay. */
static uint32_t
cfg_crc(const unsigned char *data, size_t len)
{
    uint32_t crc=UINT32_MAX;
    size_t i;
    for (i=0;i<len;i++)
    {
        unsigned b;
        crc^=data[i];
        for(b=0;b<8;b++) crc=(crc>>1)^(UINT32_C(0xedb88320)&(uint32_t)-(int32_t)(crc&1));
    }
    return ~crc;
}

int
raft_membership_identity_validate(const RaftGroupIdentity *id)
{
    unsigned i;
    bool zero=true;
    if (!id || id->group_id > INT64_MAX || id->group_generation == 0 ||
        id->group_generation > INT64_MAX)
    { errno=EINVAL; return -1; }
    for(i=0;i<sizeof(id->cluster_uuid);i++) if(id->cluster_uuid[i]) zero=false;
    if(zero) { errno=EINVAL; return -1; }
    return 0;
}

static bool
same_id(const RaftGroupIdentity *a, const RaftGroupIdentity *b)
{
    return a->group_id==b->group_id && a->group_generation==b->group_generation &&
           memcmp(a->cluster_uuid,b->cluster_uuid,sizeof(a->cluster_uuid))==0;
}

static bool
has_id(const uint32_t *array, uint16_t n, uint32_t id)
{
    uint16_t i;
    for(i=0;i<n;i++) if(array[i]==id) return true;
    return false;
}

static bool
valid_array(const uint32_t *array, uint16_t n)
{
    uint16_t i;
    for(i=0;i<n;i++)
        if(array[i]==0 || array[i]>=UINT16_MAX || (i>0 && array[i-1]>=array[i]))
            return false;
    return true;
}

int
raft_membership_config_validate(const RaftMembershipConfig *cfg)
{
    uint16_t i;
    unsigned union_count;
    bool zero_id=true, equal;
    if (!cfg || raft_membership_identity_validate(cfg ? &cfg->identity : NULL)<0)
        return -1;
    if (cfg->reserved || cfg->config_index > INT64_MAX || cfg->config_term > INT64_MAX ||
        ((cfg->config_index==0)!=(cfg->config_term==0)) ||
        cfg->old_count==0 || cfg->old_count>RAFT_MEMBERSHIP_MAX_PEERS ||
        cfg->new_count>RAFT_MEMBERSHIP_MAX_PEERS || cfg->learner_count>RAFT_MEMBERSHIP_MAX_PEERS ||
        !valid_array(cfg->old_voters,cfg->old_count) ||
        !valid_array(cfg->new_voters,cfg->new_count) ||
        !valid_array(cfg->learners,cfg->learner_count))
        goto invalid;
    for(i=0;i<RAFT_MEMBERSHIP_CHANGE_ID_LEN;i++) if(cfg->change_id[i]) zero_id=false;
    if (cfg->phase==RAFT_MEMBERSHIP_STABLE)
    {
        if (cfg->new_count || (cfg->config_index==0 && (!zero_id || cfg->learner_count)))
            goto invalid;
    }
    else if (cfg->phase==RAFT_MEMBERSHIP_JOINT)
    {
        if (!cfg->new_count || !cfg->config_index || zero_id) goto invalid;
        equal=(cfg->old_count==cfg->new_count);
        if (equal)
            for(i=0;i<cfg->old_count;i++)
                if(cfg->old_voters[i]!=cfg->new_voters[i]) { equal=false; break; }
        if (equal) goto invalid;
    }
    else goto invalid;
    union_count=cfg->old_count;
    for(i=0;i<cfg->new_count;i++)
        if(!has_id(cfg->old_voters,cfg->old_count,cfg->new_voters[i])) union_count++;
    for(i=0;i<cfg->learner_count;i++)
    {
        if(has_id(cfg->old_voters,cfg->old_count,cfg->learners[i]) ||
           has_id(cfg->new_voters,cfg->new_count,cfg->learners[i])) goto invalid;
        union_count++;
    }
    if(union_count>RAFT_MEMBERSHIP_MAX_PEERS) goto invalid;
    return 0;
invalid:
    errno=EINVAL;
    return -1;
}

int
raft_membership_encode_snapshot(const RaftMembershipConfig *cfg,
                                unsigned char *out, size_t cap, size_t *out_len)
{
    static const unsigned char magic[8]={'R','M','C','F','G','0','0','2'};
    RaftMembershipConfig copy;
    size_t len, off;
    uint16_t i;
    if (!out_len || (!out && cap)) { errno=EINVAL; return -1; }
    if (raft_membership_config_validate(cfg)<0) return -1;
    /* Avoid invalidating source fields if output overlaps caller storage. */
    copy=*cfg;
    cfg=&copy;
    len=CFG_HEADER+CFG_TRAILER+4U*((size_t)cfg->old_count+cfg->new_count+cfg->learner_count);
    *out_len=len;
    if (!out) return 0;
    if (cap<len) { errno=EMSGSIZE; return -1; }
    memset(out,0,len);
    memcpy(out,magic,sizeof(magic)); put32(out+8,CFG_VERSION); put32(out+12,(uint32_t)len);
    memcpy(out+16,cfg->identity.cluster_uuid,sizeof(cfg->identity.cluster_uuid));
    put64(out+32,cfg->identity.group_id); put64(out+40,cfg->identity.group_generation);
    put64(out+48,cfg->config_index); put64(out+56,cfg->config_term);
    put32(out+64,cfg->phase); put16(out+68,cfg->old_count); put16(out+70,cfg->new_count);
    put16(out+72,cfg->learner_count); memcpy(out+76,cfg->change_id,RAFT_MEMBERSHIP_CHANGE_ID_LEN);
    off=CFG_HEADER;
    for(i=0;i<cfg->old_count;i++,off+=4) put32(out+off,cfg->old_voters[i]);
    for(i=0;i<cfg->new_count;i++,off+=4) put32(out+off,cfg->new_voters[i]);
    for(i=0;i<cfg->learner_count;i++,off+=4) put32(out+off,cfg->learners[i]);
    put32(out+off,cfg_crc(out,off));
    return 0;
}

int
raft_membership_decode_snapshot(const void *buf, size_t len, RaftMembershipConfig *out)
{
    static const unsigned char magic[8]={'R','M','C','F','G','0','0','2'};
    const unsigned char *p=buf;
    RaftMembershipConfig cfg;
    size_t expected, off;
    uint16_t i;
    if (!p || !out || len<CFG_HEADER+CFG_TRAILER || len>RAFT_MEMBERSHIP_MAX_BLOB)
        goto corrupt;
    memset(&cfg,0,sizeof(cfg));
    if(memcmp(p,magic,sizeof(magic)) || get32(p+8)!=CFG_VERSION || get32(p+12)!=len || get16(p+74))
        goto corrupt;
    memcpy(cfg.identity.cluster_uuid,p+16,sizeof(cfg.identity.cluster_uuid));
    cfg.identity.group_id=get64(p+32); cfg.identity.group_generation=get64(p+40);
    cfg.config_index=get64(p+48); cfg.config_term=get64(p+56); cfg.phase=get32(p+64);
    cfg.old_count=get16(p+68); cfg.new_count=get16(p+70); cfg.learner_count=get16(p+72);
    if(cfg.old_count>RAFT_MEMBERSHIP_MAX_PEERS || cfg.new_count>RAFT_MEMBERSHIP_MAX_PEERS ||
       cfg.learner_count>RAFT_MEMBERSHIP_MAX_PEERS) goto corrupt;
    expected=CFG_HEADER+CFG_TRAILER+4U*((size_t)cfg.old_count+cfg.new_count+cfg.learner_count);
    if(expected!=len || get32(p+len-CFG_TRAILER)!=cfg_crc(p,len-CFG_TRAILER)) goto corrupt;
    memcpy(cfg.change_id,p+76,RAFT_MEMBERSHIP_CHANGE_ID_LEN); off=CFG_HEADER;
    for(i=0;i<cfg.old_count;i++,off+=4) cfg.old_voters[i]=get32(p+off);
    for(i=0;i<cfg.new_count;i++,off+=4) cfg.new_voters[i]=get32(p+off);
    for(i=0;i<cfg.learner_count;i++,off+=4) cfg.learners[i]=get32(p+off);
    if(raft_membership_config_validate(&cfg)<0) goto corrupt;
    *out=cfg;
    return 0;
corrupt:
    errno=EILSEQ;
    return -1;
}

int
raft_membership_validate_snapshot_context(const RaftMembershipConfig *cfg,
                                          const RaftGroupIdentity *expected,
                                          uint64_t snapshot_index,
                                          uint64_t snapshot_term)
{
    if (raft_membership_config_validate(cfg)<0 || raft_membership_identity_validate(expected)<0)
        return -1;
    if (!snapshot_index || !snapshot_term || snapshot_index>INT64_MAX || snapshot_term>INT64_MAX ||
        !same_id(&cfg->identity,expected) || cfg->config_index>snapshot_index ||
        cfg->config_term>snapshot_term ||
        (cfg->config_index==snapshot_index && cfg->config_term!=snapshot_term))
    { errno=EINVAL; return -1; }
    return 0;
}

int
raft_control_snapshot_encode(uint64_t snapshot_index, uint64_t snapshot_term,
                             const void *node_map, size_t node_map_len,
                             const void *partition_map, size_t partition_map_len,
                             const RaftMembershipConfig *config,
                             const RaftGroupIdentity *expected_identity,
                             unsigned char *out, size_t cap, size_t *out_len)
{
    static const unsigned char magic[4]={'R','S','N','2'};
    unsigned char config_blob[RAFT_MEMBERSHIP_MAX_BLOB];
    size_t config_len=0, len, off;
    if(!out_len || (!out && cap) || !node_map || !node_map_len ||
       !partition_map || !partition_map_len || !expected_identity ||
       expected_identity->group_id!=0 ||
       node_map_len>RAFT_CONTROL_SNAPSHOT_MAX_BYTES || partition_map_len>RAFT_CONTROL_SNAPSHOT_MAX_BYTES)
    { errno=EINVAL; return -1; }
    if(raft_membership_validate_snapshot_context(config,expected_identity,snapshot_index,snapshot_term)<0 ||
       raft_membership_encode_snapshot(config,config_blob,sizeof(config_blob),&config_len)<0)
        return -1;
    if(node_map_len>RAFT_CONTROL_SNAPSHOT_MAX_BYTES-RSN_HEADER-RSN_TRAILER-config_len ||
       partition_map_len>RAFT_CONTROL_SNAPSHOT_MAX_BYTES-RSN_HEADER-RSN_TRAILER-config_len-node_map_len)
    { errno=EOVERFLOW; return -1; }
    if(memchr(node_map,0,node_map_len) || memchr(partition_map,0,partition_map_len))
    { errno=EINVAL; return -1; }
    len=RSN_HEADER+node_map_len+partition_map_len+config_len+RSN_TRAILER;
    *out_len=len;
    if(!out) return 0;
    if(cap<len) { errno=EMSGSIZE; return -1; }
    memset(out,0,RSN_HEADER);
    memcpy(out,magic,sizeof(magic)); put32(out+4,2); put32(out+8,(uint32_t)len);
    put64(out+16,snapshot_index); put64(out+24,snapshot_term);
    put32(out+32,(uint32_t)node_map_len); put32(out+36,(uint32_t)partition_map_len);
    put32(out+40,(uint32_t)config_len);
    off=RSN_HEADER;
    memcpy(out+off,node_map,node_map_len); off+=node_map_len;
    memcpy(out+off,partition_map,partition_map_len); off+=partition_map_len;
    memcpy(out+off,config_blob,config_len); off+=config_len;
    put32(out+off,cfg_crc(out,off));
    return 0;
}

int
raft_control_snapshot_decode(const void *buf, size_t len,
                             const RaftGroupIdentity *expected_identity,
                             uint64_t snapshot_index, uint64_t snapshot_term,
                             RaftControlSnapshotView *out)
{
    static const unsigned char magic[4]={'R','S','N','2'};
    const unsigned char *p=buf;
    RaftControlSnapshotView view;
    size_t n1,n2,n3,remaining,off;
    if(!p || !out || !expected_identity || expected_identity->group_id!=0 ||
       len<RSN_HEADER+RSN_TRAILER || len>RAFT_CONTROL_SNAPSHOT_MAX_BYTES)
        goto corrupt;
    if(memcmp(p,magic,sizeof(magic)) || get32(p+4)!=2 || get32(p+8)!=len ||
       get32(p+12) || get64(p+16)!=snapshot_index || get64(p+24)!=snapshot_term || get32(p+44) ||
       get32(p+len-RSN_TRAILER)!=cfg_crc(p,len-RSN_TRAILER)) goto corrupt;
    n1=get32(p+32); n2=get32(p+36); n3=get32(p+40);
    remaining=len-RSN_HEADER-RSN_TRAILER;
    if(!n1 || !n2 || !n3 || n1>remaining) goto corrupt;
    remaining-=n1;
    if(n2>remaining) goto corrupt;
    remaining-=n2;
    if(n3!=remaining || n3>RAFT_MEMBERSHIP_MAX_BLOB) goto corrupt;
    memset(&view,0,sizeof(view));
    off=RSN_HEADER; view.node_map=p+off; view.node_map_len=n1; off+=n1;
    view.partition_map=p+off; view.partition_map_len=n2; off+=n2;
    if(memchr(view.node_map,0,n1) || memchr(view.partition_map,0,n2) ||
       raft_membership_decode_snapshot(p+off,n3,&view.config)<0 ||
       raft_membership_validate_snapshot_context(&view.config,expected_identity,snapshot_index,snapshot_term)<0)
        goto corrupt;
    *out=view;
    return 0;
corrupt:
    errno=EILSEQ;
    return -1;
}

int
raft_membership_is_voter(const RaftMembershipConfig *cfg, uint32_t node_id)
{
    if(raft_membership_config_validate(cfg)<0) return -1;
    if(!node_id || node_id>=UINT16_MAX) { errno=EINVAL; return -1; }
    return has_id(cfg->old_voters,cfg->old_count,node_id) ||
           (cfg->phase==RAFT_MEMBERSHIP_JOINT && has_id(cfg->new_voters,cfg->new_count,node_id));
}

int
raft_membership_has_quorum(const RaftMembershipConfig *cfg,
                           const uint32_t *acked, size_t count)
{
    size_t i;
    unsigned old_votes=0,new_votes=0;
    if(raft_membership_config_validate(cfg)<0) return -1;
    if(count>RAFT_MEMBERSHIP_MAX_PEERS || (count && !acked) ||
       !valid_array(acked,(uint16_t)count))
    { errno=EINVAL; return -1; }
    for(i=0;i<count;i++)
    {
        if(has_id(cfg->old_voters,cfg->old_count,acked[i])) old_votes++;
        if(cfg->phase==RAFT_MEMBERSHIP_JOINT && has_id(cfg->new_voters,cfg->new_count,acked[i])) new_votes++;
    }
    if(old_votes<=cfg->old_count/2) return 0;
    if(cfg->phase==RAFT_MEMBERSHIP_JOINT && new_votes<=cfg->new_count/2) return 0;
    return 1;
}

static uint64_t
voter_progress_majority(const uint32_t *voters, uint16_t n,
                        const RaftMembershipProgress *progress, size_t count)
{
    uint64_t values[RAFT_MEMBERSHIP_MAX_PEERS], tmp;
    uint16_t i,j;
    size_t k;
    for(i=0;i<n;i++)
    {
        values[i]=0;
        for(k=0;k<count;k++)
            if(progress[k].node_id==voters[i])
            {
                values[i]=progress[k].match_index;
                break;
            }
    }
    for(i=0;i<n;i++)
        for(j=(uint16_t)(i+1);j<n;j++)
            if(values[j]>values[i])
            {
                tmp=values[i]; values[i]=values[j]; values[j]=tmp;
            }
    return values[n/2];
}

int
raft_membership_commit_candidate(const RaftMembershipConfig *cfg,
                                 const RaftMembershipProgress *progress,
                                 size_t count, uint64_t *candidate)
{
    size_t i;
    uint64_t old_index, new_index;
    if(!candidate || raft_membership_config_validate(cfg)<0 ||
       count>RAFT_MEMBERSHIP_MAX_PEERS || (count && !progress))
    { errno=EINVAL; return -1; }
    for(i=0;i<count;i++)
        if(!progress[i].node_id || progress[i].node_id>=UINT16_MAX ||
           progress[i].match_index>INT64_MAX ||
           (i>0 && progress[i-1].node_id>=progress[i].node_id))
        { errno=EINVAL; return -1; }
    old_index=voter_progress_majority(cfg->old_voters,cfg->old_count,progress,count);
    if(cfg->phase==RAFT_MEMBERSHIP_JOINT)
    {
        new_index=voter_progress_majority(cfg->new_voters,cfg->new_count,progress,count);
        old_index=old_index<new_index ? old_index : new_index;
    }
    *candidate=old_index;
    return 0;
}

static bool
array_equal(const uint32_t *a, uint16_t na, const uint32_t *b, uint16_t nb)
{
    uint16_t i;
    if(na!=nb) return false;
    for(i=0;i<na;i++) if(a[i]!=b[i]) return false;
    return true;
}

/* Does b consist of exactly a and target? Inputs have already been validated
 * as sorted, distinct, and bounded. */
static bool
array_plus_one(const uint32_t *a, uint16_t na, const uint32_t *b, uint16_t nb, uint32_t target)
{
    uint16_t i;
    if(nb!=(unsigned)na+1 || has_id(a,na,target) || !has_id(b,nb,target)) return false;
    for(i=0;i<na;i++) if(!has_id(b,nb,a[i])) return false;
    return true;
}

static bool
change_nonzero(const unsigned char *change_id)
{
    size_t i;
    for(i=0;i<RAFT_MEMBERSHIP_CHANGE_ID_LEN;i++) if(change_id[i]) return true;
    return false;
}

static int
config_successor(const RaftMembershipConfig *old_cfg, const RaftMembershipConfig *new_cfg)
{
    if(raft_membership_config_validate(old_cfg)<0 || raft_membership_config_validate(new_cfg)<0)
        return -1;
    if(!same_id(&old_cfg->identity,&new_cfg->identity) ||
       new_cfg->config_index<=old_cfg->config_index || new_cfg->config_term<old_cfg->config_term)
    { errno=EINVAL; return -1; }
    return 0;
}

int
raft_membership_validate_learner_add(const RaftMembershipConfig *old_cfg,
                                     const RaftMembershipConfig *new_cfg,
                                     uint32_t learner)
{
    if(config_successor(old_cfg,new_cfg)<0) return -1;
    if(old_cfg->phase!=RAFT_MEMBERSHIP_STABLE || new_cfg->phase!=RAFT_MEMBERSHIP_STABLE ||
       !change_nonzero(new_cfg->change_id) ||
       !memcmp(old_cfg->change_id,new_cfg->change_id,RAFT_MEMBERSHIP_CHANGE_ID_LEN) ||
       !array_equal(old_cfg->old_voters,old_cfg->old_count,new_cfg->old_voters,new_cfg->old_count) ||
       !array_plus_one(old_cfg->learners,old_cfg->learner_count,new_cfg->learners,new_cfg->learner_count,learner))
    { errno=EINVAL; return -1; }
    return 0;
}

int
raft_membership_validate_joint_change(const RaftMembershipConfig *stable,
                                      const RaftMembershipConfig *joint,
                                      uint32_t target, RaftMembershipChangeKind kind)
{
    bool valid=false;
    if(config_successor(stable,joint)<0) return -1;
    if(stable->phase!=RAFT_MEMBERSHIP_STABLE || joint->phase!=RAFT_MEMBERSHIP_JOINT ||
       !memcmp(stable->change_id,joint->change_id,RAFT_MEMBERSHIP_CHANGE_ID_LEN) ||
       !array_equal(stable->old_voters,stable->old_count,joint->old_voters,joint->old_count))
    { errno=EINVAL; return -1; }
    if(kind==RAFT_MEMBERSHIP_PROMOTE)
        valid=has_id(stable->learners,stable->learner_count,target) &&
              array_plus_one(stable->old_voters,stable->old_count,joint->new_voters,joint->new_count,target) &&
              array_plus_one(joint->learners,joint->learner_count,stable->learners,stable->learner_count,target);
    else if(kind==RAFT_MEMBERSHIP_REMOVE)
        valid=array_plus_one(joint->new_voters,joint->new_count,stable->old_voters,stable->old_count,target) &&
              array_equal(stable->learners,stable->learner_count,joint->learners,joint->learner_count);
    if(!valid) { errno=EINVAL; return -1; }
    return 0;
}

int
raft_membership_validate_joint_final(const RaftMembershipConfig *joint,
                                     const RaftMembershipConfig *stable)
{
    if(config_successor(joint,stable)<0) return -1;
    if(joint->phase!=RAFT_MEMBERSHIP_JOINT || stable->phase!=RAFT_MEMBERSHIP_STABLE ||
       memcmp(joint->change_id,stable->change_id,RAFT_MEMBERSHIP_CHANGE_ID_LEN) ||
       !array_equal(joint->new_voters,joint->new_count,stable->old_voters,stable->old_count) ||
       !array_equal(joint->learners,joint->learner_count,stable->learners,stable->learner_count))
    { errno=EINVAL; return -1; }
    return 0;
}

int
raft_membership_machine_init(RaftMembershipMachine *machine,
                             const RaftMembershipConfig *committed,
                             uint64_t log_commit_index)
{
    RaftMembershipConfig copy;
    if(!machine || raft_membership_config_validate(committed)<0 ||
       log_commit_index>INT64_MAX || log_commit_index<committed->config_index)
    { errno=EINVAL; return -1; }
    /* Callers may pass the machine's own config. */
    copy=*committed;
    memset(machine,0,sizeof(*machine));
    machine->committed=copy;
    machine->effective=copy;
    machine->log_commit_index=log_commit_index;
    return 0;
}

static int
machine_transition_valid(const RaftMembershipConfig *old_cfg,
                         const RaftMembershipConfig *next,
                         RaftMembershipEvent event, uint32_t target)
{
    switch(event)
    {
        case RAFT_MEMBERSHIP_EVENT_LEARNER_ADD:
            return raft_membership_validate_learner_add(old_cfg,next,target);
        case RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT:
            return raft_membership_validate_joint_change(old_cfg,next,target,RAFT_MEMBERSHIP_PROMOTE);
        case RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT:
            return raft_membership_validate_joint_change(old_cfg,next,target,RAFT_MEMBERSHIP_REMOVE);
        case RAFT_MEMBERSHIP_EVENT_FINAL:
            if(target==0) return raft_membership_validate_joint_final(old_cfg,next);
            break;
        default:
            break;
    }
    errno=EINVAL;
    return -1;
}

static int
machine_validate(const RaftMembershipMachine *m)
{
    if(!m || m->has_pending>1 || m->cleanup_active>1 || m->cleanup_pending>2 ||
       (m->cleanup_pending == 0) != (m->cleanup_pending_index == 0) ||
       (m->cleanup_pending && (m->cleanup_pending_index <= m->log_commit_index ||
                               m->cleanup_pending_index > INT64_MAX)) ||
       (m->cleanup_pending == 1 && m->cleanup_active) ||
       (m->cleanup_pending == 2 && !m->cleanup_active) ||
       (m->has_pending && (m->cleanup_active || m->cleanup_pending)) ||
       m->log_commit_index>INT64_MAX ||
       raft_membership_config_validate(m ? &m->committed : NULL)<0 ||
       raft_membership_config_validate(&m->effective)<0 ||
       !same_id(&m->committed.identity,&m->effective.identity) ||
       m->committed.config_index>m->log_commit_index)
        goto invalid;
    if(m->has_pending)
    {
        if(m->effective.config_index<=m->log_commit_index ||
           m->effective.config_term<m->committed.config_term ||
           machine_transition_valid(&m->committed,&m->effective,
                                    (RaftMembershipEvent)m->pending_event,
                                    m->pending_target)<0)
            goto invalid;
    }
    /* Both configurations have already passed complete shape validation.
     * Compare every encoded field, excluding only padding and unused array
     * capacity. Re-encoding and computing two CRCs for every ordinary log
     * entry made complete identity/configuration replay hold the journal
     * lock long enough to starve control catch-up. Wire/disk CRC validation
     * remains in decode; this comparison grants no persistence authority. */
    else if(m->pending_event || m->pending_target ||
            m->committed.config_index != m->effective.config_index ||
            m->committed.config_term != m->effective.config_term ||
            m->committed.phase != m->effective.phase ||
            m->committed.old_count != m->effective.old_count ||
            m->committed.new_count != m->effective.new_count ||
            m->committed.learner_count != m->effective.learner_count ||
            memcmp(m->committed.change_id, m->effective.change_id,
                   sizeof(m->committed.change_id)) ||
            memcmp(m->committed.old_voters, m->effective.old_voters,
                   m->committed.old_count * sizeof(uint32_t)) ||
            memcmp(m->committed.new_voters, m->effective.new_voters,
                   m->committed.new_count * sizeof(uint32_t)) ||
            memcmp(m->committed.learners, m->effective.learners,
                   m->committed.learner_count * sizeof(uint32_t)))
        goto invalid;
    return 0;
invalid:
    errno=EINVAL;
    return -1;
}

int
raft_membership_machine_append(RaftMembershipMachine *m, RaftMembershipEvent event,
                               uint32_t target, const RaftMembershipConfig *next)
{
    if(machine_validate(m)<0 || !next || m->has_pending || m->cleanup_active || m->cleanup_pending ||
       next->config_index<=m->log_commit_index)
    { errno=EINVAL; return -1; }
    if(machine_transition_valid(&m->committed,next,event,target)<0) return -1;
    m->effective=*next;
    m->has_pending=1;
    m->pending_event=(uint8_t)event;
    m->pending_target=target;
    return 0;
}

int
raft_membership_machine_commit(RaftMembershipMachine *m, uint64_t index, uint64_t last)
{
    if(machine_validate(m)<0 || index<m->log_commit_index ||
       index>last || last>INT64_MAX)
    { errno=EINVAL; return -1; }
    if(m->has_pending && m->effective.config_index<=index)
    {
        m->committed=m->effective;
        m->has_pending=0;
        m->pending_event=0;
        m->pending_target=0;
    }
    if(m->cleanup_pending && m->cleanup_pending_index<=index)
    {
        if(m->cleanup_pending==1)
            m->cleanup_active=1;
        else
        {
            m->cleanup_active=0;
            memset(&m->cleanup,0,sizeof(m->cleanup));
        }
        m->cleanup_pending=0;
        m->cleanup_pending_index=0;
    }
    m->log_commit_index=index;
    return 0;
}

int
raft_membership_machine_truncate(RaftMembershipMachine *m, uint64_t last)
{
    if(machine_validate(m)<0 || last<m->log_commit_index || last>INT64_MAX)
    { errno=EINVAL; return -1; }
    if(m->has_pending && m->effective.config_index>last)
    {
        m->effective=m->committed;
        m->has_pending=0;
        m->pending_event=0;
        m->pending_target=0;
    }
    if(m->cleanup_pending && m->cleanup_pending_index>last)
    {
        if(m->cleanup_pending==1)
            memset(&m->cleanup,0,sizeof(m->cleanup));
        m->cleanup_pending=0;
        m->cleanup_pending_index=0;
    }
    return 0;
}

static bool
cleanup_same(const RaftCleanupFence *a,const RaftCleanupFence *b)
{
    return !memcmp(a->request,b->request,16) &&
           !memcmp(a->source_incarnation,b->source_incarnation,16) &&
           !memcmp(a->target_incarnation,b->target_incarnation,16) &&
           a->source_node==b->source_node && a->target_node==b->target_node &&
           a->group_generation==b->group_generation &&
           a->config_index==b->config_index && a->config_term==b->config_term &&
           a->route_index==b->route_index && a->route_term==b->route_term;
}

int
raft_membership_cleanup_append(RaftMembershipMachine *m,int release,uint64_t index,
                               const RaftCleanupFence *fence)
{
    if(machine_validate(m)<0 || !fence || (release!=0 && release!=1) ||
       m->has_pending || m->cleanup_pending || !index || index<=m->log_commit_index ||
       index>INT64_MAX || !m->committed.identity.group_id ||
       m->committed.phase!=RAFT_MEMBERSHIP_STABLE ||
       !change_nonzero(fence->request) || !change_nonzero(fence->source_incarnation) ||
       !change_nonzero(fence->target_incarnation) ||
       !fence->source_node || fence->source_node>=UINT16_MAX ||
       !fence->target_node || fence->target_node>=UINT16_MAX ||
       fence->source_node==fence->target_node ||
       !fence->route_index || fence->route_index>INT64_MAX ||
       !fence->route_term || fence->route_term>INT64_MAX ||
       fence->group_generation!=m->committed.identity.group_generation ||
       fence->config_index!=m->committed.config_index ||
       fence->config_term!=m->committed.config_term ||
       raft_membership_is_voter(&m->committed,fence->source_node)!=0 ||
       raft_membership_is_voter(&m->committed,fence->target_node)!=1 ||
       has_id(m->committed.learners,m->committed.learner_count,fence->source_node) ||
       (release ? (!m->cleanup_active || !cleanup_same(&m->cleanup,fence)) : m->cleanup_active))
    { errno=EINVAL; return -1; }
    if(!release) m->cleanup=*fence;
    m->cleanup_pending=(uint8_t)(release ? 2 : 1);
    m->cleanup_pending_index=index;
    return 0;
}

int
raft_membership_machine_quorum(const RaftMembershipMachine *m,
                               const uint32_t *acked, size_t count)
{
    if(machine_validate(m)<0) return -1;
    return raft_membership_has_quorum(&m->effective,acked,count);
}

int
raft_group_tombstone_validate(const RaftGroupTombstoneEvidence *evidence)
{
    if(!evidence || raft_membership_identity_validate(evidence ? &evidence->identity : NULL)<0)
        return -1;
    /* Control group 0 is never removed as a whole by this interface. */
    if(!evidence->identity.group_id || !evidence->tombstone_index || !evidence->tombstone_term ||
       evidence->tombstone_index>INT64_MAX || evidence->tombstone_term>INT64_MAX ||
       evidence->committed_index>INT64_MAX || evidence->committed_index<evidence->tombstone_index)
    { errno=EINVAL; return -1; }
    return 0;
}

int
raft_group_tombstone_encode(const RaftGroupTombstoneEvidence *evidence,
                            unsigned char *out, size_t cap, size_t *out_len)
{
    static const unsigned char magic[8]={'R','M','T','O','M','B','0','2'};
    RaftGroupTombstoneEvidence copy;
    if(!out_len || (!out && cap)) { errno=EINVAL; return -1; }
    if(raft_group_tombstone_validate(evidence)<0) return -1;
    copy=*evidence;
    *out_len=RAFT_GROUP_TOMBSTONE_BLOB_SIZE;
    if(!out) return 0;
    if(cap<RAFT_GROUP_TOMBSTONE_BLOB_SIZE) { errno=EMSGSIZE; return -1; }
    memset(out,0,RAFT_GROUP_TOMBSTONE_BLOB_SIZE);
    memcpy(out,magic,sizeof(magic)); put32(out+8,CFG_VERSION); put32(out+12,RAFT_GROUP_TOMBSTONE_BLOB_SIZE);
    memcpy(out+16,copy.identity.cluster_uuid,sizeof(copy.identity.cluster_uuid));
    put64(out+32,copy.identity.group_id); put64(out+40,copy.identity.group_generation);
    put64(out+48,copy.tombstone_index); put64(out+56,copy.tombstone_term);
    put64(out+64,copy.committed_index); put32(out+72,cfg_crc(out,72));
    return 0;
}

int
raft_group_tombstone_decode(const void *buf, size_t len, RaftGroupTombstoneEvidence *out)
{
    static const unsigned char magic[8]={'R','M','T','O','M','B','0','2'};
    const unsigned char *p=buf;
    RaftGroupTombstoneEvidence evidence;
    if(!p || !out || len!=RAFT_GROUP_TOMBSTONE_BLOB_SIZE || memcmp(p,magic,sizeof(magic)) ||
       get32(p+8)!=CFG_VERSION || get32(p+12)!=len || get32(p+72)!=cfg_crc(p,72))
        goto corrupt;
    memset(&evidence,0,sizeof(evidence));
    memcpy(evidence.identity.cluster_uuid,p+16,sizeof(evidence.identity.cluster_uuid));
    evidence.identity.group_id=get64(p+32); evidence.identity.group_generation=get64(p+40);
    evidence.tombstone_index=get64(p+48); evidence.tombstone_term=get64(p+56);
    evidence.committed_index=get64(p+64);
    if(raft_group_tombstone_validate(&evidence)<0) goto corrupt;
    *out=evidence;
    return 0;
corrupt:
    errno=EILSEQ;
    return -1;
}

/* Verify the bounded ticket set before using it. No allocation or I/O is
 * performed; all accesses must be externally serialized by the caller. */
static int
slot_check(const RaftSlotLifecycle *slot)
{
    uint64_t seen[RAFT_SLOT_MAX_PINS*2U] = {0};
    unsigned i,count=0;
    if(!slot || slot->phase>RAFT_SLOT_CLOSING || slot->pin_count>RAFT_SLOT_MAX_PINS)
        goto corrupt;
    for(i=0;i<RAFT_SLOT_MAX_PINS;i++)
    {
        if(!slot->tickets[i]) continue;
        count++;
        if(!slot->next_ticket || slot->tickets[i]>=slot->next_ticket) goto corrupt;
        {
            unsigned at=(unsigned)((slot->tickets[i] ^ (slot->tickets[i]>>32)) *
                                    UINT64_C(0x9e3779b97f4a7c15)) % (RAFT_SLOT_MAX_PINS*2U);
            while(seen[at] && seen[at]!=slot->tickets[i])
                at=(at+1) % (RAFT_SLOT_MAX_PINS*2U);
            if(seen[at]) goto corrupt;
            seen[at]=slot->tickets[i];
        }
    }
    if(count!=slot->pin_count) goto corrupt;
    if(slot->phase==RAFT_SLOT_FREE)
    {
        unsigned char zero_uuid[16]={0};
        if(count || slot->identity.group_id || slot->identity.group_generation || slot->next_ticket)
            goto corrupt;
        if(memcmp(slot->identity.cluster_uuid,zero_uuid,sizeof(zero_uuid))) goto corrupt;
    }
    else if(!slot->slot_cookie || !slot->slot_generation || !slot->next_ticket ||
            raft_membership_identity_validate(&slot->identity)<0) goto corrupt;
    return 0;
corrupt:
    errno=EILSEQ;
    return -1;
}

static int
slot_match(const RaftSlotLifecycle *slot, const RaftGroupIdentity *id, uint64_t generation)
{
    if(slot_check(slot)<0 || raft_membership_identity_validate(id)<0) return -1;
    if(slot->phase==RAFT_SLOT_FREE || !same_id(&slot->identity,id) ||
       slot->slot_generation!=generation)
    { errno=ESTALE; return -1; }
    return 0;
}

int
raft_slot_activate(RaftSlotLifecycle *slot, const RaftGroupIdentity *id, uint64_t slot_cookie)
{
    if(slot_check(slot)<0 || raft_membership_identity_validate(id)<0) return -1;
    if(slot->phase!=RAFT_SLOT_FREE) { errno=EBUSY; return -1; }
    if(!slot_cookie) { errno=EINVAL; return -1; }
    if(slot->slot_cookie && slot->slot_cookie!=slot_cookie) { errno=ESTALE; return -1; }
    if(slot->slot_generation==UINT64_MAX) { errno=EOVERFLOW; return -1; }
    slot->slot_generation++;
    slot->slot_cookie=slot_cookie; slot->identity=*id; slot->next_ticket=1; slot->phase=RAFT_SLOT_ACTIVE;
    return 0;
}

int
raft_slot_pin(RaftSlotLifecycle *slot, const RaftGroupIdentity *id, RaftSlotPin *out)
{
    unsigned i;
    if(!out || out->active) { errno=EINVAL; return -1; }
    if(slot_check(slot)<0 || raft_membership_identity_validate(id)<0) return -1;
    if(slot->phase!=RAFT_SLOT_ACTIVE || !same_id(&slot->identity,id))
    { errno=ESTALE; return -1; }
    if(slot->pin_count==RAFT_SLOT_MAX_PINS) { errno=ENOSPC; return -1; }
    if(slot->next_ticket==UINT64_MAX) { errno=EOVERFLOW; return -1; }
    for(i=0;i<RAFT_SLOT_MAX_PINS;i++) if(!slot->tickets[i]) break;
    if(i==RAFT_SLOT_MAX_PINS) { errno=EILSEQ; return -1; }
    slot->tickets[i]=slot->next_ticket++;
    slot->pin_count++;
    memset(out,0,sizeof(*out)); out->identity=*id; out->slot_cookie=slot->slot_cookie;
    out->slot_generation=slot->slot_generation;
    out->ticket=slot->tickets[i]; out->active=1;
    return 0;
}

int
raft_slot_unpin(RaftSlotLifecycle *slot, RaftSlotPin *pin)
{
    unsigned i;
    if(!pin || pin->active!=1 || !pin->ticket) { errno=EINVAL; return -1; }
    if(slot_match(slot,&pin->identity,pin->slot_generation)<0) return -1;
    if(!pin->slot_cookie || slot->slot_cookie!=pin->slot_cookie) { errno=ESTALE; return -1; }
    for(i=0;i<RAFT_SLOT_MAX_PINS;i++) if(slot->tickets[i]==pin->ticket) break;
    if(i==RAFT_SLOT_MAX_PINS) { errno=ESTALE; return -1; }
    slot->tickets[i]=0; slot->pin_count--; memset(pin,0,sizeof(*pin));
    return 0;
}

int
raft_slot_begin_close(RaftSlotLifecycle *slot, const RaftGroupIdentity *id,
                      uint64_t slot_generation, int caller_has_pin)
{
    if(caller_has_pin!=0 && caller_has_pin!=1) { errno=EINVAL; return -1; }
    if(slot_match(slot,id,slot_generation)<0) return -1;
    if(caller_has_pin) { errno=EDEADLK; return -1; }
    slot->phase=RAFT_SLOT_CLOSING;
    return 0;
}

int
raft_slot_drained(const RaftSlotLifecycle *slot, const RaftGroupIdentity *id,
                  uint64_t slot_generation)
{
    if(slot_match(slot,id,slot_generation)<0) return -1;
    if(slot->phase!=RAFT_SLOT_CLOSING) { errno=EINVAL; return -1; }
    return slot->pin_count==0 ? 1 : 0;
}

int
raft_slot_retire_after_tombstone(RaftSlotLifecycle *slot,
                                 const RaftGroupTombstoneEvidence *evidence,
                                 uint64_t slot_generation)
{
    int drained;
    if(raft_group_tombstone_validate(evidence)<0) return -1;
    drained=raft_slot_drained(slot,&evidence->identity,slot_generation);
    if(drained<0) return -1;
    if(!drained) { errno=EBUSY; return -1; }
    memset(&slot->identity,0,sizeof(slot->identity));
    slot->next_ticket=0; slot->phase=RAFT_SLOT_FREE;
    return 0;
}
