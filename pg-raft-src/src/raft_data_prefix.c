#include "raft_data_prefix.h"
#include <errno.h>
#include <limits.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>

#define RDP_HEADER 96U
#define RDP_DATA_CAPABILITIES (RDL_CAP_CLEANUP_FENCE | RDL_CAP_DTX_DRIVER)
static uint32_t get32(const unsigned char *p)
{
    uint32_t n=0; unsigned i;
    for(i=0;i<4;i++) n|=(uint32_t)p[i]<<(8*i);
    return n;
}
static uint64_t get64(const unsigned char *p)
{
    uint64_t n=0; unsigned i;
    for(i=0;i<8;i++) n|=(uint64_t)p[i]<<(8*i);
    return n;
}
static void put32(unsigned char *p,uint32_t n)
{
    unsigned i; for(i=0;i<4;i++) p[i]=(unsigned char)(n>>(8*i));
}
static void put64(unsigned char *p,uint64_t n)
{
    unsigned i; for(i=0;i<8;i++) p[i]=(unsigned char)(n>>(8*i));
}
static uint32_t crc(const unsigned char *p,size_t n)
{
    uint32_t c=UINT32_MAX; size_t i; unsigned j;
    for(i=0;i<n;i++) { c^=p[i]; for(j=0;j<8;j++) c=(c>>1)^(UINT32_C(0xedb88320)&(uint32_t)-(int32_t)(c&1)); }
    return ~c;
}
/* Physical header/descriptor correspondence is checked again by the ParWAL
 * receiver before admission; this validates the canonical RLE transport. */
static int entry_decode(const void *bytes,size_t length,char op[32],char body[768])
{
    const unsigned char *p=bytes; uint32_t a,b,h; size_t i;
    if(!p || length<16 || memcmp(p,"RLE1",4)) goto bad;
    a=get32(p+4); b=get32(p+8); h=get32(p+12);
    if(!a || a>=32 || b>=768 || (uint64_t)16+a+b+h!=length ||
       memchr(p+16,0,a) || memchr(p+16+a,0,b)) goto bad;
    memcpy(op,p+16,a);op[a]=0;memcpy(body,p+16+a,b);body[b]=0;
    if(!strcmp(op,"OP_PARWAL"))
    {
        const char *field=strstr(body,"\"nbytes\"");char *end;long long size;
        if(h%2 || !field || strstr(field+1,"\"nbytes\"") ||
           !(field=strchr(field,':'))) goto bad;
        errno=0;size=strtoll(field+1,&end,10);
        if(end==field+1 || errno==ERANGE || size<0 || (uint64_t)size!=h/2) goto bad;
        while(*end==' '||*end=='\t'||*end=='\r'||*end=='\n') end++;
        if(*end!=','&&*end!='}') goto bad;
        for(i=16+a+b;i<length;i++)
            if(!((p[i]>='0'&&p[i]<='9')||(p[i]>='a'&&p[i]<='f'))) goto bad;
    }
    else if(h || (strcmp(op,"OP_NOOP") && strcmp(op,"OP_CONFIG") && strcmp(op,"OP_REBASE") &&
                  strcmp(op,RAFT_OP_CLEANUP_BEGIN) && strcmp(op,RAFT_OP_CLEANUP_RELEASE))) goto bad;
    return 0;
bad:errno=EILSEQ;return -1;
}
void rdp_release(RdpProof *p)
{
    if(p) { free(p->entries);memset(p,0,sizeof(*p)); }
}
int rdp_decode(const void *bytes,size_t length,const RaftMembershipConfig *genesis,
                 uint32_t source,uint32_t target,uint64_t term,
                 const unsigned char request[16],RdpProof *out)
{
    const unsigned char *p=bytes; RdpProof tmp={0};
    RaftMembershipReplay replay; RaftMembershipMachine machine;
    uint64_t i; size_t off=RDP_HEADER; unsigned j,nonzero=0; int result=-1,saved;
    char op[32],body[768];
    if(!p || !genesis || !request || !out || length<RDP_HEADER+4 || length>RDP_MAX_BYTES ||
       !source || source>=UINT16_MAX || !target || target>=UINT16_MAX || source==target ||
       !term || term>INT64_MAX || raft_membership_config_validate(genesis)<0 ||
       !genesis->identity.group_id || genesis->config_index || genesis->config_term ||
       genesis->phase!=RAFT_MEMBERSHIP_STABLE || genesis->old_count!=1 ||
       genesis->new_count || genesis->learner_count || memcmp(p,"RDP1",4) ||
       (get32(p+4)!=1 && get32(p+4)!=2) ||
       memcmp(p+8,genesis->identity.cluster_uuid,16) || get64(p+24)!=genesis->identity.group_id ||
       get64(p+32)!=genesis->identity.group_generation || get32(p+40)!=source ||
       get32(p+44)!=target || get64(p+48)!=term || memcmp(p+64,request,16) ||
       get64(p+80)!=length || (get32(p+4)==1 && get64(p+88)) ||
       (get64(p+88) & ~RDP_DATA_CAPABILITIES) || get32(p+length-4)!=crc(p,length-4)) goto bad;
    for(j=0;j<16;j++) nonzero|=request[j];
    if(!nonzero) goto bad;
    tmp.source=source;tmp.target=target;tmp.term=term;tmp.committed=get64(p+56);
    tmp.capabilities=get64(p+88);
    memcpy(tmp.request,request,16);
    if(!tmp.committed || tmp.committed>RDP_MAX_ENTRIES) goto bad;
    tmp.entries=calloc((size_t)tmp.committed,sizeof(*tmp.entries));
    if(!tmp.entries) goto done;
    if(raft_membership_replay_begin(&replay,genesis,tmp.committed,tmp.committed)<0) goto bad;
    replay.allow_cleanup_fence=(tmp.capabilities & RDL_CAP_CLEANUP_FENCE)!=0;
    for(i=0;i<tmp.committed;i++)
    {
        RdpEntry *e=&tmp.entries[i]; uint32_t len;
        if(length-4-off<12) goto bad;
        e->term=get64(p+off);len=get32(p+off+8);off+=12;
        if(len>length-4-off) goto bad;
        e->bytes=p+off;e->length=len;off+=len;
        if(entry_decode(e->bytes,e->length,op,body)<0 ||
           raft_membership_replay_entry_fenced(&replay,i+1,e->term,op,body)<0) goto bad;
        if(!strcmp(op,"OP_CONFIG"))
        {
            RaftMembershipConfig c; RaftMembershipEvent event; uint32_t node;
            if(raft_membership_record_decode(body,i+1,e->term,&event,&node,&c)<0) goto bad;
            if(event==RAFT_MEMBERSHIP_EVENT_LEARNER_ADD && node==target)
                tmp.invitation_index=!memcmp(c.change_id,request,16)?i+1:0;
        }
    }
    if(off!=length-4 || tmp.entries[tmp.committed-1].term!=term || !tmp.invitation_index ||
       raft_membership_replay_finish(&replay,&machine)<0 || machine.has_pending ||
       machine.committed.phase!=RAFT_MEMBERSHIP_STABLE ||
       raft_membership_is_voter(&machine.committed,source)!=1) goto bad;
    for(j=0;j<machine.committed.learner_count;j++)
        if(machine.committed.learners[j]==target) break;
    if(j==machine.committed.learner_count) goto bad;
    tmp.config=machine.committed;*out=tmp;memset(&tmp,0,sizeof(tmp));result=0;goto done;
bad:errno=EILSEQ;
done:saved=errno;rdp_release(&tmp);errno=saved;return result;
}
int rdp_build(RaftDurableLog *log,const RaftMembershipConfig *genesis,
                uint32_t source,uint32_t target,uint64_t term,
                const unsigned char request[16],unsigned char **bytes,size_t *length)
{
    uint64_t base,bt,last,commit,i,t,caps;const void *entry;size_t n,total=RDP_HEADER+4,off;
    unsigned char *buf;RdpProof checked={0};int saved;
    if(!log || !genesis || !request || !bytes || !length) {errno=EINVAL;return -1;}
    if(rdl_base_index(log,&base,&bt)<0 || rdl_last_index(log,&last)<0 || rdl_commit_index(log,&commit)<0 ||
       rdl_get_capabilities(log,&caps)<0) return -1;
    if(caps & ~RDP_DATA_CAPABILITIES) {errno=EPROTONOSUPPORT;return -1;}
    if((base && rdl_data_evidence_ready(log)<0) || (!base && bt) || !commit || commit>last || commit>RDP_MAX_ENTRIES) {errno=ERANGE;return -1;}
    for(i=1;i<=commit;i++)
    {
        if(rdl_evidence_get(log,i,&t,&entry,&n)<0) return -1;
        if(n>RDP_MAX_BYTES-12 || total>RDP_MAX_BYTES-12-n) {errno=EFBIG;return -1;}
        total+=12+n;
    }
    buf=calloc(1,total);if(!buf) return -1;
    memcpy(buf,"RDP1",4);put32(buf+4,caps?2:1);memcpy(buf+8,genesis->identity.cluster_uuid,16);
    put64(buf+24,genesis->identity.group_id);put64(buf+32,genesis->identity.group_generation);
    put32(buf+40,source);put32(buf+44,target);put64(buf+48,term);put64(buf+56,commit);
    memcpy(buf+64,request,16);put64(buf+80,total);put64(buf+88,caps);off=RDP_HEADER;
    for(i=1;i<=commit;i++)
    {
        if(rdl_evidence_get(log,i,&t,&entry,&n)<0) goto fail;
        put64(buf+off,t);put32(buf+off+8,(uint32_t)n);memcpy(buf+off+12,entry,n);off+=12+n;
    }
    put32(buf+total-4,crc(buf,total-4));
    if(rdp_decode(buf,total,genesis,source,target,term,request,&checked)<0) goto fail;
    rdp_release(&checked);*bytes=buf;*length=total;return 0;
fail:saved=errno;free(buf);errno=saved;return -1;
}


int rdp_import_staged(RaftDurableLog *log,const RaftMembershipConfig *genesis,
                      uint32_t source,uint32_t target,uint64_t term,
                      const unsigned char request[16],const void *bytes,size_t length,
                      const void *origin,size_t origin_length,uint64_t *imported)
{
    RdpProof proof={0};uint64_t base,bt,last,commit,i,t,caps;const void *old;size_t n;
    int result=-1,saved;
    if(!log||!origin||!origin_length||!imported){errno=EINVAL;return -1;}
    if(rdp_decode(bytes,length,genesis,source,target,term,request,&proof)<0)return -1;
    if(rdl_base_index(log,&base,&bt)<0||rdl_last_index(log,&last)<0||
       rdl_commit_index(log,&commit)<0 || rdl_get_capabilities(log,&caps)<0)goto done;
    if(base||bt||commit>last||last>proof.committed){errno=EILSEQ;goto done;}
    /* Validate before mutation. A replayed SQL row or same numeric index is
     * not permission to replace an earlier independently durable descriptor. */
    for(i=1;i<=last;i++)
    {
        RdpEntry *e=&proof.entries[i-1];
        if(rdl_get(log,i,&t,&old,&n)<0)goto done;
        if(t!=e->term||n!=e->length||memcmp(old,e->bytes,n)){errno=EILSEQ;goto done;}
    }
    /* The caller has already proved the exact never-voted STAGING identity,
     * origin and authenticated source. Publish its minimum reader format
     * durably BEFORE importing any descriptor that depends on that format.
     * A partial retry may add known bits, never remove an existing minimum.
     * This grants no vote, physical baseline, replay/application progress or
     * business authorization. Old binaries reject this journal on reopen. */
    if(caps & ~proof.capabilities){errno=EILSEQ;goto done;}
    if(rdl_initial_context(log,origin,origin_length)<0)goto done;
    if(proof.capabilities && rdl_enable_capabilities(log,proof.capabilities)<0)goto done;
    for(i=last+1;i<=proof.committed;i++)
    {
        RdpEntry *e=&proof.entries[i-1];
        if(rdl_append(log,i,e->term,e->bytes,e->length)<0)goto done;
    }
    if(rdl_commit(log,proof.committed)<0)goto done;
    /* A configuration recovery checkpoint retains the entire imported log;
     * it neither advances the physical base nor claims replay/application. */
    {
        unsigned char config[RAFT_MEMBERSHIP_MAX_BLOB];size_t size;
        uint64_t index=proof.config.config_index;
        if(!index||raft_membership_encode_snapshot(&proof.config,config,sizeof(config),&size)<0||
           rdl_config_snapshot(log,index,proof.config.config_term,config,size)<0)goto done;
    }
    *imported=proof.committed;result=0;
done:saved=errno;rdp_release(&proof);errno=saved;return result;
}

/* FULL/END are native ParWAL payloads. This format requires matching server
 * ABI/endianness, already a physical-replay requirement; it is not PG WAL. */
static int entry_u64(const char *body,const char *key,uint64_t *value)
{
    const char *p=strstr(body,key);char *end;unsigned long long n;
    if(!p||strstr(p+1,key)||!(p=strchr(p,':')))goto bad;
    p++;while(*p==' '||*p=='\t')p++;
    if(*p<'0'||*p>'9')goto bad;
    errno=0;n=strtoull(p,&end,10);
    if(errno==ERANGE||end==p)goto bad;
    while(*end==' '||*end=='\t'||*end=='\r'||*end=='\n')end++;
    if(*end!=','&&*end!='}')goto bad;
    *value=n;return 0;
bad:errno=EILSEQ;return -1;
}
/* Consume an entry already checked by entry_decode. A partial FULL is
 * private to the scan until the matching committed END is observed. */
static int
baseline_step(uint32_t wanted, uint64_t index, const unsigned char *p,
              const char *op, const char *body, RdpBaseline *found)
{
    uint64_t plsn, flags, rmid, info;
    uint32_t a,b,h,nrels,j,k;uint16_t full,target;unsigned char raw[8+32*16];
    if(strcmp(op,"OP_PARWAL"))return 0;
    if(entry_u64(body,"\"partition_lsn\"",&plsn)<0||
       entry_u64(body,"\"flags\"",&flags)<0||entry_u64(body,"\"rmid\"",&rmid)<0||
       entry_u64(body,"\"info\"",&info)<0)return -1;
    if(!(flags&4)||rmid!=255||(info!=1&&info!=7))return 0;
    a=get32(p+4);b=get32(p+8);h=get32(p+12);
    if(h>sizeof(raw)*2){errno=EILSEQ;return -1;}
    p+=16+a+b;
    for(j=0;j<h/2;j++)
    {
        unsigned x=p[j*2],y=p[j*2+1];
        raw[j]=(unsigned char)(((x<='9'?x-'0':x-'a'+10)<<4)|(y<='9'?y-'0':y-'a'+10));
    }
    if(info==7)
    {
        uint64_t base;
        if(h!=16){errno=EILSEQ;return -1;}
        memcpy(&base,raw,8);
        if(found->base_plsn&&base==found->base_plsn)
        {
            if(plsn<=base){errno=EILSEQ;return -1;}
            found->end_plsn=plsn;found->end_index=index;return 1;
        }
        return 0;
    }
    if(h<16){errno=EILSEQ;return -1;}
    memcpy(&nrels,raw,4);memcpy(&full,raw+4,2);memcpy(&target,raw+6,2);
    if(!(full&2)||target!=wanted)return 0;
    if(full!=2||!nrels||nrels>32||h!=2*(8+nrels*16)){errno=EILSEQ;return -1;}
    memset(found,0,sizeof(*found));found->base_plsn=plsn;found->base_index=index;found->nrels=nrels;
    for(j=0;j<nrels;j++)
    {
        RdpBaselineRel *r=&found->rels[j];const unsigned char *q=raw+8+j*16;
        memcpy(&r->spc,q,4);memcpy(&r->db,q+4,4);memcpy(&r->relnum,q+8,4);r->role=q[12];r->ord=q[13];
        if(!r->spc||!r->db||!r->relnum||r->role>3||q[14]||q[15]){errno=EILSEQ;return -1;}
        for(k=0;k<j;k++)if((found->rels[k].role==r->role&&found->rels[k].ord==r->ord)||
            (found->rels[k].spc==r->spc&&found->rels[k].db==r->db&&found->rels[k].relnum==r->relnum))
            {errno=EILSEQ;return -1;}
    }
    if(found->rels[0].role!=0||found->rels[0].ord!=0){errno=EILSEQ;return -1;}
    return 0;
}

int rdp_find_baseline(const RdpProof *proof,RdpBaseline *out)
{
    RdpBaseline found={0};
    uint64_t i;
    char op[32],body[768];
    if (!proof || !proof->entries || !out) {errno=EINVAL;return -1;}
    for (i=proof->invitation_index;i<proof->committed;i++)
    {
        const RdpEntry *e=&proof->entries[i];
        int result;
        if (entry_decode(e->bytes,e->length,op,body)<0) return -1;
        result=baseline_step(proof->target,i+1,e->bytes,op,body,&found);
        if (result<0) return -1;
        if (result>0) {*out=found;return 1;}
    }
    memset(out,0,sizeof(*out));
    return 0;
}

int rdp_mapping_at(RaftDurableLog *log,const RdpBaseline *baseline,
                   uint32_t target,uint64_t checkpoint,RdpBaseline *out)
{
    RdpBaseline map;
    uint64_t commit,index,term,plsn=0,previous=0,flags,rmid,info;
    const void *bytes;size_t length;
    char op[32],body[768];
    int baseline_found=0, original_end_found=0;
    uint64_t broadcast_index=0, broadcast_term=0, broadcast_plsn=0;
    if(!log||!baseline||!out||!target||target>=65535||!baseline->base_index||
       !baseline->base_plsn||baseline->end_plsn<baseline->base_plsn||
       checkpoint<baseline->end_plsn||rdl_commit_index(log,&commit)<0||
       commit<baseline->end_index) {errno=EINVAL;return -1;}
    map=*baseline;
    for(index=baseline->base_index;index<=commit;index++)
    {
        const unsigned char *p;uint32_t a,b,h,nrels,j,k;uint16_t mode,destination;
        unsigned char raw[8+32*16];RdpBaseline candidate=map;
        if(rdl_evidence_get(log,index,&term,&bytes,&length)<0||entry_decode(bytes,length,op,body)<0)return -1;
        if(strcmp(op,"OP_PARWAL"))
        {
            if(index==baseline->base_index)goto bad;
            continue;
        }
        if(entry_u64(body,"\"partition_lsn\"",&plsn)<0||
           entry_u64(body,"\"flags\"",&flags)<0||entry_u64(body,"\"rmid\"",&rmid)<0||
           entry_u64(body,"\"info\"",&info)<0)return -1;
        if(plsn>checkpoint)break;
        if(broadcast_index && (term!=broadcast_term || plsn!=previous+1))goto bad;
        if((!previous&&plsn!=baseline->base_plsn)||
           (previous&&plsn!=previous&&plsn!=previous+1))goto bad;
        previous=plsn;
        if(flags==4 && rmid==255 && info==7 &&
           (index==baseline->end_index || broadcast_index))
        {
            uint64_t base;
            uint32_t i;
            p=bytes;
            if(get32(p+12)!=16)goto bad;
            p+=16+get32(p+4)+get32(p+8);
            for(i=0;i<8;i++)
            {
                unsigned x=p[i*2],y=p[i*2+1];
                raw[i]=(unsigned char)(((x<='9'?x-'0':x-'a'+10)<<4)|(y<='9'?y-'0':y-'a'+10));
            }
            memcpy(&base,raw,8);
            if(index==baseline->end_index)
            {
                if(!baseline_found || base!=baseline->base_plsn || plsn!=baseline->end_plsn)goto bad;
                original_end_found=1;
            }
            else
            {
                if(base!=broadcast_plsn || plsn<=base)goto bad;
                map.base_index=broadcast_index;map.base_plsn=base;
                map.end_index=index;map.end_plsn=plsn;
                broadcast_index=0;
            }
            continue;
        }
        if(!(flags&4)||rmid!=255||info!=1)
        {
            if(index==baseline->base_index)goto bad;
            continue;
        }
        p=bytes;a=get32(p+4);b=get32(p+8);h=get32(p+12);
        if(h<16||h>sizeof(raw)*2)goto bad;
        p+=16+a+b;
        for(j=0;j<h/2;j++)
        {
            unsigned x=p[j*2],y=p[j*2+1];
            raw[j]=(unsigned char)(((x<='9'?x-'0':x-'a'+10)<<4)|(y<='9'?y-'0':y-'a'+10));
        }
        memcpy(&nrels,raw,4);memcpy(&mode,raw+4,2);memcpy(&destination,raw+6,2);
        if(!nrels||nrels>32||h!=2*(8+nrels*16)||
           (mode!=0&&mode!=2&&mode!=4)||(mode!=2&&destination))goto bad;
        if(index==baseline->base_index)
        {
            if(mode!=2||destination!=target||plsn!=baseline->base_plsn)goto bad;
        }
        else if(broadcast_index || (mode==2 && destination==target))goto bad;
        else if(mode==2 && destination==0)
        {
            /* Replay truncates all receivers for this form of FULL. Publish
             * its new physical coordinates only after the matching END.
             * It cannot supply the original admission or change its identity. */
            if(!original_end_found || flags!=4)goto bad;
            broadcast_index=index;broadcast_plsn=plsn;broadcast_term=term;
        }
        candidate.nrels=nrels;memset(candidate.rels,0,sizeof(candidate.rels));
        for(j=0;j<nrels;j++)
        {
            RdpBaselineRel *r=&candidate.rels[j];const unsigned char *q=raw+8+j*16;
            memcpy(&r->spc,q,4);memcpy(&r->db,q+4,4);memcpy(&r->relnum,q+8,4);r->role=q[12];r->ord=q[13];
            if(!r->spc||!r->db||!r->relnum||r->role>3||q[14]||q[15])goto bad;
            for(k=0;k<j;k++)if((candidate.rels[k].role==r->role&&candidate.rels[k].ord==r->ord)||
                (candidate.rels[k].spc==r->spc&&candidate.rels[k].db==r->db&&candidate.rels[k].relnum==r->relnum))goto bad;
        }
        if(candidate.rels[0].role||candidate.rels[0].ord)goto bad;
        if(index==baseline->base_index)
        {
            if(candidate.nrels!=baseline->nrels)goto bad;
            for(j=0;j<nrels;j++)
            {
                const RdpBaselineRel *r=&candidate.rels[j],*q=&baseline->rels[j];
                if(r->spc!=q->spc||r->db!=q->db||r->relnum!=q->relnum||r->role!=q->role||r->ord!=q->ord)goto bad;
            }
            baseline_found=1;
        }
        map=candidate;
    }
    if(!original_end_found||broadcast_index||previous!=checkpoint)goto bad;
    *out=map;return 0;
bad:errno=EILSEQ;return -1;
}

int rdp_original_payload(uint32_t target,const unsigned char request[16],char out[64])
{
    unsigned i,nonzero=0;int n;
    if(!target||target>=65535||!request||!out){errno=EINVAL;return -1;}
    for(i=0;i<16;i++)nonzero|=request[i];
    if(!nonzero){errno=EINVAL;return -1;}
    n=snprintf(out,64,"{\"rbr1\":\"%u:",target);
    for(i=0;i<16;i++)snprintf(out+n+2*i,3,"%02x",request[i]);
    memcpy(out+n+32,"\"}",3);
    return 0;
}

int rdp_original_recovery(RaftDurableLog *log,const RaftMembershipConfig *genesis,
                           uint32_t target,const unsigned char *request,
                           uint64_t *index,int *committed,RdpBaseline *baseline)
{
    uint64_t last,commit,i,term,found=0,caps;int match=1,rc=-1;
    char op[32],body[768],expected[64];const void *bytes;size_t length;
    RdpBaseline plan={0};RaftMembershipReplay replay;RaftMembershipMachine machine;
    if(!log||!genesis||!index||!committed||!baseline||genesis->old_count!=1||
       genesis->old_voters[0]!=target||genesis->config_index||
       (request&&rdp_original_payload(target,request,expected)<0)||
       rdl_last_index(log,&last)<0||rdl_commit_index(log,&commit)<0||
       last==UINT64_MAX||commit>last||
       raft_membership_replay_begin(&replay,genesis,last,commit)<0)
        {errno=EINVAL;return -1;}
    if(rdl_get_capabilities(log,&caps)<0)return -1;
    replay.allow_cleanup_fence = (caps&RDL_CAP_CLEANUP_FENCE)!=0;
    for(i=1;i<=last;i++)
    {
        if(rdl_evidence_get(log,i,&term,&bytes,&length)<0||entry_decode(bytes,length,op,body)<0||
           raft_membership_replay_entry_fenced(&replay,i,term,op,body)<0)goto done;
        if (found && i<=commit && !plan.end_index &&
            baseline_step(target,i,bytes,op,body,&plan)<0) goto done;
        if(!strcmp(op,"OP_REBASE"))
        {
            unsigned char uuid[16];unsigned j;char prefix[24],canonical[64];size_t n;
            snprintf(prefix,sizeof(prefix),"{\"rbr1\":\"%u:",target);n=strlen(prefix);
            if(found||strncmp(body,prefix,n)||strlen(body)!=n+34||strcmp(body+n+32,"\"}"))goto bad;
            for(j=0;j<16;j++)
            {
                unsigned x=(unsigned char)body[n+2*j],y=(unsigned char)body[n+2*j+1];
                if(!((x>='0'&&x<='9')||(x>='a'&&x<='f'))||
                   !((y>='0'&&y<='9')||(y>='a'&&y<='f')))goto bad;
                uuid[j]=(unsigned char)(((x<='9'?x-'0':x-'a'+10)<<4)|(y<='9'?y-'0':y-'a'+10));
            }
            if(rdp_original_payload(target,uuid,canonical)<0||strcmp(canonical,body)||
               replay.machine.effective.phase!=RAFT_MEMBERSHIP_STABLE||
               raft_membership_is_voter(&replay.machine.effective,target)!=1)goto bad;
            found=i;match=!request||!strcmp(expected,body);
        }
    }
    if(raft_membership_replay_finish(&replay,&machine)<0)goto done;
    memset(baseline,0,sizeof(*baseline));*index=found;*committed=found&&found<=commit;
    if (found && *committed && plan.end_index) *baseline=plan;
    rc=found?(match?1:2):0;goto done;
bad:errno=EILSEQ;
done:return rc;
}

int
rdp_original_image(RaftDurableLog *log, const RaftMembershipConfig *genesis,
                   const unsigned char request[16], unsigned char **image, size_t *size)
{
    RaftMembershipReplay replay;
    RaftMembershipMachine machine;
    RdpBaseline plan;
    unsigned char config[RAFT_MEMBERSHIP_MAX_BLOB];
    uint64_t auth, caps, i;
    size_t config_size;
    int committed, found;
    uint32_t target;

    if (!genesis || genesis->old_count != 1 || !request || !image || !size)
    { errno = EINVAL; return -1; }
    target = genesis->old_voters[0];
    found = rdp_original_recovery(log, genesis, target, request, &auth, &committed, &plan);
    if (found < 0) return -1;
    if (found != 1 || !committed || !plan.end_index) { errno = ENODATA; return -1; }
    if (rdl_get_capabilities(log, &caps) < 0 ||
        raft_membership_replay_begin(&replay, genesis, plan.end_index, plan.end_index) < 0)
        return -1;
    replay.allow_cleanup_fence = (caps & RDL_CAP_CLEANUP_FENCE) != 0;
    for (i = 1; i <= plan.end_index; i++)
    {
        const void *bytes;
        size_t n;
        uint64_t term;
        char op[32], body[768];
        if (rdl_evidence_get(log,i,&term,&bytes,&n)<0 || entry_decode(bytes,n,op,body)<0 ||
            raft_membership_replay_entry_fenced(&replay,i,term,op,body)<0)
            return -1;
    }
    if (raft_membership_replay_finish(&replay,&machine)<0 || machine.has_pending ||
        machine.committed.phase != RAFT_MEMBERSHIP_STABLE ||
        raft_membership_is_voter(&machine.committed,target)!=1)
    { errno=EILSEQ; return -1; }
    if (raft_membership_encode_snapshot(&machine.committed,config,sizeof(config),&config_size)<0)
        return -1;
    return rdl_build_data_image(log,target,request,auth,plan.base_index,plan.end_index,
                                plan.base_plsn,plan.end_plsn,config,config_size,image,size);
}
