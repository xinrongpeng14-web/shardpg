#ifndef _GNU_SOURCE
#define _GNU_SOURCE
#endif
#include "raft_node_identity.h"
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdbool.h>
#include <stdio.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

static void put32(unsigned char *p,uint32_t n) {unsigned i;for(i=0;i<4;i++)p[i]=(unsigned char)(n>>(8*i));}
static void put64(unsigned char *p,uint64_t n) {unsigned i;for(i=0;i<8;i++)p[i]=(unsigned char)(n>>(8*i));}
static uint32_t get32(const unsigned char *p) {unsigned i;uint32_t n=0;for(i=0;i<4;i++)n|=(uint32_t)p[i]<<(8*i);return n;}
static uint64_t get64(const unsigned char *p) {unsigned i;uint64_t n=0;for(i=0;i<8;i++)n|=(uint64_t)p[i]<<(8*i);return n;}
static uint32_t crc32(const unsigned char *p,size_t n) {
    uint32_t c=UINT32_MAX;size_t i;int k;
    for(i=0;i<n;i++) {c^=p[i];for(k=0;k<8;k++)c=(c>>1)^(UINT32_C(0xedb88320)&(uint32_t)-(int32_t)(c&1));}
    return ~c;
}
static int nonzero(const unsigned char id[16]) {unsigned i;for(i=0;i<16;i++)if(id[i])return 1;return 0;}
int rni_hostname_valid(const char *hostname) {
    size_t i;
    if(!hostname || !*hostname)return 0;
    for(i=0;i<=RNI_HOST_MAX && hostname[i];i++) {
        unsigned char c=(unsigned char)hostname[i];
        if(!((c>='a' && c<='z') || (c>='A' && c<='Z') || (c>='0' && c<='9') ||
             (i>0 && (c=='.' || c=='-' || c=='_'))))return 0;
    }
    return i<=RNI_HOST_MAX;
}
int rni_auth_principal_valid(const char *principal) {
    size_t i,n;
    if(!principal || !principal[0] || !strcmp(principal,"postgres"))return 0;
    for(n=0;n<=RNI_AUTH_PRINCIPAL_MAX && principal[n];n++){}
    if(!n || n>RNI_AUTH_PRINCIPAL_MAX)return 0;
    for(i=0;i<n;i++) {
        unsigned char c=(unsigned char)principal[i];
        if(!((c>='a'&&c<='z') || (c>='A'&&c<='Z') ||
             (c>='0'&&c<='9') || c=='_' || c=='-' || c=='.'))return 0;
    }
    return 1;
}
static int identity_valid(const RniNodeIdentity *id) {
    return id && id->node_id && id->node_id<UINT16_MAX && id->system_identifier && nonzero(id->incarnation);
}
static int identity_equal(const RniNodeIdentity *a,const RniNodeIdentity *b) {
    return a->node_id==b->node_id && a->system_identifier==b->system_identifier && !memcmp(a->incarnation,b->incarnation,16);
}
static int genesis_valid(const RniGenesis *g) {
    uint32_t i,j;
    if(!g || !nonzero(g->cluster_uuid) || !g->count || g->count>RNI_MAX_NODES)return 0;
    for(i=0;i<g->count;i++) {
        if(!identity_valid(&g->voters[i]) || (i && g->voters[i-1].node_id>=g->voters[i].node_id))return 0;
        for(j=0;j<i;j++)if(g->voters[j].system_identifier==g->voters[i].system_identifier ||
                           !memcmp(g->voters[j].incarnation,g->voters[i].incarnation,16))return 0;
    }
    return 1;
}
int rni_genesis_encode(const RniGenesis *g,unsigned char *out,size_t cap,size_t *length) {
    RniGenesis copy;size_t n,off;uint32_t i;
    if(!length || (!out && cap) || !genesis_valid(g)) {errno=EINVAL;return -1;}
    copy=*g;g=&copy;
    n=32U+(size_t)g->count*28U+4U;*length=n;
    if(!out)return 0;
    if(cap<n) {errno=EMSGSIZE;return -1;}
    memcpy(out,"RNGEN001",8);put32(out+8,1);put32(out+12,g->count);memcpy(out+16,g->cluster_uuid,16);
    for(i=0,off=32;i<g->count;i++,off+=28) {
        put32(out+off,g->voters[i].node_id);put64(out+off+4,g->voters[i].system_identifier);
        memcpy(out+off+12,g->voters[i].incarnation,16);
    }
    put32(out+off,crc32(out,off));return 0;
}
int rni_genesis_decode(const void *bytes,size_t length,RniGenesis *out) {
    const unsigned char *p=bytes;RniGenesis g;uint32_t count,i;size_t off;
    if(!p || !out || length<64 || length>RNI_CERT_MAX_BYTES || memcmp(p,"RNGEN001",8) || get32(p+8)!=1)goto bad;
    count=get32(p+12);
    if(!count || count>RNI_MAX_NODES || length!=32U+(size_t)count*28U+4U || get32(p+length-4)!=crc32(p,length-4))goto bad;
    memset(&g,0,sizeof g);g.count=count;memcpy(g.cluster_uuid,p+16,16);
    for(i=0,off=32;i<count;i++,off+=28) {
        g.voters[i].node_id=get32(p+off);g.voters[i].system_identifier=get64(p+off+4);
        memcpy(g.voters[i].incarnation,p+off+12,16);
    }
    if(!genesis_valid(&g))goto bad;
    *out=g;return 0;
bad: errno=EILSEQ;return -1;
}
int rni_genesis_check_bootstrap(const RniGenesis *g,const unsigned char uuid[16],const uint32_t *voters,size_t count) {
    size_t i;
    if(!genesis_valid(g) || !uuid || !voters || count!=g->count || memcmp(g->cluster_uuid,uuid,16))goto bad;
    for(i=0;i<count;i++)if(voters[i]!=g->voters[i].node_id)goto bad;
    return 0;
bad:errno=EINVAL;return -1;
}
int rni_genesis_check_local(const RniGenesis *g,uint32_t node,uint64_t sid,const unsigned char incarnation[16]) {
    uint32_t i;
    if(!genesis_valid(g) || !node || node>=UINT16_MAX || !sid || !incarnation || !nonzero(incarnation)) {errno=EINVAL;return -1;}
    for(i=0;i<g->count;i++)if(g->voters[i].node_id==node) {
        if(g->voters[i].system_identifier==sid && !memcmp(g->voters[i].incarnation,incarnation,16))return 1;
        errno=EILSEQ;return -1;
    }
    return 0;
}
static int write_all(int fd,const unsigned char *p,size_t n) {
    while(n) {ssize_t w=write(fd,p,n);if(w<0 && errno==EINTR)continue;if(w<=0){if(!w)errno=EIO;return -1;}p+=w;n-=(size_t)w;}
    return 0;
}
static int read_all(int fd,unsigned char *p,size_t n) {
    while(n) {ssize_t r=read(fd,p,n);if(r<0 && errno==EINTR)continue;if(r<=0){if(!r)errno=EIO;return -1;}p+=r;n-=(size_t)r;}
    return 0;
}
static int named_stat(int dir,const char *name,int fd,struct stat *st) {
    struct stat named;
    if(fstat(fd,st)<0 || !S_ISREG(st->st_mode) ||
       fstatat(dir,name,&named,AT_SYMLINK_NOFOLLOW)<0 || !S_ISREG(named.st_mode) ||
       st->st_dev!=named.st_dev || st->st_ino!=named.st_ino || st->st_size!=named.st_size)
    {errno=EILSEQ;return -1;}
    return 0;
}
static int read_named(int dir,const char *name,int fd,unsigned char *b,size_t *n) {
    struct stat st;RniGenesis parsed;
    if(named_stat(dir,name,fd,&st)<0)return -1;
    if(st.st_size==0){errno=EAGAIN;return -1;}
    if(st.st_size<64 || st.st_size>(off_t)RNI_CERT_MAX_BYTES){errno=EILSEQ;return -1;}
    if(lseek(fd,0,SEEK_SET)<0 || read_all(fd,b,(size_t)st.st_size)<0 ||
       rni_genesis_decode(b,(size_t)st.st_size,&parsed)<0)return -1;
    *n=(size_t)st.st_size;
    return 0;
}
static int identity_create_files(const char *directory,const RniGenesis *g,
                                 const char *data_name,const char *guard_name) {
    unsigned char expected[RNI_CERT_MAX_BYTES],actual[RNI_CERT_MAX_BYTES];
    size_t n,an;struct stat st;int dir=-1,guard=-1,fd=-1,saved,result=-1,fresh=0;
    if(!directory){errno=EINVAL;return -1;}
    if(rni_genesis_encode(g,expected,sizeof expected,&n)<0)return -1;
    dir=open(directory,O_RDONLY|O_DIRECTORY|O_CLOEXEC|O_NOFOLLOW);if(dir<0)return -1;
    guard=openat(dir,guard_name,O_RDWR|O_CREAT|O_EXCL|O_CLOEXEC|O_NOFOLLOW,0600);
    if(guard>=0)fresh=1;
    else if(errno==EEXIST)guard=openat(dir,guard_name,O_RDWR|O_CLOEXEC|O_NOFOLLOW);
    if(guard<0 || flock(guard,LOCK_EX)<0 || named_stat(dir,guard_name,guard,&st)<0)goto done;
    if(fresh) {
        if(fstatat(dir,data_name,&st,AT_SYMLINK_NOFOLLOW)==0){errno=EILSEQ;goto done;}
        if(errno!=ENOENT)goto done;
        if(write_all(guard,expected,n)<0 || fdatasync(guard)<0 || fsync(dir)<0)goto done;
    } else {
        if(read_named(dir,guard_name,guard,actual,&an)<0)goto done;
        if(an!=n || memcmp(actual,expected,n)){errno=EEXIST;goto done;}
        if(fdatasync(guard)<0 || fsync(dir)<0)goto done;
    }
    fd=openat(dir,data_name,O_RDWR|O_CREAT|O_EXCL|O_CLOEXEC|O_NOFOLLOW,0600);
    if(fd>=0) {
        if(write_all(fd,expected,n)<0)goto done;
    } else if(errno==EEXIST) {
        fd=openat(dir,data_name,O_RDWR|O_CLOEXEC|O_NOFOLLOW);
        if(fd<0 || read_named(dir,data_name,fd,actual,&an)<0)goto done;
        if(an!=n || memcmp(actual,expected,n)){errno=EILSEQ;goto done;}
    } else goto done;
    if(fdatasync(fd)<0 || fsync(dir)<0 || named_stat(dir,guard_name,guard,&st)<0 ||
       named_stat(dir,data_name,fd,&st)<0)goto done;
    result=0;
done:saved=errno;if(fd>=0)close(fd);if(guard>=0)close(guard);close(dir);errno=saved;return result;
}
static int identity_read_files(const char *directory,RniGenesis *out,
                               const char *data_name,const char *guard_name) {
    unsigned char b[RNI_CERT_MAX_BYTES],guard_bytes[RNI_CERT_MAX_BYTES];
    size_t n,gn;RniGenesis parsed;struct stat st;int dir=-1,guard=-1,fd=-1,saved,result=-1;
    if(!directory || !out){errno=EINVAL;return -1;}
    dir=open(directory,O_RDONLY|O_DIRECTORY|O_CLOEXEC|O_NOFOLLOW);if(dir<0)return -1;
    guard=openat(dir,guard_name,O_RDWR|O_CLOEXEC|O_NOFOLLOW);
    if(guard<0 || flock(guard,LOCK_SH|LOCK_NB)<0 ||
       read_named(dir,guard_name,guard,guard_bytes,&gn)<0)goto done;
    fd=openat(dir,data_name,O_RDWR|O_CLOEXEC|O_NOFOLLOW);
    if(fd<0 || read_named(dir,data_name,fd,b,&n)<0)goto done;
    if(n!=gn || memcmp(b,guard_bytes,n)){errno=EILSEQ;goto done;}
    if(rni_genesis_decode(b,n,&parsed)<0 || fdatasync(guard)<0 || fdatasync(fd)<0 || fsync(dir)<0 ||
       named_stat(dir,guard_name,guard,&st)<0 || named_stat(dir,data_name,fd,&st)<0)goto done;
    *out=parsed;result=0;
done:saved=errno;if(fd>=0)close(fd);if(guard>=0)close(guard);close(dir);errno=saved;return result;
}

/* The local identity uses the same immutable, checksummed envelope with one
 * entry. Its separate filenames and API give it no genesis/voting meaning. */
int rni_genesis_create_file(const char *directory,const RniGenesis *g) {
    return identity_create_files(directory,g,RNI_GENESIS_FILE,RNI_GENESIS_GUARD);
}
int rni_genesis_read_file(const char *directory,RniGenesis *out) {
    return identity_read_files(directory,out,RNI_GENESIS_FILE,RNI_GENESIS_GUARD);
}
int rni_local_create_file(const char *directory,const unsigned char cluster[16],
                          const RniNodeIdentity *identity) {
    RniGenesis local;
    if(!cluster || !nonzero(cluster) || !identity_valid(identity)){errno=EINVAL;return -1;}
    memset(&local,0,sizeof local);memcpy(local.cluster_uuid,cluster,16);
    local.count=1;local.voters[0]=*identity;
    return identity_create_files(directory,&local,RNI_LOCAL_FILE,RNI_LOCAL_GUARD);
}
int rni_local_read_file(const char *directory,unsigned char cluster[16],
                        RniNodeIdentity *identity) {
    RniGenesis local;
    if(!cluster || !identity){errno=EINVAL;return -1;}
    if(identity_read_files(directory,&local,RNI_LOCAL_FILE,RNI_LOCAL_GUARD)<0)return -1;
    if(local.count!=1){errno=EILSEQ;return -1;}
    memcpy(cluster,local.cluster_uuid,16);*identity=local.voters[0];return 0;
}

int rni_ledger_init(RniNodeLedger *ledger,const RniGenesis *genesis) {
    RniGenesis copy;uint32_t i;
    if(!ledger || !genesis_valid(genesis)){errno=EINVAL;return -1;}
    copy=*genesis;memset(ledger,0,sizeof(*ledger));
    memcpy(ledger->cluster_uuid,copy.cluster_uuid,16);
    ledger->node_count=copy.count;ledger->identity_count=copy.count;
    for(i=0;i<copy.count;i++) {
        ledger->nodes[i].identity=copy.voters[i];ledger->nodes[i].state=RNI_ACTIVE;
        ledger->seen_identities[i]=copy.voters[i];
    }
    return 0;
}
static int ledger_valid(const RniNodeLedger *l) {
    uint32_t i,j;
    if(!l || !nonzero(l->cluster_uuid) || l->node_count>RNI_MAX_NODES ||
       l->event_count>RNI_MAX_EVENTS || l->identity_count>RNI_MAX_EVENTS+RNI_MAX_NODES ||
       l->principal_count>RNI_MAX_EVENTS ||
       l->applied_index>INT64_MAX || l->last_term>INT64_MAX ||
       ((!l->applied_index)!=(!l->last_term)))return 0;
    for(i=0;i<l->node_count;i++) {
        const RniNodeLedgerEntry *n=&l->nodes[i];
        if(!identity_valid(&n->identity) || n->state<RNI_STAGING || n->state>RNI_RETIRED ||
           n->last_index>l->applied_index || n->last_term>l->last_term ||
           ((!n->last_index)!=(!n->last_term)) ||
           (n->port ? (n->port>65535 || !rni_hostname_valid(n->hostname)) : n->hostname[0]!=0) ||
           (n->active_principal[0] ? (!rni_auth_principal_valid(n->active_principal) ||
              !n->auth_activate_index || n->auth_activate_index>l->applied_index) : n->auth_activate_index!=0) ||
           (n->staged_principal[0] ? (!rni_auth_principal_valid(n->staged_principal) ||
              !nonzero(n->auth_stage_request) || !n->auth_stage_index ||
              n->auth_stage_index>l->applied_index) :
              (nonzero(n->auth_stage_request) || n->auth_stage_index!=0)) ||
           n->rli_anchor_present>1 ||
           (n->rli_anchor_present ? (!n->rli_anchor_index || !n->rli_anchor_term ||
             n->rli_anchor_index>l->applied_index || n->rli_anchor_term>l->last_term) :
             (n->rli_anchor_sequence || n->rli_anchor_index || n->rli_anchor_term)) ||
           (n->database_oid ? (!nonzero(n->database_uuid) || !n->database_name_len ||
              n->database_name_len>sizeof(n->database_name) || !n->database_bind_index ||
              !n->database_bind_term || n->database_bind_index>l->applied_index ||
              n->database_bind_term>l->last_term) :
             (nonzero(n->database_uuid) || n->database_name_len ||
              n->database_bind_index || n->database_bind_term)) ||
           n->database_feature_state>2 ||
           (n->database_feature_state ? (!n->database_disabled_index || !n->database_disabled_term ||
              n->database_disabled_index>l->applied_index || n->database_disabled_term>l->last_term) :
             (n->database_disabled_index || n->database_disabled_term)) ||
           ((n->database_feature_state==2) != (n->database_oid!=0)) ||
           (n->state!=RNI_ACTIVE && (n->active_principal[0] || n->staged_principal[0])))return 0;
        for(j=0;j<i;j++)if(l->nodes[j].identity.node_id==n->identity.node_id ||
            (n->port && n->port==l->nodes[j].port && !strcmp(n->hostname,l->nodes[j].hostname)))return 0;
    }
    return 1;
}
int rni_ledger_apply(RniNodeLedger *ledger,const RniNodeEvent *event,uint64_t committed) {
    RniNodeEvent event_copy;
    uint32_t i,slot=UINT32_MAX,retired=UINT32_MAX;
    RniNodeLedgerEntry *entry;
    if(!event){errno=EINVAL;return -1;}
    event_copy=*event;event=&event_copy;
    if(!ledger_valid(ledger) || !identity_valid(&event->identity) ||
       !nonzero(event->request_id) || memcmp(ledger->cluster_uuid,event->cluster_uuid,16) ||
       !event->log_index || event->log_index<=ledger->applied_index ||
       event->log_index>committed || committed>INT64_MAX || !event->log_term ||
       event->log_term<ledger->last_term || event->log_term>INT64_MAX ||
       ledger->event_count>=RNI_MAX_EVENTS || event->kind<RNI_STAGE || event->kind>RNI_ADDRESS)
        goto bad;
    for(i=0;i<ledger->event_count;i++)
        if(!memcmp(ledger->seen_requests[i],event->request_id,16))goto bad;
    for(i=0;i<ledger->node_count;i++) {
        if(ledger->nodes[i].identity.node_id==event->identity.node_id)slot=i;
        if(ledger->nodes[i].state==RNI_RETIRED && !ledger->nodes[i].database_feature_state)retired=i;
    }
    if(event->kind==RNI_STAGE) {
        if(slot!=UINT32_MAX && ledger->nodes[slot].state!=RNI_RETIRED)goto bad;
        if(ledger->identity_count>=RNI_MAX_EVENTS+RNI_MAX_NODES)goto bad;
        for(i=0;i<ledger->identity_count;i++)
            if(ledger->seen_identities[i].system_identifier==event->identity.system_identifier ||
               !memcmp(ledger->seen_identities[i].incarnation,event->identity.incarnation,16))goto bad;
        if(slot==UINT32_MAX) {
            if(ledger->node_count<RNI_MAX_NODES)slot=ledger->node_count;
            else if(retired!=UINT32_MAX)slot=retired;
            else goto bad;
        }
    } else {
        if(slot==UINT32_MAX || !identity_equal(&ledger->nodes[slot].identity,&event->identity))goto bad;
        if(event->kind==RNI_ACTIVATE && ledger->nodes[slot].state!=RNI_STAGING)goto bad;
        if(event->kind==RNI_RETIRE && ledger->nodes[slot].state!=RNI_STAGING &&
                                     ledger->nodes[slot].state!=RNI_ACTIVE)goto bad;
        if(event->kind==RNI_ADDRESS) {
            /* Only genesis starts ACTIVE at index/term zero. Its first address
             * is learned through the same committed journal as new nodes.
             * Neither an activated dynamic identity nor an already bound
             * genesis identity may silently replace its endpoint. */
            int initial_genesis = ledger->nodes[slot].state==RNI_ACTIVE &&
                                  !ledger->nodes[slot].last_index && !ledger->nodes[slot].last_term;
            if((ledger->nodes[slot].state!=RNI_STAGING && !initial_genesis) || ledger->nodes[slot].port ||
               !rni_hostname_valid(event->hostname) || !event->port || event->port>65535)goto bad;
            for(i=0;i<ledger->node_count;i++)
                if(ledger->nodes[i].port==event->port &&
                   !strcmp(ledger->nodes[i].hostname,event->hostname))goto bad;
        }
    }
    /* A bound database cannot silently disappear when a retired node slot or
     * node ID is recycled. Explicit database retirement is not yet available. */
    if(event->kind==RNI_STAGE && slot<ledger->node_count && ledger->nodes[slot].database_feature_state)goto bad;
    /* All checks precede publication; no failure is possible below. */
    if(event->kind==RNI_STAGE) {
        if(slot==ledger->node_count)ledger->node_count++;
        ledger->seen_identities[ledger->identity_count++]=event->identity;
    }
    entry=&ledger->nodes[slot];entry->identity=event->identity;
    if(event->kind==RNI_STAGE) {
        entry->port=0;memset(entry->hostname,0,sizeof entry->hostname);
        memset(entry->active_principal,0,sizeof entry->active_principal);
        memset(entry->staged_principal,0,sizeof entry->staged_principal);
        memset(entry->auth_stage_request,0,sizeof entry->auth_stage_request);
        entry->auth_stage_index=0;entry->auth_activate_index=0;
        entry->rli_anchor_sequence=0;entry->rli_anchor_index=0;entry->rli_anchor_term=0;
        entry->rli_anchor_present=0;memset(entry->rli_anchor_sha256,0,sizeof entry->rli_anchor_sha256);
    }
    if(event->kind==RNI_ADDRESS) {
        strcpy(entry->hostname,event->hostname);entry->port=event->port;
    } else
        entry->state=event->kind==RNI_STAGE?RNI_STAGING:(event->kind==RNI_ACTIVATE?RNI_ACTIVE:RNI_RETIRED);
    if(event->kind==RNI_RETIRE) {
        memset(entry->active_principal,0,sizeof entry->active_principal);
        memset(entry->staged_principal,0,sizeof entry->staged_principal);
        memset(entry->auth_stage_request,0,sizeof entry->auth_stage_request);
        entry->auth_stage_index=0;entry->auth_activate_index=0;
    }
    entry->last_index=event->log_index;entry->last_term=event->log_term;
    memcpy(ledger->seen_requests[ledger->event_count++],event->request_id,16);
    ledger->applied_index=event->log_index;ledger->last_term=event->log_term;
    return 0;
bad:errno=EINVAL;return -1;
}
int rni_ledger_state(const RniNodeLedger *ledger,const RniNodeIdentity *identity) {
    uint32_t i;
    if(!ledger_valid(ledger) || !identity_valid(identity)){errno=EINVAL;return -1;}
    for(i=0;i<ledger->node_count;i++)if(ledger->nodes[i].identity.node_id==identity->node_id) {
        if(!identity_equal(&ledger->nodes[i].identity,identity)){errno=EILSEQ;return -1;}
        return (int)ledger->nodes[i].state;
    }
    return 0;
}
int rni_ledger_lookup(const RniNodeLedger *ledger,uint32_t node,RniNodeIdentity *out) {
    uint32_t i;
    if(!ledger_valid(ledger) || !node || node>=UINT16_MAX || !out){errno=EINVAL;return -1;}
    for(i=0;i<ledger->node_count;i++)if(ledger->nodes[i].identity.node_id==node) {
        *out=ledger->nodes[i].identity;
        return (int)ledger->nodes[i].state;
    }
    return 0;
}
int rni_ledger_active(const RniNodeLedger *ledger,const RniNodeIdentity *identity) {
    int state=rni_ledger_state(ledger,identity);
    return state<0 ? -1 : state==RNI_ACTIVE;
}

int rni_ledger_apply_auth(RniNodeLedger *ledger,const RniAuthEvent *input,uint64_t committed) {
    RniAuthEvent copy;const RniAuthEvent *event;RniNodeLedgerEntry *entry=NULL;uint32_t i;
    if(!input){errno=EINVAL;return -1;}
    copy=*input;event=&copy;
    if(!ledger_valid(ledger) || !identity_valid(&event->identity) ||
       !rni_auth_principal_valid(event->principal) || !nonzero(event->request_id) ||
       memcmp(ledger->cluster_uuid,event->cluster_uuid,16) ||
       !event->log_index || event->log_index<=ledger->applied_index ||
       event->log_index>committed || committed>INT64_MAX || !event->log_term ||
       event->log_term<ledger->last_term || event->log_term>INT64_MAX ||
       ledger->event_count>=RNI_MAX_EVENTS ||
       event->kind<RNI_AUTH_STAGE || event->kind>RNI_AUTH_REVOKE)goto bad;
    for(i=0;i<ledger->event_count;i++)
        if(!memcmp(ledger->seen_requests[i],event->request_id,16))goto bad;
    for(i=0;i<ledger->node_count;i++)
        if(ledger->nodes[i].identity.node_id==event->identity.node_id) {
            entry=&ledger->nodes[i];break;
        }
    if(!entry || entry->state!=RNI_ACTIVE || !identity_equal(&entry->identity,&event->identity))goto bad;
    if(event->kind==RNI_AUTH_STAGE) {
        if(nonzero(event->stage_request_id) || entry->staged_principal[0] ||
           ledger->principal_count>=RNI_MAX_EVENTS)goto bad;
        for(i=0;i<ledger->principal_count;i++)
            if(!strcmp(ledger->seen_principals[i],event->principal))goto bad;
    } else if(event->kind==RNI_AUTH_REVOKE) {
        if(nonzero(event->stage_request_id) ||
           strcmp(event->principal,entry->active_principal))goto bad;
    } else if(!nonzero(event->stage_request_id) ||
              memcmp(event->stage_request_id,entry->auth_stage_request,16) ||
              strcmp(event->principal,entry->staged_principal))goto bad;

    /* Staging alone never authorizes the proposed credential. Activation
     * requires a separately authenticated exact-stage probe at the proposer. */
    if(event->kind==RNI_AUTH_STAGE) {
        strcpy(entry->staged_principal,event->principal);
        memcpy(entry->auth_stage_request,event->request_id,16);
        entry->auth_stage_index=event->log_index;
        strcpy(ledger->seen_principals[ledger->principal_count++],event->principal);
    } else if(event->kind==RNI_AUTH_REVOKE) {
        memset(entry->active_principal,0,sizeof entry->active_principal);
        entry->auth_activate_index=0;
    } else {
        if(event->kind==RNI_AUTH_ACTIVATE) {
            strcpy(entry->active_principal,event->principal);
            entry->auth_activate_index=event->log_index;
        }
        memset(entry->staged_principal,0,sizeof entry->staged_principal);
        memset(entry->auth_stage_request,0,sizeof entry->auth_stage_request);
        entry->auth_stage_index=0;
    }
    memcpy(ledger->seen_requests[ledger->event_count++],event->request_id,16);
    ledger->applied_index=event->log_index;ledger->last_term=event->log_term;
    return 0;
bad:errno=EINVAL;return -1;
}

int rni_ledger_auth_principal(const RniNodeLedger *ledger,const RniNodeIdentity *identity,
                              char *out,size_t cap) {
    uint32_t i;size_t n;
    if(!ledger_valid(ledger) || !identity_valid(identity) || !out || !cap){errno=EINVAL;return -1;}
    out[0]=0;
    for(i=0;i<ledger->node_count;i++)if(ledger->nodes[i].identity.node_id==identity->node_id) {
        if(!identity_equal(&ledger->nodes[i].identity,identity)){errno=EILSEQ;return -1;}
        if(ledger->nodes[i].state!=RNI_ACTIVE || !ledger->nodes[i].active_principal[0])return 0;
        n=strlen(ledger->nodes[i].active_principal);
        if(n>=cap){errno=ENOSPC;return -1;}
        memcpy(out,ledger->nodes[i].active_principal,n+1);return 1;
    }
    return 0;
}

static void uuid_text(const unsigned char u[16],char out[37]) {
    snprintf(out,37,"%02x%02x%02x%02x-%02x%02x-%02x%02x-%02x%02x-%02x%02x%02x%02x%02x%02x",
             u[0],u[1],u[2],u[3],u[4],u[5],u[6],u[7],u[8],u[9],u[10],u[11],u[12],u[13],u[14],u[15]);
}
static int expect_text(const char **cursor,const char *literal) {
    size_t n=strlen(literal);if(strncmp(*cursor,literal,n))return -1;*cursor+=n;return 0;
}
static int parse_u64(const char **cursor,uint64_t *out) {
    const char *p=*cursor;uint64_t n=0;
    if(*p<'0'||*p>'9')return -1;
    do {unsigned d=(unsigned)(*p++-'0');if(n>(UINT64_MAX-d)/10)return -1;n=n*10+d;}
    while(*p>='0'&&*p<='9');
    *cursor=p;*out=n;return 0;
}
static int parse_uuid(const char **cursor,unsigned char out[16]) {
    const char *p=*cursor;unsigned i,n=0;int high=-1;
    memset(out,0,16);
    for(i=0;i<36;i++) {
        int v;char ch=*p;
        if(!ch)return -1;
        p++;
        if(i==8 || i==13 || i==18 || i==23) {if(ch!='-')return -1;continue;}
        if(ch>='0'&&ch<='9')v=ch-'0';else if(ch>='a'&&ch<='f')v=ch-'a'+10;else return -1;
        if(high<0)high=v;else {out[n++]=(unsigned char)((high<<4)|v);high=-1;}
    }
    if(n!=16 || !nonzero(out))return -1;
    *cursor=p;return 0;
}
int rni_event_encode(const RniNodeEvent *event,char *out,size_t cap) {
    char cluster[37],incarnation[37],request[37];const char *kind;int n;
    if(!event || !out || !cap || !nonzero(event->cluster_uuid) || !identity_valid(&event->identity) ||
       !nonzero(event->request_id) || !event->log_index || event->log_index>INT64_MAX ||
       !event->log_term || event->log_term>INT64_MAX || event->kind<RNI_STAGE || event->kind>RNI_ADDRESS)
    {errno=EINVAL;return -1;}
    if(event->kind==RNI_ADDRESS &&
       (!rni_hostname_valid(event->hostname) || !event->port || event->port>65535))
    {errno=EINVAL;return -1;}
    kind=event->kind==RNI_STAGE?"stage":(event->kind==RNI_ACTIVATE?"activate":
         (event->kind==RNI_RETIRE?"retire":"address"));
    uuid_text(event->cluster_uuid,cluster);uuid_text(event->identity.incarnation,incarnation);uuid_text(event->request_id,request);
    n=snprintf(out,cap,"{\"kind\":\"%s\",\"cluster_uuid\":\"%s\",\"node_id\":%u,"
                        "\"system_identifier\":\"%llu\",\"incarnation\":\"%s\",\"request_id\":\"%s\"}",
               kind,cluster,event->identity.node_id,(unsigned long long)event->identity.system_identifier,incarnation,request);
    if(n<0 || (size_t)n>=cap || (size_t)n>=RNI_EVENT_MAX_BYTES){errno=EMSGSIZE;return -1;}
    if(event->kind==RNI_ADDRESS) {
        int extra=snprintf(out+n-1,cap-(size_t)n+1,",\"hostname\":\"%s\",\"port\":%u}",
                           event->hostname,event->port);
        if(extra<0 || (size_t)extra>=cap-(size_t)n+1 || (size_t)(n-1+extra)>=RNI_EVENT_MAX_BYTES)
        {errno=EMSGSIZE;return -1;}
    }
    return 0;
}
int rni_event_decode(const char *payload,uint64_t index,uint64_t term,RniNodeEvent *out) {
    RniNodeEvent event;char canonical[RNI_EVENT_MAX_BYTES];const char *p;size_t n;uint64_t node,sid;
    if(!payload || !out || !index || index>INT64_MAX || !term || term>INT64_MAX)goto bad;
    for(n=0;n<RNI_EVENT_MAX_BYTES && payload[n];n++){}
    if(n==RNI_EVENT_MAX_BYTES)goto bad;
    memset(&event,0,sizeof event);p=payload;
    if(expect_text(&p,"{\"kind\":\"")<0)goto bad;
    if(!strncmp(p,"stage\"",6)) {event.kind=RNI_STAGE;p+=6;}
    else if(!strncmp(p,"activate\"",9)) {event.kind=RNI_ACTIVATE;p+=9;}
    else if(!strncmp(p,"retire\"",7)) {event.kind=RNI_RETIRE;p+=7;}
    else if(!strncmp(p,"address\"",8)) {event.kind=RNI_ADDRESS;p+=8;}
    else goto bad;
    if(expect_text(&p,",\"cluster_uuid\":\"")<0 || parse_uuid(&p,event.cluster_uuid)<0 ||
       expect_text(&p,"\",\"node_id\":")<0 || parse_u64(&p,&node)<0 || !node || node>=UINT16_MAX ||
       expect_text(&p,",\"system_identifier\":\"")<0 || parse_u64(&p,&sid)<0 || !sid ||
       expect_text(&p,"\",\"incarnation\":\"")<0 || parse_uuid(&p,event.identity.incarnation)<0 ||
       expect_text(&p,"\",\"request_id\":\"")<0 || parse_uuid(&p,event.request_id)<0 ||
       expect_text(&p,"\"")<0)goto bad;
    if(event.kind==RNI_ADDRESS) {
        uint64_t port;size_t hostlen=0;
        if(expect_text(&p,",\"hostname\":\"")<0)goto bad;
        while(*p && *p!='\"' && hostlen<=RNI_HOST_MAX)event.hostname[hostlen++]=*p++;
        if(hostlen>RNI_HOST_MAX || expect_text(&p,"\",\"port\":")<0 ||
           parse_u64(&p,&port)<0 || port>65535 || !port || !rni_hostname_valid(event.hostname))goto bad;
        event.port=(uint32_t)port;
    }
    if(expect_text(&p,"}")<0 || *p)goto bad;
    event.identity.node_id=(uint32_t)node;event.identity.system_identifier=sid;
    event.log_index=index;event.log_term=term;
    if(rni_event_encode(&event,canonical,sizeof canonical)<0 || strcmp(canonical,payload))goto bad;
    *out=event;return 0;
bad:errno=EILSEQ;return -1;
}

int rni_auth_event_encode(const RniAuthEvent *event,char *out,size_t cap) {
    char cluster[37],incarnation[37],request[37],stage[37];const char *kind;int n;
    if(!event || !out || !cap || !nonzero(event->cluster_uuid) ||
       !identity_valid(&event->identity) || !nonzero(event->request_id) ||
       !event->log_index || event->log_index>INT64_MAX ||
       !event->log_term || event->log_term>INT64_MAX ||
       event->kind<RNI_AUTH_STAGE || event->kind>RNI_AUTH_REVOKE ||
       !rni_auth_principal_valid(event->principal) ||
       ((event->kind==RNI_AUTH_STAGE || event->kind==RNI_AUTH_REVOKE) ?
        nonzero(event->stage_request_id) : !nonzero(event->stage_request_id)))
    {errno=EINVAL;return -1;}
    kind=event->kind==RNI_AUTH_STAGE?"stage":(event->kind==RNI_AUTH_ACTIVATE?"activate":
         (event->kind==RNI_AUTH_CANCEL?"cancel":"revoke"));
    uuid_text(event->cluster_uuid,cluster);uuid_text(event->identity.incarnation,incarnation);
    uuid_text(event->request_id,request);
    n=snprintf(out,cap,"{\"kind\":\"%s\",\"cluster_uuid\":\"%s\",\"node_id\":%u,"
                        "\"system_identifier\":\"%llu\",\"incarnation\":\"%s\",\"request_id\":\"%s\",\"method\":\"scram-sha-256\",\"principal\":\"%s\"}",
               kind,cluster,event->identity.node_id,(unsigned long long)event->identity.system_identifier,
               incarnation,request,event->principal);
    if(n<0 || (size_t)n>=cap || (size_t)n>=RNI_EVENT_MAX_BYTES){errno=EMSGSIZE;return -1;}
    if(event->kind==RNI_AUTH_ACTIVATE || event->kind==RNI_AUTH_CANCEL) {
        int extra;
        uuid_text(event->stage_request_id,stage);
        extra=snprintf(out+n-1,cap-(size_t)n+1,",\"stage_request_id\":\"%s\"}",stage);
        if(extra<0 || (size_t)extra>=cap-(size_t)n+1 || (size_t)(n-1+extra)>=RNI_EVENT_MAX_BYTES)
        {errno=EMSGSIZE;return -1;}
    }
    return 0;
}

int rni_auth_event_decode(const char *payload,uint64_t index,uint64_t term,RniAuthEvent *out) {
    RniAuthEvent event;char canonical[RNI_EVENT_MAX_BYTES];const char *p;size_t n,len=0;uint64_t node,sid;
    if(!payload || !out || !index || index>INT64_MAX || !term || term>INT64_MAX)goto bad;
    for(n=0;n<RNI_EVENT_MAX_BYTES && payload[n];n++){}
    if(n==RNI_EVENT_MAX_BYTES)goto bad;
    memset(&event,0,sizeof event);p=payload;
    if(expect_text(&p,"{\"kind\":\"")<0)goto bad;
    if(!strncmp(p,"stage\"",6)){event.kind=RNI_AUTH_STAGE;p+=6;}
    else if(!strncmp(p,"activate\"",9)){event.kind=RNI_AUTH_ACTIVATE;p+=9;}
    else if(!strncmp(p,"cancel\"",7)){event.kind=RNI_AUTH_CANCEL;p+=7;}
    else if(!strncmp(p,"revoke\"",7)){event.kind=RNI_AUTH_REVOKE;p+=7;}
    else goto bad;
    if(expect_text(&p,",\"cluster_uuid\":\"")<0 || parse_uuid(&p,event.cluster_uuid)<0 ||
       expect_text(&p,"\",\"node_id\":")<0 || parse_u64(&p,&node)<0 || !node || node>=UINT16_MAX ||
       expect_text(&p,",\"system_identifier\":\"")<0 || parse_u64(&p,&sid)<0 || !sid ||
       expect_text(&p,"\",\"incarnation\":\"")<0 || parse_uuid(&p,event.identity.incarnation)<0 ||
       expect_text(&p,"\",\"request_id\":\"")<0 || parse_uuid(&p,event.request_id)<0 ||
       expect_text(&p,"\",\"method\":\"scram-sha-256\",\"principal\":\"")<0)goto bad;
    while(*p && *p!='\"' && len<=RNI_AUTH_PRINCIPAL_MAX)event.principal[len++]=*p++;
    if(len>RNI_AUTH_PRINCIPAL_MAX || !rni_auth_principal_valid(event.principal) || expect_text(&p,"\"")<0)goto bad;
    if(event.kind==RNI_AUTH_ACTIVATE || event.kind==RNI_AUTH_CANCEL) {
        if(expect_text(&p,",\"stage_request_id\":\"")<0 ||
           parse_uuid(&p,event.stage_request_id)<0 || expect_text(&p,"\"")<0)goto bad;
    }
    if(expect_text(&p,"}")<0 || *p)goto bad;
    event.identity.node_id=(uint32_t)node;event.identity.system_identifier=sid;
    event.log_index=index;event.log_term=term;
    if(rni_auth_event_encode(&event,canonical,sizeof canonical)<0 || strcmp(canonical,payload))goto bad;
    *out=event;return 0;
bad:errno=EILSEQ;return -1;
}

static void digest_text(const unsigned char digest[32],char out[65]) {
    static const char digits[]="0123456789abcdef";unsigned i;
    for(i=0;i<32;i++){out[i*2]=digits[digest[i]>>4];out[i*2+1]=digits[digest[i]&15];}
    out[64]=0;
}
static int parse_digest(const char **cursor,unsigned char out[32]) {
    const char *p=*cursor;unsigned i;
    for(i=0;i<32;i++) {
        int a,b;char x=*p++,y;
        if(!x)return -1;
        y=*p++;if(!y)return -1;
        a=x>='0'&&x<='9'?x-'0':(x>='a'&&x<='f'?x-'a'+10:-1);
        b=y>='0'&&y<='9'?y-'0':(y>='a'&&y<='f'?y-'a'+10:-1);
        if(a<0 || b<0)return -1;
        out[i]=(unsigned char)((a<<4)|b);
    }
    *cursor=p;return 0;
}
int rni_rli_anchor_encode(const RniRliAnchorEvent *event,char *out,size_t cap) {
    char cluster[37],inc[37],request[37],prior[65],digest[65];int n;
    if(!event || !out || !cap || !nonzero(event->cluster_uuid) || !identity_valid(&event->identity) ||
       !nonzero(event->request_id) || !event->log_index || event->log_index>INT64_MAX ||
       !event->log_term || event->log_term>INT64_MAX || event->previous_sequence>INT64_MAX ||
       event->sequence>INT64_MAX) {errno=EINVAL;return -1;}
    uuid_text(event->cluster_uuid,cluster);uuid_text(event->identity.incarnation,inc);
    uuid_text(event->request_id,request);digest_text(event->previous_sha256,prior);digest_text(event->sha256,digest);
    n=snprintf(out,cap,"{\"cluster_uuid\":\"%s\",\"node_id\":%u,\"system_identifier\":\"%llu\","
       "\"incarnation\":\"%s\",\"request_id\":\"%s\",\"previous_sequence\":%llu,"
       "\"previous_sha256\":\"%s\",\"sequence\":%llu,\"sha256\":\"%s\"}",
       cluster,event->identity.node_id,(unsigned long long)event->identity.system_identifier,inc,request,
       (unsigned long long)event->previous_sequence,prior,(unsigned long long)event->sequence,digest);
    if(n<0 || (size_t)n>=cap || (size_t)n>=RNI_EVENT_MAX_BYTES){errno=EMSGSIZE;return -1;}
    return 0;
}
int rni_rli_anchor_decode(const char *payload,uint64_t index,uint64_t term,RniRliAnchorEvent *out) {
    RniRliAnchorEvent event={0};char canonical[RNI_EVENT_MAX_BYTES];
    const char *p;size_t n;uint64_t node,system;
    if(!payload || !out || !index || index>INT64_MAX || !term || term>INT64_MAX)goto bad;
    for(n=0;n<RNI_EVENT_MAX_BYTES && payload[n];n++){}
    if(n==RNI_EVENT_MAX_BYTES)goto bad;
    p=payload;
    if(expect_text(&p,"{\"cluster_uuid\":\"")<0 || parse_uuid(&p,event.cluster_uuid)<0 ||
       expect_text(&p,"\",\"node_id\":")<0 || parse_u64(&p,&node)<0 || !node || node>=UINT16_MAX ||
       expect_text(&p,",\"system_identifier\":\"")<0 || parse_u64(&p,&system)<0 || !system ||
       expect_text(&p,"\",\"incarnation\":\"")<0 || parse_uuid(&p,event.identity.incarnation)<0 ||
       expect_text(&p,"\",\"request_id\":\"")<0 || parse_uuid(&p,event.request_id)<0 ||
       expect_text(&p,"\",\"previous_sequence\":")<0 || parse_u64(&p,&event.previous_sequence)<0 ||
       expect_text(&p,",\"previous_sha256\":\"")<0 || parse_digest(&p,event.previous_sha256)<0 ||
       expect_text(&p,"\",\"sequence\":")<0 || parse_u64(&p,&event.sequence)<0 ||
       expect_text(&p,",\"sha256\":\"")<0 || parse_digest(&p,event.sha256)<0 ||
       expect_text(&p,"\"}")<0 || *p)goto bad;
    event.identity.node_id=(uint32_t)node;event.identity.system_identifier=system;
    event.log_index=index;event.log_term=term;
    if(rni_rli_anchor_encode(&event,canonical,sizeof canonical)<0 || strcmp(canonical,payload))goto bad;
    *out=event;return 0;
bad:errno=EILSEQ;return -1;
}

int rni_ledger_apply_rli_anchor(RniNodeLedger *ledger,const RniRliAnchorEvent *input,uint64_t committed) {
    RniRliAnchorEvent copy;const RniRliAnchorEvent *event;RniNodeLedgerEntry *entry=NULL;uint32_t i;
    if(!input){errno=EINVAL;return -1;}
    copy=*input;event=&copy;
    if(!ledger_valid(ledger) || !identity_valid(&event->identity) || !nonzero(event->request_id) ||
       memcmp(ledger->cluster_uuid,event->cluster_uuid,16) || !event->log_index ||
       event->log_index<=ledger->applied_index || event->log_index>committed || committed>INT64_MAX ||
       !event->log_term || event->log_term<ledger->last_term || event->log_term>INT64_MAX ||
       event->sequence>INT64_MAX || event->previous_sequence>INT64_MAX || ledger->event_count>=RNI_MAX_EVENTS)
        goto bad;
    for(i=0;i<ledger->event_count;i++)if(!memcmp(ledger->seen_requests[i],event->request_id,16))goto bad;
    for(i=0;i<ledger->node_count;i++)if(ledger->nodes[i].identity.node_id==event->identity.node_id)
    {entry=&ledger->nodes[i];break;}
    if(!entry || entry->state!=RNI_ACTIVE || !identity_equal(&entry->identity,&event->identity))goto bad;
    if(!entry->rli_anchor_present) {
        /* Initial seq-zero anchoring additionally needs independently proved
         * pristine node creation; this reducer cannot establish that proof. */
        if(event->previous_sequence || event->sequence ||
           memcmp(event->previous_sha256,event->sha256,32))goto bad;
    } else if(event->previous_sequence!=entry->rli_anchor_sequence ||
              event->previous_sequence==INT64_MAX || event->sequence!=event->previous_sequence+1 ||
              memcmp(event->previous_sha256,entry->rli_anchor_sha256,32))goto bad;
    entry->rli_anchor_present=1;entry->rli_anchor_sequence=event->sequence;
    entry->rli_anchor_index=event->log_index;entry->rli_anchor_term=event->log_term;
    memcpy(entry->rli_anchor_sha256,event->sha256,32);
    memcpy(ledger->seen_requests[ledger->event_count++],event->request_id,16);
    ledger->applied_index=event->log_index;ledger->last_term=event->log_term;return 0;
bad:errno=EINVAL;return -1;
}

int rni_feature_disabled_encode(const RniFeatureDisabledEvent *event,char *out,size_t cap) {
    char cluster[37],inc[37],request[37];int n;
    if(!event || !out || !cap || !nonzero(event->cluster_uuid) || !identity_valid(&event->identity) ||
       !nonzero(event->request_id) || !event->log_index || event->log_index>INT64_MAX ||
       !event->log_term || event->log_term>INT64_MAX){errno=EINVAL;return -1;}
    uuid_text(event->cluster_uuid,cluster);uuid_text(event->identity.incarnation,inc);uuid_text(event->request_id,request);
    n=snprintf(out,cap,"{\"cluster_uuid\":\"%s\",\"node_id\":%u,\"system_identifier\":\"%llu\","
       "\"incarnation\":\"%s\",\"request_id\":\"%s\"}",cluster,event->identity.node_id,
       (unsigned long long)event->identity.system_identifier,inc,request);
    if(n<0 || (size_t)n>=cap || (size_t)n>=RNI_EVENT_MAX_BYTES){errno=EMSGSIZE;return -1;}
    return 0;
}
int rni_feature_disabled_decode(const char *payload,uint64_t index,uint64_t term,RniFeatureDisabledEvent *out) {
    RniFeatureDisabledEvent event={0};char canonical[RNI_EVENT_MAX_BYTES];const char *p;size_t n;uint64_t node,system;
    if(!payload || !out || !index || index>INT64_MAX || !term || term>INT64_MAX)goto bad;
    for(n=0;n<RNI_EVENT_MAX_BYTES && payload[n];n++){}
    if(n==RNI_EVENT_MAX_BYTES)goto bad;
    p=payload;
    if(expect_text(&p,"{\"cluster_uuid\":\"")<0 || parse_uuid(&p,event.cluster_uuid)<0 ||
       expect_text(&p,"\",\"node_id\":")<0 || parse_u64(&p,&node)<0 || !node || node>=UINT16_MAX ||
       expect_text(&p,",\"system_identifier\":\"")<0 || parse_u64(&p,&system)<0 || !system ||
       expect_text(&p,"\",\"incarnation\":\"")<0 || parse_uuid(&p,event.identity.incarnation)<0 ||
       expect_text(&p,"\",\"request_id\":\"")<0 || parse_uuid(&p,event.request_id)<0 ||
       expect_text(&p,"\"}")<0 || *p)goto bad;
    event.identity.node_id=(uint32_t)node;event.identity.system_identifier=system;
    event.log_index=index;event.log_term=term;
    if(rni_feature_disabled_encode(&event,canonical,sizeof canonical)<0 || strcmp(canonical,payload))goto bad;
    *out=event;return 0;
bad:errno=EILSEQ;return -1;
}
int rni_ledger_apply_feature_disabled(RniNodeLedger *ledger,const RniFeatureDisabledEvent *input,uint64_t committed) {
    RniFeatureDisabledEvent copy;const RniFeatureDisabledEvent *event;RniNodeLedgerEntry *entry=NULL;uint32_t i;
    if(!input){errno=EINVAL;return -1;}copy=*input;event=&copy;
    if(!ledger_valid(ledger) || !identity_valid(&event->identity) || !nonzero(event->request_id) ||
       memcmp(ledger->cluster_uuid,event->cluster_uuid,16) || !event->log_index ||
       event->log_index<=ledger->applied_index || event->log_index>committed || committed>INT64_MAX ||
       !event->log_term || event->log_term<ledger->last_term || event->log_term>INT64_MAX ||
       ledger->event_count>=RNI_MAX_EVENTS)goto bad;
    for(i=0;i<ledger->event_count;i++)if(!memcmp(ledger->seen_requests[i],event->request_id,16))goto bad;
    for(i=0;i<ledger->node_count;i++)if(ledger->nodes[i].identity.node_id==event->identity.node_id)
    {entry=&ledger->nodes[i];break;}
    /* This says only that the committed control history contains an explicit
     * disabled event. Its initial provenance and current freshness require
     * independent local, authenticated and majority proofs. */
    if(!entry || entry->state!=RNI_ACTIVE || !identity_equal(&entry->identity,&event->identity) ||
       !entry->rli_anchor_present || entry->database_feature_state)goto bad;
    entry->database_feature_state=1;entry->database_disabled_index=event->log_index;
    entry->database_disabled_term=event->log_term;
    memcpy(ledger->seen_requests[ledger->event_count++],event->request_id,16);
    ledger->applied_index=event->log_index;ledger->last_term=event->log_term;return 0;
bad:errno=EINVAL;return -1;
}

int rni_database_bind_encode(const RniDatabaseBindEvent *event,char *out,size_t cap) {
    static const char digits[]="0123456789abcdef";
    char cluster[37],inc[37],request[37],database[37],name[127];
    uint32_t i;int n;
    if(!event || !out || !cap || !nonzero(event->cluster_uuid) ||
       !identity_valid(&event->identity) || !nonzero(event->request_id) ||
       !nonzero(event->database_uuid) || !event->database_oid ||
       !event->database_name_len || event->database_name_len>sizeof(event->database_name) ||
       !event->log_index || event->log_index>INT64_MAX || !event->log_term || event->log_term>INT64_MAX)
    {errno=EINVAL;return -1;}
    for(i=0;i<event->database_name_len;i++) {
        unsigned char c=event->database_name[i];if(!c){errno=EINVAL;return -1;}
        name[2*i]=digits[c>>4];name[2*i+1]=digits[c&15];
    }
    name[2*event->database_name_len]=0;
    uuid_text(event->cluster_uuid,cluster);uuid_text(event->identity.incarnation,inc);
    uuid_text(event->request_id,request);uuid_text(event->database_uuid,database);
    n=snprintf(out,cap,"{\"cluster_uuid\":\"%s\",\"node_id\":%u,\"system_identifier\":\"%llu\","
       "\"incarnation\":\"%s\",\"request_id\":\"%s\",\"database_uuid\":\"%s\","
       "\"database_oid\":%u,\"database_name_hex\":\"%s\"}",cluster,event->identity.node_id,
       (unsigned long long)event->identity.system_identifier,inc,request,database,event->database_oid,name);
    if(n<0 || (size_t)n>=cap || (size_t)n>=RNI_EVENT_MAX_BYTES){errno=EMSGSIZE;return -1;}
    return 0;
}

int rni_database_bind_decode(const char *payload,uint64_t index,uint64_t term,RniDatabaseBindEvent *out) {
    RniDatabaseBindEvent event={0};char canonical[RNI_EVENT_MAX_BYTES];
    const char *p;uint64_t node,system,oid;size_t n;
    if(!payload || !out || !index || index>INT64_MAX || !term || term>INT64_MAX)goto bad;
    for(n=0;n<RNI_EVENT_MAX_BYTES && payload[n];n++){}
    if(n==RNI_EVENT_MAX_BYTES)goto bad;
    p=payload;
    if(expect_text(&p,"{\"cluster_uuid\":\"")<0 || parse_uuid(&p,event.cluster_uuid)<0 ||
       expect_text(&p,"\",\"node_id\":")<0 || parse_u64(&p,&node)<0 || !node || node>=UINT16_MAX ||
       expect_text(&p,",\"system_identifier\":\"")<0 || parse_u64(&p,&system)<0 || !system ||
       expect_text(&p,"\",\"incarnation\":\"")<0 || parse_uuid(&p,event.identity.incarnation)<0 ||
       expect_text(&p,"\",\"request_id\":\"")<0 || parse_uuid(&p,event.request_id)<0 ||
       expect_text(&p,"\",\"database_uuid\":\"")<0 || parse_uuid(&p,event.database_uuid)<0 ||
       expect_text(&p,"\",\"database_oid\":")<0 || parse_u64(&p,&oid)<0 || !oid || oid>UINT32_MAX ||
       expect_text(&p,",\"database_name_hex\":\"")<0)goto bad;
    while(*p && *p!='\"') {
        int a,b;char x=*p++,y=*p++;
        if(!y || y=='\"' || event.database_name_len>=sizeof(event.database_name))goto bad;
        a=x>='0'&&x<='9'?x-'0':(x>='a'&&x<='f'?x-'a'+10:-1);
        b=y>='0'&&y<='9'?y-'0':(y>='a'&&y<='f'?y-'a'+10:-1);
        if(a<0 || b<0 || (a==0 && b==0))goto bad;
        event.database_name[event.database_name_len++]=(unsigned char)((a<<4)|b);
    }
    if(expect_text(&p,"\"}")<0 || *p)goto bad;
    event.identity.node_id=(uint32_t)node;event.identity.system_identifier=system;
    event.database_oid=(uint32_t)oid;event.log_index=index;event.log_term=term;
    if(rni_database_bind_encode(&event,canonical,sizeof canonical)<0 || strcmp(canonical,payload))goto bad;
    *out=event;return 0;
bad:errno=EILSEQ;return -1;
}

int rni_ledger_apply_database_bind(RniNodeLedger *ledger,const RniDatabaseBindEvent *input,uint64_t committed) {
    RniDatabaseBindEvent copy;const RniDatabaseBindEvent *event;RniNodeLedgerEntry *entry=NULL;uint32_t i;
    if(!input){errno=EINVAL;return -1;}
    copy=*input;event=&copy;
    if(!ledger_valid(ledger) || !identity_valid(&event->identity) || !nonzero(event->request_id) ||
       !nonzero(event->database_uuid) || !event->database_oid || !event->database_name_len ||
       event->database_name_len>sizeof(event->database_name) ||
       memchr(event->database_name,0,event->database_name_len) ||
       memcmp(ledger->cluster_uuid,event->cluster_uuid,16) || !event->log_index ||
       event->log_index<=ledger->applied_index || event->log_index>committed || committed>INT64_MAX ||
       !event->log_term || event->log_term<ledger->last_term || event->log_term>INT64_MAX ||
       ledger->event_count>=RNI_MAX_EVENTS)goto bad;
    for(i=0;i<ledger->event_count;i++)if(!memcmp(ledger->seen_requests[i],event->request_id,16))goto bad;
    for(i=0;i<ledger->node_count;i++)if(ledger->nodes[i].identity.node_id==event->identity.node_id)
    {entry=&ledger->nodes[i];break;}
    if(!entry || entry->state!=RNI_ACTIVE || !identity_equal(&entry->identity,&event->identity) ||
       !entry->rli_anchor_present || entry->database_feature_state!=1 || entry->database_oid)goto bad;
    entry->database_oid=event->database_oid;entry->database_name_len=event->database_name_len;
    memcpy(entry->database_uuid,event->database_uuid,16);
    memcpy(entry->database_name,event->database_name,event->database_name_len);
    entry->database_bind_index=event->log_index;entry->database_bind_term=event->log_term;
    entry->database_feature_state=2;
    memcpy(ledger->seen_requests[ledger->event_count++],event->request_id,16);
    ledger->applied_index=event->log_index;ledger->last_term=event->log_term;return 0;
bad:errno=EINVAL;return -1;
}

int rni_replay_begin(RniLedgerReplay *r,RniNodeLedger *ledger,const RniGenesis *genesis,
                     uint64_t base,uint64_t committed) {
    if(!r || !ledger || base!=0 || committed>INT64_MAX || rni_ledger_init(ledger,genesis)<0)
    {errno=EINVAL;return -1;}
    memset(r,0,sizeof *r);r->ledger=ledger;r->next_index=1;r->committed_index=committed;return 0;
}
int rni_replay_entry(RniLedgerReplay *r,uint64_t index,uint64_t term,
                     const char *operation,const char *payload) {
    RniNodeEvent event;RniAuthEvent auth;RniRliAnchorEvent anchor;RniDatabaseBindEvent database;
    RniFeatureDisabledEvent disabled;size_t n;
    if(!r || r->failed || !r->ledger || index!=r->next_index || index>r->committed_index ||
       !term || term>INT64_MAX || term<r->previous_term || !operation || !payload) goto bad;
    for(n=0;n<32 && operation[n];n++){}
    if(!n || n==32)goto bad;
    for(n=0;n<768 && payload[n];n++){}
    if(n==768)goto bad;
    if(!strcmp(operation,"OP_NODE_IDENTITY") &&
       (rni_event_decode(payload,index,term,&event)<0 ||
        rni_ledger_apply(r->ledger,&event,r->committed_index)<0))
        goto bad;
    if(!strcmp(operation,"OP_NODE_AUTH") &&
       (!r->allow_node_auth || rni_auth_event_decode(payload,index,term,&auth)<0 ||
        rni_ledger_apply_auth(r->ledger,&auth,r->committed_index)<0))
        goto bad;
    if(!strcmp(operation,"OP_RLI_ANCHOR") &&
       (!r->allow_rli_anchor || rni_rli_anchor_decode(payload,index,term,&anchor)<0 ||
        rni_ledger_apply_rli_anchor(r->ledger,&anchor,r->committed_index)<0))
        goto bad;
    if(!strcmp(operation,"OP_DB_BIND") &&
       (!r->allow_database_bind || rni_database_bind_decode(payload,index,term,&database)<0 ||
        rni_ledger_apply_database_bind(r->ledger,&database,r->committed_index)<0))
        goto bad;
    if(!strcmp(operation,"OP_FEATURE_DISABLED") &&
       (!r->allow_database_bind || rni_feature_disabled_decode(payload,index,term,&disabled)<0 ||
        rni_ledger_apply_feature_disabled(r->ledger,&disabled,r->committed_index)<0))
        goto bad;
    r->next_index++;r->previous_term=term;return 0;
bad:
    if(r)r->failed=1;
    errno=EILSEQ;
    return -1;
}
int rni_replay_finish(const RniLedgerReplay *r) {
    if(!r || r->failed || !r->ledger || r->next_index!=r->committed_index+1)
    {errno=EILSEQ;return -1;}
    return 0;
}
