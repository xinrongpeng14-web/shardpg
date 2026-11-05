#define _GNU_SOURCE
#include "raft_learner_stage.h"
#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define RLS_HEADER 128U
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
static int full_io(int fd,void *data,size_t len,int writing) {
    unsigned char *p=data;
    while(len) {
        ssize_t n=writing?write(fd,p,len):read(fd,p,len);
        if(n<0&&errno==EINTR)continue;
        if(n<=0){if(!n)errno=EIO;return -1;}
        p+=n;len-=(size_t)n;
    }
    return 0;
}
static int same_named(int dir,const char *name,int fd) {
    struct stat a,b;
    if(fstat(fd,&a)<0||fstatat(dir,name,&b,AT_SYMLINK_NOFOLLOW)<0)return -1;
    if(!S_ISREG(a.st_mode)||!S_ISREG(b.st_mode)||a.st_nlink!=1||b.st_nlink!=1||
       a.st_dev!=b.st_dev||a.st_ino!=b.st_ino){errno=EILSEQ;return -1;}
    return 0;
}
static int existing(int dir,const char *name,const unsigned char *header,
                    const RaftMembershipConfig *genesis,const RlsIdentity *id,
                    const RdpProof *fresh,uint64_t *commit) {
    int fd=-1,result=-1,saved;struct stat st;unsigned char *buf=NULL;size_t n;
    RdpProof old={0};uint64_t i;
    fd=openat(dir,name,O_RDONLY|O_NOFOLLOW|O_CLOEXEC);
    if(fd<0)return errno==ENOENT?0:-1;
    if(fstat(fd,&st)<0)goto done;
    if(!S_ISREG(st.st_mode)||st.st_nlink!=1||st.st_size<RLS_HEADER+104||
       st.st_size>RLS_HEADER+RDP_MAX_BYTES+4){errno=EILSEQ;goto done;}
    n=(size_t)st.st_size;buf=malloc(n);if(!buf)goto done;
    if(full_io(fd,buf,n,0)<0)goto done;
    /* Only payload length/CRC may differ from a fresher source response. */
    if(memcmp(buf,header,120)||get64(buf+120)!=n-RLS_HEADER-4||
       get32(buf+n-4)!=crc(buf,n-4)||
       rdp_decode(buf+RLS_HEADER,n-RLS_HEADER-4,genesis,id->source.node_id,
                  id->local.node_id,get64(buf+RLS_HEADER+48),id->request,&old)<0||
       old.committed>fresh->committed||old.term>fresh->term||
       old.invitation_index!=fresh->invitation_index){errno=EILSEQ;goto done;}
    for(i=0;i<old.committed;i++)
        if(old.entries[i].term!=fresh->entries[i].term||
           old.entries[i].length!=fresh->entries[i].length||
           memcmp(old.entries[i].bytes,fresh->entries[i].bytes,old.entries[i].length))
        {errno=EILSEQ;goto done;}
    if(fdatasync(fd)<0||same_named(dir,name,fd)<0||fsync(dir)<0)goto done;
    *commit=old.committed;result=1;
done:saved=errno;rdp_release(&old);free(buf);if(fd>=0&&close(fd)<0&&result>=0){saved=errno;result=-1;}errno=saved;return result;
}
int rls_store(const char *directory,const RlsIdentity *id,
              const RaftMembershipConfig *genesis,const void *fresh,size_t length,
              uint64_t source_term,int *already_existing,uint64_t *stored_commit) {
    int dir=-1,fd=-1,result=-1,saved,found;unsigned attempt;
    unsigned char *buf=NULL;size_t total;char name[96],temp[128];RdpProof proof={0};uint64_t commit=0;
    if(!directory||!id||!genesis||!already_existing||!stored_commit||
       !id->local.system_identifier||!id->incarnation||!id->source.system_identifier||
       id->group!=genesis->identity.group_id||id->generation!=genesis->identity.group_generation||
       memcmp(id->local.cluster_uuid,genesis->identity.cluster_uuid,16))
    {errno=EINVAL;return -1;}
    if(rdp_decode(fresh,length,genesis,id->source.node_id,id->local.node_id,
                  source_term,id->request,&proof)<0)return -1;
    total=RLS_HEADER+length+4;buf=calloc(1,total);if(!buf)goto done;
    memcpy(buf,"RLS1",4);put32(buf+4,1);put64(buf+8,id->local.system_identifier);
    put32(buf+16,id->local.node_id);memcpy(buf+24,id->local.cluster_uuid,16);
    put64(buf+40,id->group);put64(buf+48,id->generation);put64(buf+56,id->incarnation);
    put64(buf+64,id->source.system_identifier);put32(buf+72,id->source.node_id);
    memcpy(buf+80,id->source.incarnation,16);memcpy(buf+96,id->request,16);
    /* 112..119 reserved; all fields except payload size are immutable. */
    put64(buf+120,length);memcpy(buf+RLS_HEADER,fresh,length);put32(buf+total-4,crc(buf,total-4));
    snprintf(name,sizeof(name),"pg_raft_learner_stage.%llu",(unsigned long long)id->group);
    dir=open(directory,O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC);if(dir<0)goto done;
    found=existing(dir,name,buf,genesis,id,&proof,&commit);
    if(found<0)goto done;
    if(found){*already_existing=1;*stored_commit=commit;result=0;goto done;}
    /* Serialized by the group transition lock. Preserve stale temporary
     * files as failure evidence, using a distinct exclusive name on retry. */
    for(attempt=0;attempt<1024;attempt++) {
        snprintf(temp,sizeof(temp),"%s.pending.%ld.%u",name,(long)getpid(),attempt);
        fd=openat(dir,temp,O_WRONLY|O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC,0600);
        if(fd>=0||errno!=EEXIST)break;
    }
    if(fd<0||full_io(fd,buf,total,1)<0||fdatasync(fd)<0||same_named(dir,temp,fd)<0)goto done;
    if(renameat(dir,temp,dir,name)<0||fsync(dir)<0||same_named(dir,name,fd)<0)goto done;
    *already_existing=0;*stored_commit=proof.committed;result=0;
done:saved=errno;rdp_release(&proof);free(buf);
    if(fd>=0&&close(fd)<0&&result==0){saved=errno;result=-1;}
    if(dir>=0&&close(dir)<0&&result==0){saved=errno;result=-1;}
    errno=saved;return result;
}
