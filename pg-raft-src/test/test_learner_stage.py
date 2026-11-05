#!/usr/bin/env python3
"""Target invitation receipt publication/retry and corruption using real RDL; no admission claim."""
from pathlib import Path
import subprocess,tempfile
root=Path(__file__).resolve().parents[1]
c=r'''
#include "raft_data_prefix.h"
#include "raft_learner_stage.h"
#include <stdio.h>
#include <unistd.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <sys/wait.h>
#include "raft_control_membership.h"
#include <assert.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
static int fault=0;
ssize_t __real_write(int,const void *,size_t);
int __real_fsync(int);int __real_fdatasync(int);int __real_renameat(int,const char *,int,const char *);
ssize_t __wrap_write(int fd,const void *p,size_t n){
 if(fault==1){fault=0;errno=EIO;return -1;}
 if(fault==5){fault=0;errno=EINTR;return -1;}
 if(fault==6&&n>1){fault=0;return __real_write(fd,p,n/2);}
 return __real_write(fd,p,n);
}
int __wrap_fsync(int fd){if(fault==2){fault=0;errno=EIO;return -1;}if(fault==7)_exit(99);return __real_fsync(fd);}
int __wrap_fdatasync(int fd){if(fault==3){fault=0;errno=EIO;return -1;}return __real_fdatasync(fd);}
int __wrap_renameat(int a,const char *b,int c,const char *d){if(fault==4){fault=0;errno=EIO;return -1;}return __real_renameat(a,b,c,d);}
static void put32(unsigned char *p,uint32_t x){for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
static void append(RaftDurableLog *l,uint64_t i,uint64_t t,const char *op,const char *body,const char *hex){
 unsigned char r[2048]={0};size_t a=strlen(op),b=strlen(body),h=hex?strlen(hex):0;
 memcpy(r,"RLE1",4);put32(r+4,a);put32(r+8,b);put32(r+12,h);memcpy(r+16,op,a);memcpy(r+16+a,body,b);if(h)memcpy(r+16+a+b,hex,h);
 assert(!rdl_append(l,i,t,r,16+a+b+h));
}
int main(int argc,char **argv){
 RdlIdentity id={0};RaftDurableLog *l;RaftMembershipConfig g={0},next,bad;
 RaftMembershipMachine m;unsigned char request[16]={3},wrong[16]={9},*bytes=NULL,*copy;
 char payload[768];size_t n=0;RdpProof proof={0},sentinel;
 assert(argc==3);id.cluster_uuid[0]=9;id.group=102012;id.generation=102013;id.node_id=2;id.local_incarnation=1;
 memcpy(g.identity.cluster_uuid,id.cluster_uuid,16);g.identity.group_id=id.group;g.identity.group_generation=id.generation;
 g.phase=RAFT_MEMBERSHIP_STABLE;g.old_count=1;g.old_voters[0]=2;
 assert(!raft_membership_machine_init(&m,&g,0));l=rdl_create(argv[1],&id);assert(l);
 append(l,1,1,"OP_NOOP","{}",NULL);assert(!raft_membership_machine_commit(&m,1,1));
 assert(!raft_control_build_change(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,3,request,2,1,&next));
 assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,3,&next,payload,sizeof(payload)));
 append(l,2,1,"OP_CONFIG",payload,NULL);assert(!rdl_commit(l,1));
 assert(rdp_build(l,&g,2,3,1,request,&bytes,&n)<0&&!bytes&&!n); /* uncommitted invitation */
 assert(!rdl_commit(l,2));
 append(l,3,1,"OP_PARWAL","{\"partition_lsn\":1,\"nbytes\":4}","deadbeef");assert(!rdl_commit(l,3));
 assert(!rdp_build(l,&g,2,3,1,request,&bytes,&n));
 assert(!rdp_decode(bytes,n,&g,2,3,1,request,&proof));
 assert(proof.committed==3&&proof.invitation_index==2&&proof.target==3&&proof.config.old_voters[0]==2&&proof.config.learners[0]==3);
 assert(proof.entries[2].term==1&&proof.entries[2].length>16);rdp_release(&proof);
 {RlsIdentity si={0},wrongid;int existing=-1;uint64_t commit=0;char path[1024];int fd;unsigned char byte;
 si.local.system_identifier=987;si.local.node_id=3;memcpy(si.local.cluster_uuid,id.cluster_uuid,16);
 si.group=id.group;si.generation=id.generation;si.incarnation=1;si.source.node_id=2;si.source.system_identifier=876;si.source.incarnation[0]=1;memcpy(si.request,request,16);
 assert(!rls_store(argv[2],&si,&g,bytes,n,1,&existing,&commit)&&!existing&&commit==3);
 assert(!rls_store(argv[2],&si,&g,bytes,n,1,&existing,&commit)&&existing&&commit==3);
 for(int mode=1;mode<=7;mode++) {
  char dir[1024];int result,status;pid_t child;
  snprintf(dir,sizeof(dir),"%s/fault-%d",argv[2],mode);assert(mkdir(dir,0700)==0);
  if(mode==7){child=fork();assert(child>=0);if(!child){fault=7;rls_store(dir,&si,&g,bytes,n,1,&existing,&commit);_exit(1);}assert(waitpid(child,&status,0)==child&&WIFEXITED(status)&&WEXITSTATUS(status)==99);}
  else {fault=mode;result=rls_store(dir,&si,&g,bytes,n,1,&existing,&commit);assert(mode>=5?result==0:result<0);}
  fault=0;assert(!rls_store(dir,&si,&g,bytes,n,1,&existing,&commit)&&commit==3);
  if(mode==2||mode>=5)assert(existing); /* final name exists, re-sync required */
 }

 wrongid=si;wrongid.local.system_identifier++;assert(rls_store(argv[2],&wrongid,&g,bytes,n,1,&existing,&commit)<0);
 wrongid=si;wrongid.source.incarnation[0]++;assert(rls_store(argv[2],&wrongid,&g,bytes,n,1,&existing,&commit)<0);
 wrongid=si;wrongid.incarnation++;assert(rls_store(argv[2],&wrongid,&g,bytes,n,1,&existing,&commit)<0);
 snprintf(path,sizeof(path),"%s/pg_raft_learner_stage.%llu",argv[2],(unsigned long long)si.group);
 fd=open(path,O_RDWR);assert(fd>=0);assert(lseek(fd,128+60,SEEK_SET)>=0&&read(fd,&byte,1)==1);byte^=1;
 assert(lseek(fd,128+60,SEEK_SET)>=0&&write(fd,&byte,1)==1&&fsync(fd)==0);close(fd);
 assert(rls_store(argv[2],&si,&g,bytes,n,1,&existing,&commit)<0&&errno==EILSEQ);
 }

 memset(&sentinel,0x5a,sizeof(sentinel));proof=sentinel;
 assert(rdp_decode(bytes,n,&g,2,3,2,request,&proof)<0&&!memcmp(&proof,&sentinel,sizeof(proof)));
 assert(rdp_decode(bytes,n,&g,2,3,1,wrong,&proof)<0);
 assert(rdp_decode(bytes,n,&g,2,4,1,request,&proof)<0);
 bad=g;bad.identity.group_id++;assert(rdp_decode(bytes,n,&bad,2,3,1,request,&proof)<0);
 bad=g;bad.identity.group_generation++;assert(rdp_decode(bytes,n,&bad,2,3,1,request,&proof)<0);
 bad=g;bad.identity.cluster_uuid[0]++;assert(rdp_decode(bytes,n,&bad,2,3,1,request,&proof)<0);
 bad=g;bad.old_voters[0]=4;assert(rdp_decode(bytes,n,&bad,2,3,1,request,&proof)<0);
 copy=malloc(n);assert(copy);memcpy(copy,bytes,n);copy[n/2]^=1;assert(rdp_decode(copy,n,&g,2,3,1,request,&proof)<0);
 assert(rdp_decode(bytes,n-1,&g,2,3,1,request,&proof)<0);free(copy);free(bytes);bytes=NULL;n=0;
 /* A transport prefix cannot invent the current leader's term or include a
  * pending suffix. The final committed entry must establish that term. */
 append(l,4,2,"OP_NOOP","{}",NULL);assert(rdp_build(l,&g,2,3,2,request,&bytes,&n)<0&&!bytes);
 assert(!rdl_commit(l,4));assert(!rdp_build(l,&g,2,3,2,request,&bytes,&n));free(bytes);bytes=NULL;
 rdl_close(l);l=rdl_open(argv[1],&id,4);assert(l);assert(!rdp_build(l,&g,2,3,2,request,&bytes,&n));free(bytes);bytes=NULL;
 /* Empty physical CTRL data is valid only with an explicit zero count. */
 append(l,5,2,"OP_PARWAL","{\"partition_lsn\":2,\"nbytes\":0}","");assert(!rdl_commit(l,5));
 assert(!rdp_build(l,&g,2,3,2,request,&bytes,&n));free(bytes);bytes=NULL;
 /* Physical bytes must be present and canonical hex. CRC-valid but malformed
  * descriptors are rejected even though the RDL event framing itself is valid. */
 append(l,6,2,"OP_PARWAL","{\"nbytes\":1}",NULL);assert(!rdl_commit(l,6));
 assert(rdp_build(l,&g,2,3,2,request,&bytes,&n)<0&&!bytes);
 rdl_close(l);return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),*[str(root/'src'/f) for f in ('raft_learner_stage.c','raft_data_prefix.c','raft_durable_log.c','raft_membership.c','raft_membership_replay.c','raft_control_membership.c')],'-Wl,--wrap=write,--wrap=fsync,--wrap=fdatasync,--wrap=renameat','-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case'),str(p/'journal'),str(p)],check=True)
 print('PASS target stage: independently durable immutable receipt, exact identity retry, foreign node/source/incarnation rejection, corrupt receipt retained, write/file-sync/directory-sync/rename failures, short write, EINTR and process exit retry; no voting or physical baseline claim')
