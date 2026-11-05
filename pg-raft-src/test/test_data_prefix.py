#!/usr/bin/env python3
"""Data-prefix transport proof over real RDL; physical baseline/replay validated separately."""
from pathlib import Path
import subprocess,tempfile
root=Path(__file__).resolve().parents[1]
c=r'''
#include "raft_data_prefix.h"
#include "raft_control_membership.h"
#include <assert.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <sys/stat.h>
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
 assert(argc==2);id.cluster_uuid[0]=9;id.group=102012;id.generation=102013;id.node_id=2;id.local_incarnation=1;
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
 {RdlIdentity target_id=id;RaftDurableLog *target;char path[1024],dir[1024];uint64_t imported=0,floor=0;const void *context;size_t context_len;
 target_id.node_id=3;snprintf(dir,sizeof(dir),"%s-target-dir",argv[1]);assert(!mkdir(dir,0700));assert(snprintf(path,sizeof(path),"%s/journal",dir)<(int)sizeof(path));target=rdl_create(path,&target_id);assert(target);
 assert(!rdp_import_staged(target,&g,2,3,1,request,bytes,n,"origin-oid-123",14,&imported)&&imported==3);
 assert(!rdl_commit_index(target,&floor)&&floor==3);assert(!rdl_get_initial_context(target,&context,&context_len)&&context_len==14&&!memcmp(context,"origin-oid-123",14));
 assert(!rdp_import_staged(target,&g,2,3,1,request,bytes,n,"origin-oid-123",14,&imported));
 assert(rdp_import_staged(target,&g,2,3,1,request,bytes,n,"origin-oid-124",14,&imported)<0);
 rdl_close(target);target=rdl_open(path,&target_id,3);assert(target);
 assert(!rdp_import_staged(target,&g,2,3,1,request,bytes,n,"origin-oid-123",14,&imported));rdl_close(target);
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
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),*[str(root/'src'/f) for f in ('raft_data_prefix.c','raft_durable_log.c','raft_membership.c','raft_membership_replay.c','raft_control_membership.c')],'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case'),str(p/'journal')],check=True)
 print('PASS data prefix: real RDL, exact learner UUID, independent genesis, source/target/term binding, restart, pending invitation, missing ParWAL bytes, corruption; no physical recovery claim')
