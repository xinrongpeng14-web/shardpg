#!/usr/bin/env python3
"""Complete targeted FULL/END selection from actual verified RDL prefixes; parser test, no replay claim."""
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
 RdlIdentity id={0};RaftDurableLog *l;RaftMembershipConfig g={0},next;
 RaftMembershipMachine m;unsigned char request[16]={3},*bytes=NULL;
 char payload[768];size_t n=0;RdpProof proof={0};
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
 append(l,3,1,"OP_PARWAL","{\"partition_lsn\":1,\"nbytes\":4,\"flags\":1,\"rmid\":0,\"info\":0}","deadbeef");assert(!rdl_commit(l,3));
 assert(!rdp_build(l,&g,2,3,1,request,&bytes,&n));
 assert(!rdp_decode(bytes,n,&g,2,3,1,request,&proof));
 assert(proof.committed==3&&proof.invitation_index==2&&proof.target==3&&proof.config.old_voters[0]==2&&proof.config.learners[0]==3);
 assert(proof.entries[2].term==1&&proof.entries[2].length>16);rdp_release(&proof);

 {RdpBaseline plan;unsigned char raw[24]={0};char hex[49];uint32_t nr=1,spc=1663,db=5,rel=26200;uint16_t full=2,target=3;uint64_t base=2;
 assert(!rdp_decode(bytes,n,&g,2,3,1,request,&proof));assert(rdp_find_baseline(&proof,&plan)==0);rdp_release(&proof);free(bytes);bytes=NULL;
 memcpy(raw,&nr,4);memcpy(raw+4,&full,2);memcpy(raw+6,&target,2);memcpy(raw+8,&spc,4);memcpy(raw+12,&db,4);memcpy(raw+16,&rel,4);
 for(int j=0;j<24;j++)sprintf(hex+j*2,"%02x",raw[j]);
 append(l,4,1,"OP_PARWAL","{\"partition_lsn\":2,\"nbytes\":24,\"flags\":4,\"rmid\":255,\"info\":1}",hex);assert(!rdl_commit(l,4));
 assert(!rdp_build(l,&g,2,3,1,request,&bytes,&n));assert(!rdp_decode(bytes,n,&g,2,3,1,request,&proof));assert(rdp_find_baseline(&proof,&plan)==0);rdp_release(&proof);free(bytes);bytes=NULL;
 append(l,5,1,"OP_PARWAL","{\"partition_lsn\":3,\"nbytes\":4,\"flags\":1,\"rmid\":0,\"info\":0}","deadbeef");
 memcpy(raw,&base,8);for(int j=0;j<8;j++)sprintf(hex+j*2,"%02x",raw[j]);
 append(l,6,1,"OP_PARWAL","{\"partition_lsn\":4,\"nbytes\":8,\"flags\":4,\"rmid\":255,\"info\":7}",hex);assert(!rdl_commit(l,6));
 assert(!rdp_build(l,&g,2,3,1,request,&bytes,&n));assert(!rdp_decode(bytes,n,&g,2,3,1,request,&proof));assert(rdp_find_baseline(&proof,&plan)==1);
 assert(plan.base_index==4&&plan.end_index==6&&plan.base_plsn==2&&plan.end_plsn==4&&plan.nrels==1&&plan.rels[0].relnum==rel);
 proof.target=4;assert(rdp_find_baseline(&proof,&plan)==0);proof.target=3;
 /* A different later FULL cannot replace the first complete baseline for
  * an exact invitation during retry. */
 rdp_release(&proof);free(bytes);bytes=NULL;
 memset(raw,0,sizeof(raw));memcpy(raw,&nr,4);memcpy(raw+4,&full,2);memcpy(raw+6,&target,2);memcpy(raw+8,&spc,4);memcpy(raw+12,&db,4);memcpy(raw+16,&rel,4);
 for(int j=0;j<24;j++)sprintf(hex+j*2,"%02x",raw[j]);
 append(l,7,1,"OP_PARWAL","{\"partition_lsn\":5,\"nbytes\":24,\"flags\":4,\"rmid\":255,\"info\":1}",hex);
 base=5;memcpy(raw,&base,8);for(int j=0;j<8;j++)sprintf(hex+j*2,"%02x",raw[j]);
 append(l,8,1,"OP_PARWAL","{\"partition_lsn\":6,\"nbytes\":8,\"flags\":4,\"rmid\":255,\"info\":7}",hex);assert(!rdl_commit(l,8));
 rdl_close(l);l=rdl_open(argv[1],&id,8);assert(l);
 assert(!rdp_build(l,&g,2,3,1,request,&bytes,&n));assert(!rdp_decode(bytes,n,&g,2,3,1,request,&proof));assert(rdp_find_baseline(&proof,&plan)==1&&plan.base_plsn==2);rdp_release(&proof);free(bytes);
 }
 rdl_close(l);return 0;
}

'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),*[str(root/'src'/f) for f in ('raft_data_prefix.c','raft_durable_log.c','raft_membership.c','raft_membership_replay.c','raft_control_membership.c')],'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case'),str(p/'journal')],check=True)
 print('PASS baseline selector: actual RDL committed invitation, incomplete and complete FULL/END, distinct Raft/ParWAL coordinates, target filtering, immutable first completed baseline across later emissions and reopen; no runtime replay claim')
