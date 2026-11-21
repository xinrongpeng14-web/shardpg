#!/usr/bin/env python3
"""Committed fileset mapping history with a real durable journal; no physical replay claim."""
from pathlib import Path
import subprocess,tempfile,json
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
 RdlIdentity id={0};RaftDurableLog *l;RaftMembershipConfig g={0};
 unsigned char request[16]={3},wrong[16]={9};char payload[64];uint64_t idx=999;int committed=9;RdpBaseline plan;
 assert(argc==2);id.cluster_uuid[0]=9;id.group=102012;id.generation=102013;id.node_id=2;id.local_incarnation=1;
 memcpy(g.identity.cluster_uuid,id.cluster_uuid,16);g.identity.group_id=id.group;g.identity.group_generation=id.generation;
 g.phase=RAFT_MEMBERSHIP_STABLE;g.old_count=1;g.old_voters[0]=2;
 l=rdl_create(argv[1],&id);assert(l);assert(!rdl_initial_context(l,"origin",6));append(l,1,1,"OP_NOOP","{}",NULL);assert(!rdl_commit(l,1));
 assert(rdp_original_recovery(l,&g,2,request,&idx,&committed,&plan)==0&&!idx&&!committed&&!plan.end_index);
 assert(!rdp_original_payload(2,request,payload));puts(payload);append(l,2,1,"OP_REBASE",payload,NULL);
 assert(rdp_original_recovery(l,&g,2,request,&idx,&committed,&plan)==1&&idx==2&&!committed&&!plan.end_index);
 assert(rdp_original_recovery(l,&g,2,wrong,&idx,&committed,&plan)==2);
 assert(!rdl_truncate(l,1));assert(rdp_original_recovery(l,&g,2,NULL,&idx,&committed,&plan)==0);
 append(l,2,2,"OP_REBASE",payload,NULL);assert(!rdl_commit(l,2));
 assert(rdp_original_recovery(l,&g,2,request,&idx,&committed,&plan)==1&&idx==2&&committed&&!plan.end_index);
 {unsigned char raw[24]={0};char hex[49];uint32_t nr=1,spc=1663,db=5,rel=26200;uint16_t full=2,target=2;uint64_t base=1;
 memcpy(raw,&nr,4);memcpy(raw+4,&full,2);memcpy(raw+6,&target,2);memcpy(raw+8,&spc,4);memcpy(raw+12,&db,4);memcpy(raw+16,&rel,4);
 for(int j=0;j<24;j++)sprintf(hex+j*2,"%02x",raw[j]);
 append(l,3,2,"OP_PARWAL","{\"partition_lsn\":1,\"nbytes\":24,\"flags\":4,\"rmid\":255,\"info\":1}",hex);
 memcpy(raw,&base,8);for(int j=0;j<8;j++)sprintf(hex+j*2,"%02x",raw[j]);
 append(l,4,2,"OP_PARWAL","{\"partition_lsn\":2,\"nbytes\":8,\"flags\":4,\"rmid\":255,\"info\":7}",hex);
 assert(rdp_original_recovery(l,&g,2,request,&idx,&committed,&plan)==1&&!plan.end_index);
 assert(!rdl_commit(l,4));assert(rdp_original_recovery(l,&g,2,request,&idx,&committed,&plan)==1&&plan.end_index==4&&plan.base_index==3);
 RdpBaseline map;assert(!rdp_mapping_at(l,&plan,2,2,&map)&&map.rels[0].relnum==rel);
 }
 rdl_close(l);l=rdl_open(argv[1],&id,4);assert(l);
 assert(rdp_original_recovery(l,&g,2,NULL,&idx,&committed,&plan)==1&&plan.end_plsn==2);
 assert(rdp_original_recovery(l,&g,3,request,&idx,&committed,&plan)<0);
 /* Checkpointing must not erase the authority for physical replay. */
 {
  unsigned char *image=NULL;
  size_t size=0;
  assert(rdp_original_image(l,&g,wrong,&image,&size)<0);
  assert(!rdp_original_image(l,&g,request,&image,&size) && size>RDL_DATA_IMAGE_HEADER);
  image[size-1]^=1;
  assert(rdl_install_matching_data_image(l,image,size)<0);
  image[size-1]^=1;
  assert(!rdl_install_matching_data_image(l,image,size));
  rdl_close(l);l=rdl_open(argv[1],&id,4);assert(l);
  assert(!rdl_checkpoint_data_image(l));
  rdl_close(l);l=rdl_open(argv[1],&id,4);assert(l);
  assert(rdl_get(l,2,NULL,NULL,NULL)<0 && errno==ENOENT);
  assert(!rdl_enable_capabilities(l,RDL_CAP_DTX_DRIVER));
  assert(!rdl_install_matching_data_image(l,image,size));
  assert(rdp_original_recovery(l,&g,2,request,&idx,&committed,&plan)==1 &&
         idx==2 && committed && plan.base_index==3 && plan.end_index==4);
  assert(rdp_original_recovery(l,&g,2,wrong,&idx,&committed,&plan)==2);
  free(image);
 }
 /* Duplicate/replaced intent cannot silently authorize another rebuild. */
 append(l,5,3,"OP_REBASE",payload,NULL);assert(rdp_original_recovery(l,&g,2,request,&idx,&committed,&plan)<0);
 assert(!rdl_truncate(l,4));append(l,5,3,"OP_REBASE","RBR1:2:bad",NULL);assert(rdp_original_recovery(l,&g,2,request,&idx,&committed,&plan)<0);
 rdl_close(l);return 0;
}

'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),*[str(root/'src'/f) for f in ('raft_data_prefix.c','raft_durable_log.c','raft_membership.c','raft_membership_replay.c','raft_control_membership.c')],'-o',str(p/'case')],check=True)
 result=subprocess.run([str(p/'case'),str(p/'journal')],check=True,capture_output=True,text=True)
 assert json.loads(result.stdout)=={'rbr1':'2:'+bytes([3]+[0]*15).hex()}
 print('PASS original-replica recovery request: real RDL, exact UUID, pending/truncation, complete targeted FULL/END, reopen, collision and malformed history; no physical replay claim')
