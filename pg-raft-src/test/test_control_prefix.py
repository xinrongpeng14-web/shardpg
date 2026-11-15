#!/usr/bin/env python3
"""Real RDL and canonical prefix admission primitives; no network/quorum claim."""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
c = r'''
#include "raft_control_prefix.h"
#include "raft_control_membership.h"
#include <assert.h>
#include <stdlib.h>
#include <string.h>
#include <stdint.h>
static void put32(unsigned char *p,uint32_t n){for(unsigned i=0;i<4;i++)p[i]=(unsigned char)(n>>(8*i));}
static uint32_t checksum(const unsigned char *p,size_t n) {
 uint32_t c=UINT32_MAX;for(size_t i=0;i<n;i++){c^=p[i];for(unsigned j=0;j<8;j++)
  c=(c>>1)^(UINT32_C(0xedb88320)&(uint32_t)-(int32_t)(c&1));}return ~c;
}
static void entry(RaftDurableLog *log,uint64_t i,uint64_t term,const char *op,const char *body) {
 unsigned char raw[1024]={0};size_t a=strlen(op),b=strlen(body);assert(16+a+b<=sizeof raw);
 memcpy(raw,"RLE1",4);put32(raw+4,a);put32(raw+8,b);memcpy(raw+16,op,a);memcpy(raw+16+a,body,b);
 assert(!rdl_append(log,i,term,raw,16+a+b));
}
static void committed(RaftDurableLog *log,RaftMembershipMachine *m,uint64_t i) {
 assert(!rdl_commit(log,i));assert(!raft_membership_machine_commit(m,i,i));
}
static void config(RaftDurableLog *log,RaftMembershipMachine *m,RaftMembershipEvent event,
                    uint32_t node,const unsigned char req[16],uint64_t i,uint64_t term) {
 RaftMembershipConfig cfg;char body[768];
 assert(!raft_control_build_change(m,event,node,req,i,term,&cfg));
 assert(!raft_membership_record_encode(event,node,&cfg,body,sizeof body));
 entry(log,i,term,"OP_CONFIG",body);assert(!raft_membership_machine_append(m,event,node,&cfg));committed(log,m,i);
}
static void copy(RaftDurableLog *src,RaftDurableLog *dst,uint64_t lo,uint64_t hi) {
 for(uint64_t i=lo;i<=hi;i++){uint64_t t;const void *p;size_t n;
  assert(!rdl_get(src,i,&t,&p,&n));assert(!rdl_append(dst,i,t,p,n));}
}
int main(int argc,char **argv) {
 RniGenesis g={0};RniNodeEvent ev={0};RdlIdentity id={0};RaftDurableLog *src,*dst;
 RaftMembershipConfig initial={0};RaftMembershipMachine m;RcpProof proof={0},next={0},unchanged;
 unsigned char *bytes,*later,*damaged,*retired;size_t n,nlater,nretired;char body[768];uint64_t last;
 unsigned char learner[16]={21},join[16]={22},remove[16]={23};assert(argc==3);
 g.cluster_uuid[0]=9;g.count=3;
 for(unsigned i=0;i<3;i++){g.voters[i].node_id=i+1;g.voters[i].system_identifier=100+i;g.voters[i].incarnation[0]=i+1;}
 memcpy(id.cluster_uuid,g.cluster_uuid,16);id.generation=1;
 memcpy(initial.identity.cluster_uuid,g.cluster_uuid,16);initial.identity.group_generation=1;
 initial.phase=RAFT_MEMBERSHIP_STABLE;initial.old_count=3;
 initial.old_voters[0]=1;initial.old_voters[1]=2;initial.old_voters[2]=3;
 assert(!raft_membership_machine_init(&m,&initial,0));
 src=rdl_create(argv[1],&id);dst=rdl_create(argv[2],&id);assert(src && dst);
 memcpy(ev.cluster_uuid,g.cluster_uuid,16);ev.identity.node_id=49;ev.identity.system_identifier=149;ev.identity.incarnation[0]=49;
 for(unsigned i=1;i<=3;i++) {
  ev.log_index=i;ev.log_term=1;ev.request_id[0]=10+i;
  ev.kind=i==1?RNI_STAGE:(i==2?RNI_ADDRESS:RNI_ACTIVATE);
  if(i==2){strcpy(ev.hostname,"127.0.0.1");ev.port=18749;}else{ev.hostname[0]=0;ev.port=0;}
  assert(!rni_event_encode(&ev,body,sizeof body));entry(src,i,1,"OP_NODE_IDENTITY",body);committed(src,&m,i);
 }
 config(src,&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,49,learner,4,1);
 config(src,&m,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,49,join,5,1);
 config(src,&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,join,6,1);
 entry(src,7,3,"OP_NOOP","{}");committed(src,&m,7);
 assert(!rcp_build(src,&g,49,3,&bytes,&n));
 assert(!rcp_decode(bytes,n,&g,49,3,&proof));
 assert(proof.identity.node_id==49 && proof.identity.system_identifier==149 && proof.config.old_count==4);
 assert(!rcp_matches_committed(dst,&proof));copy(src,dst,1,2);assert(!rdl_commit(dst,2));
 assert(!rcp_matches_committed(dst,&proof));
 /* An uncommitted conflicting tail is neither installed nor silently erased. */
 entry(dst,3,2,"OP_NOOP","{}");assert(!rcp_matches_committed(dst,&proof));
 assert(!rdl_last_index(dst,&last) && last==3);
 assert(!rcp_allows_append(&proof,49,3,2,2,1,7,3,1,"OP_NOOP","{}"));
 assert(!rcp_allows_append(&proof,49,4,2,7,3,7,0,0,NULL,NULL));
 assert(!rcp_allows_append(&proof,1,3,2,7,3,7,0,0,NULL,NULL));
 assert(rcp_allows_append(&proof,49,3,2,7,3,7,0,0,NULL,NULL));
 assert(!rcp_allows_append(&proof,49,3,2,7,3,8,0,0,NULL,NULL));
 assert(!rcp_allows_append(&proof,49,3,2,7,3,7,8,3,"OP_NOOP","{}"));
 ev.log_index=3;ev.request_id[0]=13;assert(!rni_event_encode(&ev,body,sizeof body));
 assert(rcp_allows_append(&proof,49,3,2,2,1,7,3,1,"OP_NODE_IDENTITY",body));
 damaged=malloc(n);assert(damaged);memcpy(damaged,bytes,n);damaged[n/2]^=1;
 unchanged=proof;assert(rcp_decode(damaged,n,&g,49,3,&proof)<0 && !memcmp(&proof,&unchanged,sizeof proof));free(damaged);
 assert(rcp_decode(bytes,n,&g,49,2,&next)<0);
 assert(!rdl_truncate(dst,2));copy(src,dst,3,7);assert(!rdl_commit(dst,7));
 assert(!rcp_matches_committed(dst,&proof));
 config(src,&m,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,49,remove,8,3);
 config(src,&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,remove,9,3);
 assert(rcp_build(src,&g,49,3,&later,&nlater)<0); /* removed node has no leader proof */
 entry(src,10,4,"OP_NOOP","{}");committed(src,&m,10);
 assert(!rcp_build(src,&g,1,4,&later,&nlater));assert(!rcp_decode(later,nlater,&g,1,4,&next));
 copy(src,dst,8,10);assert(!rdl_commit(dst,10));
 assert(rcp_matches_committed(dst,&proof)<0); /* old member cannot rewind committed configuration */
 assert(!rcp_matches_committed(dst,&next));
 /* Even a CRC-valid history cannot retire a node with another request ID. */
 ev.kind=RNI_RETIRE;ev.log_index=11;ev.log_term=4;memset(ev.request_id,0,16);ev.request_id[0]=24;
 assert(!rni_event_encode(&ev,body,sizeof body));entry(dst,11,4,"OP_NODE_IDENTITY",body);assert(!rdl_commit(dst,11));
 assert(rcp_build(dst,&g,1,4,&retired,&nretired)<0);
 memcpy(ev.request_id,remove,16);assert(!rni_event_encode(&ev,body,sizeof body));
 entry(src,11,4,"OP_NODE_IDENTITY",body);committed(src,&m,11);
 assert(!rcp_build(src,&g,1,4,&retired,&nretired));
 damaged=malloc(nretired);assert(damaged);memcpy(damaged,retired,nretired);
 {
  const char needle[]="\"request_id\":\"17000000-";size_t pos;
  for(pos=0;pos+sizeof needle-1<nretired-4;pos++)
   if(!memcmp(damaged+pos,needle,sizeof needle-1))break;
  assert(pos+sizeof needle-1<nretired-4);damaged[pos+strlen("\"request_id\":\"")]='2';
  put32(damaged+nretired-4,checksum(damaged,nretired-4));
 }
 assert(rcp_decode(damaged,nretired,&g,1,4,&next)<0);
 free(damaged);free(retired);
 /* Reuse the same node number with a new identity, then remove it again.
  * The earlier retirement must be checked at its own historical boundary. */
 ev.identity.system_identifier=249;memset(ev.identity.incarnation,0,16);ev.identity.incarnation[0]=99;
 for(unsigned i=12;i<=14;i++) {
  ev.log_index=i;memset(ev.request_id,0,16);ev.request_id[0]=i+30;
  ev.kind=i==12?RNI_STAGE:(i==13?RNI_ADDRESS:RNI_ACTIVATE);
  if(i==13){strcpy(ev.hostname,"127.0.0.1");ev.port=18749;}else{ev.hostname[0]=0;ev.port=0;}
  assert(!rni_event_encode(&ev,body,sizeof body));entry(src,i,4,"OP_NODE_IDENTITY",body);committed(src,&m,i);
 }
 { unsigned char add2[16]={60},join2[16]={61},remove2[16]={62};
  config(src,&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,49,add2,15,4);
  config(src,&m,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,49,join2,16,4);
  config(src,&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,join2,17,4);
  assert(!rcp_build(src,&g,1,4,&retired,&nretired));free(retired);
  config(src,&m,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,49,remove2,18,4);
  config(src,&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,remove2,19,4);
  ev.kind=RNI_RETIRE;ev.log_index=20;memcpy(ev.request_id,remove2,16);
  assert(!rni_event_encode(&ev,body,sizeof body));entry(src,20,4,"OP_NODE_IDENTITY",body);committed(src,&m,20);
  assert(!rcp_build(src,&g,1,4,&retired,&nretired));free(retired);
 }
 rcp_release(&proof);rcp_release(&next);free(bytes);free(later);rdl_close(src);rdl_close(dst);return 0;
}
'''
with tempfile.TemporaryDirectory() as directory:
    p = Path(directory)
    (p/'source').mkdir(); (p/'target').mkdir()
    (p/'case.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),
                    *[str(root/'src'/name) for name in ('raft_control_prefix.c','raft_node_identity.c',
                      'raft_membership.c','raft_membership_replay.c','raft_control_membership.c','raft_durable_log.c')],
                    '-o',str(p/'case')],check=True)
    subprocess.run([str(p/'case'),str(p/'source'/'log'),str(p/'target'/'log')],check=True)
    print('PASS real RDL prefix evidence: late identity, promoted leader, exact entry bound, uncommitted tail, wrong term/CRC, stale prefix, retirement request and node ID reuse; no network claim')
