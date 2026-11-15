#!/usr/bin/env python3
"""RETIRE request is tied to the target's most recent membership change."""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
c = r'''
#include "raft_control_prefix.h"
#include "raft_control_membership.h"
#include "raft_node_identity_rdl.h"
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>

static void put32(unsigned char *p,uint32_t n){for(unsigned i=0;i<4;i++)p[i]=(unsigned char)(n>>(8*i));}
static void entry(RaftDurableLog *log,uint64_t i,const char *op,const char *body) {
 unsigned char raw[1024]={0};size_t a=strlen(op),b=strlen(body);assert(16+a+b<=sizeof raw);
 memcpy(raw,"RLE1",4);put32(raw+4,a);put32(raw+8,b);memcpy(raw+16,op,a);memcpy(raw+16+a,body,b);
 assert(!rdl_append(log,i,1,raw,16+a+b));
}
static void config(RaftDurableLog *log,RaftMembershipMachine *m,RaftMembershipEvent event,
                   uint32_t node,const unsigned char req[16],uint64_t i) {
 RaftMembershipConfig cfg;char body[768];
 assert(!raft_control_build_change(m,event,node,req,i,1,&cfg));
 assert(!raft_membership_record_encode(event,node,&cfg,body,sizeof body));
 entry(log,i,"OP_CONFIG",body);assert(!raft_membership_machine_append(m,event,node,&cfg));
 assert(!rdl_commit(log,i));assert(!raft_membership_machine_commit(m,i,i));
}
static void run(const char *path,int stale,int unrelated) {
 RniGenesis g={0};RniNodeEvent ev={0};RdlIdentity id={0};RaftDurableLog *log;
 RaftMembershipConfig initial={0};RaftMembershipMachine m;
 RniNodeLedger *ledger=malloc(sizeof(*ledger));unsigned char *prefix=NULL;
 size_t len=0;uint64_t commit,last;int state,append_rc,prefix_rc,recovery_rc;char body[768];
 const uint32_t voters[3]={1,2,3};
 unsigned char remove_a[16]={10},add[16]={11},promote[16]={12},remove_c[16]={13},remove_other[16]={14};
 assert(ledger);g.cluster_uuid[0]=9;g.count=3;
 for(unsigned i=0;i<3;i++){g.voters[i].node_id=i+1;g.voters[i].system_identifier=100+i;g.voters[i].incarnation[0]=i+1;}
 memcpy(id.cluster_uuid,g.cluster_uuid,16);id.generation=1;
 memcpy(initial.identity.cluster_uuid,g.cluster_uuid,16);initial.identity.group_generation=1;
 initial.phase=RAFT_MEMBERSHIP_STABLE;initial.old_count=3;memcpy(initial.old_voters,voters,sizeof voters);
 assert(!raft_membership_machine_init(&m,&initial,0));log=rdl_create(path,&id);assert(log);
 config(log,&m,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,3,remove_a,1);
 config(log,&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,remove_a,2);
 config(log,&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,3,add,3);
 config(log,&m,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,3,promote,4);
 config(log,&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,promote,5);
 config(log,&m,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,3,remove_c,6);
 config(log,&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,remove_c,7);
 if(unrelated){config(log,&m,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,2,remove_other,8);
  config(log,&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,remove_other,9);}
 memcpy(ev.cluster_uuid,g.cluster_uuid,16);ev.identity=g.voters[2];ev.kind=RNI_RETIRE;
 ev.log_index=unrelated?10:8;ev.log_term=1;memcpy(ev.request_id,stale?remove_a:remove_c,16);
 assert(!rni_event_encode(&ev,body,sizeof body));
 append_rc=rni_management_validate_append(log,&g,ev.log_index,1,body);
 /* Feed a malformed historical journal directly so both admission and recovery
  * independently reject it even if a previous writer accepted the old request. */
 entry(log,ev.log_index,"OP_NODE_IDENTITY",body);assert(!rdl_commit(log,ev.log_index));
 prefix_rc=rcp_build(log,&g,1,1,&prefix,&len);free(prefix);
 rdl_close(log);
 recovery_rc=rni_ledger_recover_rdl(path,&id,&g,voters,3,&g.voters[2],ev.log_index,ledger,&commit,&last,&state);
 printf("%s: append=%d prefix=%d recovery=%d\n",stale?"stale":"current",append_rc,prefix_rc,recovery_rc);fflush(stdout);
 if(stale)assert(append_rc<0 && prefix_rc<0 && recovery_rc<0);
 else assert(!append_rc && !prefix_rc && !recovery_rc && state==RNI_RETIRED);
 free(ledger);
}
int main(int argc,char **argv){assert(argc==4);run(argv[1],1,0);run(argv[2],0,0);run(argv[3],0,1);return 0;}
'''
with tempfile.TemporaryDirectory() as directory:
    p = Path(directory)
    for name in ('stale', 'current', 'unrelated'):
        (p / name).mkdir()
    (p / 'case.c').write_text(c)
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror',
                    '-I' + str(root / 'include'), str(p / 'case.c'),
                    *[str(root / 'src' / name) for name in
                      ('raft_control_prefix.c', 'raft_node_identity.c', 'raft_node_identity_rdl.c',
                       'raft_membership.c', 'raft_membership_replay.c',
                       'raft_control_membership.c', 'raft_durable_log.c')],
                    '-o', str(p / 'case')], check=True)
    subprocess.run([str(p / 'case'), str(p / 'stale' / 'log'), str(p / 'current' / 'log'),
                    str(p / 'unrelated' / 'log')], check=True)
    print('PASS: stale retirement rejected by append, control proof and restart; current removal accepted')
