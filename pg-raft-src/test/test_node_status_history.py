#!/usr/bin/env python3
"""Check the real control RDL identity prefix before a committed status.

This does not exercise PostgreSQL apply, a distributed quorum, or snapshot
installation. In particular the verified history does not identify the
origin of a legacy status after the same node number has been reused.
"""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
program = r'''
#include "raft_node_identity_rdl.h"
#include "raft_membership_replay.h"
#include "raft_control_membership.h"
#include <assert.h>
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

static void put32(unsigned char *p,uint32_t x){for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
static void append(RaftDurableLog *log,uint64_t i,uint64_t t,const char *op,const char *payload){
 unsigned char raw[1024]={0};size_t a=strlen(op),b=strlen(payload);
 assert(16+a+b<=sizeof raw);memcpy(raw,"RLE1",4);put32(raw+4,(uint32_t)a);put32(raw+8,(uint32_t)b);
 memcpy(raw+16,op,a);memcpy(raw+16+a,payload,b);assert(!rdl_append(log,i,t,raw,16+a+b));
}
static void identity(RaftDurableLog *log,const RniGenesis *g,RniNodeEvent *e){
 char payload[768];assert(!rni_event_encode(e,payload,sizeof payload));
 assert(!rni_management_validate_append(log,g,e->log_index,e->log_term,payload));
 append(log,e->log_index,e->log_term,"OP_NODE_IDENTITY",payload);assert(!rdl_commit(log,e->log_index));
}
static void failed_untouched(RaftDurableLog *log,const RniGenesis *g,uint64_t i,uint64_t t,
                             const char *payload,RniNodeLedger *out,RniNodeLedger *before){
 memset(out,0x5a,sizeof *out);memcpy(before,out,sizeof *out);
 assert(rni_ledger_before_status(log,g,i,t,payload,out)<0);
 assert(!memcmp(out,before,sizeof *out));
}
int main(int argc,char **argv){
 const char *active="{\"node_id\":1,\"status\":\"active\"}";
 const char *down="{\"node_id\":1,\"status\":\"down\"}";
 RniGenesis g={0};RdlIdentity id={0};RniNodeIdentity node,replacement,observed;
 RniNodeLedger *out=malloc(sizeof *out),*before=malloc(sizeof *before);
 RniNodeEvent event={0};RaftDurableLog *log;char path[1024],badpath[1024],payload[768];
 RaftMembershipConfig genesis={0},cfg;RaftMembershipMachine machine;
 assert(argc==2 && out && before);g.cluster_uuid[0]=9;g.count=3;
 for(int k=0;k<3;k++){g.voters[k].node_id=k+1;g.voters[k].system_identifier=1001+k;g.voters[k].incarnation[0]=k+1;}
 node=g.voters[0];replacement=node;replacement.system_identifier=9001;replacement.incarnation[0]=99;
 memcpy(id.cluster_uuid,g.cluster_uuid,16);id.generation=1;
 assert(snprintf(path,sizeof path,"%s/main",argv[1])>0);log=rdl_create(path,&id);assert(log);
 append(log,1,1,"OP_NODE_STATUS",active);
 failed_untouched(log,&g,1,1,active,out,before); /* uncommitted is not evidence */
 assert(!rdl_commit(log,1));
 failed_untouched(log,&g,0,1,active,out,before);
 failed_untouched(log,&g,1,0,active,out,before);
 failed_untouched(log,&g,1,1,NULL,out,before);
 assert(!rni_ledger_before_status(log,&g,1,1,active,out));
 assert(rni_ledger_lookup(out,1,&observed)==RNI_ACTIVE && observed.system_identifier==1001);
 failed_untouched(log,&g,1,2,active,out,before);
 failed_untouched(log,&g,1,1,down,out,before);
 failed_untouched(log,&g,2,1,active,out,before);
 append(log,2,1,"OP_NODE_STATUS",down);assert(!rdl_commit(log,2));
 assert(!rni_ledger_before_status(log,&g,2,1,down,out));
 assert(rni_ledger_lookup(out,1,&observed)==RNI_ACTIVE); /* active down must not be dropped */
 memcpy(genesis.identity.cluster_uuid,g.cluster_uuid,16);genesis.identity.group_generation=1;
 genesis.phase=RAFT_MEMBERSHIP_STABLE;genesis.old_count=3;
 for(int k=0;k<3;k++)genesis.old_voters[k]=k+1;
 assert(!raft_membership_machine_init(&machine,&genesis,0));
 memcpy(event.cluster_uuid,g.cluster_uuid,16);event.identity=node;event.kind=RNI_RETIRE;
 event.request_id[0]=7;event.log_term=1;
 for(uint64_t i=3;i<=4;i++){
  RaftMembershipEvent kind=i==3?RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT:RAFT_MEMBERSHIP_EVENT_FINAL;
  uint32_t target=i==3?1:0;
  assert(!raft_control_build_change(&machine,kind,target,event.request_id,i,1,&cfg));
  assert(!raft_membership_record_encode(kind,target,&cfg,payload,sizeof payload));
  append(log,i,1,"OP_CONFIG",payload);assert(!rdl_commit(log,i));
  assert(!raft_membership_machine_append(&machine,kind,target,&cfg));
  assert(!raft_membership_machine_commit(&machine,i,i));
 }
 event.log_index=5;identity(log,&g,&event);
 append(log,6,1,"OP_NODE_STATUS",active);assert(!rdl_commit(log,6));
 assert(!rni_ledger_before_status(log,&g,6,1,active,out));
 assert(rni_ledger_lookup(out,1,&observed)==RNI_RETIRED && observed.system_identifier==1001);
 failed_untouched(log,&g,5,1,active,out,before); /* wrong operation at index */
 event.identity=replacement;event.kind=RNI_STAGE;event.log_index=7;event.request_id[0]=8;
 identity(log,&g,&event);
 event.kind=RNI_ADDRESS;event.log_index=8;event.request_id[0]=9;
 strcpy(event.hostname,"replacement-one");event.port=18799;identity(log,&g,&event);
 event.kind=RNI_ACTIVATE;event.log_index=9;event.request_id[0]=10;identity(log,&g,&event);
 append(log,10,1,"OP_NODE_STATUS",active);assert(!rdl_commit(log,10));
 assert(!rni_ledger_before_status(log,&g,10,1,active,out));
 assert(rni_ledger_lookup(out,1,&observed)==RNI_ACTIVE && observed.system_identifier==9001);
 /* Same bare payload after reuse cannot be attributed to either incarnation. */
 rdl_close(log);log=rdl_open(path,&id,10);assert(log);
 assert(!rni_ledger_before_status(log,&g,6,1,active,out));
 assert(rni_ledger_lookup(out,1,&observed)==RNI_RETIRED);
 assert(!rdl_snapshot(log,4,1,"{}",2,1));
 failed_untouched(log,&g,6,1,active,out,before); /* compacted prefix unsupported */
 rdl_close(log);

 /* A syntactically valid RETIRE without the committed CONFIG proof must not
  * let the helper publish a seemingly retired historical identity. */
 assert(snprintf(badpath,sizeof badpath,"%s/bad-retire",argv[1])>0);
 assert(!mkdir(badpath,0700));
 assert(snprintf(badpath,sizeof badpath,"%s/bad-retire/journal",argv[1])>0);
 log=rdl_create(badpath,&id);assert(log);
 event.identity=node;event.kind=RNI_RETIRE;event.log_index=1;event.log_term=1;event.request_id[0]=11;
 assert(!rni_event_encode(&event,payload,sizeof payload));
 append(log,1,1,"OP_NODE_IDENTITY",payload);assert(!rdl_commit(log,1));
 append(log,2,1,"OP_NODE_STATUS",active);assert(!rdl_commit(log,2));
 failed_untouched(log,&g,2,1,active,out,before);
 rdl_close(log);

 /* A valid RDL envelope can contain an invalid control descriptor. It is
  * not silently skipped when constructing the preceding identity history. */
 assert(snprintf(badpath,sizeof badpath,"%s/bad-record",argv[1])>0);
 assert(!mkdir(badpath,0700));
 assert(snprintf(badpath,sizeof badpath,"%s/bad-record/journal",argv[1])>0);
 log=rdl_create(badpath,&id);assert(log);
 assert(!rdl_append(log,1,1,"bad",3));assert(!rdl_commit(log,1));
 append(log,2,1,"OP_NODE_STATUS",active);assert(!rdl_commit(log,2));
 failed_untouched(log,&g,2,1,active,out,before);
 rdl_close(log);free(before);free(out);return 0;
}
'''

with tempfile.TemporaryDirectory(prefix='node-status-history-') as directory:
    path = Path(directory)
    (path / 'test.c').write_text(program)
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror',
                    '-I' + str(root / 'include'), str(path / 'test.c'),
                    str(root / 'src/raft_node_identity.c'), str(root / 'src/raft_node_identity_rdl.c'),
                    str(root / 'src/raft_durable_log.c'), str(root / 'src/raft_membership.c'),
                    str(root / 'src/raft_membership_replay.c'), str(root / 'src/raft_control_membership.c'),
                    '-o', str(path / 'test')], check=True)
    subprocess.run([str(path / 'test'), str(path)], check=True)
print('committed control RDL identity history before exact status verified')
