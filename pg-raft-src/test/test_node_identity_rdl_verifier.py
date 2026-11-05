#!/usr/bin/env python3
"""Recovery verifier over real RDL, no PostgreSQL or remote quorum assumed."""
from pathlib import Path
import subprocess,tempfile
root=Path(__file__).resolve().parents[1]
c=r'''
#include "raft_node_identity_rdl.h"
#include "raft_membership_replay.h"
#include "raft_control_membership.h"
#include <assert.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
static void put32(unsigned char *p,uint32_t x){for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
static void append(RaftDurableLog *log,const RniNodeEvent *event) {
    unsigned char r[1024]={0};char payload[512];size_t n;const char *op="OP_NODE_IDENTITY";size_t opn=strlen(op);
    assert(!rni_event_encode(event,payload,sizeof payload));n=strlen(payload);
    memcpy(r,"RLE1",4);put32(r+4,(uint32_t)opn);put32(r+8,(uint32_t)n);
    memcpy(r+16,op,opn);memcpy(r+16+opn,payload,n);
    assert(!rdl_append(log,event->log_index,event->log_term,r,16+opn+n));
}
int main(int argc,char **argv) {
    RniGenesis g={0};RdlIdentity id={0};RniNodeIdentity original,replaced,unknown;RniNodeEvent event={0};
    RaftDurableLog *log;RniNodeLedger *out=malloc(sizeof *out),*before=malloc(sizeof *out);
    uint32_t voters[3]={1,2,3},bad_voters[3]={1,2,4};uint64_t commit=99,last=99;int active=99,fd;char byte;
    assert(argc==2 && out && before);g.cluster_uuid[0]=9;g.count=3;
    g.voters[0].node_id=1;g.voters[0].system_identifier=1001;g.voters[0].incarnation[0]=1;
    for(int k=1;k<3;k++){g.voters[k].node_id=k+1;g.voters[k].system_identifier=1001+k;g.voters[k].incarnation[0]=k+1;}
    original=g.voters[0];replaced=original;replaced.system_identifier=9001;replaced.incarnation[0]=99;
    memcpy(id.cluster_uuid,g.cluster_uuid,16);id.generation=1;
    log=rdl_create(argv[1],&id);assert(log);rdl_close(log);
    assert(!rni_ledger_recover_rdl(argv[1],&id,&g,voters,3,&original,0,out,&commit,&last,&active));
    assert(!commit && !last && active==RNI_ACTIVE);
    unknown=original;unknown.node_id=4;unknown.system_identifier=1004;unknown.incarnation[0]=4;
    assert(!rni_ledger_recover_rdl(argv[1],&id,&g,voters,3,&unknown,0,out,&commit,&last,&active) && active==0);
    memset(out,0x5a,sizeof *out);*before=*out;commit=last=99;active=99;
    assert(rni_ledger_recover_rdl(argv[1],&id,&g,voters,3,&replaced,0,out,&commit,&last,&active)<0);
    assert(!memcmp(out,before,sizeof *out) && commit==99 && last==99 && active==99); /* reused voter ID */
    assert(rni_ledger_recover_rdl(argv[1],&id,&g,bad_voters,3,&original,0,out,&commit,&last,&active)<0);
    log=rdl_open(argv[1],&id,0);assert(log);
    memcpy(event.cluster_uuid,g.cluster_uuid,16);event.identity=original;event.kind=RNI_RETIRE;

    event.log_index=1;event.log_term=1;event.request_id[0]=1;
    {char payload[512];assert(!rni_event_encode(&event,payload,sizeof(payload)));
     assert(rni_management_validate_append(log,&g,1,1,payload)<0);} /* still a voter */
    /* The same immutable genesis now authorizes actual REMOVE_JOINT/FINAL. */
    {RaftMembershipConfig genesis={0},cfg;RaftMembershipMachine machine;
     char payload[768];unsigned char raw[1024];size_t size;
     memcpy(genesis.identity.cluster_uuid,g.cluster_uuid,16);genesis.identity.group_generation=1;
     genesis.phase=RAFT_MEMBERSHIP_STABLE;genesis.old_count=3;
     for(int k=0;k<3;k++)genesis.old_voters[k]=k+1;
     assert(!raft_membership_machine_init(&machine,&genesis,0));
     for(int index=1;index<=2;index++){
      RaftMembershipEvent kind=index==1?RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT:RAFT_MEMBERSHIP_EVENT_FINAL;
      uint32_t target=index==1?1:0;
      assert(!raft_control_build_change(&machine,kind,target,event.request_id,index,1,&cfg));
      assert(!raft_membership_record_encode(kind,target,&cfg,payload,sizeof(payload)));
      size=strlen(payload);memset(raw,0,sizeof(raw));memcpy(raw,"RLE1",4);put32(raw+4,9);put32(raw+8,size);
      memcpy(raw+16,"OP_CONFIG",9);memcpy(raw+25,payload,size);assert(!rdl_append(log,index,1,raw,25+size));
      assert(!raft_membership_machine_append(&machine,kind,target,&cfg));
      if(index==2){char retirement[512];event.log_index=3;assert(!rni_event_encode(&event,retirement,sizeof(retirement)));
       assert(rni_management_validate_append(log,&g,3,1,retirement)<0);} /* FINAL not committed */
      assert(!rdl_commit(log,index));assert(!raft_membership_machine_commit(&machine,index,index));
     }
     event.log_index=3;assert(!rni_event_encode(&event,payload,sizeof(payload)));
     assert(!rni_management_validate_append(log,&g,3,1,payload));
     event.request_id[0]=99;assert(!rni_event_encode(&event,payload,sizeof(payload)));
     assert(rni_management_validate_append(log,&g,3,1,payload)<0);event.request_id[0]=1;
    }
    append(log,&event);assert(!rdl_commit(log,3));rdl_close(log);
    assert(!rni_ledger_recover_rdl(argv[1],&id,&g,voters,3,&original,3,out,&commit,&last,&active) && active==RNI_RETIRED);
    log=rdl_open(argv[1],&id,3);assert(log);
    event.identity=replaced;event.kind=RNI_STAGE;event.log_index=4;event.request_id[0]=2;append(log,&event);
    assert(!rdl_commit(log,4));event.kind=RNI_ADDRESS;event.log_index=5;event.request_id[0]=3;
    strcpy(event.hostname,"replacement-one");event.port=18799;append(log,&event);assert(!rdl_commit(log,5));
    event.kind=RNI_ACTIVATE;event.log_index=6;event.request_id[0]=4;append(log,&event);rdl_close(log);
    assert(!rni_ledger_recover_rdl(argv[1],&id,&g,voters,3,&replaced,4,out,&commit,&last,&active));
    assert(commit==5 && last==6 && active==RNI_STAGING); /* pending activation ignored */
    log=rdl_open(argv[1],&id,5);assert(log);assert(!rdl_commit(log,6));rdl_close(log);
    assert(!rni_ledger_recover_rdl(argv[1],&id,&g,voters,3,&replaced,6,out,&commit,&last,&active));
    assert(commit==6 && active==RNI_ACTIVE);
    assert(rni_ledger_recover_rdl(argv[1],&id,&g,voters,3,&original,6,out,&commit,&last,&active)<0);
    fd=open(argv[1],O_RDWR);assert(fd>=0);assert(lseek(fd,60,SEEK_SET)==60);assert(read(fd,&byte,1)==1);
    byte^=1;assert(lseek(fd,60,SEEK_SET)==60 && write(fd,&byte,1)==1 && !close(fd));
    *before=*out;commit=last=99;active=99;
    assert(rni_ledger_recover_rdl(argv[1],&id,&g,voters,3,&replaced,3,out,&commit,&last,&active)<0);
    assert(!memcmp(out,before,sizeof *out) && commit==99 && last==99 && active==99);
    free(before);free(out);return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'test.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),
                    str(p/'test.c'),str(root/'src/raft_node_identity.c'),str(root/'src/raft_node_identity_rdl.c'),
                    str(root/'src/raft_durable_log.c'),
                    str(root/'src/raft_membership.c'),str(root/'src/raft_membership_replay.c'),str(root/'src/raft_control_membership.c'),'-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test'),str(p/'journal')],check=True)
    print('RDL identity verifier fences reinitialized voter until committed replacement activation')
