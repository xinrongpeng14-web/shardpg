#!/usr/bin/env python3
"""Recovery verifier over real RDL, no PostgreSQL or remote quorum assumed."""
from pathlib import Path
import subprocess,tempfile
root=Path(__file__).resolve().parents[1]
c=r'''
#include "raft_node_identity_rdl.h"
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
    uint32_t voters[1]={1},bad_voters[1]={2};uint64_t commit=99,last=99;int active=99,fd;char byte;
    assert(argc==2 && out && before);g.cluster_uuid[0]=9;g.count=1;
    g.voters[0].node_id=1;g.voters[0].system_identifier=1001;g.voters[0].incarnation[0]=1;
    original=g.voters[0];replaced=original;replaced.system_identifier=9001;replaced.incarnation[0]=2;
    memcpy(id.cluster_uuid,g.cluster_uuid,16);id.generation=1;
    log=rdl_create(argv[1],&id);assert(log);rdl_close(log);
    assert(!rni_ledger_recover_rdl(argv[1],&id,&g,voters,1,&original,0,out,&commit,&last,&active));
    assert(!commit && !last && active==RNI_ACTIVE);
    unknown=original;unknown.node_id=2;unknown.system_identifier=1002;unknown.incarnation[0]=3;
    assert(!rni_ledger_recover_rdl(argv[1],&id,&g,voters,1,&unknown,0,out,&commit,&last,&active) && active==0);
    memset(out,0x5a,sizeof *out);*before=*out;commit=last=99;active=99;
    assert(rni_ledger_recover_rdl(argv[1],&id,&g,voters,1,&replaced,0,out,&commit,&last,&active)<0);
    assert(!memcmp(out,before,sizeof *out) && commit==99 && last==99 && active==99); /* reused voter ID */
    assert(rni_ledger_recover_rdl(argv[1],&id,&g,bad_voters,1,&original,0,out,&commit,&last,&active)<0);
    log=rdl_open(argv[1],&id,0);assert(log);
    memcpy(event.cluster_uuid,g.cluster_uuid,16);event.identity=original;event.kind=RNI_RETIRE;
    event.log_index=1;event.log_term=1;event.request_id[0]=1;append(log,&event);
    assert(!rdl_commit(log,1));rdl_close(log);
    assert(!rni_ledger_recover_rdl(argv[1],&id,&g,voters,1,&original,1,out,&commit,&last,&active) && active==RNI_RETIRED);
    log=rdl_open(argv[1],&id,1);assert(log);
    event.identity=replaced;event.kind=RNI_STAGE;event.log_index=2;event.request_id[0]=2;append(log,&event);
    assert(!rdl_commit(log,2));event.kind=RNI_ACTIVATE;event.log_index=3;event.request_id[0]=3;append(log,&event);rdl_close(log);
    assert(!rni_ledger_recover_rdl(argv[1],&id,&g,voters,1,&replaced,2,out,&commit,&last,&active));
    assert(commit==2 && last==3 && active==RNI_STAGING); /* uncommitted activation ignored */
    log=rdl_open(argv[1],&id,2);assert(log);assert(!rdl_commit(log,3));rdl_close(log);
    assert(!rni_ledger_recover_rdl(argv[1],&id,&g,voters,1,&replaced,3,out,&commit,&last,&active));
    assert(commit==3 && active==RNI_ACTIVE);
    assert(rni_ledger_recover_rdl(argv[1],&id,&g,voters,1,&original,3,out,&commit,&last,&active)<0);
    fd=open(argv[1],O_RDWR);assert(fd>=0);assert(lseek(fd,60,SEEK_SET)==60);assert(read(fd,&byte,1)==1);
    byte^=1;assert(lseek(fd,60,SEEK_SET)==60 && write(fd,&byte,1)==1 && !close(fd));
    *before=*out;commit=last=99;active=99;
    assert(rni_ledger_recover_rdl(argv[1],&id,&g,voters,1,&replaced,3,out,&commit,&last,&active)<0);
    assert(!memcmp(out,before,sizeof *out) && commit==99 && last==99 && active==99);
    free(before);free(out);return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'test.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),
                    str(p/'test.c'),str(root/'src/raft_node_identity.c'),str(root/'src/raft_node_identity_rdl.c'),
                    str(root/'src/raft_durable_log.c'),'-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test'),str(p/'journal')],check=True)
    print('RDL identity verifier fences reinitialized voter until committed replacement activation')
