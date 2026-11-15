#!/usr/bin/env python3
"""Replay a full committed RLE1/RDL node-identity prefix in a temp directory.

No PostgreSQL/peer wiring is exercised and this is not quorum evidence.
"""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_consensus.c').read_text()
def extract(name,ret):
    m=re.search(r'static '+ret+r'\s+'+name+r'\([^)]*\)\s*\{.*?\n\}',s,re.S)
    assert m,name
    return m.group(0)
from descriptor_fixture import include_descriptor_parser
extract = include_descriptor_parser(extract, s)
c=r'''
#include "raft_node_identity.h"
#include "raft_node_identity_rdl.h"
#include "raft_durable_log.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <errno.h>
typedef uint32_t uint32;typedef uint64_t uint64;typedef int64_t int64;
#define PG_INT64_MAX INT64_MAX
#define RAFT_JOURNAL_ENTRY_HEADER 16
#define RAFT_OP_LEN 32
#define RAFT_PAYLOAD_MAX 768
#define RAFT_OP_PARWAL "OP_PARWAL"
#define palloc(n) malloc(n)
typedef struct {int64 index,term;char op_type[32],payload[768];} RaftLogEntry;
''' + extract('data_entry_size_matches_hex','bool') + '\n' + extract('raft_journal_get32','uint32') + '\n' + extract('raft_journal_decode','bool') + r'''
static void put32(unsigned char *p,uint32 x){for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
static void append(RaftDurableLog *log,uint64 index,uint64 term,const char *op,const char *payload) {
    unsigned char r[1024]={0};size_t opn=strlen(op),n=strlen(payload);
    assert(16+opn+n<=sizeof r);memcpy(r,"RLE1",4);put32(r+4,(uint32)opn);put32(r+8,(uint32)n);
    memcpy(r+16,op,opn);memcpy(r+16+opn,payload,n);assert(!rdl_append(log,index,term,r,16+opn+n));
}
static void inspect(RaftDurableLog *log,const RniGenesis *genesis,const RniNodeIdentity *node,int active) {
    RniNodeLedger *l=calloc(1,sizeof *l);RniLedgerReplay replay;RaftLogEntry e;
    uint64_t commit,i,term;const void *bytes;size_t len;assert(l);
    assert(!rdl_commit_index(log,&commit));assert(!rni_replay_begin(&replay,l,genesis,0,commit));
    for(i=1;i<=commit;i++) {
        assert(!rdl_get(log,i,&term,&bytes,&len));assert(raft_journal_decode(i,term,bytes,len,&e,NULL));
        assert(!rni_replay_entry(&replay,i,term,e.op_type,e.payload));
    }
    assert(!rni_replay_finish(&replay));assert(rni_ledger_active(l,node)==active);free(l);
}
int main(int argc,char **argv) {
    RdlIdentity id={0};RaftDurableLog *log;RniGenesis g={0},readback;RniNodeEvent event={0};
    uint32 voters[1]={1};uint64_t found;char p[512],stage[512],path[1024];assert(argc==2);
    id.cluster_uuid[0]=9;id.generation=1;memcpy(g.cluster_uuid,id.cluster_uuid,16);
    g.count=1;g.voters[0].node_id=1;g.voters[0].system_identifier=1001;g.voters[0].incarnation[0]=1;
    assert(!rni_genesis_create_file(argv[1],&g));assert(!rni_genesis_read_file(argv[1],&readback));
    assert(!rni_genesis_check_bootstrap(&readback,id.cluster_uuid,voters,1));
    assert(snprintf(path,sizeof path,"%s/control-rdl",argv[1])>0);
    log=rdl_create(path,&id);assert(log);append(log,1,1,"OP_NOOP","{}");
    memcpy(event.cluster_uuid,g.cluster_uuid,16);event.identity.node_id=2;event.identity.system_identifier=1002;
    event.identity.incarnation[0]=2;event.request_id[0]=3;event.kind=RNI_STAGE;event.log_index=2;event.log_term=1;
    assert(!rni_event_encode(&event,p,sizeof p));strcpy(stage,p);
    assert(!rni_management_validate_append(log,&g,2,1,p));
    assert(rni_management_request_lookup(log,p,&found)==0 && found==0);
    append(log,2,1,"OP_NODE_IDENTITY",p);
    assert(rni_management_request_lookup(log,p,&found)==2 && found==2);
    assert(rni_management_validate_append(log,&g,3,1,p)<0); /* pending reservation */
    assert(!rdl_commit(log,2));
    assert(rni_management_request_lookup(log,p,&found)==1 && found==2);
    event.identity.node_id=9;assert(!rni_event_encode(&event,p,sizeof p));
    assert(rni_management_request_lookup(log,p,&found)<0); /* UUID reused */
    event.identity.node_id=2;
    event.kind=RNI_ACTIVATE;event.request_id[0]=4;event.log_index=3;
    assert(!rni_event_encode(&event,p,sizeof p));
    assert(rni_management_validate_append(log,&g,3,1,p)<0); /* missing durable address */
    event.kind=RNI_ADDRESS;event.request_id[0]=5;strcpy(event.hostname,"edge51-lab");event.port=18751;
    assert(!rni_event_encode(&event,p,sizeof p));
    assert(!rni_management_validate_append(log,&g,3,1,p));
    append(log,3,1,"OP_NODE_IDENTITY",p);
    assert(rni_management_request_lookup(log,p,&found)==2 && found==3);
    assert(!rdl_commit(log,3));rdl_close(log);log=rdl_open(path,&id,3);assert(log);
    assert(rni_management_request_lookup(log,p,&found)==1 && found==3);
    inspect(log,&g,&event.identity,0); /* address cannot activate */
    event.port=18752;assert(!rni_event_encode(&event,p,sizeof p));
    assert(rni_management_request_lookup(log,p,&found)<0);
    event.request_id[0]=6;assert(!rni_event_encode(&event,p,sizeof p));
    assert(rni_management_validate_append(log,&g,4,1,p)<0); /* no implicit address replacement */
    event.kind=RNI_ACTIVATE;event.request_id[0]=7;event.log_index=4;
    assert(!rni_event_encode(&event,p,sizeof p));
    assert(!rni_management_validate_append(log,&g,4,1,p));
    assert(rni_management_request_lookup(log,p,&found)==0);
    append(log,4,1,"OP_NODE_IDENTITY",p);
    assert(rni_management_request_lookup(log,p,&found)==2 && found==4);rdl_close(log);
    log=rdl_open(path,&id,3);assert(log);inspect(log,&g,&event.identity,0); /* pending activate ignored */
    assert(!rdl_commit(log,4));rdl_close(log);log=rdl_open(path,&id,4);assert(log);
    inspect(log,&g,&event.identity,1);assert(rni_management_request_lookup(log,p,&found)==1 && found==4);assert(rdl_truncate(log,3)<0);
    event.kind=RNI_ADDRESS;event.request_id[0]=8;event.log_index=5;
    assert(!rni_event_encode(&event,p,sizeof p));
    assert(rni_management_validate_append(log,&g,5,1,p)<0); /* ACTIVE dynamic cannot rebind */
    event.identity=g.voters[0];event.port=18751;
    assert(!rni_event_encode(&event,p,sizeof p));
    assert(rni_management_validate_append(log,&g,5,1,p)<0); /* genesis cannot steal another address */
    strcpy(event.hostname,"genesis-one");event.port=18732;event.identity.incarnation[0]=99;
    assert(!rni_event_encode(&event,p,sizeof p));
    assert(rni_management_validate_append(log,&g,5,1,p)<0); /* exact certified incarnation required */
    event.identity=g.voters[0];assert(!rni_event_encode(&event,p,sizeof p));
    assert(!rni_management_validate_append(log,&g,5,1,p));
    append(log,5,1,"OP_NODE_IDENTITY",p);assert(rni_management_request_lookup(log,p,&found)==2 && found==5);
    assert(!rdl_commit(log,5));rdl_close(log);log=rdl_open(path,&id,5);assert(log);
    inspect(log,&g,&event.identity,1); /* address does not change identity/voting membership */
    assert(rni_management_request_lookup(log,p,&found)==1 && found==5);
    event.request_id[0]=9;event.port=18733;event.log_index=6;
    assert(!rni_event_encode(&event,p,sizeof p));
    assert(rni_management_validate_append(log,&g,6,1,p)<0); /* genesis cannot rebind either */
    rdl_close(log);
    return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'test.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),
                    str(p/'test.c'),str(root/'src/raft_node_identity.c'),str(root/'src/raft_node_identity_rdl.c'),str(root/'src/raft_durable_log.c'),
                    str(root/'src/raft_membership.c'),str(root/'src/raft_membership_replay.c'),str(root/'src/raft_control_membership.c'),
                    '-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test'),str(p)],check=True)
    print('node identity recovered only from committed full RLE1/RDL prefix')
