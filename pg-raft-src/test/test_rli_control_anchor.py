#!/usr/bin/env python3
"""Exercise deterministic control-anchor replay with real RDL, not quorum authorization."""
from pathlib import Path
import subprocess
import tempfile
root = Path(__file__).resolve().parents[1]
c = r'''
#include "raft_node_identity.h"
#include "raft_node_identity_rdl.h"
#include "raft_durable_log.h"
#include <assert.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
static void p32(unsigned char *p,uint32_t x){for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
static void append(RaftDurableLog *l,uint64_t i,const char *op,const char *s) {
 unsigned char b[1024]={0};size_t a=strlen(op),n=strlen(s);assert(16+a+n<=sizeof b);
 memcpy(b,"RLE1",4);p32(b+4,a);p32(b+8,n);memcpy(b+16,op,a);memcpy(b+16+a,s,n);
 assert(!rdl_append(l,i,1,b,16+a+n));
}
int main(int argc,char **argv){
 RdlIdentity id={0}; RniGenesis g={0}; RaftDurableLog *l;
 RniNodeLedger *ledger=calloc(1,sizeof *ledger); RniRliAnchorEvent e={0};RniNodeEvent node={0};
 uint32_t voter=1;uint64_t found,committed,last;char path[1024],initial[768],next[768],bad[768];
 assert(argc==2 && ledger);id.cluster_uuid[0]=5;id.generation=1;memcpy(g.cluster_uuid,id.cluster_uuid,16);
 g.count=1;g.voters[0].node_id=1;g.voters[0].system_identifier=101;g.voters[0].incarnation[0]=7;
 snprintf(path,sizeof path,"%s/control",argv[1]);l=rdl_create(path,&id);assert(l);
 append(l,1,"OP_NOOP","{}");assert(!rdl_commit(l,1));
 memcpy(e.cluster_uuid,g.cluster_uuid,16);e.identity=g.voters[0];e.request_id[0]=11;
 e.log_index=2;e.log_term=1;e.sha256[0]=17;e.previous_sha256[0]=17;
 assert(!rni_rli_anchor_encode(&e,initial,sizeof initial));
 assert(rni_rli_anchor_validate_append(l,&g,2,1,initial)<0);
 assert(!rdl_enable_capabilities(l,RDL_CAP_CONTROL_ANCHOR));
 assert(!rni_rli_anchor_validate_append(l,&g,2,1,initial));
 assert(rni_rli_anchor_request_lookup(l,initial,&found)==0 && found==0);
 append(l,2,"OP_RLI_ANCHOR",initial);
 assert(rni_rli_anchor_request_lookup(l,initial,&found)==2 && found==2);
 e.sha256[0]=18;assert(!rni_rli_anchor_encode(&e,bad,sizeof bad));
 assert(rni_rli_anchor_request_lookup(l,bad,&found)<0);e.sha256[0]=17;
 node.kind=RNI_ADDRESS;node.identity=g.voters[0];memcpy(node.cluster_uuid,g.cluster_uuid,16);
 node.request_id[0]=11;node.log_index=3;node.log_term=1;strcpy(node.hostname,"node1");node.port=5432;
 assert(!rni_event_encode(&node,bad,sizeof bad));assert(rni_management_request_lookup(l,bad,&found)<0);
 assert(!rdl_commit(l,2));assert(rni_rli_anchor_request_lookup(l,initial,&found)==1 && found==2);
 e.request_id[0]=12;e.log_index=3;e.sequence=1;e.sha256[0]=19;
 assert(!rni_rli_anchor_encode(&e,next,sizeof next));assert(!rni_rli_anchor_validate_append(l,&g,3,1,next));
 e.previous_sha256[0]=3;assert(!rni_rli_anchor_encode(&e,bad,sizeof bad));
 assert(rni_rli_anchor_validate_append(l,&g,3,1,bad)<0);e.previous_sha256[0]=17;
 e.identity.incarnation[0]=9;assert(!rni_rli_anchor_encode(&e,bad,sizeof bad));
 assert(rni_rli_anchor_validate_append(l,&g,3,1,bad)<0);e.identity.incarnation[0]=7;
 append(l,3,"OP_RLI_ANCHOR",next);assert(rni_rli_anchor_request_lookup(l,next,&found)==2);
 assert(!rdl_truncate(l,2));assert(rni_rli_anchor_request_lookup(l,next,&found)==0);
 assert(!rni_rli_anchor_validate_append(l,&g,3,1,next));append(l,3,"OP_RLI_ANCHOR",next);
 assert(!rdl_commit(l,3));rdl_close(l);
 assert(!rni_ledger_recover_all(path,&id,&g,&voter,1,3,ledger,&committed,&last));
 assert(committed==3 && last==3 && ledger->nodes[0].rli_anchor_present &&
        ledger->nodes[0].rli_anchor_sequence==1 && ledger->nodes[0].rli_anchor_sha256[0]==19);
 free(ledger);return 0;
}
'''
with tempfile.TemporaryDirectory(prefix='rli-control-anchor-') as tmp:
    tmp = Path(tmp)
    (tmp / 'test.c').write_text(c)
    files = ['raft_node_identity.c', 'raft_node_identity_rdl.c', 'raft_durable_log.c',
             'raft_membership.c', 'raft_membership_replay.c', 'raft_control_membership.c']
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror', '-I' + str(root / 'include'),
                    str(tmp / 'test.c'), *(str(root / 'src' / name) for name in files),
                    '-o', str(tmp / 'test')], check=True)
    subprocess.run([str(tmp / 'test'), str(tmp)], check=True)
print('control anchor deterministic RDL replay tests passed; quorum and authorization not tested')
