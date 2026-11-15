#!/usr/bin/env python3
"""Versioned control-prefix capability binding; no quorum or authentication proof."""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
c = r'''
#include "raft_control_prefix.h"
#include "raft_node_identity.h"
#include "raft_durable_log.h"
#include <assert.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
static void put32(unsigned char *p,uint32_t n){for(unsigned i=0;i<4;i++)p[i]=(unsigned char)(n>>(8*i));}
static void entry(RaftDurableLog *log,uint64_t i,uint64_t term,const char *op,const char *body) {
 unsigned char b[1024]={0};size_t a=strlen(op),n=strlen(body);assert(16+a+n<=sizeof b);
 memcpy(b,"RLE1",4);put32(b+4,(uint32_t)a);put32(b+8,(uint32_t)n);
 memcpy(b+16,op,a);memcpy(b+16+a,body,n);assert(!rdl_append(log,i,term,b,16+a+n));assert(!rdl_commit(log,i));
}
int main(int argc,char **argv) {
 RniGenesis g={0};RniAuthEvent e={0};RdlIdentity id={0};RaftDurableLog *src,*dst;
 RcpProof proof={0};unsigned char *bytes;size_t n;char body[768];uint64_t term;const void *data;size_t len;
 assert(argc==3);g.cluster_uuid[0]=7;g.count=1;g.voters[0].node_id=1;
 g.voters[0].system_identifier=101;g.voters[0].incarnation[0]=9;
 memcpy(id.cluster_uuid,g.cluster_uuid,16);id.generation=1;
 src=rdl_create(argv[1],&id);dst=rdl_create(argv[2],&id);assert(src && dst);
 entry(src,1,1,"OP_NOOP","{}");entry(dst,1,1,"OP_NOOP","{}");
 assert(!rdl_enable_capabilities(src,RDL_CAP_CONTROL_AUTH));
 e.identity=g.voters[0];memcpy(e.cluster_uuid,g.cluster_uuid,16);
 e.kind=RNI_AUTH_STAGE;e.log_index=2;e.log_term=1;e.request_id[0]=11;strcpy(e.principal,"node_1_service");
 assert(!rni_auth_event_encode(&e,body,sizeof body));entry(src,2,1,"OP_NODE_AUTH",body);
 e.kind=RNI_AUTH_ACTIVATE;e.log_index=3;e.request_id[0]=12;e.stage_request_id[0]=11;
 assert(!rni_auth_event_encode(&e,body,sizeof body));entry(src,3,1,"OP_NODE_AUTH",body);
 entry(src,4,2,"OP_NOOP","{}");
 assert(!rcp_build(src,&g,1,2,&bytes,&n));assert(!rcp_decode(bytes,n,&g,1,2,&proof));
 assert(!memcmp(bytes,"RCP2",4));assert(rcp_matches_committed(dst,&proof)<0);
 assert(!rdl_enable_capabilities(dst,RDL_CAP_CONTROL_AUTH));assert(!rcp_matches_committed(dst,&proof));
 for(uint64_t i=2;i<=4;i++){assert(!rdl_get(src,i,&term,&data,&len));assert(!rdl_append(dst,i,term,data,len));}
 assert(!rdl_commit(dst,4));assert(!rcp_matches_committed(dst,&proof));
 assert(rcp_allows_append(&proof,1,2,0,2,1,4,3,1,"OP_NODE_AUTH",body));
 assert(!rcp_allows_append(&proof,1,2,0,2,1,4,3,1,"OP_NODE_AUTH","{}"));
 rcp_release(&proof);free(bytes);rdl_close(src);rdl_close(dst);return 0;
}
'''
with tempfile.TemporaryDirectory(prefix='rni-auth-prefix-') as tmp:
    tmp = Path(tmp)
    (tmp / 'source').mkdir()
    (tmp / 'target').mkdir()
    (tmp / 'test.c').write_text(c)
    files = ['raft_control_prefix.c', 'raft_node_identity.c', 'raft_membership.c',
             'raft_membership_replay.c', 'raft_control_membership.c', 'raft_durable_log.c']
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror', '-I' + str(root / 'include'),
                    str(tmp / 'test.c'), *(str(root / 'src' / name) for name in files),
                    '-o', str(tmp / 'test')], check=True)
    subprocess.run([str(tmp / 'test'), str(tmp / 'source/log'), str(tmp / 'target/log')], check=True)
print('versioned node auth control-prefix capability binding tests passed; no quorum/authentication claim')
