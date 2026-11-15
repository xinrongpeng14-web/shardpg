#!/usr/bin/env python3
"""Deterministic database-binding control RDL; not an authorization or local DB proof."""
from pathlib import Path
import subprocess, tempfile
root=Path(__file__).resolve().parents[1]
c=r'''
#include "raft_node_identity.h"
#include "raft_node_identity_rdl.h"
#include "raft_durable_log.h"
#include <assert.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
static void p32(unsigned char *p,uint32_t x){for(int i=0;i<4;i++)p[i]=(x>>(i*8))&255;}
static void append(RaftDurableLog *l,uint64_t idx,const char *op,const char *s){
 unsigned char b[1024]={0};size_t a=strlen(op),n=strlen(s);assert(16+a+n<=sizeof b);
 memcpy(b,"RLE1",4);p32(b+4,a);p32(b+8,n);memcpy(b+16,op,a);memcpy(b+16+a,s,n);
 assert(!rdl_append(l,idx,1,b,16+a+n));
}
int main(int argc,char **argv){
 RdlIdentity id={0};RniGenesis g={0};RaftDurableLog *l;RniDatabaseBindEvent e={0},decoded;
 RniNodeEvent n={0};RniRliAnchorEvent anchor={0};RniFeatureDisabledEvent disabled={0};RniNodeLedger *ledger=calloc(1,sizeof *ledger);uint32_t voter=1;
 uint64_t found,committed,last;char path[1024],legacy[1024],bind[768],bad[768],anchor_payload[768],disabled_payload[768];assert(argc==2 && ledger);
 id.cluster_uuid[0]=5;id.generation=1;memcpy(g.cluster_uuid,id.cluster_uuid,16);
 g.count=1;g.voters[0].node_id=1;g.voters[0].system_identifier=101;g.voters[0].incarnation[0]=7;
 snprintf(path,sizeof path,"%s/control",argv[1]);l=rdl_create(path,&id);assert(l);
 append(l,1,"OP_NOOP","{}");assert(!rdl_commit(l,1));
 memcpy(anchor.cluster_uuid,g.cluster_uuid,16);anchor.identity=g.voters[0];anchor.request_id[0]=8;
 anchor.sha256[0]=17;anchor.previous_sha256[0]=17;anchor.log_index=2;anchor.log_term=1;
 assert(!rni_rli_anchor_encode(&anchor,anchor_payload,sizeof anchor_payload));
 assert(!rdl_enable_capabilities(l,RDL_CAP_CONTROL_ANCHOR));
 assert(!rni_rli_anchor_validate_append(l,&g,2,1,anchor_payload));
 append(l,2,"OP_RLI_ANCHOR",anchor_payload);assert(!rdl_commit(l,2));
 memcpy(e.cluster_uuid,g.cluster_uuid,16);e.identity=g.voters[0];e.request_id[0]=9;e.database_uuid[0]=11;
 e.database_oid=16384;e.database_name_len=4;memcpy(e.database_name,"db\xc3\xa9",4);e.log_index=4;e.log_term=1;
 assert(!rni_database_bind_encode(&e,bind,sizeof bind));assert(!rni_database_bind_decode(bind,4,1,&decoded));
 assert(decoded.database_oid==16384 && decoded.database_name_len==4 && !memcmp(decoded.database_name,e.database_name,4));
 /* A legacy arbitrary operation name must not be reinterpreted as authority. */
 snprintf(legacy,sizeof legacy,"%s/old",argv[1]);assert(!mkdir(legacy,0700));
 snprintf(legacy,sizeof legacy,"%s/old/control",argv[1]);
 {RaftDurableLog *old=rdl_create(legacy,&id);assert(old);append(old,1,"OP_NOOP","{}");
  append(old,2,"OP_DB_BIND",bind);assert(!rdl_commit(old,2));rdl_close(old);
  assert(rni_ledger_recover_all(legacy,&id,&g,&voter,1,2,ledger,&committed,&last)<0);}
 assert(rni_database_bind_validate_append(l,&g,3,1,bind)<0);
 assert(!rdl_enable_capabilities(l,RDL_CAP_CONTROL_DB_BIND));
 assert(rni_database_bind_validate_append(l,&g,3,1,bind)<0); /* unknown is not disabled */
 memcpy(disabled.cluster_uuid,g.cluster_uuid,16);disabled.identity=g.voters[0];disabled.request_id[0]=6;
 disabled.log_index=3;disabled.log_term=1;assert(!rni_feature_disabled_encode(&disabled,disabled_payload,sizeof disabled_payload));
 assert(!rni_feature_disabled_validate_append(l,&g,3,1,disabled_payload));
 append(l,3,"OP_FEATURE_DISABLED",disabled_payload);
 assert(rni_feature_disabled_request_lookup(l,disabled_payload,&found)==2 && found==3);
 e.request_id[0]=6;assert(!rni_database_bind_encode(&e,bad,sizeof bad));
 assert(rni_database_bind_request_lookup(l,bad,&found)<0);e.request_id[0]=9;
 assert(!rdl_commit(l,3));
 assert(!rni_database_bind_validate_append(l,&g,4,1,bind));
 assert(rni_database_bind_request_lookup(l,bind,&found)==0 && !found);append(l,4,"OP_DB_BIND",bind);
 assert(rni_database_bind_request_lookup(l,bind,&found)==2 && found==4);
 disabled.request_id[0]=9;assert(!rni_feature_disabled_encode(&disabled,bad,sizeof bad));
 assert(rni_feature_disabled_request_lookup(l,bad,&found)<0);disabled.request_id[0]=6;
 e.database_uuid[0]=12;assert(!rni_database_bind_encode(&e,bad,sizeof bad));
 assert(rni_database_bind_request_lookup(l,bad,&found)<0);e.database_uuid[0]=11;
 n.kind=RNI_ADDRESS;n.identity=g.voters[0];memcpy(n.cluster_uuid,g.cluster_uuid,16);
 n.request_id[0]=9;n.log_index=5;n.log_term=1;strcpy(n.hostname,"node1");n.port=5432;
 assert(!rni_event_encode(&n,bad,sizeof bad));assert(rni_management_request_lookup(l,bad,&found)<0);
 assert(!rdl_truncate(l,3));assert(rni_database_bind_request_lookup(l,bind,&found)==0);
 append(l,4,"OP_DB_BIND",bind);assert(!rdl_commit(l,4));rdl_close(l);
 assert(!rni_ledger_recover_all(path,&id,&g,&voter,1,4,ledger,&committed,&last));
 assert(ledger->nodes[0].database_feature_state==2 && ledger->nodes[0].database_disabled_index==3 && ledger->nodes[0].database_oid==16384 && ledger->nodes[0].database_bind_index==4 &&
        ledger->nodes[0].database_bind_term==1 && ledger->nodes[0].database_uuid[0]==11);
 l=rdl_open(path,&id,4);assert(l);e.request_id[0]=10;e.log_index=5;e.database_oid++;
 assert(!rni_database_bind_encode(&e,bad,sizeof bad));assert(rni_database_bind_validate_append(l,&g,5,1,bad)<0);
 disabled.request_id[0]=11;disabled.log_index=5;
 assert(!rni_feature_disabled_encode(&disabled,bad,sizeof bad));
 assert(rni_feature_disabled_validate_append(l,&g,5,1,bad)<0); /* enabled cannot revert */
 rdl_close(l);free(ledger);return 0;
}
'''
with tempfile.TemporaryDirectory(prefix='db-bind-rdl-') as tmp:
 tmp=Path(tmp);(tmp/'test.c').write_text(c)
 files=['raft_node_identity.c','raft_node_identity_rdl.c','raft_durable_log.c','raft_membership.c','raft_membership_replay.c','raft_control_membership.c']
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(tmp/'test.c'),*(str(root/'src'/f) for f in files),'-o',str(tmp/'test')],check=True)
 subprocess.run([str(tmp/'test'),str(tmp)],check=True)
print('DB_BIND deterministic RDL replay passed; no local database or quorum proof')
