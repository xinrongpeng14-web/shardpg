#!/usr/bin/env python3
"""Exercise actual canonical auth-event and committed-prefix reducers.

This component check does not establish a SCRAM connection, vote, live Raft
capability, staged-probe attestation, or current-leader authorization.
"""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = r'''
#include "raft_node_identity.h"
#include <assert.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>

int main(void) {
    RniGenesis g={0};RniNodeLedger *l=calloc(1,sizeof *l),*before=malloc(sizeof *l);
    RniNodeLedger *recovered=calloc(1,sizeof *l);RniLedgerReplay replay;
    RniAuthEvent e={0},decoded;RniNodeEvent retire={0};
    char stage[RNI_EVENT_MAX_BYTES],activate[RNI_EVENT_MAX_BYTES],bad[RNI_EVENT_MAX_BYTES],name[64];
    assert(l && before && recovered);g.cluster_uuid[0]=41;g.count=2;
    for(unsigned i=0;i<2;i++){g.voters[i].node_id=i+1;g.voters[i].system_identifier=100+i;g.voters[i].incarnation[0]=i+1;}
    assert(!rni_auth_principal_valid("postgres"));
    assert(!rni_auth_principal_valid("node1\" OR true"));
    assert(!rni_auth_principal_valid(""));
    assert(rni_auth_principal_valid("shardpg_node_1"));
    assert(!rni_ledger_init(l,&g));
    assert(rni_ledger_auth_principal(l,&g.voters[0],name,sizeof name)==0);
    memcpy(e.cluster_uuid,g.cluster_uuid,16);e.identity=g.voters[0];
    e.kind=RNI_AUTH_STAGE;e.log_index=1;e.log_term=1;e.request_id[0]=11;
    strcpy(e.principal,"shardpg_node_1");
    assert(!rni_auth_event_encode(&e,stage,sizeof stage));
    assert(!rni_auth_event_decode(stage,1,1,&decoded));
    assert(!strcmp(decoded.principal,e.principal) && decoded.kind==RNI_AUTH_STAGE);
    assert(!rni_ledger_apply_auth(l,&e,1));
    assert(rni_ledger_auth_principal(l,&g.voters[0],name,sizeof name)==0); /* stage is not authority */
    *before=*l;e.identity=g.voters[1];e.request_id[0]=12;e.log_index=2;
    assert(rni_ledger_apply_auth(l,&e,2)<0 && !memcmp(l,before,sizeof *l)); /* shared principal */
    e.identity=g.voters[0];e.kind=RNI_AUTH_ACTIVATE;e.request_id[0]=13;
    e.stage_request_id[0]=99;
    assert(rni_ledger_apply_auth(l,&e,2)<0 && !memcmp(l,before,sizeof *l)); /* wrong stage */
    e.stage_request_id[0]=11;
    assert(!rni_auth_event_encode(&e,activate,sizeof activate));
    assert(!rni_auth_event_decode(activate,2,1,&decoded));
    assert(!rni_ledger_apply_auth(l,&e,2));
    assert(rni_ledger_auth_principal(l,&g.voters[0],name,sizeof name)==1);
    assert(!strcmp(name,"shardpg_node_1"));
    assert(rni_ledger_auth_principal(l,&g.voters[0],name,2)<0 && errno==ENOSPC);
    assert(!rni_replay_begin(&replay,recovered,&g,0,2));
    assert(rni_replay_entry(&replay,1,1,"OP_NODE_AUTH",stage)<0); /* no capability proof */
    assert(!rni_replay_begin(&replay,recovered,&g,0,2));
    replay.allow_node_auth=1; /* only the RDL adapter may supply this in production */
    assert(!rni_replay_entry(&replay,1,1,"OP_NODE_AUTH",stage));
    assert(!rni_replay_entry(&replay,2,1,"OP_NODE_AUTH",activate));
    assert(!rni_replay_finish(&replay));
    assert(rni_ledger_auth_principal(recovered,&g.voters[0],name,sizeof name)==1 && !strcmp(name,"shardpg_node_1"));
    strcpy(bad,stage);bad[1]=' ';
    assert(rni_auth_event_decode(bad,1,1,&decoded)<0);
    assert(!rni_replay_begin(&replay,recovered,&g,0,1));
    replay.allow_node_auth=1;
    assert(rni_replay_entry(&replay,1,1,"OP_NODE_AUTH",bad)<0 && rni_replay_finish(&replay)<0);
    memset(e.stage_request_id,0,16);e.kind=RNI_AUTH_STAGE;e.log_index=3;e.request_id[0]=14;
    strcpy(e.principal,"shardpg_node_1_next");
    assert(!rni_ledger_apply_auth(l,&e,3));
    assert(rni_ledger_auth_principal(l,&g.voters[0],name,sizeof name)==1 && !strcmp(name,"shardpg_node_1"));
    e.kind=RNI_AUTH_CANCEL;e.log_index=4;e.request_id[0]=15;e.stage_request_id[0]=14;
    assert(!rni_ledger_apply_auth(l,&e,4));
    assert(rni_ledger_auth_principal(l,&g.voters[0],name,sizeof name)==1 && !strcmp(name,"shardpg_node_1"));
    e.kind=RNI_AUTH_STAGE;e.log_index=5;e.request_id[0]=16;memset(e.stage_request_id,0,16);
    *before=*l;assert(rni_ledger_apply_auth(l,&e,5)<0 && !memcmp(l,before,sizeof *l)); /* cancelled secret not recycled */
    strcpy(e.principal,"shardpg_node_1_new");assert(!rni_ledger_apply_auth(l,&e,5));
    e.kind=RNI_AUTH_ACTIVATE;e.log_index=6;e.request_id[0]=17;e.stage_request_id[0]=16;
    assert(!rni_ledger_apply_auth(l,&e,6));
    assert(rni_ledger_auth_principal(l,&g.voters[0],name,sizeof name)==1 && !strcmp(name,"shardpg_node_1_new"));
    e.kind=RNI_AUTH_REVOKE;e.log_index=7;e.request_id[0]=18;memset(e.stage_request_id,0,16);
    assert(!rni_auth_event_encode(&e,bad,sizeof bad) && !rni_auth_event_decode(bad,7,1,&decoded));
    assert(!rni_ledger_apply_auth(l,&e,7));
    assert(rni_ledger_auth_principal(l,&g.voters[0],name,sizeof name)==0);
    retire.kind=RNI_RETIRE;retire.log_index=8;retire.log_term=1;retire.identity=g.voters[0];
    memcpy(retire.cluster_uuid,g.cluster_uuid,16);retire.request_id[0]=19;
    assert(!rni_ledger_apply(l,&retire,8));
    assert(rni_ledger_auth_principal(l,&g.voters[0],name,sizeof name)==0);
    free(recovered);free(before);free(l);return 0;
}
'''

with tempfile.TemporaryDirectory(prefix='rni-auth-') as tmp:
    tmp = Path(tmp)
    (tmp / 'test.c').write_text(source)
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror', '-I' + str(root / 'include'),
                    str(tmp / 'test.c'), str(root / 'src/raft_node_identity.c'), '-o', str(tmp / 'test')], check=True)
    subprocess.run([str(tmp / 'test')], check=True)
print('node authentication committed-prefix reducer tests passed')
