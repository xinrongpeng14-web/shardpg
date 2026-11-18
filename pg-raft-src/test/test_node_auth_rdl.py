#!/usr/bin/env python3
"""Test real RDL-backed auth request replay; not live quorum/authentication."""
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
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <unistd.h>
static int sync_calls,fail_sync;
int __real_fdatasync(int fd);
int __wrap_fdatasync(int fd) {
    sync_calls++;
    if(fail_sync){errno=EIO;return -1;}
    return __real_fdatasync(fd);
}
static void put32(unsigned char *p,uint32_t x){for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
static void append(RaftDurableLog *l,uint64_t index,const char *op,const char *payload) {
    unsigned char b[1024]={0};size_t a=strlen(op),n=strlen(payload);
    assert(16+a+n<=sizeof b);memcpy(b,"RLE1",4);put32(b+4,(uint32_t)a);put32(b+8,(uint32_t)n);
    memcpy(b+16,op,a);memcpy(b+16+a,payload,n);assert(!rdl_append(l,index,1,b,16+a+n));
}
int main(int argc,char **argv) {
    RdlIdentity id={0};RniGenesis g={0};RaftDurableLog *log;RniNodeLedger *out=calloc(1,sizeof *out);
    RniAuthEvent e={0};RniNodeEvent identity={0};uint32_t voters[1]={1};uint64_t found,committed,last;
    char path[1024],legacy[1024],stage[768],activate[768],collision[768],principal[64];assert(argc==2 && out);
    id.cluster_uuid[0]=5;id.generation=1;memcpy(g.cluster_uuid,id.cluster_uuid,16);
    g.count=1;g.voters[0].node_id=1;g.voters[0].system_identifier=101;g.voters[0].incarnation[0]=7;
    assert(snprintf(path,sizeof path,"%s/control",argv[1])>0);
    log=rdl_create(path,&id);assert(log);append(log,1,"OP_NOOP","{}");assert(!rdl_commit(log,1));
    e.kind=RNI_AUTH_STAGE;e.identity=g.voters[0];memcpy(e.cluster_uuid,g.cluster_uuid,16);
    e.request_id[0]=11;e.log_index=2;e.log_term=1;strcpy(e.principal,"node_1_service");
    assert(!rni_auth_event_encode(&e,stage,sizeof stage));
    assert(snprintf(legacy,sizeof legacy,"%s/legacy/log",argv[1])>0);
    {
        rdl_close(log); /* both paths share this directory's permanent manifest lock */
        RaftDurableLog *old=rdl_create(legacy,&id);assert(old);
        append(old,1,"OP_NODE_AUTH",stage);assert(!rdl_commit(old,1));rdl_close(old);
        /* A reserved name in old history cannot silently become authority. */
        assert(rni_ledger_recover_all(legacy,&id,&g,voters,1,1,out,&committed,&last)<0);
        log=rdl_open(path,&id,1);assert(log);
    }
    assert(rni_auth_management_validate_append(log,&g,2,1,stage)<0);
    assert(rni_auth_management_request_lookup(log,stage,&found)<0);
    assert(!rdl_enable_capabilities(log,RDL_CAP_CONTROL_AUTH));
    assert(!rni_auth_management_validate_append(log,&g,2,1,stage));
    assert(rni_auth_management_request_lookup(log,stage,&found)==0 && found==0);
    append(log,2,"OP_NODE_AUTH",stage);
    assert(rni_auth_management_request_lookup(log,stage,&found)==2 && found==2);
    strcpy(e.principal,"node_1_other");assert(!rni_auth_event_encode(&e,collision,sizeof collision));
    assert(rni_auth_management_request_lookup(log,collision,&found)<0);strcpy(e.principal,"node_1_service");
    identity.kind=RNI_ADDRESS;identity.identity=g.voters[0];memcpy(identity.cluster_uuid,g.cluster_uuid,16);
    identity.request_id[0]=11;identity.log_index=3;identity.log_term=1;strcpy(identity.hostname,"node1");identity.port=5432;
    assert(!rni_event_encode(&identity,collision,sizeof collision));
    assert(rni_management_request_lookup(log,collision,&found)<0); /* cross-event UUID reuse */
    rdl_close(log);
    assert(!rni_ledger_recover_all(path,&id,&g,voters,1,1,out,&committed,&last));
    assert(committed==1 && last==2 && rni_ledger_auth_principal(out,&g.voters[0],principal,sizeof principal)==0);
    log=rdl_open(path,&id,1);assert(log);assert(!rdl_commit(log,2));
    e.kind=RNI_AUTH_ACTIVATE;e.log_index=3;e.request_id[0]=12;e.stage_request_id[0]=11;
    assert(!rni_auth_event_encode(&e,activate,sizeof activate));
    assert(!rni_auth_management_validate_append(log,&g,3,1,activate));
    append(log,3,"OP_NODE_AUTH",activate);
    assert(rni_auth_management_request_lookup(log,activate,&found)==2 && found==3);
    rdl_close(log);
    assert(!rni_ledger_recover_all(path,&id,&g,voters,1,2,out,&committed,&last));
    assert(committed==2 && last==3 && rni_ledger_auth_principal(out,&g.voters[0],principal,sizeof principal)==0);
    log=rdl_open(path,&id,2);assert(log);assert(!rdl_truncate(log,2));
    assert(rni_auth_management_request_lookup(log,activate,&found)==0 && found==0);
    assert(!rni_auth_management_validate_append(log,&g,3,1,activate));
    append(log,3,"OP_NODE_AUTH",activate);assert(!rdl_commit(log,3));rdl_close(log);
    assert(!rni_ledger_recover_all(path,&id,&g,voters,1,3,out,&committed,&last));
    assert((out->durable_capabilities&RDL_CAP_CONTROL_AUTH)!=0);
    assert(rni_ledger_auth_principal(out,&g.voters[0],principal,sizeof principal)==1);
    assert(!strcmp(principal,"node_1_service"));
    {
        RniLedgerRecoveryCache *view=NULL;RniNodeIdentity local=g.voters[0],wrong=local;
        int state,before;uint64_t keep_commit,keep_last;
        assert(!rni_ledger_refresh_rdl(&view,path,&id,&g,voters,1,&local,3,out,&committed,&last,&state));
        assert(state==RNI_ACTIVE && committed==3 && last==3);
        before=sync_calls;
        for(int i=0;i<20;i++) {
            assert(!rni_ledger_refresh_rdl(&view,path,&id,&g,voters,1,&local,3,out,&committed,&last,&state));
            assert(rni_ledger_auth_principal(out,&local,principal,sizeof principal)==1);
        }
        assert(sync_calls==before); /* no full open/sync for unchanged heartbeats */
        log=rdl_open(path,&id,3);assert(log);append(log,4,"OP_NOOP","{}");rdl_close(log);
        before=sync_calls;
        assert(!rni_ledger_refresh_rdl(&view,path,&id,&g,voters,1,&local,3,out,&committed,&last,&state));
        assert(sync_calls>before && committed==3 && last==4);
        log=rdl_open(path,&id,3);assert(log);assert(!rdl_truncate(log,3));rdl_close(log);
        before=sync_calls;
        assert(!rni_ledger_refresh_rdl(&view,path,&id,&g,voters,1,&local,3,out,&committed,&last,&state));
        assert(sync_calls>before && last==3); /* external truncation invalidates */
        wrong.incarnation[0]++;
        before=sync_calls;keep_commit=committed;keep_last=last;
        assert(rni_ledger_refresh_rdl(&view,path,&id,&g,voters,1,&wrong,3,out,&committed,&last,&state)<0);
        assert(sync_calls>before && committed==keep_commit && last==keep_last);
        assert(!rni_ledger_refresh_rdl(&view,path,&id,&g,voters,1,&local,3,out,&committed,&last,&state));
        rni_ledger_recovery_forget(&view);assert(!view);
        fail_sync=1; /* restart/full recovery cannot reuse an old ledger on I/O error */
        assert(rni_ledger_refresh_rdl(&view,path,&id,&g,voters,1,&local,3,out,&committed,&last,&state)<0);
        fail_sync=0;
        assert(!rni_ledger_refresh_rdl(&view,path,&id,&g,voters,1,&local,3,out,&committed,&last,&state));
        rni_ledger_recovery_forget(&view);
    }
    free(out);return 0;
}
'''
with tempfile.TemporaryDirectory(prefix='rni-auth-rdl-') as tmp:
    tmp = Path(tmp)
    (tmp / 'legacy').mkdir()
    (tmp / 'test.c').write_text(c)
    files = ['raft_node_identity.c', 'raft_node_identity_rdl.c', 'raft_durable_log.c',
             'raft_membership.c', 'raft_membership_replay.c', 'raft_control_membership.c']
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror', '-I' + str(root / 'include'),
                    str(tmp / 'test.c'), *(str(root / 'src' / name) for name in files),
                    '-Wl,--wrap=fdatasync', '-o', str(tmp / 'test')], check=True)
    subprocess.run([str(tmp / 'test'), str(tmp)], check=True)
print('node auth real durable-log replay and exact-request tests passed')
