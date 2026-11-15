#!/usr/bin/env python3
"""Replay request IDs from real RLE1/RDL bytes across reopen and truncation.

Isolated file test; does not prove multi-node consensus or enable capability.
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
#include "raft_membership_replay.h"
#include "raft_control_membership.h"
#include "raft_durable_log.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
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
static void append(RaftDurableLog *log,RaftMembershipEvent event,uint32 target,const RaftMembershipConfig *cfg) {
    unsigned char r[1024]={0};char payload[768];size_t n;
    assert(!raft_membership_record_encode(event,target,cfg,payload,sizeof payload));n=strlen(payload);
    memcpy(r,"RLE1",4);put32(r+4,9);put32(r+8,(uint32)n);
    memcpy(r+16,"OP_CONFIG",9);memcpy(r+25,payload,n);
    assert(!rdl_append(log,cfg->config_index,cfg->config_term,r,25+n));
}
static void inspect(RaftDurableLog *log,const RaftMembershipConfig *genesis,const unsigned char id[16],int expect_final) {
    RaftControlRequestScan scan;RaftMembershipReplay replay;RaftMembershipMachine machine;
    RaftMembershipConfig cfg;RaftMembershipEvent event;RaftLogEntry e;uint32 target;
    uint64_t last,commit,i,term,found;const void *bytes;size_t len;int committed;
    assert(!rdl_last_index(log,&last) && !rdl_commit_index(log,&commit));
    assert(!raft_control_request_scan_begin(&scan,id));
    assert(!raft_membership_replay_begin_control(&replay,genesis,last,commit));
    for(i=1;i<=last;i++) {
        assert(!rdl_get(log,i,&term,&bytes,&len));
        assert(raft_journal_decode(i,term,bytes,len,&e,NULL));
        assert(!raft_membership_record_decode(e.payload,i,term,&event,&target,&cfg));
        assert(!raft_membership_replay_entry(&replay,i,term,e.payload));
        assert(!raft_control_request_scan_observe(&scan,i,event,target,&cfg));
    }
    assert(!raft_membership_replay_finish(&replay,&machine));
    assert(machine.committed.phase==RAFT_MEMBERSHIP_JOINT);
    assert(raft_control_request_scan_result(&scan,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,2,commit,&found,&committed)==1 && found==2 && committed);
    if(expect_final) {
        assert(machine.effective.phase==RAFT_MEMBERSHIP_STABLE && machine.has_pending);
        assert(raft_control_request_scan_result(&scan,RAFT_MEMBERSHIP_EVENT_FINAL,0,commit,&found,&committed)==1 && found==3 && !committed);
    } else {
        assert(machine.effective.phase==RAFT_MEMBERSHIP_JOINT && !machine.has_pending);
        assert(!raft_control_request_scan_result(&scan,RAFT_MEMBERSHIP_EVENT_FINAL,0,commit,&found,&committed));
    }
}
int main(int argc,char **argv) {
    RdlIdentity id={0};RaftDurableLog *log;RaftMembershipConfig g={0},a,b,c;RaftMembershipMachine m;
    unsigned char aid[16]={1},bid[16]={2};assert(argc==2);
    id.cluster_uuid[0]=9;id.generation=1;memcpy(g.identity.cluster_uuid,id.cluster_uuid,16);
    g.identity.group_generation=1;g.phase=RAFT_MEMBERSHIP_STABLE;g.old_count=1;g.old_voters[0]=1;
    assert(!raft_membership_machine_init(&m,&g,0));
    assert(!raft_control_build_change(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,2,aid,1,1,&a));
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,2,&a));assert(!raft_membership_machine_commit(&m,1,1));
    assert(!raft_control_build_change(&m,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,2,bid,2,1,&b));
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,2,&b));assert(!raft_membership_machine_commit(&m,2,2));
    assert(!raft_control_build_change(&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,bid,3,1,&c));
    log=rdl_create(argv[1],&id);assert(log);append(log,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,2,&a);
    assert(!rdl_commit(log,1));append(log,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,2,&b);assert(!rdl_commit(log,2));
    append(log,RAFT_MEMBERSHIP_EVENT_FINAL,0,&c);rdl_close(log);
    log=rdl_open(argv[1],&id,2);assert(log);inspect(log,&g,bid,1);assert(!rdl_truncate(log,2));rdl_close(log);
    log=rdl_open(argv[1],&id,2);assert(log);inspect(log,&g,bid,0);rdl_close(log);
    return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'test.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),
                    str(p/'test.c'),str(root/'src/raft_membership.c'),str(root/'src/raft_membership_replay.c'),
                    str(root/'src/raft_control_membership.c'),str(root/'src/raft_durable_log.c'),'-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test'),str(p/'journal')],check=True)
    print('control request UUID recovered from RLE1/RDL; uncommitted final truncation preserved joint')
