#!/usr/bin/env python3
"""Actual RLE1 decoder plus RDL and control membership replay; no live voting."""
from pathlib import Path
import re, subprocess, tempfile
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
#include "raft_durable_log.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
typedef uint32_t uint32;typedef uint64_t uint64;typedef int64_t int64;
#define PG_INT64_MAX INT64_MAX
#define RAFT_JOURNAL_ENTRY_HEADER 16
#define RAFT_OP_LEN 32
#define RAFT_PAYLOAD_MAX 768
#define RAFT_OP_PARWAL "OP_PARWAL"
#define palloc(n) malloc(n)
typedef struct {int64 index,term;char op_type[32],payload[768];} RaftLogEntry;
''' + extract('raft_journal_get32','uint32') + '\n' + extract('raft_journal_decode','bool') + r'''
static void put32(unsigned char *p,uint32 x) {for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
int main(int argc,char **argv) {
    RaftMembershipConfig g={0}, learner;RaftMembershipReplay replay;RaftMembershipMachine machine;
    RdlIdentity id={0};RaftDurableLog *rdl;RaftLogEntry entry;
    unsigned char record[1024]={0};char payload[768],*hex=NULL;const void *stored;size_t len,n;
    uint64_t term;
    assert(argc==2);id.cluster_uuid[0]=1;id.group=0;id.generation=1;
    memcpy(g.identity.cluster_uuid,id.cluster_uuid,16);g.identity.group_generation=1;
    g.phase=RAFT_MEMBERSHIP_STABLE;g.old_count=1;g.old_voters[0]=1;
    learner=g;learner.config_index=1;learner.config_term=1;learner.change_id[0]=7;
    learner.learner_count=1;learner.learners[0]=2;
    assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,2,&learner,payload,sizeof payload));
    n=strlen(payload);memcpy(record,"RLE1",4);put32(record+4,9);put32(record+8,(uint32)n);
    memcpy(record+16,"OP_CONFIG",9);memcpy(record+25,payload,n);len=25+n;
    rdl=rdl_create(argv[1],&id);assert(rdl);
    assert(!rdl_append(rdl,1,1,record,len) && !rdl_commit(rdl,1));rdl_close(rdl);
    rdl=rdl_open(argv[1],&id,1);assert(rdl);
    assert(!rdl_get(rdl,1,&term,&stored,&len));
    assert(raft_journal_decode(1,term,stored,len,&entry,&hex));
    assert(hex && *hex==0); /* decoder returns allocated empty string for no data */
    assert(!raft_membership_replay_begin_control(&replay,&g,1,1));
    assert(!raft_membership_replay_entry(&replay,1,term,entry.payload));
    assert(!raft_membership_replay_finish(&replay,&machine) && machine.committed.learner_count==1);
    free(hex);rdl_close(rdl);
    record[len++]='0';record[len++]='0';put32(record+12,2);
    assert(!raft_journal_decode(1,1,record,len,&entry,NULL)); /* CONFIG cannot carry ParWAL */
    return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'test.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),
                    str(p/'test.c'),str(root/'src/raft_membership.c'),str(root/'src/raft_membership_replay.c'),
                    str(root/'src/raft_durable_log.c'),'-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test'),str(p/'journal')],check=True)
    print('control CONFIG recovers from real RLE1 journal; extra ParWAL bytes rejected')
