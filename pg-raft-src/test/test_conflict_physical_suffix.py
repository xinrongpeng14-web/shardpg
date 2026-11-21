#!/usr/bin/env python3
"""Locate the physical cut in an actual RDL file with the backend's RLE decoder."""
from pathlib import Path
import re
import subprocess
import tempfile

from descriptor_fixture import include_descriptor_parser

root = Path(__file__).resolve().parents[1]
source = (root / 'src/raft_consensus.c').read_text()


def extract(name, result):
    match = re.search(r'static ' + result + r'\s+' + name + r'\([^;]*?\)\s*\{.*?\n\}', source, re.S)
    assert match, name
    return match.group()


extract = include_descriptor_parser(extract, source)
program = r'''
#include "raft_durable_log.h"
#include <assert.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
typedef int64_t int64;
typedef uint64_t uint64;
typedef uint32_t uint32;
#define PG_INT64_MAX INT64_MAX
#define RAFT_OP_LEN 32
#define RAFT_PAYLOAD_MAX 768
#define RAFT_OP_PARWAL "OP_PARWAL"
#define RAFT_JOURNAL_ENTRY_HEADER 16
#define palloc malloc
#define PG_TRY() do {
#define PG_FINALLY() } while (0); {
#define PG_END_TRY() }
typedef struct { int64 index, term; char op_type[32], payload[768]; } RaftLogEntry;
typedef struct { int mutex; } TestConsensus;
typedef struct { bool hs_loaded, hs_failed; int64 hs_saved_term; } TestGroup;
typedef struct { RaftDurableLog *journal; TestGroup *g; TestConsensus *cons; } RaftGroupCtx;
typedef struct { RaftDurableLog *journal; } RaftJournalGuard;
#define SpinLockAcquire(lock) ((void)(lock))
#define SpinLockRelease(lock) ((void)(lock))
static bool raft_journal_open(RaftGroupCtx *ctx, RaftJournalGuard *g) {
    g->journal=ctx->journal; return g->journal!=NULL;
}
static void raft_journal_close(RaftJournalGuard *g) {g->journal=NULL;}
'''
for name, result in [('raft_journal_get32','uint32'), ('raft_journal_decode','bool'),
                     ('entry_partition_lsn','int64'), ('raft_journal_suffix_first_plsn','bool'),
                     ('raft_conflict_terms_valid','bool')]:
    program += '\n' + extract(name, result) + '\n'

program += r'''
static void append(RaftDurableLog *j, uint64 i, uint64 term, const char *op, const char *json) {
    unsigned char data[512] = "RLE1";
    size_t a=strlen(op), b=strlen(json);
    assert(a < 32 && b < 256);
    data[4]=a; data[8]=b;
    memcpy(data+16,op,a);
    memcpy(data+16+a,json,b);
    assert(rdl_append(j,i,term,data,16+a+b)==0);
}

int main(int argc,char **argv) {
    RdlIdentity id={0};
    TestGroup group={0};
    TestConsensus consensus={0};
    RaftGroupCtx ctx={.g=&group,.cons=&consensus};
    int64 first;
    const char *record="{\"partition_lsn\":7,\"orig_lsn\":\"0/42\",\"rmid\":255,"
                       "\"info\":1,\"flags\":4,\"gxid\":0,\"nbytes\":0}";
    assert(argc==2);
    assert(raft_conflict_terms_valid(&ctx,7,9));
    assert(!raft_conflict_terms_valid(&ctx,9,9));
    assert(!raft_conflict_terms_valid(&ctx,9,0));
    group.hs_saved_term=10;
    assert(!raft_conflict_terms_valid(&ctx,9,7));
    group.hs_loaded=true;
    assert(raft_conflict_terms_valid(&ctx,9,7));
    group.hs_saved_term=9;
    assert(!raft_conflict_terms_valid(&ctx,9,7));
    group.hs_saved_term=10;group.hs_failed=true;
    assert(!raft_conflict_terms_valid(&ctx,9,7));
    id.cluster_uuid[0]=1; id.group=17; id.generation=18; id.node_id=3; id.local_incarnation=1;
    ctx.journal=rdl_create(argv[1],&id); assert(ctx.journal);
    append(ctx.journal,1,1,"OP_NOOP","{}"); assert(rdl_commit(ctx.journal,1)==0);
    append(ctx.journal,2,2,"OP_NOOP","{}");
    append(ctx.journal,3,3,"OP_NOOP","{}");
    assert(raft_journal_suffix_first_plsn(&ctx,2,2,&first) && first==0);
    append(ctx.journal,4,3,"OP_PARWAL",record);
    rdl_close(ctx.journal);
    ctx.journal=rdl_open(argv[1],&id,1); assert(ctx.journal);
    assert(raft_journal_suffix_first_plsn(&ctx,2,2,&first) && first==7);
    assert(raft_journal_suffix_first_plsn(&ctx,3,3,&first) && first==7);
    assert(raft_journal_suffix_first_plsn(&ctx,4,3,&first) && first==7);
    assert(!raft_journal_suffix_first_plsn(&ctx,1,1,&first));
    assert(!raft_journal_suffix_first_plsn(&ctx,2,3,&first));
    assert(!raft_journal_suffix_first_plsn(&ctx,5,3,&first));
    assert(rdl_truncate(ctx.journal,1)==0);
    append(ctx.journal,2,4,"OP_NOOP","{}");
    assert(raft_journal_suffix_first_plsn(&ctx,2,4,&first) && first==0);
    append(ctx.journal,3,4,"OP_PARWAL","{\"partition_lsn\":7}");
    assert(!raft_journal_suffix_first_plsn(&ctx,2,4,&first));
    rdl_close(ctx.journal);
}
'''
with tempfile.TemporaryDirectory() as tmp:
    path = Path(tmp)
    (path / 'case.c').write_text(program)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),
                    str(path/'case.c'),str(root/'src/raft_durable_log.c'),'-o',str(path/'case')],check=True)
    subprocess.run([str(path/'case'),str(path/'journal')],check=True)
