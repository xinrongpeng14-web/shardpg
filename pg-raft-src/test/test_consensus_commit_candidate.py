#!/usr/bin/env python3
"""Exercise actual consensus commit-index function with explicit voter ACKs.

The harness mocks the journal/term lookup and does not prove durability,
network behavior, configuration changes or failure recovery.
"""
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]

class ConsensusCandidateTest(unittest.TestCase):
    def test_sparse_voters_and_current_term(self):
        cc=shutil.which('cc')
        if not cc: self.skipTest('compiler unavailable')
        text=(ROOT/'src/raft_consensus.c').read_text()
        match=re.search(r'static int64\s+compute_new_commit_index\(RaftGroupCtx \*ctx, int64 current_term\)\s*\{.*?\n\}',text,re.S)
        self.assertIsNotNone(match)
        batch=re.search(r'static bool\s+batch_reached_quorum\(RaftGroupCtx \*ctx, int64 last, int64 term, int acks, int majority\)\s*\{.*?\n\}',text,re.S)
        self.assertIsNotNone(batch)
        src=r'''
#include "raft_membership.h"
#include <stdint.h>
#include <stdbool.h>
#include <assert.h>
#include <limits.h>
typedef int64_t int64;typedef uint64_t uint64;typedef uint32_t uint32;
#define RAFT_MAX_PEERS 32
#define PG_INT64_MAX INT64_MAX
typedef struct { int mutex;int64 last_log_index,commit_index,peer_match_index[32]; } FakeLog;
typedef struct { int64 group_id;FakeLog *log; int64 entry_term; } RaftGroupCtx;
typedef struct { int64 term; } RaftLogEntry;
typedef struct { int node_id; } FakePeer;
static FakePeer peers[32];static int n_peers,pg_raft_node_id=1;
static bool dynamic;
#define SpinLockAcquire(x) ((void)(x))
#define SpinLockRelease(x) ((void)(x))
static bool raft_membership_protocol_active(int64 gid) {(void)gid;return dynamic;}
static RaftMembershipConfig cfg;
static bool group_membership_machine_locked(RaftGroupCtx *ctx,RaftMembershipMachine *m) {
    return raft_membership_machine_init(m,&cfg,(uint64)ctx->log->commit_index)==0;
}
static bool log_get_entry_locked(RaftGroupCtx *ctx,int64 idx,RaftLogEntry *e) {
    if(idx<=0 || idx>ctx->log->last_log_index)return false;
    e->term=ctx->entry_term;return true;
}
''' + match.group(0) + '\n' + batch.group(0) + r'''
int main(void) {
    FakeLog log={0};RaftGroupCtx ctx={.log=&log,.entry_term=2};
    cfg.identity.cluster_uuid[0]=1;cfg.identity.group_generation=1;
    cfg.phase=RAFT_MEMBERSHIP_STABLE;cfg.old_count=5;
    for(int i=0;i<5;i++)cfg.old_voters[i]=(uint32)(i+1);
    peers[0].node_id=2;peers[1].node_id=3;n_peers=1;
    log.last_log_index=10;log.commit_index=7;log.peer_match_index[0]=9;
    assert(compute_new_commit_index(&ctx,2)==7); /* 2 reachable of 5 */
    cfg.old_count=3;n_peers=2;log.peer_match_index[1]=8;
    assert(compute_new_commit_index(&ctx,2)==9); /* voter matches 10,9,8 */
    ctx.entry_term=1;assert(compute_new_commit_index(&ctx,2)==7);ctx.entry_term=2;
    cfg.old_count=2;log.peer_match_index[0]=7;log.peer_match_index[1]=10;
    assert(compute_new_commit_index(&ctx,2)==7); /* nonvoter 3 excluded */
    cfg.old_voters[0]=2;cfg.old_voters[1]=3;log.peer_match_index[0]=7;log.peer_match_index[1]=10;
    assert(compute_new_commit_index(&ctx,2)==7); /* removed local excluded */
    cfg.old_voters[0]=1;cfg.old_voters[1]=2;log.peer_match_index[0]=0;
    assert(compute_new_commit_index(&ctx,2)==7); /* missing voter is 0 */
    cfg.phase=RAFT_MEMBERSHIP_JOINT;cfg.config_index=7;cfg.config_term=2;cfg.change_id[0]=1;
    cfg.old_count=3;cfg.old_voters[2]=3;cfg.new_count=3;
    cfg.new_voters[0]=1;cfg.new_voters[1]=2;cfg.new_voters[2]=4;
    peers[2].node_id=4;n_peers=3;log.peer_match_index[0]=7;
    log.peer_match_index[1]=10;log.peer_match_index[2]=10;
    assert(compute_new_commit_index(&ctx,2)==10); /* old {1,3}, new {1,4} */
    peers[3].node_id=1;log.peer_match_index[3]=10;n_peers=4;
    assert(compute_new_commit_index(&ctx,2)==10); /* self in address book is not a second ACK */
    dynamic=true;assert(batch_reached_quorum(&ctx,10,2,2,2));
    log.peer_match_index[2]=0;
    assert(compute_new_commit_index(&ctx,2)==7); /* new majority lacks 4 */
    assert(!batch_reached_quorum(&ctx,10,2,2,2)); /* scalar count is insufficient */
    dynamic=false;assert(batch_reached_quorum(&ctx,10,2,2,2)); /* legacy control path */
    return 0;
}
'''
        with tempfile.TemporaryDirectory(prefix='raft-consensus-candidate-') as td:
            p=Path(td);(p/'case.c').write_text(src)
            build=subprocess.run([cc,'-std=c11','-Wall','-Wextra','-Werror','-I',str(ROOT/'include'),str(p/'case.c'),str(ROOT/'src/raft_membership.c'),'-o',str(p/'case')],capture_output=True,text=True)
            self.assertEqual(build.returncode,0,build.stdout+build.stderr)
            run=subprocess.run([str(p/'case')],capture_output=True,text=True)
            self.assertEqual(run.returncode,0,run.stdout+run.stderr)

if __name__=='__main__':unittest.main(verbosity=2)
