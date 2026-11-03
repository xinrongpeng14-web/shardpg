#!/usr/bin/env python3
"""Run the actual Raft commit-index function against sparse peer fixtures.

No cluster is started. Stubbed membership and log lookup are intentional;
this tests the numeric boundary, not Raft reconfiguration or network safety.
"""
from pathlib import Path
import os
import re
import shutil
import subprocess
import tempfile
import unittest

SOURCE = Path(__file__).resolve().parents[1] / "src/raft_consensus.c"


class CommitQuorumBoundaryTest(unittest.TestCase):
    def test_known_group_rejects_nonvoter_candidate(self):
        compiler = shutil.which(os.environ.get("CC", "cc"))
        if compiler is None:
            self.skipTest("C compiler unavailable")
        source = SOURCE.read_text()
        functions = []
        for name in ("group_membership_known", "group_has_member", "known_voters_allow_request"):
            match = re.search(r"static bool\s+" + name + r"\([^;]*?\)\s*\{.*?\n\}", source, re.S)
            self.assertIsNotNone(match, name)
            functions.append(match.group(0))
        program = r"""
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
typedef int64_t int64;
#define RAFT_CONTROL_GROUP 0
#define SpinLockAcquire(p) ((void)(p))
#define SpinLockRelease(p) ((void)(p))
typedef struct { bool in_use, config_from_log; int64 group_id; int n_members; int members[32]; } FakeGroup;
typedef struct { int64 group_id; FakeGroup *g; } RaftGroupCtx;
typedef struct { int mutex; } FakeGroups;
static FakeGroups groups;
static FakeGroups *RaftGroups = &groups;
static int pg_raft_node_id;
static int control_genesis[32]={1,2,3}, control_genesis_count=3;
static bool control_genesis_loaded=true, control_genesis_failed=false;
static bool control_rli_ready=true;
""" + "\n".join(functions) + r"""
int main(void) {
    FakeGroup g = { .in_use=true, .group_id=42, .n_members=2, .members={2,3} };
    RaftGroupCtx ctx = { .group_id=42, .g=&g };
    pg_raft_node_id=2;
    assert(!known_voters_allow_request(&ctx, 3)); /* data config lacks durable proof */
    assert(!known_voters_allow_request(&ctx, 1));
    pg_raft_node_id=4;
    assert(!known_voters_allow_request(&ctx, 3)); /* receiver outside group */
    pg_raft_node_id=2;
    g.in_use=false;
    assert(!known_voters_allow_request(&ctx, 3)); /* slot no longer live */
    g.in_use=true; g.group_id=43;
    assert(!known_voters_allow_request(&ctx, 3)); /* slot now belongs elsewhere */
    g.group_id=42; g.n_members=0;
    assert(!known_voters_allow_request(&ctx, 3)); /* unknown data never votes */
    ctx.group_id=0; g.group_id=0;
    assert(known_voters_allow_request(&ctx, 3));
    assert(!known_voters_allow_request(&ctx, 4)); /* control-group nonvoter */
    control_genesis_loaded=false;
    assert(!known_voters_allow_request(&ctx, 3));
    control_genesis_loaded=true;g.config_from_log=true;
    assert(!known_voters_allow_request(&ctx, 3)); /* dynamic config fenced */
    g.config_from_log=false;control_rli_ready=false;
    assert(!known_voters_allow_request(&ctx, 3)); /* local ledger unavailable */
    return 0;
}
"""
        with tempfile.TemporaryDirectory(prefix="raft-voter-eligibility-") as td:
            cfile, binary = Path(td) / "case.c", Path(td) / "case"
            cfile.write_text(program)
            build = subprocess.run([compiler, "-std=c11", "-Wall", "-Wextra", "-Werror",
                                    str(cfile), "-o", str(binary)],
                                   text=True, capture_output=True, timeout=30)
            self.assertEqual(build.returncode, 0, build.stdout + build.stderr)
            run = subprocess.run([str(binary)], text=True, capture_output=True, timeout=10)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)

    def test_sparse_and_complete_voter_sets(self):
        # The dedicated integration harness exercises the production
        # candidate function with missing voters and term checks.
        from test_consensus_commit_candidate import ConsensusCandidateTest
        ConsensusCandidateTest('test_sparse_voters_and_current_term').test_sparse_voters_and_current_term()

    def test_quorum_liveness_excludes_outgoing_replicas(self):
        compiler = shutil.which(os.environ.get("CC", "cc"))
        if compiler is None:
            self.skipTest("C compiler unavailable")
        match = re.search(
            r"static bool\s+group_quorum_alive_excl\(int64 gid, int exclude_node\)\s*\{.*?\n\}",
            SOURCE.read_text(), re.S,
        )
        self.assertIsNotNone(match)
        program = r"""
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>
typedef int64_t int64;
typedef int64_t TimestampTz;
#define RAFT_MAX_PEERS 32
#define RAFT_LEADER 2
#define RAFT_FOLLOWER 0
#define SpinLockAcquire(p) ((void)(p))
#define SpinLockRelease(p) ((void)(p))
typedef struct { int mutex, state; } FakeCons;
typedef struct { int mutex; TimestampTz peer_last_ack[32], peer_last_fail[32]; } FakeLog;
typedef struct { bool hs_failed; } FakeGroup;
typedef struct { FakeCons *cons; FakeLog *log; FakeGroup *g; } RaftGroupCtx;
typedef struct { int node_id; } FakePeer;
static FakeCons cons = {0, RAFT_LEADER};
static FakeLog logstate;
static FakeGroup group;
static FakePeer peers[32];
static int n_peers, pg_raft_node_id = 1, pg_raft_election_timeout_ms = 1000;
static bool pg_raft_raft_enabled = true, restored = true;
static void *RaftGroups = &group;
static bool eligible[33], destination[32];
static void parse_peers(void) {}
static bool raft_group_ctx(int64 gid, RaftGroupCtx *ctx) {
    if (gid != 42) return false;
    ctx->cons = &cons; ctx->log = &logstate; ctx->g = &group; return true;
}
static bool group_has_member(RaftGroupCtx *ctx, int id) { (void)ctx; return eligible[id]; }
static bool raft_log_is_restored(RaftGroupCtx *ctx) { (void)ctx; return restored; }
static bool peer_in_group(RaftGroupCtx *ctx, int i) { (void)ctx; return destination[i]; }
static int cluster_majority(RaftGroupCtx *ctx) { (void)ctx; return 2; }
static TimestampTz GetCurrentTimestamp(void) { return 100; }
static bool TimestampDifferenceExceeds(TimestampTz a, TimestampTz b, long ms) {
    (void)a; (void)b; (void)ms; return false;
}
""" + match.group(0) + r"""
int main(void) {
    n_peers=3;
    peers[0].node_id=1; peers[1].node_id=2; peers[2].node_id=3;
    eligible[1]=true; eligible[2]=true; eligible[3]=false;
    destination[1]=true; destination[2]=true;
    logstate.peer_last_ack[2]=99; /* removed voter 3 still gets replication */
    assert(!group_quorum_alive_excl(42, 0));
    logstate.peer_last_ack[1]=99;
    assert(group_quorum_alive_excl(42, 0));
    assert(!group_quorum_alive_excl(42, 2));
    restored=false;
    assert(!group_quorum_alive_excl(42, 0));
    return 0;
}
"""
        with tempfile.TemporaryDirectory(prefix="raft-quorum-liveness-") as td:
            cfile, binary = Path(td) / "case.c", Path(td) / "case"
            cfile.write_text(program)
            build = subprocess.run([compiler, "-std=c11", "-Wall", "-Wextra", "-Werror",
                                    str(cfile), "-o", str(binary)],
                                   text=True, capture_output=True, timeout=30)
            self.assertEqual(build.returncode, 0, build.stdout + build.stderr)
            run = subprocess.run([str(binary)], text=True, capture_output=True, timeout=10)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)


if __name__ == "__main__":
    unittest.main(verbosity=2)
