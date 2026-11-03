#!/usr/bin/env python3
"""Exercise actual config-identity fence independently of network timing."""
from pathlib import Path
import re
import subprocess
import tempfile
root=Path(__file__).resolve().parents[1]
source=(root/'src/raft_consensus.c').read_text()
m=re.search(r'static bool\s+group_membership_matches_locked\(RaftGroupCtx \*ctx, const RaftMembershipMachine \*before\)\s*\{.*?\n\}',source,re.S)
assert m
c=r'''
#include "raft_membership.h"
#include <stdbool.h>
#include <assert.h>
#include <string.h>
typedef struct { bool available; RaftMembershipMachine current; } RaftGroupCtx;
static bool group_membership_machine_locked(RaftGroupCtx *ctx,RaftMembershipMachine *out) {
    if(!ctx->available) return false;
    *out=ctx->current;return true;
}
''' + m.group(0) + r'''
int main(void) {
    RaftGroupCtx ctx={0};RaftMembershipConfig a={0}, b;
    RaftMembershipMachine before;
    a.identity.cluster_uuid[0]=1;a.identity.group_generation=1;
    a.phase=RAFT_MEMBERSHIP_STABLE;a.old_count=3;
    a.old_voters[0]=1;a.old_voters[1]=2;a.old_voters[2]=3;
    assert(!raft_membership_machine_init(&before,&a,5));
    ctx.available=true;ctx.current=before;
    assert(group_membership_matches_locked(&ctx,&before));
    ctx.current.log_commit_index=6;
    assert(group_membership_matches_locked(&ctx,&before)); /* unchanged effective config */
    b=a;b.old_voters[2]=4;
    assert(!raft_membership_machine_init(&ctx.current,&b,6));
    assert(!group_membership_matches_locked(&ctx,&before)); /* changed voters */
    ctx.current=before;ctx.available=false;
    assert(!group_membership_matches_locked(&ctx,&before)); /* unavailable proof */
    return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'test.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),
                    str(p/'test.c'),str(root/'src/raft_membership.c'),'-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test')],check=True)
    print('election rejects changed or unavailable effective configuration')
