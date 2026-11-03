#!/usr/bin/env python3
"""Control membership configuration construction only; no network proof."""
from pathlib import Path
import re, subprocess, tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_consensus.c').read_text()
m=re.search(r'static bool\s+control_build_membership_change\([^)]*\)\s*\{.*?\n\}',s,re.S)
assert m
c=r'''
#include "raft_control_membership.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>
typedef uint32_t uint32;typedef uint64_t uint64;typedef uint16_t uint16;
#define PG_UINT16_MAX UINT16_MAX
''' + m.group(0) + r'''
int main(void) {
    RaftMembershipConfig g={0}, n;RaftMembershipMachine m;unsigned char a[16]={1},b[16]={2},c[16]={3},z[16]={0};
    g.identity.cluster_uuid[0]=9;g.identity.group_generation=1;
    g.phase=RAFT_MEMBERSHIP_STABLE;g.old_count=3;g.old_voters[0]=1;g.old_voters[1]=2;g.old_voters[2]=3;
    assert(!raft_membership_machine_init(&m,&g,0));
    assert(control_build_membership_change(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,4,a,1,1,&n));
    assert(!control_build_membership_change(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,4,z,1,1,&n));
    assert(control_build_membership_change(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,4,a,1,1,&n));
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,4,&n));
    assert(!control_build_membership_change(&m,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,4,b,2,1,&n));
    assert(!raft_membership_machine_commit(&m,1,1));
    assert(control_build_membership_change(&m,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,4,b,2,1,&n));
    assert(n.new_count==4 && n.new_voters[3]==4 && n.learner_count==0);
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,4,&n));
    assert(!raft_membership_machine_commit(&m,2,2));
    assert(!control_build_membership_change(&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,c,3,1,&n));
    assert(control_build_membership_change(&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,b,3,1,&n));
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,&n));
    assert(!raft_membership_machine_commit(&m,3,3));
    assert(m.committed.old_count==4 && m.committed.old_voters[3]==4);
    assert(control_build_membership_change(&m,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,2,c,4,1,&n));
    assert(n.new_count==3 && n.new_voters[0]==1 && n.new_voters[1]==3 && n.new_voters[2]==4);
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,2,&n));
    assert(!raft_membership_machine_commit(&m,4,4));
    assert(control_build_membership_change(&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,c,5,1,&n));
    return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'test.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),
                    str(p/'test.c'),str(root/'src/raft_membership.c'),str(root/'src/raft_control_membership.c'),str(root/'src/raft_membership_replay.c'),'-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test')],check=True)
    print('learner, promotion joint/final and removal joint/final configuration construction passed')
