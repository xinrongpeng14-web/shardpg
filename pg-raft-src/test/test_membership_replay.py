#!/usr/bin/env python3
"""Canonical membership records and fail-closed journal replay, no live voting."""
from pathlib import Path
import subprocess
import tempfile

ROOT = Path(__file__).resolve().parents[1]
SOURCE = r'''
#include "raft_membership_replay.h"
#include <assert.h>
#include <string.h>
#include <stdio.h>
int main(void) {
    RaftMembershipConfig g={0}, learn, joint, final, decoded, wrong, maximum;
    RaftMembershipReplay r, before;
    RaftMembershipMachine m;
    RaftMembershipEvent ev;
    uint32_t target;
    char a[768], b[768], c[768], invalid[768];
    g.identity.cluster_uuid[0]=42;g.identity.group_id=14;g.identity.group_generation=15;
    g.phase=RAFT_MEMBERSHIP_STABLE;g.old_count=1;g.old_voters[0]=1;
    learn=g;learn.config_index=2;learn.config_term=1;learn.change_id[0]=1;
    learn.learner_count=1;learn.learners[0]=2;
    joint=learn;joint.config_index=3;joint.config_term=1;joint.change_id[0]=2;
    joint.phase=RAFT_MEMBERSHIP_JOINT;joint.new_count=2;joint.new_voters[0]=1;
    joint.new_voters[1]=2;joint.learner_count=0;
    final=joint;final.config_index=4;final.config_term=2;final.phase=RAFT_MEMBERSHIP_STABLE;
    final.old_count=2;final.old_voters[1]=2;final.new_count=0;
    assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,2,&learn,a,sizeof a));
    assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,2,&joint,b,sizeof b));
    assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_FINAL,0,&final,c,sizeof c));
    assert(!raft_membership_record_decode(a,2,1,&ev,&target,&decoded));
    assert(ev==RAFT_MEMBERSHIP_EVENT_LEARNER_ADD && target==2 && decoded.identity.group_id==14);
    assert(raft_membership_record_decode(a,2,2,&ev,&target,&decoded)<0);
    strcpy(invalid,a);invalid[strlen(invalid)-4] = 'X';
    assert(raft_membership_record_decode(invalid,2,1,&ev,&target,&decoded)<0);
    assert(raft_membership_record_decode("{\"v\":1,\"event\":99999999999999999999999,\"target\":2,\"config\":\"00\"}",2,1,&ev,&target,&decoded)<0);
    maximum=joint;maximum.old_count=32;maximum.new_count=31;
    for(unsigned i=0;i<32;i++) maximum.old_voters[i]=i+1;
    for(unsigned i=0;i<31;i++) maximum.new_voters[i]=i+1;
    assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,32,&maximum,invalid,sizeof invalid));
    assert(strlen(invalid)<768 && !raft_membership_record_decode(invalid,3,1,&ev,&target,&decoded));
    assert(!raft_membership_replay_begin(&r,&g,4,3));
    assert(raft_membership_replay_entry(&r,2,1,a)<0);
    assert(!raft_membership_replay_entry(&r,1,1,NULL));
    before=r;wrong=learn;wrong.identity.group_generation++;
    assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,2,&wrong,invalid,sizeof invalid));
    assert(raft_membership_replay_entry(&r,2,1,invalid)<0 && !memcmp(&r,&before,sizeof r));
    assert(!raft_membership_replay_entry(&r,2,1,a));
    assert(!raft_membership_replay_entry(&r,3,1,b));
    assert(raft_membership_replay_finish(&r,&m)<0);
    assert(!raft_membership_replay_entry(&r,4,2,c));
    assert(!raft_membership_replay_finish(&r,&m));
    assert(m.committed.phase==RAFT_MEMBERSHIP_JOINT && m.effective.phase==RAFT_MEMBERSHIP_STABLE && m.has_pending);
    assert(!raft_membership_machine_truncate(&m,3));
    assert(m.effective.phase==RAFT_MEMBERSHIP_JOINT && !m.has_pending);
    assert(!raft_membership_replay_begin(&r,&g,3,2));
    assert(!raft_membership_replay_entry(&r,1,1,NULL));
    assert(!raft_membership_replay_entry(&r,2,1,a));
    assert(!raft_membership_replay_entry(&r,3,1,b));
    assert(!raft_membership_replay_finish(&r,&m));
    assert(m.committed.phase==RAFT_MEMBERSHIP_STABLE && m.effective.phase==RAFT_MEMBERSHIP_JOINT && m.has_pending);
    assert(!raft_membership_machine_truncate(&m,2));
    assert(m.effective.phase==RAFT_MEMBERSHIP_STABLE && m.effective.learner_count==1);
    /* A second config cannot follow an uncommitted first change. */
    assert(!raft_membership_replay_begin(&r,&g,3,1));
    assert(!raft_membership_replay_entry(&r,1,1,NULL));
    assert(!raft_membership_replay_entry(&r,2,1,a));
    before=r;assert(raft_membership_replay_entry(&r,3,1,b)<0 && !memcmp(&r,&before,sizeof r));
    assert(!raft_membership_replay_begin(&r,&g,4,4));
    assert(!raft_membership_replay_entry(&r,1,1,NULL));
    assert(!raft_membership_replay_entry(&r,2,1,a));
    assert(!raft_membership_replay_entry(&r,3,1,b));
    assert(!raft_membership_replay_entry(&r,4,2,c));
    assert(!raft_membership_replay_finish(&r,&m) && m.committed.old_count==2 && !m.has_pending);
    g.identity.group_id=0;g.identity.group_generation=1;g.old_count=3;
    g.old_voters[0]=1;g.old_voters[1]=2;g.old_voters[2]=3;
    learn=g;learn.config_index=1;learn.config_term=1;learn.change_id[0]=9;
    learn.learner_count=1;learn.learners[0]=4;
    assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,4,&learn,a,sizeof a));
    assert(raft_membership_replay_begin(&r,&g,1,1)<0); /* data bootstrap cannot use group0 */
    assert(!raft_membership_replay_begin_control(&r,&g,1,1));
    assert(!raft_membership_replay_entry(&r,1,1,a));
    assert(!raft_membership_replay_finish(&r,&m) && m.committed.learner_count==1);
    puts("membership RDL payload replay tests passed");
}
'''
with tempfile.TemporaryDirectory() as d:
    source = Path(d) / 'replay.c'
    source.write_text(SOURCE)
    binary = Path(d) / 'replay'
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(ROOT/'include'),
                    str(ROOT/'src/raft_membership.c'),str(ROOT/'src/raft_membership_replay.c'),
                    str(source),'-o',str(binary)],check=True)
    subprocess.run([str(binary)],check=True)
