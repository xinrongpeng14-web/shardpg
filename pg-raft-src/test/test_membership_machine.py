#!/usr/bin/env python3
"""Exercise replay bookkeeping only; this does not prove consensus safety."""
import os
from pathlib import Path
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]

class MembershipMachineTest(unittest.TestCase):
    def test_append_commit_truncate(self):
        cc = shutil.which(os.environ.get('CC', 'cc'))
        if not cc:
            self.skipTest('C compiler unavailable')
        source = r'''
#include "raft_membership.h"
#include <assert.h>
#include <errno.h>
#include <string.h>
#include <stdio.h>
int main(void) {
    RaftMembershipMachine m={0}, before;
    RaftMembershipConfig base={0}, learn, joint, final, bad;
    uint32_t two[]={1,2}, three[]={1,2,4};
    RaftMembershipProgress progress[]={{1,10},{2,8},{3,1},{4,8}};
    uint64_t candidate=123;
    base.identity.cluster_uuid[0]=7; base.identity.group_id=10;
    base.identity.group_generation=11; base.phase=RAFT_MEMBERSHIP_STABLE;
    base.old_count=3; base.old_voters[0]=1;base.old_voters[1]=2;base.old_voters[2]=3;
    assert(!raft_membership_machine_init(&m,&base,2));
    assert(raft_membership_machine_quorum(&m,two,2)==1);
    learn=base; learn.config_index=4;learn.config_term=1;learn.change_id[0]=1;
    learn.learner_count=1;learn.learners[0]=4;
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,4,&learn));
    assert(m.has_pending && m.committed.learner_count==0 && m.effective.learner_count==1);
    before=m; assert(raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,4,&learn)==-1);
    assert(!memcmp(&before,&m,sizeof(m)));
    assert(raft_membership_machine_commit(&m,5,4)==-1);
    assert(!raft_membership_machine_commit(&m,3,4));
    assert(raft_membership_machine_truncate(&m,2)==-1);
    assert(!raft_membership_machine_truncate(&m,3));
    assert(!m.has_pending && m.effective.learner_count==0);
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,4,&learn));
    assert(!raft_membership_machine_commit(&m,4,4));
    assert(!m.has_pending && m.committed.learner_count==1);
    joint=learn; joint.phase=RAFT_MEMBERSHIP_JOINT; joint.config_index=5;
    joint.change_id[0]=2; joint.new_count=4; joint.new_voters[0]=1;joint.new_voters[1]=2;
    joint.new_voters[2]=3;joint.new_voters[3]=4; joint.learner_count=0;
    assert(raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,3,&joint)==-1);
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,4,&joint));
    assert(raft_membership_machine_quorum(&m,two,2)==0);
    assert(raft_membership_machine_quorum(&m,three,3)==1);
    assert(!raft_membership_commit_candidate(&m.effective,progress,4,&candidate) && candidate==8);
    progress[2].match_index=0;progress[3].match_index=0;
    assert(!raft_membership_commit_candidate(&m.effective,progress,4,&candidate) && candidate==0);
    progress[3].node_id=3;candidate=42;
    assert(raft_membership_commit_candidate(&m.effective,progress,4,&candidate)==-1 && candidate==42);
    progress[3].node_id=4;
    /* Exhaust every progress assignment in 0..3 and compare with a direct
     * old/new majority definition, including missing/zero progress. */
    for(unsigned mask=0;mask<256;mask++) {
        unsigned expected=0;
        for(unsigned j=0;j<4;j++) progress[j].match_index=(mask>>(2*j))&3;
        for(unsigned k=1;k<=3;k++) {
            unsigned old=0,newer=0;
            for(unsigned j=0;j<4;j++) if(progress[j].match_index>=k) {
                newer++;if(j<3)old++;
            }
            if(old>=2 && newer>=3) expected=k;
        }
        assert(!raft_membership_commit_candidate(&m.effective,progress,4,&candidate));
        assert(candidate==expected);
    }
    /* Independent old/new majorities, including non-overlapping sets. */
    {
        RaftMembershipConfig split=joint;
        RaftMembershipProgress p6[]={{1,0},{2,0},{3,0},{4,0},{5,0},{6,0}};
        split.new_count=3;split.new_voters[0]=4;split.new_voters[1]=5;split.new_voters[2]=6;
        for(unsigned mask=0;mask<729;mask++) {
            unsigned tmp=mask,expected=0;
            for(unsigned j=0;j<6;j++){p6[j].match_index=tmp%3;tmp/=3;}
            for(unsigned k=1;k<=2;k++) {
                unsigned a=0,b=0;
                for(unsigned j=0;j<3;j++){a+=p6[j].match_index>=k;b+=p6[j+3].match_index>=k;}
                if(a>=2 && b>=2) expected=k;
            }
            assert(!raft_membership_commit_candidate(&split,p6,6,&candidate));
            assert(candidate==expected);
        }
    }
    before=m;m.pending_target=3;
    assert(raft_membership_machine_quorum(&m,three,3)==-1);
    m=before;
    final=joint; final.phase=RAFT_MEMBERSHIP_STABLE;final.config_index=6;
    final.old_count=4;memcpy(final.old_voters,joint.new_voters,4*sizeof(uint32_t));final.new_count=0;
    assert(raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,&final)==-1);
    assert(!raft_membership_machine_commit(&m,5,5));
    bad=final;bad.change_id[0]=3;
    assert(raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,&bad)==-1);
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,&final));
    assert(!raft_membership_machine_truncate(&m,5));
    assert(m.effective.phase==RAFT_MEMBERSHIP_JOINT && !m.has_pending);
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,&final));
    assert(!raft_membership_machine_commit(&m,6,6));
    assert(m.committed.old_count==4 && !m.has_pending);
    assert(raft_membership_machine_commit(&m,5,6)==-1);
    joint=final; joint.phase=RAFT_MEMBERSHIP_JOINT; joint.config_index=7; joint.config_term=2;
    joint.change_id[0]=3; joint.new_count=3;
    joint.new_voters[0]=2;joint.new_voters[1]=3;joint.new_voters[2]=4;
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,1,&joint));
    assert(raft_membership_machine_quorum(&m,two,2)==0);
    assert(raft_membership_machine_quorum(&m,three,3)==1);
    assert(!raft_membership_machine_commit(&m,7,7));
    final=joint;final.phase=RAFT_MEMBERSHIP_STABLE;final.config_index=8;
    final.old_count=3;memcpy(final.old_voters,joint.new_voters,3*sizeof(uint32_t));final.new_count=0;
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,&final));
    assert(!raft_membership_machine_commit(&m,8,8));
    bad=final; bad.identity.cluster_uuid[0]=9; bad.config_index=9; bad.change_id[0]=4;
    assert(raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,5,&bad)==-1);
    assert(!raft_membership_machine_init(&m,&m.committed,8));
    assert(m.committed.old_count==3 && m.committed.old_voters[0]==2);
    puts("PASS membership machine replay invariants");
    return 0;
}
'''
        with tempfile.TemporaryDirectory(prefix='raft-machine-') as td:
            src=Path(td)/'case.c'; exe=Path(td)/'case';src.write_text(source)
            flags=['-fsanitize=address,undefined','-fno-omit-frame-pointer'] if os.environ.get('RAFT_MEMBERSHIP_SANITIZE')=='1' else []
            build=subprocess.run([cc,'-std=c11','-Wall','-Wextra','-Werror',*flags,'-I',str(ROOT/'include'),
                                  str(src),str(ROOT/'src/raft_membership.c'),'-o',str(exe)],capture_output=True,text=True)
            self.assertEqual(build.returncode,0,build.stdout+build.stderr)
            run=subprocess.run([str(exe)],capture_output=True,text=True)
            self.assertEqual(run.returncode,0,run.stdout+run.stderr)
            self.assertIn('PASS membership machine',run.stdout)

if __name__=='__main__':
    unittest.main(verbosity=2)
