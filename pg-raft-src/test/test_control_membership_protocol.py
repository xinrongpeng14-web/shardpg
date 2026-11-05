#!/usr/bin/env python3
"""Control/data config, fixed-barrier learner proof and request scan primitives.

These checks cannot authenticate peers or prove real Raft/physical durability.
"""
from pathlib import Path
import subprocess,tempfile
root=Path(__file__).resolve().parents[1]
c=r'''
#include "raft_control_membership.h"
#include "raft_membership_replay.h"
#include <assert.h>
#include <string.h>
#include <stdio.h>
int main(void) {
  for (unsigned group_case=0; group_case<2; group_case++) {
    RaftMembershipConfig g={0}, learner, joint, final, removed, removed_final;
    RaftMembershipMachine m;RaftControlCatchupEvidence e,bad;
    RaftControlDurableAck ack={0}, saved;
    RaftControlRequestScan scan;uint64_t index;int committed;
    unsigned char a[16]={1},b[16]={2},c[16]={3};
    g.identity.cluster_uuid[0]=9;g.identity.group_generation=1;
    if (group_case) { g.identity.group_id=102012; g.identity.group_generation=102013; }
    g.phase=RAFT_MEMBERSHIP_STABLE;g.old_count=3;g.old_voters[0]=1;g.old_voters[1]=2;g.old_voters[2]=3;
    assert(!raft_membership_machine_init(&m,&g,0));
    assert(!raft_control_build_change(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,4,a,1,1,&learner));
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,4,&learner));
    assert(!raft_membership_machine_commit(&m,1,1));assert(!raft_membership_machine_commit(&m,4,4));
    assert(!raft_control_ack_update(&ack,&m,1,5,&m.effective,5,4,5,4,4,1));
    assert(ack.valid && ack.peer_node==4 && ack.match_index==4 && ack.config_index==1);
    assert(!raft_control_ack_update(&ack,&m,1,5,&m.effective,5,4,5,3,4,1) && ack.match_index==4);
    saved=ack;assert(raft_control_ack_update(&ack,&m,1,5,&m.effective,4,4,5,4,4,1)<0 && !memcmp(&ack,&saved,sizeof ack));
    assert(raft_control_ack_update(&ack,&m,1,5,&m.effective,5,4,4,4,4,1)<0 && !memcmp(&ack,&saved,sizeof ack));
    assert(raft_control_ack_update(&ack,&m,1,5,&m.effective,5,4,5,4,4,0)<0 && !memcmp(&ack,&saved,sizeof ack));
    assert(raft_control_ack_update(&ack,&m,1,5,&m.effective,5,9,5,4,4,1)<0 && !memcmp(&ack,&saved,sizeof ack));
    ack.config.old_voters[2]=9;
    assert(raft_control_ack_update(&ack,&m,1,5,&m.effective,5,4,5,4,4,1)<0);ack=saved;
    memset(&e,0,sizeof e);e.target_node=4;e.leader_term=5;e.ack_term=5;
    e.ack_config_index=1;e.ack_config_term=1;e.local_last_index=4;e.local_commit_index=4;
    e.leader_match_index=4;e.remote_last_index=4;e.remote_commit_index=4;e.remote_applied_index=4;
    e.remote_committed=m.committed;e.remote_effective=m.committed;
    assert(!raft_control_validate_catchup(&m,5,&e,&ack));
    saved=ack;ack.group_id++;assert(raft_control_validate_catchup(&m,5,&e,&ack)<0);
    assert(raft_control_ack_update(&ack,&m,1,5,&m.effective,5,4,5,4,4,1)<0);ack=saved;
    bad=e;bad.target_node=3;assert(raft_control_validate_catchup(&m,5,&bad,&ack)<0);
    bad=e;bad.ack_term=4;assert(raft_control_validate_catchup(&m,5,&bad,&ack)<0);
    bad=e;bad.ack_config_index=0;assert(raft_control_validate_catchup(&m,5,&bad,&ack)<0);
    bad=e;bad.leader_match_index=3;assert(raft_control_validate_catchup(&m,5,&bad,&ack)<0);
    bad=e;bad.remote_applied_index=3;assert(raft_control_validate_catchup(&m,5,&bad,&ack)<0);
    bad=e;bad.remote_last_index=3;assert(raft_control_validate_catchup(&m,5,&bad,&ack)<0);
    bad=e;bad.remote_effective.identity.cluster_uuid[0]++;assert(raft_control_validate_catchup(&m,5,&bad,&ack)<0);
    bad=e;bad.remote_committed.identity.group_generation++;assert(raft_control_validate_catchup(&m,5,&bad,&ack)<0);
    bad=e;bad.remote_applied_index=5;assert(raft_control_validate_catchup(&m,5,&bad,&ack)<0);
    assert(!raft_control_build_change(&m,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,4,b,5,5,&joint));
    assert(joint.phase==RAFT_MEMBERSHIP_JOINT && joint.new_count==4 && !joint.learner_count);
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,4,&joint));
    assert(raft_control_validate_catchup(&m,5,&e,&ack)<0); /* no new proof while change pending */
    saved=ack;assert(raft_control_ack_update(&ack,&m,1,5,&learner,5,4,5,5,5,1)<0 && !memcmp(&ack,&saved,sizeof ack));
    assert(!raft_control_ack_update(&ack,&m,1,5,&m.effective,5,4,5,5,5,1));
    assert(ack.config_index==5 && ack.match_index==5); /* new config must receive a new ACK */
    assert(!raft_membership_machine_commit(&m,5,5));
    assert(!raft_control_build_change(&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,b,6,5,&final));
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,&final));
    assert(!raft_membership_machine_commit(&m,6,6));
    assert(!raft_control_build_change(&m,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,2,c,7,5,&removed));
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,2,&removed));
    assert(!raft_membership_machine_commit(&m,7,7));
    assert(!raft_control_build_change(&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,c,8,5,&removed_final));
    assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,&removed_final));
    assert(raft_control_outgoing_leader_pending(&m,2,5)==1);
    {
        char final_payload[RAFT_MEMBERSHIP_RECORD_MAX], wrong_payload[RAFT_MEMBERSHIP_RECORD_MAX];
        RaftMembershipConfig wrong=removed_final;
        assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_FINAL,0,&removed_final,final_payload,sizeof final_payload));
        assert(raft_control_outgoing_append_allowed(&m,2,5,5,7,5,7,8,5,final_payload)==1);
        assert(raft_control_outgoing_append_allowed(&m,2,5,5,8,5,8,0,0,NULL)==1);
        assert(!raft_control_outgoing_append_allowed(&m,2,5,6,8,5,8,0,0,NULL));
        assert(!raft_control_outgoing_append_allowed(&m,2,6,5,8,5,8,0,0,NULL));
        assert(!raft_control_outgoing_append_allowed(&m,1,5,5,8,5,8,0,0,NULL));
        assert(!raft_control_outgoing_append_allowed(&m,2,5,5,0,0,0,0,0,NULL));
        assert(!raft_control_outgoing_append_allowed(&m,2,5,5,8,5,9,0,0,NULL));
        assert(!raft_control_outgoing_append_allowed(&m,2,5,5,8,5,8,9,5,final_payload));
        assert(!raft_control_outgoing_append_allowed(&m,2,5,5,6,5,7,8,5,final_payload));
        assert(!raft_control_outgoing_append_allowed(&m,2,5,5,7,5,7,8,4,final_payload));
        assert(!raft_control_outgoing_append_allowed(&m,2,5,5,7,5,7,8,5,"{}"));
        wrong.change_id[0]++;
        assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_FINAL,0,&wrong,wrong_payload,sizeof wrong_payload));
        assert(!raft_control_outgoing_append_allowed(&m,2,5,5,7,5,7,8,5,wrong_payload));
    }

    assert(raft_control_outgoing_leader_pending(&m,1,5)==0);
    assert(raft_control_outgoing_leader_pending(&m,2,6)==0);
    assert(!raft_membership_machine_commit(&m,8,8));
    assert(raft_control_outgoing_leader_pending(&m,2,5)==0);
    assert(!raft_control_outgoing_append_allowed(&m,2,5,5,8,5,8,0,0,NULL));
    assert(!raft_control_request_scan_begin(&scan,b));
    assert(!raft_control_request_scan_observe(&scan,1,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,4,&learner));
    assert(!raft_control_request_scan_observe(&scan,5,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,4,&joint));
    assert(raft_control_request_scan_result(&scan,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,4,4,&index,&committed)==1 && index==5 && !committed);
    assert(raft_control_request_scan_result(&scan,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,3,5,&index,&committed)<0);
    assert(raft_control_request_scan_result(&scan,RAFT_MEMBERSHIP_EVENT_FINAL,0,5,&index,&committed)==0);
    assert(!raft_control_request_scan_observe(&scan,6,RAFT_MEMBERSHIP_EVENT_FINAL,0,&final));
    assert(raft_control_request_scan_result(&scan,RAFT_MEMBERSHIP_EVENT_FINAL,0,5,&index,&committed)==1 && index==6 && !committed);
    assert(raft_control_request_scan_result(&scan,RAFT_MEMBERSHIP_EVENT_FINAL,0,6,&index,&committed)==1 && index==6 && committed);
    assert(raft_control_request_scan_observe(&scan,6,RAFT_MEMBERSHIP_EVENT_FINAL,0,&final)<0);
    assert(raft_control_request_scan_result(&scan,RAFT_MEMBERSHIP_EVENT_FINAL,0,6,&index,&committed)<0);
    /* Group and generation are both bound even when a foreign entry has a
     * different UUID. A later matching FINAL cannot borrow another journal. */
    for (unsigned mismatch=0; mismatch<3; mismatch++) {
        RaftMembershipConfig foreign=joint;
        assert(!raft_control_request_scan_begin(&scan,b));
        assert(!raft_control_request_scan_observe(&scan,1,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,4,&learner));
        if (mismatch==0) foreign.identity.group_id++;
        if (mismatch==1) foreign.identity.group_generation++;
        if (mismatch==2) foreign.identity.cluster_uuid[0]++;
        foreign.change_id[0]=77;
        assert(raft_control_request_scan_observe(&scan,5,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,4,&foreign)<0);
    }
  }
    return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'test.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),
                    str(p/'test.c'),str(root/'src/raft_membership.c'),str(root/'src/raft_control_membership.c'),str(root/'src/raft_membership_replay.c'),
                    '-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test')],check=True)
    print('control/data changes, catch-up evidence, cross-group rejection and idempotent request scan passed')
