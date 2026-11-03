#!/usr/bin/env python3
"""Standalone configuration codec and slot state checks; no Raft cluster.

No locking, durable bootstrap, election, quorum, crash or consensus behavior
is proven by this test. The module is not part of production yet.
"""
from pathlib import Path
import os
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


class MembershipPrimitiveTest(unittest.TestCase):
    def test_codec_and_slot_lifecycle(self):
        cc=shutil.which(os.environ.get("CC","cc"))
        if cc is None:
            self.skipTest("C compiler unavailable")
        program=r"""
#include "raft_membership.h"
#include <assert.h>
#include <errno.h>
#include <limits.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

static uint32_t crc(const unsigned char *p, size_t n) {
    uint32_t v=UINT32_MAX; size_t i; unsigned b;
    for(i=0;i<n;i++) { v^=p[i]; for(b=0;b<8;b++) v=(v>>1)^(UINT32_C(0xedb88320)&(uint32_t)-(int32_t)(v&1)); }
    return ~v;
}
static void put32(unsigned char *p,uint32_t v) { unsigned i; for(i=0;i<4;i++) p[i]=(unsigned char)(v>>(8*i)); }
static void recalc(unsigned char *p,size_t n) { put32(p+n-4,crc(p,n-4)); }
static RaftMembershipConfig stable(void) {
    RaftMembershipConfig c={0}; c.identity.cluster_uuid[0]=1; c.identity.group_id=0; c.identity.group_generation=9;
    c.phase=RAFT_MEMBERSHIP_STABLE; c.old_count=3; c.old_voters[0]=1; c.old_voters[1]=2; c.old_voters[2]=3;
    return c;
}
int main(void) {
    RaftMembershipConfig c=stable(),d={0},prior, bad;
    RaftGroupIdentity config_id={.cluster_uuid={1},.group_id=0,.group_generation=9};
    RaftGroupIdentity id={.cluster_uuid={1},.group_id=7,.group_generation=9};
    RaftGroupIdentity wrong={.cluster_uuid={1},.group_id=7,.group_generation=10};
    unsigned char blob[RAFT_MEMBERSHIP_MAX_BLOB], damaged[RAFT_MEMBERSHIP_MAX_BLOB];
    size_t n=0, need=0, i;
    assert(!raft_membership_encode_snapshot(&c,NULL,0,&need) && need==108);
    memset(blob,0xa5,sizeof(blob)); errno=0;
    assert(raft_membership_encode_snapshot(&c,blob,need-1,&n)==-1 && errno==EMSGSIZE && n==need && blob[0]==0xa5);
    assert(!raft_membership_encode_snapshot(&c,blob,sizeof(blob),&n) && n==need);
    assert(!raft_membership_decode_snapshot(blob,n,&d) && !memcmp(&c,&d,sizeof(c)));
    assert(!raft_membership_validate_snapshot_context(&d,&config_id,4,2));
    assert(raft_membership_validate_snapshot_context(&d,&wrong,4,2)==-1);
    RaftGroupIdentity wrong_cluster=config_id; wrong_cluster.cluster_uuid[0]=2;
    assert(raft_membership_validate_snapshot_context(&d,&wrong_cluster,4,2)==-1);
    c.config_index=4; c.config_term=2;
    assert(!raft_membership_validate_snapshot_context(&c,&config_id,4,2));
    assert(raft_membership_validate_snapshot_context(&c,&config_id,4,3)==-1);
    assert(raft_membership_validate_snapshot_context(&c,&config_id,3,2)==-1);
    assert(raft_membership_validate_snapshot_context(&c,&config_id,5,1)==-1);

    c.phase=RAFT_MEMBERSHIP_JOINT; c.config_index=8; c.config_term=3; c.change_id[0]=1;
    c.new_count=3; c.new_voters[0]=2; c.new_voters[1]=3; c.new_voters[2]=4;
    c.learner_count=2; c.learners[0]=5; c.learners[1]=6;
    /* Enumerate every ACK subset, check both overlapping majorities. */
    for(unsigned mask=0;mask<16;mask++) {
        uint32_t acks[4]; unsigned na=0, old_votes=0, new_votes=0;
        for(unsigned bit=0;bit<4;bit++) if(mask&(1U<<bit)) {
            acks[na++]=bit+1; if(bit<3)old_votes++; if(bit>0)new_votes++;
        }
        assert(raft_membership_has_quorum(&c,acks,na)==(old_votes>=2 && new_votes>=2));
    }
    uint32_t duplicate_acks[]={2,2}; errno=0;
    assert(raft_membership_has_quorum(&c,duplicate_acks,2)==-1 && errno==EINVAL);
    uint32_t old_and_learner[]={1,2,5}; assert(raft_membership_has_quorum(&c,old_and_learner,3)==0);
    assert(raft_membership_is_voter(&c,1)==1 && raft_membership_is_voter(&c,4)==1);
    assert(raft_membership_is_voter(&c,5)==0);

    /* Learner first, then joint promotion/final, then joint removal/final.
     * These helpers validate shapes only, not any durable commit/readiness. */
    RaftMembershipConfig s=stable(), learner=s, joint, final, removal, removed;
    learner.config_index=1; learner.config_term=1; learner.change_id[0]=1;
    learner.learner_count=1; learner.learners[0]=4;
    assert(!raft_membership_validate_learner_add(&s,&learner,4));
    bad=learner; bad.change_id[0]=0; assert(raft_membership_validate_learner_add(&s,&bad,4)==-1);
    bad=learner; bad.old_voters[2]=4; assert(raft_membership_validate_learner_add(&s,&bad,4)==-1);
    joint=learner; joint.phase=RAFT_MEMBERSHIP_JOINT; joint.config_index=2; joint.change_id[0]=2;
    joint.learner_count=0; joint.learners[0]=0; joint.new_count=4;
    for(i=0;i<4;i++)joint.new_voters[i]=(uint32_t)i+1;
    assert(!raft_membership_validate_joint_change(&learner,&joint,4,RAFT_MEMBERSHIP_PROMOTE));
    bad=joint; bad.change_id[0]=1;
    assert(raft_membership_validate_joint_change(&learner,&bad,4,RAFT_MEMBERSHIP_PROMOTE)==-1);
    assert(raft_membership_validate_joint_change(&s,&joint,4,RAFT_MEMBERSHIP_PROMOTE)==-1);
    final=joint; final.phase=RAFT_MEMBERSHIP_STABLE; final.config_index=3;
    final.old_count=4; for(i=0;i<4;i++)final.old_voters[i]=(uint32_t)i+1;
    final.new_count=0; memset(final.new_voters,0,sizeof(final.new_voters));
    assert(!raft_membership_validate_joint_final(&joint,&final));
    bad=final; bad.change_id[0]=3; assert(raft_membership_validate_joint_final(&joint,&bad)==-1);
    removal=final; removal.phase=RAFT_MEMBERSHIP_JOINT; removal.config_index=4; removal.change_id[0]=3;
    removal.new_count=3; removal.new_voters[0]=2; removal.new_voters[1]=3; removal.new_voters[2]=4;
    assert(!raft_membership_validate_joint_change(&final,&removal,1,RAFT_MEMBERSHIP_REMOVE));
    removed=removal; removed.phase=RAFT_MEMBERSHIP_STABLE; removed.config_index=5;
    removed.old_count=3; removed.old_voters[0]=2; removed.old_voters[1]=3; removed.old_voters[2]=4;
    removed.old_voters[3]=0; removed.new_count=0; memset(removed.new_voters,0,sizeof(removed.new_voters));
    assert(!raft_membership_validate_joint_final(&removal,&removed));
    /* An ACK from the now-removed source must not replace an unavailable voter. */
    uint32_t wrong_quorum[]={1,2}; assert(raft_membership_has_quorum(&removed,wrong_quorum,2)==0);
    assert(!raft_membership_encode_snapshot(&c,blob,sizeof(blob),&n));
    assert(!raft_membership_decode_snapshot(blob,n,&d) && !memcmp(&c,&d,sizeof(c)));
    /* Every single-bit alteration, including CRC, is rejected. */
    prior=d;
    for(i=0;i<n;i++) { memcpy(damaged,blob,n); damaged[i]^=1; errno=0;
        assert(raft_membership_decode_snapshot(damaged,n,&d)==-1 && errno==EILSEQ);
        assert(!memcmp(&d,&prior,sizeof(d))); }
    assert(raft_membership_decode_snapshot(blob,n-1,&d)==-1);
    /* Valid checksums do not excuse invalid member order / reserved bits. */
    memcpy(damaged,blob,n); put32(damaged+92,2); recalc(damaged,n);
    assert(raft_membership_decode_snapshot(damaged,n,&d)==-1);
    memcpy(damaged,blob,n); damaged[74]=1; recalc(damaged,n);
    assert(raft_membership_decode_snapshot(damaged,n,&d)==-1);
    bad=c; bad.learners[0]=4; assert(raft_membership_config_validate(&bad)==-1);
    bad=c; bad.old_voters[0]=0; assert(raft_membership_config_validate(&bad)==-1);
    bad=c; bad.old_voters[0]=65535; assert(raft_membership_config_validate(&bad)==-1);
    bad=c; bad.config_term=0; assert(raft_membership_config_validate(&bad)==-1);
    bad=c; memset(bad.change_id,0,sizeof(bad.change_id)); assert(raft_membership_config_validate(&bad)==-1);
    bad=c; bad.new_count=3; memcpy(bad.new_voters,bad.old_voters,3*sizeof(uint32_t));
    assert(raft_membership_config_validate(&bad)==-1);
    bad=c; bad.phase=99; assert(raft_membership_config_validate(&bad)==-1);
    bad=stable(); bad.old_count=32; for(i=0;i<32;i++)bad.old_voters[i]=(uint32_t)i+1;
    bad.learner_count=1; bad.learners[0]=33; bad.config_index=1; bad.config_term=1;
    assert(raft_membership_config_validate(&bad)==-1);

    /* RSN2 carries exact boundaries, both maps and the committed config;
     * callers must still prove actual snapshot/config provenance. */
    unsigned char snapshot[2048], snap_copy[2048]; size_t snap_len=0, snap_need=0;
    const char nodes[]="[{\"node_id\":1}]", partitions[]="[]";
    RaftControlSnapshotView view={0}, saved_view;
    assert(!raft_control_snapshot_encode(8,3,nodes,strlen(nodes),partitions,strlen(partitions),
                                         &c,&config_id,NULL,0,&snap_need));
    assert(snap_need<sizeof(snapshot));
    assert(!raft_control_snapshot_encode(8,3,nodes,strlen(nodes),partitions,strlen(partitions),
                                         &c,&config_id,snapshot,sizeof(snapshot),&snap_len));
    assert(snap_len==snap_need);
    assert(!raft_control_snapshot_decode(snapshot,snap_len,&config_id,8,3,&view));
    assert(view.node_map_len==strlen(nodes) && !memcmp(view.node_map,nodes,view.node_map_len));
    assert(view.partition_map_len==strlen(partitions) && !memcmp(view.partition_map,partitions,view.partition_map_len));
    assert(!memcmp(&view.config,&c,sizeof(c)));
    assert(raft_control_snapshot_decode(snapshot,snap_len,&wrong_cluster,8,3,&view)==-1);
    assert(raft_control_snapshot_decode(snapshot,snap_len,&config_id,9,3,&view)==-1);
    assert(raft_control_snapshot_decode(snapshot,snap_len,&config_id,8,4,&view)==-1);
    saved_view=view;
    for(i=0;i<snap_len;i++) { memcpy(snap_copy,snapshot,snap_len); snap_copy[i]^=1;
        assert(raft_control_snapshot_decode(snap_copy,snap_len,&config_id,8,3,&view)==-1);
        assert(!memcmp(&view,&saved_view,sizeof(view))); }
    memcpy(snap_copy,snapshot,snap_len); put32(snap_copy+32,UINT32_MAX); recalc(snap_copy,snap_len);
    assert(raft_control_snapshot_decode(snap_copy,snap_len,&config_id,8,3,&view)==-1);
    memcpy(snap_copy,snapshot,snap_len); snap_copy[48]=0; recalc(snap_copy,snap_len);
    assert(raft_control_snapshot_decode(snap_copy,snap_len,&config_id,8,3,&view)==-1);
    assert(raft_control_snapshot_encode(8,3,nodes,SIZE_MAX,partitions,strlen(partitions),
                                        &c,&config_id,NULL,0,&snap_need)==-1);

    /* No lock is supplied here: production must protect all calls itself. */
    RaftSlotLifecycle slot={0}; RaftSlotPin p={0}, duplicate, p2={0};
    RaftGroupTombstoneEvidence ev={0};
    assert(!raft_slot_activate(&slot,&id,1) && slot.slot_generation==1);
    assert(!raft_slot_pin(&slot,&id,&p)); duplicate=p;
    assert(!raft_slot_pin(&slot,&id,&p2) && slot.pin_count==2);
    errno=0; assert(raft_slot_begin_close(&slot,&id,1,1)==-1 && errno==EDEADLK);
    assert(!raft_slot_begin_close(&slot,&id,1,0));
    RaftSlotPin third={0}; errno=0; assert(raft_slot_pin(&slot,&id,&third)==-1 && errno==ESTALE);
    assert(raft_slot_drained(&slot,&id,1)==0);
    ev.identity=id; ev.tombstone_index=10; ev.tombstone_term=2; ev.committed_index=10;
    RaftGroupTombstoneEvidence decoded_ev={0}; size_t tomb_len=0;
    assert(!raft_group_tombstone_encode(&ev,blob,sizeof(blob),&tomb_len) && tomb_len==RAFT_GROUP_TOMBSTONE_BLOB_SIZE);
    assert(!raft_group_tombstone_decode(blob,tomb_len,&decoded_ev) && !memcmp(&ev,&decoded_ev,sizeof(ev)));
    for(i=0;i<tomb_len;i++) { memcpy(damaged,blob,tomb_len); damaged[i]^=1;
        assert(raft_group_tombstone_decode(damaged,tomb_len,&decoded_ev)==-1); }
    decoded_ev=ev; decoded_ev.identity.group_id=0;
    assert(raft_group_tombstone_validate(&decoded_ev)==-1);
    errno=0; assert(raft_slot_retire_after_tombstone(&slot,&ev,1)==-1 && errno==EBUSY);
    assert(!raft_slot_unpin(&slot,&p)); errno=0;
    assert(raft_slot_unpin(&slot,&duplicate)==-1 && errno==ESTALE && slot.pin_count==1);
    assert(!raft_slot_unpin(&slot,&p2) && raft_slot_drained(&slot,&id,1)==1);
    ev.committed_index=9; assert(raft_slot_retire_after_tombstone(&slot,&ev,1)==-1);
    ev.committed_index=10; assert(!raft_slot_retire_after_tombstone(&slot,&ev,1));
    errno=0; assert(raft_slot_activate(&slot,&wrong,2)==-1 && errno==ESTALE);
    assert(!raft_slot_activate(&slot,&wrong,1) && slot.slot_generation==2);
    errno=0; assert(raft_slot_begin_close(&slot,&wrong,1,0)==-1 && errno==ESTALE);
    errno=0; assert(raft_slot_unpin(&slot,&duplicate)==-1 && errno==ESTALE);

    /* Even if a buggy caller accidentally creates two slots for the same
     * identity, one slot's copied token must not release the other's pin. */
    RaftSlotLifecycle one={0},other={0}; RaftSlotPin own={0},foreign={0};
    assert(!raft_slot_activate(&one,&wrong,1)); assert(!raft_slot_activate(&other,&wrong,2));
    assert(!raft_slot_pin(&one,&wrong,&own)); assert(!raft_slot_pin(&other,&wrong,&foreign));
    assert(own.slot_generation==foreign.slot_generation && own.ticket==foreign.ticket);
    errno=0; assert(raft_slot_unpin(&other,&own)==-1 && errno==ESTALE && other.pin_count==1);
    assert(!raft_slot_unpin(&one,&own)); assert(!raft_slot_unpin(&other,&foreign));

    /* Exhaustion is explicit rather than wrapping ticket or pin counters. */
    RaftSlotPin pins[RAFT_SLOT_MAX_PINS]={0};
    for(i=0;i<RAFT_SLOT_MAX_PINS;i++) assert(!raft_slot_pin(&slot,&wrong,&pins[i]));
    errno=0; assert(raft_slot_pin(&slot,&wrong,&third)==-1 && errno==ENOSPC);
    for(i=0;i<RAFT_SLOT_MAX_PINS;i++) assert(!raft_slot_unpin(&slot,&pins[i]));
    slot.next_ticket=UINT64_MAX; errno=0;
    assert(raft_slot_pin(&slot,&wrong,&third)==-1 && errno==EOVERFLOW);
    puts("PASS membership codec/context and externally locked slot primitives");
    return 0;
}
"""
        with tempfile.TemporaryDirectory(prefix="raft-membership-",dir=os.environ.get("TEST_TMPDIR")) as td:
            cfile=Path(td)/"case.c"; binary=Path(td)/"case"
            cfile.write_text(program)
            sanitize = (["-fsanitize=address,undefined", "-fno-omit-frame-pointer"]
                        if os.environ.get("RAFT_MEMBERSHIP_SANITIZE") == "1" else [])
            build=subprocess.run([cc,"-std=c11","-Wall","-Wextra","-Werror","-O0",*sanitize,
                                  "-I",str(ROOT/"include"),str(cfile),str(ROOT/"src/raft_membership.c"),"-o",str(binary)],
                                 text=True,capture_output=True,timeout=60)
            self.assertEqual(build.returncode,0,build.stdout+build.stderr)
            result=subprocess.run([str(binary)],text=True,capture_output=True,timeout=30)
            self.assertEqual(result.returncode,0,result.stdout+result.stderr)
            self.assertIn("PASS membership codec",result.stdout)
            print(result.stdout,end="")


if __name__=="__main__":
    unittest.main(verbosity=2)
