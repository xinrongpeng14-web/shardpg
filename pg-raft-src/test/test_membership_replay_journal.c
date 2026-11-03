/* Integration of membership replay with the standalone RDL, not PostgreSQL
 * group creation or a real voter protocol. Use only a temporary directory. */
#include "raft_membership_replay.h"
#include "raft_durable_log.h"
#include <assert.h>
#include <stdio.h>
#include <string.h>

static void replay(RaftDurableLog *log, const RaftMembershipConfig *genesis,
                   RaftMembershipMachine *machine)
{
    RaftMembershipReplay r;
    uint64_t last, commit, i, term;
    const void *payload;
    size_t len;
    assert(!rdl_last_index(log, &last) && !rdl_commit_index(log, &commit));
    assert(!raft_membership_replay_begin(&r, genesis, last, commit));
    for(i=1; i<=last; i++) {
        assert(!rdl_get(log,i,&term,&payload,&len));
        assert(len > 0 && ((const char *)payload)[len-1] == 0);
        assert(!raft_membership_replay_entry(&r,i,term,payload));
    }
    assert(!raft_membership_replay_finish(&r,machine));
}

int main(int argc,char **argv)
{
    RdlIdentity id={0}, wrong;
    RaftMembershipConfig g={0}, learn, joint;
    RaftMembershipMachine machine;
    RaftDurableLog *log;
    char a[768],b[768];
    assert(argc==2);
    id.cluster_uuid[0]=9;id.group=14;id.generation=15;id.node_id=1;id.local_incarnation=1;
    memcpy(g.identity.cluster_uuid,id.cluster_uuid,16);g.identity.group_id=14;
    g.identity.group_generation=15;g.phase=RAFT_MEMBERSHIP_STABLE;g.old_count=1;g.old_voters[0]=1;
    learn=g;learn.config_index=1;learn.config_term=1;learn.change_id[0]=1;
    learn.learner_count=1;learn.learners[0]=2;
    joint=learn;joint.config_index=2;joint.change_id[0]=2;joint.phase=RAFT_MEMBERSHIP_JOINT;
    joint.learner_count=0;joint.new_count=2;joint.new_voters[0]=1;joint.new_voters[1]=2;
    assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,2,&learn,a,sizeof a));
    assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,2,&joint,b,sizeof b));
    log=rdl_create(argv[1],&id);assert(log);
    assert(!rdl_append(log,1,1,a,strlen(a)+1) && !rdl_commit(log,1));
    assert(!rdl_append(log,2,1,b,strlen(b)+1));
    rdl_close(log);
    wrong=id;wrong.local_incarnation=2;assert(!rdl_open(argv[1],&wrong,1));
    log=rdl_open(argv[1],&id,1);assert(log);
    replay(log,&g,&machine);
    assert(machine.committed.learner_count==1 && machine.effective.phase==RAFT_MEMBERSHIP_JOINT && machine.has_pending);
    assert(!rdl_truncate(log,1));rdl_close(log);
    log=rdl_open(argv[1],&id,1);assert(log);
    replay(log,&g,&machine);
    assert(machine.committed.learner_count==1 && machine.effective.phase==RAFT_MEMBERSHIP_STABLE && !machine.has_pending);
    rdl_close(log);
    puts("membership replay from durable journal and truncated suffix passed");
    return 0;
}
