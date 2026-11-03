#!/usr/bin/env python3
"""Exercise actual target selection; no physical baseline or vote authorization."""
from pathlib import Path
import re, subprocess, tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_consensus.c').read_text()
def extract(name):
    m=re.search(r'static bool\s+'+name+r'\([^)]*\)\s*\{.*?\n\}',s,re.S)
    assert m,name
    return m.group(0)
c=r'''
#include "raft_membership.h"
#include "raft_node_identity.h"
#include <string.h>
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
typedef uint32_t uint32;
#define RAFT_CONTROL_GROUP 0
static RniNodeLedger ledger;static RniNodeLedger *control_node_ledger=&ledger;
typedef struct {int mutex;} Log;
typedef struct {int64_t group_id;Log *log;RaftMembershipMachine m;bool available;} RaftGroupCtx;
static struct {int node_id;} peers[8];static int pg_raft_node_id=1;
#define SpinLockAcquire(x) ((void)(x))
#define SpinLockRelease(x) ((void)(x))
static bool raft_membership_protocol_active(int64_t group) {(void)group;return true;}
static bool peer_in_group(RaftGroupCtx *ctx,int slot) {(void)ctx;(void)slot;return false;}
static bool group_membership_machine_locked(RaftGroupCtx *ctx,RaftMembershipMachine *out) {
    if (!ctx->available) return false;
    *out=ctx->m;return true;
}
''' + extract('membership_config_has_replica') + '\n' + extract('peer_replication_target') + r'''
int main(void) {
    Log log={0}; RaftGroupCtx ctx={.group_id=8,.log=&log,.available=true};
    RaftMembershipConfig a={0}, joint, final;
    a.identity.cluster_uuid[0]=1;a.identity.group_id=8;a.identity.group_generation=9;
    a.phase=RAFT_MEMBERSHIP_STABLE;a.config_index=1;a.config_term=1;a.change_id[0]=1;
    a.old_count=2;a.old_voters[0]=1;a.old_voters[1]=2;a.learner_count=1;a.learners[0]=3;
    ctx.m.committed=a;ctx.m.effective=a;peers[0].node_id=1;peers[1].node_id=2;peers[2].node_id=3;
    assert(!peer_replication_target(&ctx,0));assert(peer_replication_target(&ctx,1));
    assert(peer_replication_target(&ctx,2)); /* learner receives but cannot vote */
    assert(raft_membership_is_voter(&a,3)==0);
    joint=a;joint.phase=RAFT_MEMBERSHIP_JOINT;joint.config_index=2;joint.change_id[0]=2;
    joint.learner_count=0;joint.new_count=2;joint.new_voters[0]=1;joint.new_voters[1]=3;
    ctx.m.committed=joint;final=joint;final.phase=RAFT_MEMBERSHIP_STABLE;
    final.config_index=3;final.old_voters[1]=3;final.new_count=0;
    ctx.m.effective=final;
    assert(peer_replication_target(&ctx,1)); /* outgoing member receives final while pending */
    ctx.m.committed=final;
    assert(!peer_replication_target(&ctx,1));
    ctx.available=false;assert(!peer_replication_target(&ctx,2));
    /* Control delivery is identity-scoped, not a voting membership grant. */
    {
        RniGenesis genesis={0};RniNodeEvent event={0};
        genesis.cluster_uuid[0]=9;genesis.count=2;
        genesis.voters[0].node_id=1;genesis.voters[0].system_identifier=101;genesis.voters[0].incarnation[0]=1;
        genesis.voters[1].node_id=2;genesis.voters[1].system_identifier=102;genesis.voters[1].incarnation[0]=2;
        assert(!rni_ledger_init(&ledger,&genesis));
        ctx.group_id=0;
        assert(!peer_replication_target(&ctx,0));assert(peer_replication_target(&ctx,1));
        assert(!peer_replication_target(&ctx,2));
        memcpy(event.cluster_uuid,genesis.cluster_uuid,16);event.kind=RNI_STAGE;
        event.identity.node_id=3;event.identity.system_identifier=103;event.identity.incarnation[0]=3;
        event.request_id[0]=7;event.log_index=1;event.log_term=1;
        assert(!rni_ledger_apply(&ledger,&event,1));
        assert(peer_replication_target(&ctx,2));
        event.kind=RNI_RETIRE;event.request_id[0]=8;event.log_index=2;event.identity=genesis.voters[1];
        assert(!rni_ledger_apply(&ledger,&event,2));assert(!peer_replication_target(&ctx,1));
        control_node_ledger=NULL;assert(!peer_replication_target(&ctx,2));
    }
    return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'test.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),
                    str(p/'test.c'),str(root/'src/raft_membership.c'),str(root/'src/raft_node_identity.c'),'-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test')],check=True)
    print('learner and pending outgoing replica targets selected without votes')
