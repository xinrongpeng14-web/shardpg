#!/usr/bin/env python3
"""Exercise the actual advisory liveness selector with the real joint quorum reducer."""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1]
source=(root/'src/raft_consensus.c').read_text()
def function(name):
    match=re.search(r'static bool\s+'+name+r'\([^;]*?\)\s*\{.*?\n\}',source,re.S)
    assert match,name
    return match.group(0)
program=r'''
#include "raft_membership.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>
typedef int64_t int64;typedef uint64_t uint64;typedef uint32_t uint32;typedef int64_t TimestampTz;
#define RAFT_MAX_PEERS 32
#define RAFT_LEADER 2
#define Max(a,b) ((a)>(b)?(a):(b))
#define SpinLockAcquire(p) ((void)(p))
#define SpinLockRelease(p) ((void)(p))
static TimestampTz clock_now=100000;
#define GetCurrentTimestamp() clock_now
#define TimestampDifferenceExceeds(a,b,t) ((b)-(a)>(t)*1000)
typedef struct {int mutex,state;int64 current_term;} Cons;
typedef struct {int mutex;int64 peer_durable_ack_at[32],peer_durable_ack_term[32],peer_match_index[32],peer_last_fail[32];} Log;
typedef struct {bool hs_failed,physical_conflict_pending;} Group;
typedef struct {Cons *cons;Log *log;Group *g;} RaftGroupCtx;
static bool pg_raft_raft_enabled=true;static void *RaftGroups=(void*)1;
static int pg_raft_node_id=1,pg_raft_election_timeout_ms=3,n_peers=3;
static struct {int node_id;} peers[32]={{2},{3},{4}};
static Cons cons={.state=RAFT_LEADER,.current_term=5};static Log logdata;static Group group;
static RaftMembershipMachine machine;
static int advance_during_parse;
static void parse_peers(void) { if(advance_during_parse){clock_now+=1000;for(int i=0;i<3;i++)logdata.peer_durable_ack_at[i]=clock_now;} }
static bool raft_group_ctx(int64 gid,RaftGroupCtx *c) {(void)gid;c->cons=&cons;c->log=&logdata;c->g=&group;return true;}
static bool raft_log_is_restored(RaftGroupCtx *c) {(void)c;return true;}
static bool group_has_member(RaftGroupCtx *c,int n) {(void)c;return raft_membership_is_voter(&machine.effective,n)==1;}
static bool group_membership_machine_locked(RaftGroupCtx *c,RaftMembershipMachine *m) {(void)c;*m=machine;return true;}
''' + function('group_membership_quorum') + '\n' + function('group_quorum_alive_excl') + r'''
int main(void) {
 RaftMembershipConfig cfg={0};cfg.identity.cluster_uuid[0]=1;cfg.identity.group_generation=1;
 cfg.phase=RAFT_MEMBERSHIP_STABLE;cfg.old_count=3;cfg.old_voters[0]=1;cfg.old_voters[1]=2;cfg.old_voters[2]=3;
 cfg.learner_count=1;cfg.learners[0]=4;cfg.config_index=5;cfg.config_term=4;cfg.change_id[0]=2;
 assert(!raft_membership_machine_init(&machine,&cfg,10));
 for(int i=0;i<3;i++){logdata.peer_durable_ack_at[i]=99000;logdata.peer_durable_ack_term[i]=5;logdata.peer_match_index[i]=10;}
 assert(group_quorum_alive_excl(0,0));assert(group_quorum_alive_excl(0,1));
 logdata.peer_durable_ack_at[1]=0;assert(group_quorum_alive_excl(0,0));
 assert(!group_quorum_alive_excl(0,2)); /* learner4 cannot replace voter2 */
 assert(!group_quorum_alive_excl(0,1)); /* excluded self cannot count */
 logdata.peer_durable_ack_term[0]=4;assert(!group_quorum_alive_excl(0,0));
 logdata.peer_durable_ack_term[0]=5;logdata.peer_match_index[0]=9;assert(!group_quorum_alive_excl(0,0));
 logdata.peer_match_index[0]=10;logdata.peer_last_fail[0]=99500;assert(!group_quorum_alive_excl(0,0));
 logdata.peer_last_fail[0]=0;logdata.peer_durable_ack_at[0]=90000;assert(!group_quorum_alive_excl(0,0));
 logdata.peer_durable_ack_at[0]=99000;
 cfg.phase=RAFT_MEMBERSHIP_JOINT;cfg.learner_count=0;cfg.config_index=10;cfg.config_term=5;cfg.change_id[0]=1;
 cfg.new_count=3;cfg.new_voters[0]=1;cfg.new_voters[1]=3;cfg.new_voters[2]=4;
 assert(!raft_membership_machine_init(&machine,&cfg,10));
 logdata.peer_durable_ack_at[2]=0;
 assert(!group_quorum_alive_excl(0,0)); /* old {1,2}, new only {1} */
 logdata.peer_durable_ack_at[2]=99000;assert(group_quorum_alive_excl(0,0));
 assert(!group_quorum_alive_excl(0,4));assert(!group_quorum_alive_excl(0,2));
 group.hs_failed=true;assert(!group_quorum_alive_excl(0,0));group.hs_failed=false;
 group.physical_conflict_pending=true;assert(!group_quorum_alive_excl(0,0));group.physical_conflict_pending=false;
 /* A positive ACK can arrive while disk-backed identity lookup runs. */
 advance_during_parse=1;assert(group_quorum_alive_excl(0,0));advance_during_parse=0;
 cons.state=0;assert(!group_quorum_alive_excl(0,0));
 return 0;
}
'''
with tempfile.TemporaryDirectory() as tmp:
    p=Path(tmp);(p/'case.c').write_text(program)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),str(root/'src/raft_membership.c'),'-o',str(p/'case')],check=True)
    subprocess.run([str(p/'case')],check=True)
print('current-term durable ACK liveness respects joint quorums, exclusions and failure fencing')
