#!/usr/bin/env python3
"""Exercise the actual replication destination predicate after a member missed FINAL; no vote or database state is mocked into an acceptance claim."""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_consensus.c').read_text()
predicate=re.search(r'static bool\npeer_replication_target\(.*?\n\}',s,re.S).group()
code=r'''
#include <assert.h>
#include <stdbool.h>
#include <string.h>
#include "raft_replica_delivery.h"
#define RAFT_CONTROL_GROUP 0
#define RNI_ACTIVE 1
#define RNI_STAGING 2
#define SpinLockAcquire(x) ((void)(x))
#define SpinLockRelease(x) ((void)(x))
typedef struct {int node_id;} Peer;
static Peer peers[3]={{2},{3},{49}};
static int pg_raft_node_id=3;
typedef struct {int unused;} RniNodeIdentity;
static void *control_node_ledger;
static int rni_ledger_lookup(void *l,uint32_t n,RniNodeIdentity *o){(void)l;(void)n;(void)o;return 0;}
typedef struct {int mutex;} Log;
typedef struct {unsigned char replica_delivery[RAFT_REPLICA_DELIVERY_BYTES];} Group;
typedef struct {int group_id;Group*g;Log*log;} RaftGroupCtx;
typedef uint32_t uint32;
static RaftMembershipMachine state;
static bool known=true;
static bool raft_membership_protocol_active(int g){return g>0;}
static bool peer_in_group(RaftGroupCtx*c,int s){(void)c;(void)s;return false;}
static bool group_membership_machine_locked(RaftGroupCtx*c,RaftMembershipMachine*m){(void)c;*m=state;return known;}
static bool membership_config_has_replica(const RaftMembershipConfig*c,uint32 n){
 for(unsigned i=0;i<c->old_count;i++)if(c->old_voters[i]==n)return true;
 for(unsigned i=0;i<c->new_count;i++)if(c->new_voters[i]==n)return true;
 for(unsigned i=0;i<c->learner_count;i++)if(c->learners[i]==n)return true;
 return false;
}
'''+predicate+r'''
int main(void){
 Group g={0};Log l={0};RaftGroupCtx ctx={102012,&g,&l};
 RaftMembershipConfig initial={.phase=RAFT_MEMBERSHIP_STABLE,.old_count=1,.old_voters={2}};
 raft_replica_delivery_config(g.replica_delivery,&initial);
 state.committed=initial;state.effective=initial;
 assert(peer_replication_target(&ctx,0));assert(!peer_replication_target(&ctx,1));assert(!peer_replication_target(&ctx,2));
 RaftMembershipConfig joint={.phase=RAFT_MEMBERSHIP_JOINT,.old_count=2,.old_voters={2,3},.new_count=1,.new_voters={3}};
 raft_replica_delivery_config(g.replica_delivery,&joint);
 state.committed=(RaftMembershipConfig){.phase=RAFT_MEMBERSHIP_STABLE,.old_count=1,.old_voters={3}};state.effective=state.committed;
 raft_replica_delivery_config(g.replica_delivery,&state.committed);
 /* Node 2 was offline at FINAL. It still receives it but remains absent
  * from both voting sets; node 49's address alone grants no delivery. */
 assert(peer_replication_target(&ctx,0));assert(!membership_config_has_replica(&state.effective,2));assert(!membership_config_has_replica(&state.committed,2));
 assert(!peer_replication_target(&ctx,2));
 state.effective.learner_count=1;state.effective.learners[0]=49;assert(peer_replication_target(&ctx,2));
 state.effective=state.committed;assert(!peer_replication_target(&ctx,2)); /* uncommitted invitation truncated */
 known=false;assert(!peer_replication_target(&ctx,0));known=true;
 unsigned char rebuilt[RAFT_REPLICA_DELIVERY_BYTES]={0};
 raft_replica_delivery_config(rebuilt,&initial);raft_replica_delivery_config(rebuilt,&joint);raft_replica_delivery_config(rebuilt,&state.committed);
 assert(!memcmp(rebuilt,g.replica_delivery,sizeof(rebuilt)));
 raft_replica_delivery_remember(rebuilt,65534);assert(raft_replica_delivery_contains(rebuilt,65534));
 assert(!raft_replica_delivery_contains(rebuilt,0)&&!raft_replica_delivery_contains(rebuilt,65535)&&!raft_replica_delivery_contains(rebuilt,UINT32_MAX));
 return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
 print('PASS production destination predicate: removed member receives FINAL; address-only and truncated invitation excluded; voters unchanged; committed-history reconstruction and ID bounds. PG state shims; cluster delivery tested separately.')
