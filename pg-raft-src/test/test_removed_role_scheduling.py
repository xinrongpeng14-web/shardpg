#!/usr/bin/env python3
"""Production role bookkeeping must never stall a heartbeat on recovery locks.

This tests the extracted dispatcher with PG locks stubbed, not network timing.
"""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_consensus.c').read_text()
f=re.search(r'static void\s+control_step_down_removed\([^)]*\)\s*\{.*?\n\}',s,re.S)
assert f
c=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#define RAFT_MEMBERSHIP_STABLE 1
#define RAFT_FOLLOWER 0
#define ExclusiveLock 1
#define LOCKACQUIRE_NOT_AVAIL 0
#define PG_TRY() ((void)0)
#define PG_FINALLY() ((void)0)
#define PG_END_TRY() ((void)0)
typedef int LOCKTAG;
typedef struct {int phase;} Config;
typedef struct {bool has_pending;Config committed;} RaftMembershipMachine;
typedef struct {int mutex;} Log;
typedef struct {int mutex,state,leader_id;bool campaign_pending;uint64_t term,vote;} Cons;
typedef struct {int64_t group_id;Log *log;Cons *cons;} RaftGroupCtx;
static int pg_raft_node_id=2, calls,unlocks,reads;
static bool known=true,voter=true,pending=false,busy=false,rejoined=false;
static void SpinLockAcquire(int *p){assert(!*p);*p=1;}
static void SpinLockRelease(int *p){assert(*p);*p=0;}
static bool raft_membership_protocol_active(int64_t g){return g>=0;}
static bool group_membership_machine_locked(RaftGroupCtx *c,RaftMembershipMachine *m){
 assert(c->log->mutex);reads++;m->has_pending=pending;m->committed.phase=1;return known;
}
static int raft_membership_is_voter(const Config *c,int n){(void)c;assert(n==2);return voter;}
static LOCKTAG raft_transition_lock(RaftGroupCtx *c){return (int)c->group_id;}
static int LockAcquire(LOCKTAG *t,int mode,bool session,bool nowait){
 (void)t;assert(mode==ExclusiveLock && session && nowait);calls++;
 if(rejoined)voter=true;
 return busy ? LOCKACQUIRE_NOT_AVAIL : 1;
}
static void raft_transition_release(LOCKTAG *t){(void)t;unlocks++;}
''' + f.group(0) + r'''
int main(void){
 for(int64_t gid=0;gid<=102012;gid+=102012){
  Log log={0};Cons cons={0,2,2,true,81,2};RaftGroupCtx c={gid,&log,&cons};
  known=true;voter=true;pending=false;busy=false;rejoined=false;calls=unlocks=reads=0;
  control_step_down_removed(&c);assert(!calls && cons.state==2);
  known=false;voter=false;control_step_down_removed(&c);assert(!calls && cons.state==2);
  known=true;pending=true;control_step_down_removed(&c);assert(!calls && cons.state==2);
  pending=false;busy=true;control_step_down_removed(&c);assert(calls==1 && !unlocks && cons.state==2);
  busy=false;rejoined=true;control_step_down_removed(&c);assert(calls==2 && unlocks==1 && cons.state==2);
  voter=false;rejoined=false;control_step_down_removed(&c);
  assert(calls==3 && unlocks==2 && cons.state==RAFT_FOLLOWER && !cons.leader_id && !cons.campaign_pending);
  assert(cons.term==81 && cons.vote==2 && !log.mutex && !cons.mutex);
 }
 return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
 print('PASS production removed-role scheduler: unknown/voter/pending fast paths, contended NOWAIT, recheck and unchanged term/vote; PG locks stubbed')
