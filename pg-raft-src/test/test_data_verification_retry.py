#!/usr/bin/env python3
"""Actual retry policy: cancellation requires full recovery; I/O/corruption stays fenced."""
from pathlib import Path
import re,subprocess,tempfile
s=(Path(__file__).resolve().parents[1]/'src/raft_consensus.c').read_text()
m=re.search(r'static void\ndata_verification_error\(.*?\n\}',s,re.S);assert m
code=r'''
#include <assert.h>
#include <stdbool.h>
#define ERRCODE_QUERY_CANCELED 1
#define ERRCODE_LOCK_NOT_AVAILABLE 2
#define ERRCODE_T_R_DEADLOCK_DETECTED 3
#define RAFT_FOLLOWER 0
#define SpinLockAcquire(x) ((void)(x))
#define SpinLockRelease(x) ((void)(x))
typedef struct {bool log_restored,membership_replayed,hs_failed,ingress_inventory_recovery_required;} Group;
typedef struct {int mutex,state,leader_id,current_term,voted_for;bool campaign_pending;} Cons;
typedef struct {int mutex,last_log_index,commit_index,last_applied;} Log;
typedef struct {Group *g;Cons *cons;Log *log;} RaftGroupCtx;
static void raft_hardstate_fail(RaftGroupCtx *c){c->g->hs_failed=true;}
'''+m.group(0)+r'''
int main(void){
 for(int err=1;err<=5;err++){
  Group g={true,true,false,false};Cons c={0,2,3,17,3,true};Log l={0,12,11,10};RaftGroupCtx x={&g,&c,&l};
  data_verification_error(&x,err);
  assert(c.current_term==17 && c.voted_for==3 && l.last_log_index==12 && l.commit_index==11 && l.last_applied==10);
  if(err<=3)assert(g.ingress_inventory_recovery_required&&!g.hs_failed&&g.log_restored&&g.membership_replayed&&c.state==2&&c.leader_id==3&&c.campaign_pending);
  else assert(g.hs_failed);
  g.hs_failed=true;data_verification_error(&x,1);assert(g.hs_failed);
 }
 return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
 print('PASS actual data verification error policy; transient errors fence inventory and preserve the recovered epoch, term, vote and progress; hard errors remain sticky. PG/IO stubs; runtime recovery tested separately.')
