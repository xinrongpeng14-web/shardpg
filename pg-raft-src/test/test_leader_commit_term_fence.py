#!/usr/bin/env python3
"""Exercise the actual leader commit and higher-term step-down lock boundary.

The journal fsync and state storage are mocked; a real multi-node crash test
is still required. This test forces both orderings using pthread barriers.
"""
from pathlib import Path
import re
import shutil
import subprocess
import tempfile
import unittest

ROOT=Path(__file__).resolve().parents[1]

class LeaderCommitFenceTest(unittest.TestCase):
    def test_stepdown_serializes_with_durable_commit(self):
        cc=shutil.which('cc')
        if not cc:self.skipTest('compiler unavailable')
        source=(ROOT/'src/raft_consensus.c').read_text()
        funcs=[]
        for name,rt in [('raft_journal_append_as_leader','int64'),('raft_journal_commit_as_leader','int'),('raft_record_peer_match','bool'),
                        ('raft_record_peer_nack','void'),('step_down_if_higher','void')]:
            m=re.search(r'static '+rt+r'\s+'+name+r'\([^;]*?\)\s*\{.*?\n\}',source,re.S)
            self.assertIsNotNone(m,name);funcs.append(m.group(0))
        program=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <pthread.h>
#include <stdatomic.h>
#include <string.h>
typedef int64_t int64;typedef uint64_t uint64;typedef pthread_mutex_t LWLock;
typedef pthread_mutex_t *LOCKTAG;
#define RAFT_LEADER 2
#define RAFT_FOLLOWER 0
#define RAFT_CONTROL_GROUP 0
#define RAFT_OP_CONFIG "OP_CONFIG"
#define RAFT_MAX_PEERS 32
#define PG_INT64_MAX INT64_MAX
#define GetCurrentTimestamp() 100
#define PG_RAFT_OP_GROUP_ALLOCATE "OP_GROUP_ALLOCATE"
#define ERROR 1
#define ereport(...) assert(0)
#define TransactionIdIsValid(x) ((x)!=0)
#define GetTopTransactionIdIfAny() 0
#define LW_EXCLUSIVE 1
#define WARNING 1
#define elog(...) ((void)0)
#define LWLockAcquire(p,m) ((void)(m),pthread_mutex_lock(p))
#define LWLockRelease(p) pthread_mutex_unlock(p)
#define SpinLockAcquire(p) pthread_mutex_lock(p)
#define SpinLockRelease(p) pthread_mutex_unlock(p)
#define PG_TRY() if(1)
#define PG_FINALLY() if(1)
#define PG_END_TRY() ((void)0)
typedef struct { pthread_mutex_t mutex;int state,voted_for,leader_id;int64 current_term; } FakeCons;
typedef struct { pthread_mutex_t mutex;int64 commit_index,last_log_index;
                 int64 peer_match_index[32],peer_next_index[32],peer_durable_ack_at[32],peer_durable_ack_term[32];uint64 mutation_epoch;bool repl_inited; } FakeLog;
typedef struct { bool hs_failed,physical_conflict_pending; } FakeGroup;
typedef struct { int64 group_id;FakeCons *cons;FakeLog *log;FakeGroup *g; } RaftGroupCtx;
typedef struct { int unused; } FakeJournal;
typedef struct { LWLock *lock;FakeJournal *journal; } RaftJournalGuard;
typedef struct { int unused; } RaftAllocationRequest;
typedef struct { int unused; } RaftMembershipMachine;
static pthread_mutex_t journal_mu=PTHREAD_MUTEX_INITIALIZER,transition_mu=PTHREAD_MUTEX_INITIALIZER,sync_mu=PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t sync_cv=PTHREAD_COND_INITIALIZER;
static FakeJournal journal;static int enter_commit,release_commit,commits,appends;
static bool rli_ready=true, local_voter=true;
static int pg_raft_node_id=1;
static bool group_has_member(RaftGroupCtx *c,int n) {(void)c;(void)n;return local_voter;}
static bool dynamic;static int64 candidate=5;static int published;static uint64 journal_term=3;
static atomic_int attempting;
static bool raft_journal_open(RaftGroupCtx *c,RaftJournalGuard *g) {
 (void)c;pthread_mutex_lock(&journal_mu);g->lock=&journal_mu;g->journal=&journal;return true;
}
static void raft_journal_close(RaftJournalGuard *g) { pthread_mutex_unlock(g->lock); }
static LWLock *raft_journal_lock(RaftGroupCtx *c) { (void)c;return &journal_mu; }
static LOCKTAG raft_transition_lock(RaftGroupCtx *c) { (void)c;return &transition_mu; }
static void raft_transition_acquire(const LOCKTAG *tag) { pthread_mutex_lock(*tag); }
static void raft_transition_release(const LOCKTAG *tag) { pthread_mutex_unlock(*tag); }
static bool group_membership_known(RaftGroupCtx *c) { (void)c;return true; }
static bool refresh_control_genesis(void) { return rli_ready; }
static bool raft_membership_protocol_active(int64 gid) {(void)gid;return dynamic;}
static int64 compute_new_commit_index(RaftGroupCtx *c,int64 t) {(void)c;(void)t;return candidate;}
static bool membership_preview_locked(RaftGroupCtx *c,bool *a,RaftMembershipMachine *m,uint64 *e) {(void)m;*a=true;*e=c->log->mutation_epoch;return true;}
static int raft_membership_machine_commit(RaftMembershipMachine *m,uint64 i,uint64 n) {(void)m;(void)i;(void)n;return 0;}
static void membership_publish_locked(RaftGroupCtx *c,const RaftMembershipMachine *m) {(void)c;(void)m;published++;}
static bool raft_allocation_parse(const char *p,bool active,RaftAllocationRequest *r) {(void)p;(void)active;(void)r;return true;}
static int raft_allocation_lookup(RaftGroupCtx *c,const RaftAllocationRequest *r,int64 *i) {(void)c;(void)r;(void)i;return 0;}
static int64 raft_journal_append_new(RaftGroupCtx *c,int64 expected,int64 term,const char *op,const char *payload,const char *hex) {
 (void)c;(void)expected;(void)term;(void)op;(void)payload;(void)hex;appends++;return 5;
}
/* Identity/allocation paths are outside this concurrency test; fail if entered. */
static bool node_identity_api_active=false;
typedef struct { int kind; } RniNodeEvent;
#define RNI_ACTIVATE 2
#define RNI_STAGING 1
static int rni_management_request_lookup(FakeJournal *j,const char *p,uint64 *i) {(void)j;(void)p;(void)i;assert(0);return -1;}
static int rni_event_decode(const char *p,uint64 i,uint64 t,RniNodeEvent *e) {(void)p;(void)i;(void)t;(void)e;assert(0);return -1;}
static bool control_nonvoter_caught_up(RaftGroupCtx *c,const RniNodeEvent *e,int64 t,int state,const char **why) {(void)c;(void)e;(void)t;(void)state;(void)why;assert(0);return false;}
static bool raft_hardstate_healthy(RaftGroupCtx *c) {return !c->g->hs_failed;}
static bool raft_allocation_has_citus_placement(const RaftAllocationRequest *r) {(void)r;assert(0);return false;}
static int rdl_last_index(FakeJournal *j,uint64 *v) { (void)j;*v=5;return 0; }
static int rdl_get(FakeJournal *j,uint64 i,uint64 *t,const void **p,size_t *n) {
 (void)j;(void)i;*t=journal_term;*p="x";*n=1;return 0;
}
static int rdl_commit(FakeJournal *j,uint64 i) {
 (void)j;(void)i;pthread_mutex_lock(&sync_mu);enter_commit=1;pthread_cond_broadcast(&sync_cv);
 while(!release_commit)pthread_cond_wait(&sync_cv,&sync_mu);commits++;pthread_mutex_unlock(&sync_mu);return 0;
}
static void raft_hardstate_fail(RaftGroupCtx *c) { c->g->hs_failed=true; }
static void reset_election_deadline_locked(RaftGroupCtx *c) { (void)c; }
static bool persist_hard_state_unlocked(RaftGroupCtx *c) { (void)c;return true; }
static bool control_term_progress_locked(RaftGroupCtx *c,int64 t,int64 *commit,int64 *pending) {(void)c;(void)t;*commit=0;*pending=0;assert(0);return false;}
''' + '\n'.join(funcs) + r'''
typedef struct { RaftGroupCtx *ctx;int result; } Args;
static void *commit_thread(void *p) { Args *a=p;a->result=raft_journal_commit_as_leader(a->ctx,5,3);return NULL; }
static void *down_thread(void *p) { RaftGroupCtx *c=p;atomic_store(&attempting,1);step_down_if_higher(c,4);return NULL; }
int main(void) {
 FakeCons c={.mutex=PTHREAD_MUTEX_INITIALIZER,.state=RAFT_LEADER,.current_term=3};
 FakeLog l={.mutex=PTHREAD_MUTEX_INITIALIZER,.last_log_index=5};FakeGroup g={0};
 RaftGroupCtx x={.group_id=0,.cons=&c,.log=&l,.g=&g};Args a={.ctx=&x};pthread_t t1,t2;
 step_down_if_higher(&x,4);assert(c.state==RAFT_FOLLOWER && c.current_term==4);
 assert(raft_journal_commit_as_leader(&x,5,3)==0 && commits==0 && l.commit_index==0);
 assert(raft_journal_append_as_leader(&x,0,3,"OP","{}",NULL,NULL)==0 && appends==0);
 c.current_term=3;c.state=RAFT_LEADER;
 assert(!pthread_create(&t1,NULL,commit_thread,&a));pthread_mutex_lock(&sync_mu);
 while(!enter_commit)pthread_cond_wait(&sync_cv,&sync_mu);pthread_mutex_unlock(&sync_mu);
 assert(!pthread_create(&t2,NULL,down_thread,&x));while(!atomic_load(&attempting)){}
 pthread_mutex_lock(&c.mutex);assert(c.state==RAFT_LEADER && c.current_term==3);pthread_mutex_unlock(&c.mutex);
 pthread_mutex_lock(&sync_mu);release_commit=1;pthread_cond_broadcast(&sync_cv);pthread_mutex_unlock(&sync_mu);
 assert(!pthread_join(t1,NULL));assert(!pthread_join(t2,NULL));
 assert(a.result==1 && commits==1 && l.commit_index==5 && c.state==RAFT_FOLLOWER && c.current_term==4);
 c.state=RAFT_LEADER;l.peer_match_index[0]=5;l.peer_next_index[0]=6;
 rli_ready=false;
 assert(raft_journal_append_as_leader(&x,0,4,"OP","{}",NULL,NULL)==0 && appends==0);
 assert(raft_journal_commit_as_leader(&x,5,4)==0);
 rli_ready=true;
 local_voter=false;
 assert(raft_journal_append_as_leader(&x,0,4,"OP","{}",NULL,NULL)==0 && appends==0);
 local_voter=true;
 g.physical_conflict_pending=true;
 assert(raft_journal_append_as_leader(&x,0,4,"OP","{}",NULL,NULL)==0 && appends==0);
 assert(raft_journal_commit_as_leader(&x,5,4)==0);
 assert(!raft_record_peer_match(&x,0,4,7,true));
 g.physical_conflict_pending=false;
 assert(raft_journal_append_as_leader(&x,0,3,"OP","{}",NULL,NULL)==0 && appends==0);
 assert(raft_journal_append_as_leader(&x,0,4,"OP","{}",NULL,NULL)==5 && appends==1);
 assert(!raft_record_peer_match(&x,0,3,9,true));
 raft_record_peer_nack(&x,0,3,5);
 assert(l.peer_match_index[0]==5 && l.peer_next_index[0]==6);
 assert(!raft_record_peer_match(&x,0,4,7,true));
 l.last_log_index=9;assert(raft_record_peer_match(&x,0,4,7,true));
 assert(l.peer_durable_ack_at[0]==100 && l.peer_durable_ack_term[0]==4);
 raft_record_peer_nack(&x,0,4,3);
 assert(l.peer_match_index[0]==7 && l.peer_next_index[0]==8);
 raft_record_peer_nack(&x,0,4,7);assert(l.peer_next_index[0]==7);
 dynamic=true;l.commit_index=0;candidate=4;journal_term=4;
 assert(raft_journal_commit_as_leader(&x,5,4)==0 && commits==1 && l.commit_index==0);
 candidate=5;assert(raft_journal_commit_as_leader(&x,5,4)==1 && commits==2 && published==1);
 puts("PASS serialized leader commit and higher term");return 0;
}
'''
        with tempfile.TemporaryDirectory(prefix='raft-term-fence-') as td:
            p=Path(td);(p/'case.c').write_text(program)
            build=subprocess.run([cc,'-std=c11','-Wall','-Wextra','-pthread',str(p/'case.c'),'-o',str(p/'case')],capture_output=True,text=True)
            self.assertEqual(build.returncode,0,build.stdout+build.stderr)
            run=subprocess.run([str(p/'case')],capture_output=True,text=True,timeout=15)
            self.assertEqual(run.returncode,0,run.stdout+run.stderr)
            self.assertIn('PASS serialized',run.stdout)

if __name__=='__main__':unittest.main(verbosity=2)
