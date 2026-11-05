#!/usr/bin/env python3
"""Force both stale AE/higher-term interleavings through production wrappers.

The AppendEntries inner operation is a synchronized test double; real journal
prefix, crash, and PostgreSQL integration need independent tests.
"""
from pathlib import Path
import re, shutil, subprocess, tempfile, unittest

ROOT=Path(__file__).resolve().parents[1]
class FollowerAppendFenceTest(unittest.TestCase):
    def test_old_ae_and_higher_term_are_serialized(self):
        cc=shutil.which('cc')
        if not cc:self.skipTest('compiler unavailable')
        source=(ROOT/'src/raft_consensus.c').read_text()
        funcs=[]
        for name,rt in [('step_down_if_higher','void'),('handle_append_entries','bool')]:
            m=re.search(r'static '+rt+r'\s+'+name+r'\([^;]*?\)\s*\{.*?\n\}',source,re.S)
            self.assertIsNotNone(m,name);funcs.append(m.group(0))
        program=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <pthread.h>
#include <stdatomic.h>
#include <stdio.h>
typedef int64_t int64;typedef pthread_mutex_t LWLock;
typedef pthread_mutex_t *LOCKTAG;
#define RAFT_FOLLOWER 0
#define RAFT_LEADER 2
#define LW_EXCLUSIVE 1
#define LWLockAcquire(p,m) ((void)(m),pthread_mutex_lock(p))
#define LWLockRelease(p) pthread_mutex_unlock(p)
#define SpinLockAcquire(p) pthread_mutex_lock(p)
#define SpinLockRelease(p) pthread_mutex_unlock(p)
#define PG_TRY() if(1)
#define PG_FINALLY() if(1)
#define PG_END_TRY() ((void)0)
typedef struct {pthread_mutex_t mutex;int state,voted_for,leader_id;int64 current_term;} FakeCons;
typedef struct {pthread_mutex_t mutex;bool repl_inited;} FakeLog;
typedef struct {FakeCons *cons;FakeLog *log;} RaftGroupCtx;
static pthread_mutex_t trans=PTHREAD_MUTEX_INITIALIZER,journal=PTHREAD_MUTEX_INITIALIZER,sync_mu=PTHREAD_MUTEX_INITIALIZER;
static pthread_cond_t sync_cv=PTHREAD_COND_INITIALIZER;
static int entered,release_inner,mutations;static atomic_int attempting;
static LOCKTAG raft_transition_lock(RaftGroupCtx *c){(void)c;return &trans;}
static void raft_transition_acquire(const LOCKTAG *tag){pthread_mutex_lock(*tag);}
static void raft_transition_release(const LOCKTAG *tag){pthread_mutex_unlock(*tag);}
static LWLock *raft_journal_lock(RaftGroupCtx *c){(void)c;return &journal;}
static bool refresh_control_genesis(void){return true;}
static void reset_election_deadline_locked(RaftGroupCtx *c){(void)c;}
static bool persist_hard_state_unlocked(RaftGroupCtx *c){(void)c;return true;}
static bool handle_append_entries_inner(RaftGroupCtx *c,int64 term,int leader,int64 prev,int64 pt,
 int64 commit,int64 idx,int64 et,const char *op,const char *payload,const char *hex,int64 *out,int *success,bool prefix_verified) {
 (void)prefix_verified;(void)leader;(void)prev;(void)pt;(void)commit;(void)idx;(void)et;(void)op;(void)payload;(void)hex;
 pthread_mutex_lock(&c->cons->mutex);*out=c->cons->current_term;
 if(term<c->cons->current_term){*success=0;pthread_mutex_unlock(&c->cons->mutex);return true;}
 pthread_mutex_unlock(&c->cons->mutex);
 pthread_mutex_lock(&sync_mu);entered=1;pthread_cond_broadcast(&sync_cv);
 while(!release_inner)pthread_cond_wait(&sync_cv,&sync_mu);pthread_mutex_unlock(&sync_mu);
 pthread_mutex_lock(&c->cons->mutex);assert(c->cons->current_term==term);mutations++;*success=1;
 pthread_mutex_unlock(&c->cons->mutex);return true;
}
'''+'\n'.join(funcs)+r'''
typedef struct {RaftGroupCtx *ctx;int success;int64 out;} Args;
static void *old_ae(void *p){Args *a=p;handle_append_entries(a->ctx,3,1,0,0,0,0,0,NULL,NULL,NULL,&a->out,&a->success);return NULL;}
static void *higher(void *p){atomic_store(&attempting,1);step_down_if_higher(p,4);return NULL;}
int main(void){
 FakeCons c={.mutex=PTHREAD_MUTEX_INITIALIZER,.state=RAFT_FOLLOWER,.current_term=3};
 FakeLog l={.mutex=PTHREAD_MUTEX_INITIALIZER};RaftGroupCtx x={.cons=&c,.log=&l};Args a={.ctx=&x};pthread_t t1,t2;
 step_down_if_higher(&x,4);handle_append_entries(&x,3,1,0,0,0,0,0,NULL,NULL,NULL,&a.out,&a.success);
 assert(a.success==0 && mutations==0 && c.current_term==4);
 c.current_term=3;assert(!pthread_create(&t1,NULL,old_ae,&a));pthread_mutex_lock(&sync_mu);
 while(!entered)pthread_cond_wait(&sync_cv,&sync_mu);pthread_mutex_unlock(&sync_mu);
 assert(!pthread_create(&t2,NULL,higher,&x));while(!atomic_load(&attempting)){}
 pthread_mutex_lock(&c.mutex);assert(c.current_term==3);pthread_mutex_unlock(&c.mutex);
 pthread_mutex_lock(&sync_mu);release_inner=1;pthread_cond_broadcast(&sync_cv);pthread_mutex_unlock(&sync_mu);
 assert(!pthread_join(t1,NULL));assert(!pthread_join(t2,NULL));
 assert(a.success==1 && mutations==1 && c.current_term==4);
 puts("PASS follower request and higher term serialization");return 0;
}
'''
        with tempfile.TemporaryDirectory(prefix='raft-follower-fence-') as td:
            p=Path(td);(p/'case.c').write_text(program)
            build=subprocess.run([cc,'-std=c11','-Wall','-Wextra','-pthread',str(p/'case.c'),'-o',str(p/'case')],capture_output=True,text=True)
            self.assertEqual(build.returncode,0,build.stdout+build.stderr)
            run=subprocess.run([str(p/'case')],capture_output=True,text=True,timeout=15)
            self.assertEqual(run.returncode,0,run.stdout+run.stderr)
            self.assertIn('PASS follower',run.stdout)

if __name__=='__main__':unittest.main(verbosity=2)
