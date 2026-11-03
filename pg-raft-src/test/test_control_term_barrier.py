#!/usr/bin/env python3
"""Actual barrier retry selection; mock durability, separate from cluster tests."""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_consensus.c').read_text()
f=re.search(r'static int64\s+control_term_barrier\(RaftGroupCtx \*ctx, int64 term\)\s*\{.*?\n\}',s,re.S)
assert f
c=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
typedef int64_t int64;typedef int LOCKTAG;typedef int RaftGroupCtx;
#define PG_TRY() ((void)0)
#define PG_FINALLY() ((void)0)
#define PG_END_TRY() ((void)0)
static int64 epoch=5,commit=0,pending=0,last=8;
static bool quorum=false,fail_append=false,lose_term=false,healthy=true;
static int appends=0,locks=0;
static LOCKTAG raft_transition_lock(RaftGroupCtx *c) {(void)c;return 1;}
static void raft_transition_acquire(LOCKTAG *l) {(void)l;assert(!locks);locks=1;}
static void raft_transition_release(LOCKTAG *l) {(void)l;assert(locks);locks=0;}
static bool control_term_progress_locked(RaftGroupCtx *c,int64 t,int64 *a,int64 *b) {
 (void)c;assert(locks);*a=*b=0;if(!healthy || t!=epoch)return false;*a=commit;*b=pending;return true;
}
static int64 raft_journal_append_as_leader(RaftGroupCtx *c,int64 i,int64 t,const char *op,const char *p,const char *h,bool *done) {
 (void)c;(void)i;(void)op;(void)p;(void)h;(void)done;assert(locks && t==epoch);appends++;
 if(fail_append){healthy=false;return 0;}return pending=++last;
}
static int64 control_finish_membership_request(RaftGroupCtx *c,int64 i,int64 t) {
 (void)c;assert(!locks);if(lose_term){epoch++;return i;}
 if(t!=epoch)return 0;if(commit>=i)return i;if(!quorum)return 0;commit=i;pending=0;return i;
}
''' + f.group(0) + r'''
int main(void) {
 RaftGroupCtx c=0;
 assert(control_term_barrier(&c,4)==0 && !appends && !locks);
 assert(control_term_barrier(&c,5)==0 && appends==1 && pending==9 && !locks);
 assert(control_term_barrier(&c,5)==0 && appends==1 && pending==9 && !locks);
 quorum=true;assert(control_term_barrier(&c,5)==9 && appends==1 && commit==9);
 assert(control_term_barrier(&c,5)==9 && appends==1 && !locks);
 lose_term=true;assert(control_term_barrier(&c,5)==0 && appends==1 && !locks);
 lose_term=false;commit=0;pending=0;last=9;fail_append=true;
 assert(control_term_barrier(&c,6)==0 && appends==2 && !healthy && !locks);
 assert(control_term_barrier(&c,6)==0 && appends==2 && !locks);
 /* Recovery discovers a fully written current-term suffix after lost reply. */
 fail_append=false;healthy=true;pending=10;last=10;
 assert(control_term_barrier(&c,6)==10 && appends==2 && !locks);
 return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-Wno-misleading-indentation',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
 print('PASS actual barrier retry selection: stale term, pending reuse, concurrent-term loss, failed append/recovery; mocked durability')
