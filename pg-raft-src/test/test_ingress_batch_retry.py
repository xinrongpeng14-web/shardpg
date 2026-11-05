"""Production batch dispatcher with journal/network shims, not a quorum test.

Already materialized local-ingress records must batch only for a contiguous
same-term history. Old terms, aliases and interleaved commands use the journal
single-entry path. Actual durable ingress and RPCs are tested separately.
"""
from pathlib import Path
import re
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = (root/'src/raft_consensus.c').read_text()
body = '\n'.join(re.search(r'static int\n'+name+r'\([^)]*\)\n\{.*?\n\}', source, re.S).group() for name in ('group_propose_batch_impl','group_propose_batch'))
code = r'''
#include <assert.h>
#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdio.h>
#include <stdarg.h>
#include <string.h>
typedef int64_t int64;typedef int64 TimestampTz;
#define RAFT_LOG_CAPACITY 128
#define RAFT_LEADER 1
#define RAFT_OP_PARWAL "OP_PARWAL"
#define Min(a,b) ((a)<(b)?(a):(b))
#define SpinLockAcquire(p) assert(++*(p)==1)
#define SpinLockRelease(p) assert(--*(p)==0)
#define LOG 0
#define PG_TRY() ((void)0)
#define PG_FINALLY() ((void)0)
#define PG_END_TRY() ((void)0)
static void elog(int level,const char *fmt,...) {(void)level;(void)fmt;}
typedef struct {int mutex,state;int64 current_term;} Cons;
typedef struct {int hs_failed,physical_conflict_pending;} Group;
typedef struct {int mutex;int64 last_log_index,commit_index;} Log;
typedef struct {Cons *cons;Group *g;Log *log;int64 group_id;} RaftGroupCtx;
typedef struct {int64 term;} RaftLogEntry;
static bool raft_spi_ctx;
static int pg_raft_propose_wait_ms,now,retry_after_first,changed_term,proof_mismatch;
static TimestampTz GetCurrentTimestamp(void){return now++;}
static bool TimestampDifferenceExceeds(TimestampTz a,TimestampTz b,int ms){return b-a>=ms;}
#define CHECK_FOR_INTERRUPTS() ((void)0)
static void pg_usleep(long t){assert(t==50000);}
static int raft_batch_proposals_committed(RaftGroupCtx*c,int n,const int64*idx,char**p,char**h){
 assert(c&&n>=0&&p&&h);int i=0;while(i<n&&idx[i]<=c->log->commit_index&&!proof_mismatch)i++;return i;
}
static int64 indexes[3],terms[3],candidate;
static int appended,batches,singles,read_failure,commit_failure,noted,existing;
static int raft_existing_batch(RaftGroupCtx*c,int n,char**p,char**h,int64*idx,int64 term,bool*fallback){
 assert(c&&n==3&&p&&h&&term==7);*fallback=false;
 for(int i=0;i<existing;i++){idx[i]=indexes[i];if(terms[i]!=term||(i&&idx[i]!=idx[i-1]+1))*fallback=true;}
 return existing;
}
static bool restore_persistent_log_if_needed(RaftGroupCtx*c){return c!=NULL;}
static bool raft_admission_healthy(RaftGroupCtx*c){return !c->g->hs_failed;}
static bool raft_hardstate_healthy(RaftGroupCtx*c){return !c->g->hs_failed;}
static void parse_peers(void){}
static int cluster_majority(RaftGroupCtx*c){assert(c);return 2;}
static bool wait_for_log_room(RaftGroupCtx*c){return c!=NULL;}
static int64 raft_journal_append_as_leader(RaftGroupCtx*c,int64 unused,int64 term,const char*op,const char*p,const char*h,void*n){
 assert(c&&unused==0&&term==7&&op&&p&&h&&!n);appended++;
 return indexes[!strcmp(p,"first")?0:!strcmp(p,"second")?1:2];
}
static bool log_get_entry_ext(RaftGroupCtx*c,int64 idx,RaftLogEntry*e){
 assert(c);if(read_failure)return false;
 for(int i=0;i<3;i++)if(indexes[i]==idx){e->term=terms[i];return true;}
 assert(!"unknown journal entry");return false;
}
static int64 group_propose(RaftGroupCtx*c,const char*op,const char*p){assert(c&&op&&p);singles++;c->log->commit_index=indexes[singles-1];return 1;}
static int gc_replicate_batch(RaftGroupCtx*c,int64 t,int64 first,int n,const int64*idx,const char*const*p,const char*const*h){
 assert(c&&t==7&&first==idx[0]&&n>0&&p&&h);batches++;
 if(retry_after_first)candidate=batches==1?9:12;
 if(changed_term){candidate=9;c->cons->current_term=8;c->cons->state=0;}
 return 2;
}
static int64 compute_new_commit_index(RaftGroupCtx*c,int64 t){assert(c&&t==7);return candidate;}
static int raft_journal_commit_as_leader(RaftGroupCtx*c,int64 idx,int64 t){
 assert(t==7);if(commit_failure)return 0;c->log->commit_index=idx;return 1;
}
static bool persist_hard_state_unlocked(RaftGroupCtx*c){return c!=NULL;}
static void note_unconfirmed_entry(RaftGroupCtx*c,int64 i){assert(c&&i>0);noted++;}
static void flush_replication(RaftGroupCtx*c,int64 idx,int64 t){assert(c&&idx>0&&t==7);}
static void group_apply_pending(RaftGroupCtx*c){assert(c);}
'''+body+r'''
static Cons cons;static Group group;static Log log;static RaftGroupCtx ctx={&cons,&group,&log,42};
static char *payload[3]={"first","second","third"},*hex[3]={"00","01","02"};
static void reset(void){
 cons=(Cons){.state=RAFT_LEADER,.current_term=7};group=(Group){0};
 log=(Log){.last_log_index=12,.commit_index=9};
 for(int i=0;i<3;i++){indexes[i]=10+i;terms[i]=7;}
 pg_raft_propose_wait_ms=now=retry_after_first=changed_term=proof_mismatch=0;candidate=12;appended=batches=singles=read_failure=commit_failure=noted=existing=0;raft_spi_ctx=false;
}
int main(void){
 reset();assert(group_propose_batch(&ctx,3,payload,hex)==3&&batches==1&&!singles&&!raft_spi_ctx);
 reset();log.commit_index=12;assert(group_propose_batch(&ctx,3,payload,hex)==3&&!batches&&!singles);
 reset();terms[1]=6;assert(group_propose_batch(&ctx,3,payload,hex)==3&&!batches&&singles==3);
 reset();indexes[1]=11;indexes[2]=13;assert(group_propose_batch(&ctx,3,payload,hex)==3&&!batches&&singles==3);
 reset();indexes[1]=10;assert(group_propose_batch(&ctx,3,payload,hex)==3&&!batches&&singles==3);
 reset();read_failure=1;assert(group_propose_batch(&ctx,3,payload,hex)==3&&!batches&&singles==3);
 reset();candidate=11;assert(group_propose_batch(&ctx,3,payload,hex)==2&&noted==1&&!raft_spi_ctx);
 reset();commit_failure=1;assert(group_propose_batch(&ctx,3,payload,hex)==0&&log.commit_index==9&&noted==1&&!raft_spi_ctx);
 reset();indexes[0]=0;assert(!group_propose_batch(&ctx,3,payload,hex)&&!batches&&!singles);
 /* A full pending window must not block retransmission of exact existing
  * entries: this caller owns replication and may be the only progress path. */
 reset();log.last_log_index=127;log.commit_index=0;candidate=127;
 for(int i=0;i<3;i++)indexes[i]=125+i;
 assert(group_propose_batch(&ctx,3,payload,hex)==3&&batches==1&&!singles);
 reset();retry_after_first=1;pg_raft_propose_wait_ms=5;
 assert(group_propose_batch(&ctx,3,payload,hex)==3&&batches==2&&appended==3&&!raft_spi_ctx);
 reset();retry_after_first=1;pg_raft_propose_wait_ms=1;
 assert(group_propose_batch(&ctx,3,payload,hex)==0&&batches==1&&appended==3&&!raft_spi_ctx);
 reset();changed_term=1;pg_raft_propose_wait_ms=5;
 assert(group_propose_batch(&ctx,3,payload,hex)==0&&batches==1&&appended==3&&!raft_spi_ctx);
 reset();terms[1]=6;proof_mismatch=1;
 assert(group_propose_batch(&ctx,3,payload,hex)==0&&singles==3);
 reset();proof_mismatch=1;
 assert(group_propose_batch(&ctx,3,payload,hex)==0&&log.commit_index==12&&!raft_spi_ctx);
 reset();existing=3;assert(group_propose_batch(&ctx,3,payload,hex)==3&&!appended&&batches==1);
 reset();existing=2;assert(group_propose_batch(&ctx,3,payload,hex)==3&&appended==1&&batches==1);
 reset();existing=3;terms[0]=6;assert(group_propose_batch(&ctx,3,payload,hex)==3&&!appended&&singles==3&&!batches);
 puts("PASS production batch retry dispatch: contiguous same-term ingress, committed retry, old-term/gap/alias fallback, partial/failed commit; journal/network shims");
 return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p = Path(d)
    (p/'case.c').write_text(code)
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror', str(p/'case.c'),
                    '-o', str(p/'case')], check=True)
    subprocess.run([str(p/'case')], check=True)
