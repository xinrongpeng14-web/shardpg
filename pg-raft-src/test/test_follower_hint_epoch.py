"""A cached idle follower result is valid only in the checked term and membership."""
import subprocess
import tempfile
from pathlib import Path

root = Path(__file__).resolve().parents[1]
source = (root / "src/raft_consensus.c").read_text()
start = source.index("typedef struct FollowerReplayHint")
stop = source.index("bool\npg_raft_follower_batch_guard", start)
selector = source[start:stop]
header = (root / "include/pg_raft.h").read_text()
claim = header[header.index("typedef struct RaftFollowerWork"):header.index("} RaftFollowerWork;")+len("} RaftFollowerWork;")]
shim = r'''
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <assert.h>
typedef int64_t int64,TimestampTz;typedef uint64_t uint64;typedef unsigned Oid;
typedef struct {int64 term,config,leader;uint64 incarnation;} ShardFollowerBatch;
typedef struct { int64 group_id; uint64 slot_generation;
 struct G {Oid admitted_local_oid; struct {struct {int64 config_index;}committed;}recovered_membership;}*g;
 struct L {int mutex;int64 commit_index,last_log_index;}*log;
 struct C {int mutex;int64 current_term,leader_id;}*cons; } RaftGroupCtx;
static struct G g;static struct L l;static struct C c;static int checks;static bool admitted=true;
static int active_slot=1;
static bool pg_raft_follower_replay=true,RaftGroups=true,enableFsync=true;
static TimestampTz clock_now=100000000;
#define Min(a,b) ((a)<(b)?(a):(b))
#define elog(...) ((void)0)
#define USECS_PER_SEC 1000000LL
#define GetCurrentTimestamp() clock_now
#define MemoryContextAllocZero(ctx,sz) calloc(1,(sz))
#define RAFT_MAX_GROUPS 3
#define PG_TRY() do {
#define PG_FINALLY() }while(0);{
#define PG_END_TRY() }
#define SpinLockAcquire(x) ((void)(x))
#define SpinLockRelease(x) ((void)(x))
#define OidIsValid(x) ((x)!=0)
#define TimestampDifferenceExceeds(t,n,m) ((n)-(t)>=(m)*1000LL)
#define RAFT_FOLLOWER_AWAITING_COMMIT (-9)
#define RAFT_FOLLOWER_EXECUTION_GUARD (-10)
#define RAFT_FOLLOWER_TRANSIENT (-11)
static void raft_pins_scope_begin(void){}
static void raft_pins_scope_end(void){}
static bool raft_group_ctx_slot(int s,RaftGroupCtx*ctx){if(s!=active_slot)return false;*ctx=(RaftGroupCtx){102008,3,&g,&l,&c};return true;}
static bool follower_batch_state(RaftGroupCtx *ctx,Oid local,ShardFollowerBatch *b){
 checks++;assert(b->term==c.current_term && b->config==g.recovered_membership.committed.config_index);
 return admitted;
}
'''
main = r'''
int main(int argc,char**argv){
 RaftFollowerWork work;
 int mode=atoi(argv[1]);g.admitted_local_oid=42;g.recovered_membership.committed.config_index=15;
 c.current_term=4;c.leader_id=2;l.last_log_index=l.commit_index=200;
 pg_raft_follower_work_hint(true,0,0,NULL,NULL);
 clock_now+=5000000;assert(pg_raft_follower_work_hint(true,0,0,&work,NULL)==102008);
 clock_now+=500000;assert(!pg_raft_follower_work_hint(true,0,0,&work,NULL));
 if (mode >= 4) {
   /* Retire the group from slot 1, then readmit it in slot 2. The
    * committed position can be identical in both process-local hints. */
   active_slot=2;
   pg_raft_follower_work_hint(true,0,0,NULL,NULL);
   clock_now+=5000000;
   assert(pg_raft_follower_work_hint(true,0,0,&work,NULL)==102008);
   RaftFollowerWork reply=work;
   if (mode==5) reply.incarnation--;
   if (mode==6) reply.term--;
   if (mode==7) reply.config--;
   if (mode==8) reply.group++;
   pg_raft_follower_work_result(&reply,1,10,20);
   assert(follower_hints[1].checked>0);
   assert((follower_hints[2].checked==0)==(mode==4));
   return 0;
 }
 if(mode==0 || mode==2)c.current_term++;
 if(mode==1)g.recovered_membership.committed.config_index++;
 if(mode==2)admitted=false;
 checks=0;int64 gid=pg_raft_follower_work_hint(true,0,0,&work,NULL);
 assert(gid==(mode<2?102008:0));
 assert(checks==(mode<3?1:0));
 return 0;
}
'''

with tempfile.TemporaryDirectory() as tmp:
    directory = Path(tmp)
    cfile, binary = directory / 'epoch.c', directory / 'epoch'
    cfile.write_text(shim + claim + "\n" + selector + main)
    subprocess.run(['cc', '-std=gnu11', str(cfile), '-o', str(binary)], check=True)
    for mode in range(9):
        subprocess.run([str(binary), str(mode)], check=True)
print('PASS unchanged commit index, election, membership change and refusal; retired slot, old term, configuration and incarnation')
