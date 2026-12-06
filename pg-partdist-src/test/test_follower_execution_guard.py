"""Compile the requester's actual admission, publication and readback code, then drive state transitions."""
from pathlib import Path
import subprocess
import sys
import tempfile

component = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parents[1]
src = (component/'src/replay/replay_worker.c').read_text()
header = (component/'include/shard_replay.h').read_text()
enum='typedef enum ShardFollowerExecution'+header.split('typedef enum ShardFollowerExecution')[1].split('} ShardFollowerExecution;')[0]+'} ShardFollowerExecution;'
instance=src.split('static ShardFollowerExecution\nReplayFollowerBatchInternal')[1].split('/* The ordinary rendezvous')[0]
publish=src.split('                    s->applied = ctxs[i]->applied_part_lsn;')[1].split('                    if (ctxs[i]->needs_struct)')[0]
legacy=src.split('/* The ordinary rendezvous')[1].split('/* ================================================================== */')[0]
legacy=legacy[legacy.index('static bool\nReplayFollowerBatch('):]
stub=r'''
#include <stdbool.h>
#include <assert.h>
#include <stdint.h>
#include <stdio.h>
typedef unsigned long long uint64;
typedef unsigned Oid;
typedef long long TimestampTz;
typedef struct {int group;uint64 start,end,mapping;} ShardFollowerBatch;
typedef struct {int count;} ReplayImageLocks;
typedef struct { int shard_oid,nlocs,state,freeze_n;uint64 generation,applied,target_plsn,locmap_gen;
 bool armed,promoted,mapping_invalid,baseline_pending,follower_guard_refused;
 ShardFollowerBatch follower_batch;ReplayImageLocks image_locks;} ReplayShardSlot;
static struct {int lock;} ctl,*ReplayCtl=&ctl;
static ReplayShardSlot slot;
#define PG_TRY() do {
#define PG_FINALLY() } while(0); do {
#define PG_END_TRY() }while(0)
#define REPLAY_IDLE 0
#define SHARD_FOLLOWER_BATCH_RECORDS 128
#define LWLockAcquire(a,b) ((void)0)
#define LWLockRelease(a) ((void)0)
#define ResetLatch(l) ((void)0)
#define CHECK_FOR_INTERRUPTS() ((void)0)
#define GetCurrentTimestamp() ticks
#define TimestampDifferenceExceeds(a,b,c) ((b)-(a)>=(c))
#define WaitLatch(...) worker()
static long long ticks=10000;
static int scenario;
static bool ReplayShareVerifiedImage(Oid o,ReplayImageLocks*i){return scenario!=6;}
static ReplayShardSlot *ReplaySlotFindLocked(Oid o,bool create){return o==slot.shard_oid ? &slot : 0;}
static void ReplayDrainAndApplyFreeze(Oid o,bool image){}
static int worker(void){
 ReplayShardSlot *s=&slot; uint64 request=s->generation;
 ShardFollowerBatch batch=s->follower_batch; bool guard_refused=scenario==1||scenario==3;
 ticks+=25;
 if(scenario==4){ticks+=1600;return 0;}
 if(scenario==3){s->generation++;s->follower_batch.group=0;}
 if(scenario==2)s->applied=batch.end;
'''
test=r'''
static int attempt(int scenario_value,bool image){
 scenario=scenario_value;slot=(ReplayShardSlot){.armed=true,.shard_oid=99,.nlocs=1,.applied=70,.locmap_gen=5,
 .follower_guard_refused=true,.generation=12};
 ShardFollowerBatch batch={102008,70,75,5};
 return ReplayFollowerBatchInternal(99,&batch,image);
}
int main(){
 for(int img=0;img<2;img++){
 assert(attempt(0,img)==SHARD_FOLLOWER_UNAVAILABLE); /* prior refusal cleared at reserve */
 assert(attempt(1,img)==SHARD_FOLLOWER_GUARD_REFUSED);
 assert(attempt(2,img)==SHARD_FOLLOWER_COMPLETE);
 assert(attempt(3,img)==SHARD_FOLLOWER_UNAVAILABLE); /* previous request lost generation */
 assert(attempt(4,img)==SHARD_FOLLOWER_UNAVAILABLE); /* expired, executor never ran */
 }
 assert(attempt(6,true)==SHARD_FOLLOWER_UNAVAILABLE);
 ShardFollowerBatch batch={102008,70,75,5};scenario=1;
 assert(!ReplayFollowerBatch(99,&batch));assert(!ReplayFollowerImageBatch(99,&batch));
 puts("passed foreign/image: no progress, guard refusal, complete, changed request, timeout; absent image and legacy bool contracts");
}
'''
code = enum +';\n'+stub+publish+'\nreturn 0;\n}\n'+'static ShardFollowerExecution\nReplayFollowerBatchInternal'+instance+legacy+test
with tempfile.TemporaryDirectory() as name:
    path = Path(name)
    (path / 'run.c').write_text(code)
    subprocess.run(['cc', '-std=gnu11', '-O2', path / 'run.c', '-o', path / 'run'], check=True)
    subprocess.run([path / 'run'], check=True)
