"""Execute production terminal-slot functions with storage/2PC shims.
Checks exact replay slot content, timestamp conflict rejection and fsync-unknown retry. It does
not stand in for live ParWAL recovery, process crashes or power-loss testing.
"""
from pathlib import Path
import re, subprocess, tempfile
root=Path(__file__).resolve().parents[1]
source=(root/'src/shard_clog.c').read_text()
slot=re.search(r'typedef struct ShardClogSlot\n\{.*?\} ShardClogSlot;', (root/'include/shard_clog.h').read_text(),re.S).group()
functions='\n'.join(re.search(r'(?:void|bool)\n'+name+r'\([^)]*\)\n\{.*?\n\}',source,re.S).group() for name in ('ShardClogReplayVerdict','ShardClogRestoreAbortedStart'))
code=r'''
#include <stdint.h>
#include <stdbool.h>
#include <string.h>
#include <stdio.h>
#include <assert.h>
#include <setjmp.h>
typedef uint32_t Oid, TransactionId, uint32;
typedef uint64_t uint64;
typedef int64_t int64;
enum {TXN_RUNNING=0,TXN_COMMITTED=2,TXN_ABORTED=3};
#define ERROR 1
#define TransactionIdIsNormal(x) ((x)>=3)
static jmp_buf failure;
#define ereport(level,args) longjmp(failure,1)
'''+slot+r'''
static ShardClogSlot disk;
static bool present,prepared,io_fail;
static int writes,syncs,forgets;
static bool ShardClogReadSlotRaw(Oid s,TransactionId x,ShardClogSlot *v){assert(s==42&&x==17);*v=disk;return present;}
static bool ShardClogReadSlot(Oid s,TransactionId x,ShardClogSlot *v){return ShardClogReadSlotRaw(s,x,v);}
static bool ShardTwoPhaseIsPrepared(Oid s,TransactionId x){assert(s==42&&x==17);return prepared;}
static void ShardTwoPhaseForget(Oid s,TransactionId x){assert(s==42&&x==17);prepared=false;forgets++;}
static void ShardClogWriteSlot(Oid s,TransactionId x,const ShardClogSlot *v,bool durable){
 assert(s==42&&x==17&&durable);writes++;disk=*v;present=true;
 if(io_fail)longjmp(failure,1);syncs++;
}
'''+functions+r'''
static void reset(void){memset(&disk,0,sizeof(disk));present=prepared=io_fail=false;writes=syncs=forgets=0;}
int main(void){
 reset();ShardClogReplayVerdict(42,17,false,2600014,0);
 assert(disk.status==3&&disk.start_ts==2600014&&!disk.global_xid&&!disk.commit_ts&&syncs==1);
 reset();disk.global_xid=123;disk.start_ts=20;present=prepared=true;
 ShardClogReplayVerdict(42,17,true,20,30);
 assert(disk.global_xid==123&&disk.start_ts==20&&disk.commit_ts==30&&disk.status==2&&!prepared);
 disk.start_ts=19;writes=0;
 if(!setjmp(failure)){ShardClogReplayVerdict(42,17,true,20,30);assert(0);} assert(!writes);
 reset();io_fail=true;
 if(!setjmp(failure)){ShardClogReplayVerdict(42,17,false,20,0);assert(0);}
 assert(disk.start_ts==20&&writes==1&&!syncs);io_fail=false;
 ShardClogReplayVerdict(42,17,false,20,0);assert(writes==2&&syncs==1&&forgets==1);
 for(int kind=0;kind<8;kind++){
  reset();present=true;disk.status=3;
  if(kind==0)present=false;
  if(kind==1)disk.status=0;
  if(kind==2)disk.status=2;
  if(kind==3)disk.global_xid=123;
  if(kind==4)disk.parent_xid=18;
  if(kind==5)disk.commit_ts=30;
  if(kind==6)disk.start_ts=19;
  if(kind==7)prepared=true;
  if(!setjmp(failure)){ShardClogRestoreAbortedStart(42,17,20);assert(0);}
  assert(!writes&&!forgets);
 }
 reset();present=true;disk.status=3;io_fail=true;
 if(!setjmp(failure)){ShardClogRestoreAbortedStart(42,17,20);assert(0);}
 assert(disk.status==3&&disk.start_ts==20&&!syncs);io_fail=false;
 ShardClogRestoreAbortedStart(42,17,20);assert(writes==2&&syncs==1&&!forgets);
 puts("PASS production terminal metadata: COMMIT/ABORT start time, original identity, timestamp conflict rejection, restricted repair rejects all other slot differences, unknown-fsync re-sync; storage shims only");
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'case.c').write_text(code)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-Wno-misleading-indentation',str(p/'case.c'),'-o',str(p/'case')],check=True)
    subprocess.run([str(p/'case')],check=True)
