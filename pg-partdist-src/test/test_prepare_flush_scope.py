"""Execute production VACU prepare wrapper and flush exception scopes.
Storage/RPC/EndPrepare are boundary stubs; verify a failed local drain or quorum
never reaches EndPrepare/vote and cannot suppress a later transaction's flush.
Real ordered RDL/ParWAL and native PREPARE require the separate cluster test.
"""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1]
def extract(file,name):
    text=(root/file).read_text()
    match=re.search(r'void\s+'+name+r'\([^)]*\)\s*\{.*?\n\}',text,re.S)
    assert match,name
    return match.group()
code=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <setjmp.h>
typedef uint32_t Oid;
typedef uint64_t XLogRecPtr;
#define InvalidXLogRecPtr 0
static jmp_buf *exception_stack;
#define PG_TRY() do { jmp_buf local; jmp_buf *old=exception_stack; volatile int error=0; if ((error=setjmp(local))==0) { exception_stack=&local;
#define PG_FINALLY() } { exception_stack=old;
#define PG_END_TRY() } if(error)longjmp(*old,error); }while(0)
static bool partwal_in_flush,shardpg_first_shard_coordinator=true;
static char *dtx_pending_gid;
static int dtx_touched_count,branches=1,drains,quorums,native_prepares,votes,fail_at;
static bool modes[8],driver_scope;
static Oid touched=9,*dtx_touched_snapshot=&touched;
static void DtxDriverPrepareBegin(const char *gid,const Oid *parts,int count){
 assert(!driver_scope && gid==dtx_pending_gid && parts==dtx_touched_snapshot && count==dtx_touched_count);
 driver_scope=true;
}
static void DtxDriverPrepareSucceeded(void){assert(driver_scope);}
static void DtxDriverPrepareEnd(void){assert(driver_scope);driver_scope=false;}
static void PartWALHandleLostRecords(void){}
static void PartWALFlushImpl(XLogRecPtr lsn,bool marker,bool replicate){
 assert(!lsn&&!marker&&partwal_in_flush);modes[drains++]=replicate;
 if(drains==fail_at)longjmp(*exception_stack,1);
 if(replicate)quorums++;
}
static void PartDistDtxPrePrepareCapture(void){dtx_touched_count=dtx_pending_gid?1:0;}
static int DtxBranchPartitions(const Oid **p){static const Oid id=9;*p=&id;return branches;}
void PartDistDtxPrePrepareFinish(void);
'''+extract('src/wal/partwal_sync.c','PartWALFlush')+'\n'+extract('src/wal/partwal_sync.c','PartWALFlushPrepareData')+'\n'+extract('src/dtx/dtx_participant.c','PartDistDtxPrePrepare')+r'''
void PartDistDtxPrePrepareFinish(void){
 if(dtx_pending_gid){assert(drains>0);PartWALFlush(0,false);}
}
static void prepare(void){PartDistDtxPrePrepare();assert(quorums>0);native_prepares++;votes++;}
static void reset(void){drains=quorums=native_prepares=votes=fail_at=0;memset(modes,0,sizeof(modes));}
int main(void){
 jmp_buf top;exception_stack=&top;
 dtx_pending_gid="shardpg_fc_7_9_1";prepare();
 assert(drains==2&&!modes[0]&&modes[1]&&quorums==1&&votes==1&&!partwal_in_flush);
 for(int phase=1;phase<=2;phase++){
  reset();fail_at=phase;
  if(!setjmp(top)){prepare();assert(!"failure must abort before native prepare");}
  assert(!driver_scope&&!partwal_in_flush&&!native_prepares&&!votes&&!quorums);
  fail_at=0;PartWALFlush(0,false);assert(quorums==1&&modes[drains-1]);
 }
 reset();dtx_pending_gid="citus_1_2_3_4";prepare();assert(modes[0]&&modes[1]&&quorums==2);
 reset();dtx_pending_gid=NULL;prepare();assert(drains==1&&modes[0]);
 reset();dtx_pending_gid="shardpg_fc_7_9_1";branches=0;prepare();assert(modes[0]&&modes[1]);
 reset();branches=1;shardpg_first_shard_coordinator=false;prepare();assert(modes[0]&&modes[1]);
 return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'case.c').write_text(code)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
    subprocess.run([str(p/'case')],check=True)
print('PASS production prepare/flush scopes and failure cleanup; boundary stubs, not a durability or cluster test')
