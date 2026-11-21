"""Execute production pending branch dispatch and marker sender with PG shims.
Checks original physical identity, resource rollback, quorum-before-publication,
mixed leader/follower branches, and closure only after all branches confirm.
Does not substitute for the live retained PREPARE or fault-cluster acceptance.
"""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1];source=(root/'src/dtx_pending.c').read_text()
entry=re.search(r'typedef struct DtxPendingEntry\n\{.*?\} DtxPendingEntry;',(root/'include/dtx_pending.h').read_text(),re.S).group()
def function(name):return re.search(r'static bool\n'+name+r'\([^)]*\)\n\{.*?\n\}',source,re.S).group()
code=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <setjmp.h>
typedef uint64_t uint64; typedef int64_t int64; typedef int32_t int32;
typedef uint32_t uint32,Oid,TransactionId; typedef uint8_t uint8;
typedef int MemoryContext,ResourceOwner;
#define DTX_PENDING_MAX_PAIRS 4
#define XLOG_XACT_COMMIT 0
#define XLOG_XACT_ABORT 32
#define InvalidXLogRecPtr 0
#define TransactionIdIsNormal(x) ((x)>=3)
#define OidIsValid(x) ((x)>0)
#define ERROR 1
#define WARNING 2
#define LOG 3
#define ERRCODE_QUERY_CANCELED 57014
#define pfree(p) free(p)
#define elog(level,...) ((void)0)
static jmp_buf *exception_stack;
#define PG_TRY() do {jmp_buf local;jmp_buf *old=exception_stack; if(setjmp(local)==0){exception_stack=&local;
#define PG_CATCH() }else{exception_stack=old;
#define PG_END_TRY() }exception_stack=old;}while(0)
#define ereport(level,args) do {if((level)==ERROR)longjmp(*exception_stack,1);}while(0)
static int CurrentMemoryContext=11,CurrentResourceOwner=22,child,rollbacks;
static void MemoryContextSwitchTo(int c){CurrentMemoryContext=c;}
static void BeginInternalSubTransaction(void *p){assert(!p&&!child);child=1;CurrentMemoryContext=33;CurrentResourceOwner=44;}
static void ReleaseCurrentSubTransaction(void){assert(child);child=0;}
static void RollbackAndReleaseCurrentSubTransaction(void){assert(child);child=0;rollbacks++;}
typedef struct {int sqlerrcode;char *message;} ErrorData;
static ErrorData *CopyErrorData(void){ErrorData *e=malloc(sizeof(*e));e->sqlerrcode=1;e->message="injected";return e;}
static void FlushErrorState(void){}
static void FreeErrorData(ErrorData *e){free(e);}
static void ReThrowError(ErrorData *e){(void)e;longjmp(*exception_stack,1);}
''' + entry + r'''
static uint64 physical=562949953550440ULL;
static int fault,appends,flushes,touched,no_diverge=-1,replicate_fail_streak;
static char *PartWALBuildVerdictMarker(int64 sts,int64 cts,uint32 *len){assert(sts==3400008&&(cts==3400009||cts==0));*len=32;return calloc(1,32);}
static int PartWALTouchedCount(void){return touched;}
static int PartWALSetNoDivergeFrom(int n){int old=no_diverge;no_diverge=n;return old;}
static void PartWALTouchedTruncate(int n){touched=n;}
static bool dtx_pending_original_gxid(const DtxPendingEntry *e,int pair,int v,int64 c,uint64 *origin){
 assert(e->gxid==114689 && e->dtxid==114689 && pair==0 && (v==1?c==3400009:c==0));
 if(fault==1)return false;
 *origin=physical;return true;
}
static void PartWALAppendMarkerForOriginShardXid(Oid s,uint64 gxid,uint8 op,const char *p,uint32 len,TransactionId sxid){
 assert(child && s==42 && gxid==physical && gxid!=114689 && sxid==65536 && p && len==32 && (op==0||op==32));appends++;
 if(fault==2)longjmp(*exception_stack,1);
}
static void PartWALNoteMetadataPartition(Oid s){assert(s==42);touched++;}
static void PartWALFlush(int l,bool marker){assert(child&&!l&&!marker&&touched);flushes++;if(fault==3)longjmp(*exception_stack,1);}
enum {TXN_COMMITTED=2,TXN_ABORTED=3};
typedef struct {uint64 global_xid,start_ts;} ShardClogSlot;
static bool replay_ok,wrong_identity,physical_identity,write_ok=true;
static int writes,closed,remembered,adoptions,status=2;
static bool ShardClogReadSlot(Oid s,TransactionId x,ShardClogSlot *slot){assert((s==42||s==43)&&x==65536);slot->global_xid=wrong_identity?114690:(physical_identity?physical:114689);slot->start_ts=3400008;return true;}
''' + function('dtx_replicate_verdict') + r'''
static bool pending_entry_valid(const DtxPendingEntry *e){return e->nxids>0&&e->nxids<=4;}
static bool dtx_pending_branch_moved(Oid s){return s==43;}
static bool dtx_pending_branch_replayed(const DtxPendingEntry *e,int i,int v,int64 c){assert(e->pairs[2*i]==43 && v==1 && c==3400009);adoptions++;return replay_ok;}
static bool ShardXidDecisionWrite(Oid s,TransactionId x,uint64 logical,uint64 writer,
                                  uint64 sts,bool commit,int64 c){
 assert(!child && s==42 && x==65536 && logical==114689 && writer==physical);
 assert(sts==3400008 && commit && c==3400009 && flushes && replay_ok);
 writes++;return write_ok;
}
static int ShardClogReadStatus(Oid s,TransactionId x){assert((s==42||s==43)&&x==65536);return status;}
static void dtx_recent_remember(int64 gxid,int v,int64 c){assert(gxid==114689&&v==1&&c==3400009&&writes==1);remembered++;}
static void DtxPendingFinalizePairs(const DtxPendingEntry *e){assert(e->nxids==2&&e->pairs[0]==42&&e->pairs[2]==43&&writes==1);closed++;}
''' + function('dtx_pending_apply_verdict') + r'''
static void reset(void){fault=appends=flushes=touched=rollbacks=writes=closed=remembered=adoptions=0;child=0;CurrentMemoryContext=11;CurrentResourceOwner=22;no_diverge=-1;replay_ok=wrong_identity=physical_identity=false;write_ok=true;status=2;}
int main(void){
 jmp_buf top;exception_stack=&top;
 uint64 actual=0;
 DtxPendingEntry e={0};e.gxid=e.dtxid=114689;e.coord_gsid=102012;e.start_ts=3400008;e.nxids=1;e.pairs[0]=42;e.pairs[1]=65536;
 for(int f=1;f<=3;f++){
  reset();fault=f;assert(!dtx_replicate_verdict(&e,1,3400009,&actual));
  assert(!child&&rollbacks==1&&CurrentMemoryContext==11&&CurrentResourceOwner==22&&no_diverge==-1&&!touched);
  if(f==1)assert(!appends);fault=0;
  assert(dtx_replicate_verdict(&e,1,3400009,&actual) && actual==physical);assert(!child&&CurrentMemoryContext==11&&CurrentResourceOwner==22);
 }
 reset();assert(!dtx_replicate_verdict(&e,1,0,&actual)&&!appends&&!flushes);
 e.nxids=2;e.pairs[2]=43;e.pairs[3]=65536;
 reset();wrong_identity=true;assert(!dtx_pending_apply_verdict(&e,1,3400009)&&!appends&&!writes&&!closed);
 reset();fault=3;assert(!dtx_pending_apply_verdict(&e,1,3400009)&&!adoptions&&!writes&&!closed);
 reset();assert(!dtx_pending_apply_verdict(&e,1,3400009)&&appends==1&&adoptions==1&&!writes&&!closed);
 reset();replay_ok=true;write_ok=false;assert(!dtx_pending_apply_verdict(&e,1,3400009)&&writes==1&&!closed);
 reset();replay_ok=true;status=0;assert(!dtx_pending_apply_verdict(&e,1,3400009)&&writes==1&&!closed);
 reset();replay_ok=true;assert(dtx_pending_apply_verdict(&e,1,3400009)&&appends==1&&adoptions==1&&writes==1&&closed==1&&remembered==1);
 reset();physical_identity=replay_ok=true;assert(dtx_pending_apply_verdict(&e,1,3400009)&&closed==1&&writes==1);
 puts("PASS production marker sender and branch dispatch: original physical identity, true subtransaction cleanup, mixed roles, quorum/replay before publication and exact-snapshot close; PG/network/storage shims only");
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'test.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-Wno-misleading-indentation',str(p/'test.c'),'-o',str(p/'test')],check=True)
 subprocess.run([str(p/'test')],check=True)
