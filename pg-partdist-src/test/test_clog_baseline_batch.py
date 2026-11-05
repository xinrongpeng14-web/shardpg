"""Run the production CLOG emitter with captured records/confirmation failures.

Storage and quorum are shims: this checks payload preservation, batch bounds and
failure propagation, not durable acknowledgements or physical recovery.
"""
from pathlib import Path
import re
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = (root / 'src/shard_clog.c').read_text()
emitter = re.search(r'int\nShardClogEmitBaseline\([^)]*\)\n\{.*?\n\}', source, re.S).group()
def struct(name, header):
    return re.search(r'typedef struct '+name+r'\n\{.*?\} '+name+';',
                     (root/header).read_text(), re.S).group()
code = r'''
#include <assert.h>
#include <stdint.h>
#include <stdbool.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <setjmp.h>
#include "shard_xid_math.h"
typedef uint32_t Oid,TransactionId,uint32;
typedef uint64_t uint64;
#define SHARD_CLOG_BASELINE_CHUNK 256
#define FIRST_SHARD_XID 3
#define PARTWAL_CTRL_SHARD_CLOG 3
#define PARTWAL_CTRL_SHARD_PREPARED 9
#define Min(a,b) ((a)<(b)?(a):(b))
#define TransactionIdIsNormal(x) ((x)>=3)
#define palloc0(n) calloc(1,n)
#define pfree free
#define LOG 0
#define ERROR 1
#define CHECK_FOR_INTERRUPTS() ((void)0)
static jmp_buf error;
#define ereport(level,args) do {if(level)longjmp(error,1);}while(0)
'''
code += struct('ShardClogSlot', 'include/shard_clog.h')
code += struct('PartWALCtrlShardClog', 'include/partition_wal_header.h')
code += struct('PartWALCtrlShardPrepared', 'include/partition_wal_header.h')
code += r'''
#define PartWALCtrlShardClogSize(n) (sizeof(PartWALCtrlShardClog)+(size_t)(n)*sizeof(ShardClogSlot))
#define PartWALCtrlShardClogSlots(p) ((char *)(p)+sizeof(PartWALCtrlShardClog))
static uint32 start=3,limit;
static int emitted,pending,confirmed,confirm_calls,fail_confirm,clog_records,prepared_records;
static bool present(uint32 x){return (x/256)%5!=2 && x%11!=0;}
static bool ShardClogReadSlot(Oid shard,uint32 x,ShardClogSlot *s){
 assert(shard==42);memset(s,0,sizeof(*s));if(!present(x))return false;
 s->global_xid=100000+x;s->start_ts=200000+x;s->commit_ts=300000+x;s->status=x%2?2:3;return true;
}
static bool ShardTwoPhaseIsPrepared(Oid shard,uint32 x){assert(shard==42);return x%257==0;}
static void ShardVacuumGetWatermarks(Oid shard,uint32 *tb,void *unused){assert(shard==42&&!unused);*tb=start;}
static void PartWALAppendBaselineClogUnconfirmed(Oid shard,int op,const char *data,uint32 n){
 assert(shard==42&&pending<32);emitted++;pending++;
 if(op==PARTWAL_CTRL_SHARD_PREPARED){
  const PartWALCtrlShardPrepared *p=(const void *)data;assert(n==sizeof(*p)&&p->reserved==0);
  assert(p->sxid>=start&&p->sxid<limit&&present(p->sxid)&&p->sxid%257==0);
  assert(p->gxid==100000+p->sxid&&p->start_ts==200000+p->sxid);prepared_records++;
 }else{
  const PartWALCtrlShardClog *p=(const void *)data;assert(op==PARTWAL_CTRL_SHARD_CLOG);
  assert(p->first_sxid>=start&&p->first_sxid+p->nslots<=limit);
  assert(p->nslots<=256&&n==PartWALCtrlShardClogSize(p->nslots));
  for(uint32 i=0;i<p->nslots;i++){
   ShardClogSlot expected;ShardClogReadSlot(shard,p->first_sxid+i,&expected);
   assert(!memcmp(data+sizeof(*p)+i*sizeof(expected),&expected,sizeof(expected)));
  }clog_records++;
 }
}
static void PartWALConfirmBaselineClog(void){
 assert(pending>0&&pending<=32);confirm_calls++;
 if(confirm_calls==fail_confirm)longjmp(error,1);
 confirmed+=pending;pending=0;
}
'''+emitter+r'''
static void reset(void){emitted=pending=confirmed=confirm_calls=fail_confirm=clog_records=prepared_records=0;}
int main(void){
 for(uint32 n=1;n<=9000;n+=233){
  reset();limit=start+n;int blocks=ShardClogEmitBaseline(42,limit);
  assert(blocks==clog_records&&confirmed==emitted&&pending==0&&confirm_calls==(emitted+31)/32);
  int expected=0;for(uint32 x=start;x<limit;x++)if(present(x)&&x%257==0)expected++;
  assert(prepared_records==expected);
 }
 reset();limit=32768;fail_confirm=3;
 if(!setjmp(error)){ShardClogEmitBaseline(42,limit);assert(!"failed confirmation must prevent successful return/END");}
 assert(confirmed==64&&emitted==96&&pending==32);
 /* A new invocation owns fresh batch state after abort; no global defer mode. */
 reset();assert(ShardClogEmitBaseline(42,limit)>0&&confirmed==emitted&&!pending);
 puts("PASS production CLOG emitter: exact payloads, holes/2PC, <=32 unconfirmed, final partial batch, confirmation error prevents END; storage/quorum shims");
 return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p = Path(d)
    (p/'case.c').write_text(code)
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror', '-I'+str(root/'include'),
                    str(p/'case.c'), '-o', str(p/'case')], check=True)
    subprocess.run([str(p/'case')], check=True)
