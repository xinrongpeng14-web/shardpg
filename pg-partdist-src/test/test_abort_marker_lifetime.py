"""Run the real abort identity capture, marker builder and per-shard filler.
The xact map and TSO shims are cleared between capture and marker construction,
as the real LIFO callbacks do. No disk or quorum claim is made by this test.
"""
from pathlib import Path
import re, subprocess, tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/wal/partwal_sync.c').read_text()
h=(root/'include/partition_wal_header.h').read_text()
def function(name):
    return re.search(r'(?:static )?(?:void|char \*)\n'+name+r'\([^)]*\)\n\{.*?\n\}',s,re.S).group()
payload=re.search(r'typedef struct TxnMarkerPayload\n\{.*?\} TxnMarkerPayload;',h,re.S).group()
identity=re.search(r'typedef struct PartWALAbortIdentity\n\{.*?\} PartWALAbortIdentity;',s,re.S).group()
macro_lines=[]
lines=iter(h.splitlines())
for line in lines:
    if line.startswith('#define PARTWAL_MARKER_') or line.startswith('#define TxnMarker'):
        macro_lines.append(line)
        while line.endswith('\\'):
            line=next(lines);macro_lines.append(line)
macros='\n'.join(macro_lines)

code=r'''
#include <assert.h>
#include <stdint.h>
#include <stdbool.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
typedef uint32_t Oid, TransactionId, uint32;
typedef uint64_t uint64;
typedef int64_t int64;
#define SHARD_XID_MAX_PER_XACT 256
#define Assert assert
#define OidIsValid(x) ((x)>0)
#define TransactionIdIsNormal(x) ((x)>=3)
#define TransactionIdIsValid(x) ((x)!=0)
#define UINT64CONST(x) UINT64_C(x)
#define palloc0(n) calloc(1,n)
static int live_count,partwal_abort_count,partwal_my_ntouched;
static int64 live_ts,partwal_abort_start_ts;
static uint64 partwal_my_flushed_lsn;
static uint32 abort_origin_lxid;
#define InvalidLocalTransactionId 0
#define InvalidXLogRecPtr 0
static int xactGetCommittedChildren(TransactionId **x){*x=NULL;return 0;}
static int ShardXidXactCount(void){return live_count;}
static int64 TsoPeekStartTs(void){return live_ts;}
static int64 TsoMarkerCommitTsEx(bool *t){*t=true;return 900;}
static int64 GetCurrentTransactionStartTimestamp(void){return 800000000000000;}
static TransactionId ShardXidMineForShard(Oid x){return live_count?x+100:0;}
static TransactionId ShardXidNextToIssue(Oid x){return x+101;}
'''+payload+'\n'+identity+'\n'+macros+r'''
static PartWALAbortIdentity partwal_abort_identities[SHARD_XID_MAX_PER_XACT];
'''+ '\n'.join(function(n) for n in ('PartWALPreserveAbortIdentity','PartWALBuildMarkerPayload','PartWALMarkerSetShardXid','PartWALEndTxn'))+r'''
int main(void){
 uint32 len;char *b;TxnMarkerPayload *m;
 for(int cycle=0;cycle<3;cycle++){
  abort_origin_lxid=cycle+1;
  live_count=256;live_ts=2600014+cycle;
  for(Oid i=1;i<=256;i++)PartWALPreserveAbortIdentity(i,i+100,live_ts);
  live_count=0;live_ts=0; /* exact callback lifetime boundary */
  b=PartWALBuildMarkerPayload(false,false,&len);m=(void *)b;
  assert(len==32&&m->flags==7&&m->start_ts==(uint64)(2600014+cycle)&&!m->commit_ts);
  for(Oid i=1;i<=256;i++){PartWALMarkerSetShardXid(b,i,0);assert(*TxnMarkerShardXidPtr(m)==i+100);}
  PartWALMarkerSetShardXid(b,900,0);assert(!*TxnMarkerShardXidPtr(m));
  PartWALMarkerSetShardXid(b,1,999);assert(*TxnMarkerShardXidPtr(m)==999);
  free(b);PartWALEndTxn();assert(!partwal_abort_count&&!partwal_abort_start_ts);
  assert(abort_origin_lxid==InvalidLocalTransactionId);
  b=PartWALBuildMarkerPayload(false,false,&len);m=(void *)b;assert(len==24&&!m->flags);free(b);
 }
 live_count=1;live_ts=88;b=PartWALBuildMarkerPayload(true,true,&len);m=(void *)b;
 PartWALMarkerSetShardXid(b,1,0);assert(m->flags==15&&m->start_ts==88&&m->commit_ts==900&&*TxnMarkerShardXidPtr(m)==101);free(b);
 puts("PASS production abort marker lifetime: 256 shards, cleared xact/TSO caches, no cross-shard/next-transaction leakage, explicit identity and COMMIT preserved; context shims only");
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'case.c').write_text(code)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
    subprocess.run([str(p/'case')],check=True)
