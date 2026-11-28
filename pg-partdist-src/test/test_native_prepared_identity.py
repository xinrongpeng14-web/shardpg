"""Production 2PC replay parser and recovery callback with clog/pin shims.
Checks pins survive logical/physical representation, terminal state and missing
clog; matching RUNNING branches alone rebuild logical pending registration.
"""
from pathlib import Path
import re,subprocess,tempfile
r=Path(__file__).resolve().parents[1];s=(r/'src/shard_xid.c').read_text()
structs='\n'.join(re.search(r'typedef struct '+n+r'\n\{.*?\} '+n+r';',s,re.S).group() for n in ('ShardTwoPhasePayload','ShardTwoPhasePayloadV1'))
funcs='\n'.join(re.search(r'static (?:bool|void)\n'+n+r'\([^)]*\)\n\{.*?\n\}',s,re.S).group() for n in ('shard_twophase_parse','shard_twophase_recover_impl'))
seal_info=re.search(r'^#define DTX_NATIVE_DRIVER_SEAL_INFO [0-9]+$',(r/'include/dtx_native_prepared.h').read_text(),re.M).group()
code=seal_info+r'''
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
#include <string.h>
#include <assert.h>
#include <stdio.h>
typedef uint64_t uint64;typedef int64_t int64;typedef uint32_t uint32,Oid,TransactionId;typedef int32_t int32;typedef uint16_t uint16;typedef size_t Size;
#define FLEXIBLE_ARRAY_MEMBER
#define SHARD_2PC_INFO_DROPS 1
#define DTX_PENDING_MAX_PAIRS 4
#define TXN_RUNNING 0
#define MakeGlobalXid(n,x) (((uint64)(n)<<48)|(x))
static uint16 PartDistLocalNodeId(void){return 2;}
typedef struct {uint64 global_xid,start_ts;int status;} ShardClogSlot;
static ShardClogSlot disk;
static int pins,remembered,registered;
static bool present,prepared;
static void ShardCommitSetPrepared(Oid o,TransactionId sx,TransactionId native){assert(o==26300&&sx==65536&&native==129128);pins++;}
static bool ShardClogReadSlot(Oid o,TransactionId sx,ShardClogSlot *out){assert(o==26300&&sx==65536);*out=disk;return present;}
static void ShardTwoPhaseRemember(Oid o,TransactionId sx,uint64 gxid){assert(o==26300&&sx==65536&&gxid==disk.global_xid);remembered++;prepared=true;}
static bool ShardTwoPhaseIsPrepared(Oid o,TransactionId sx){assert(o==26300&&sx==65536);return prepared;}
static void DtxPendingReRegister(int64 gx,int64 coord,int64 tx,int64 sts,int n,const uint32 *pairs){assert(gx==114689&&coord==102012&&tx==114689&&sts==3400008&&n==1&&pairs[0]==26300&&pairs[1]==65536);registered++;}
'''+structs+'\n'+funcs+r'''
int main(void){
 char bytes[128];ShardTwoPhasePayload hdr={0};hdr.gxid=hdr.dtxid=114689;hdr.start_ts=3400008;hdr.coord_gsid=102012;hdr.nxids=1;
 size_t len=offsetof(ShardTwoPhasePayload,pairs)+8;uint32 pair[2]={26300,65536};
 memcpy(bytes,&hdr,offsetof(ShardTwoPhasePayload,pairs));memcpy(bytes+offsetof(ShardTwoPhasePayload,pairs),pair,8);
 for(int kind=0;kind<6;kind++){
  pins=remembered=registered=0;prepared=false;present=true;disk=(ShardClogSlot){114689,3400008,0};
  if(kind==1)disk.global_xid=MakeGlobalXid(2,129128);
  if(kind==2){disk.global_xid=MakeGlobalXid(2,129128);disk.status=2;}
  if(kind==3)present=false;
  if(kind==4)disk.global_xid=MakeGlobalXid(5,129128);
  if(kind==5)disk.start_ts++;
  shard_twophase_recover_impl(129128,0,bytes,len);
  assert(pins==1);
  assert(remembered==(kind<2)&&registered==(kind<2));
 }
 pins=remembered=registered=0;
 shard_twophase_recover_impl(129128,SHARD_2PC_INFO_DROPS,bytes,len);assert(!pins);
 shard_twophase_recover_impl(129128,DTX_NATIVE_DRIVER_SEAL_INFO,bytes,len);
 assert(!pins && !remembered && !registered);
 puts("PASS production native 2PC restore: exact original physical/logical branch and STS matching; native reclaim pin retained for terminal, foreign or missing clog; PG storage shims only");
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'test.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'test.c'),'-o',str(p/'test')],check=True)
 subprocess.run([str(p/'test')],check=True)
