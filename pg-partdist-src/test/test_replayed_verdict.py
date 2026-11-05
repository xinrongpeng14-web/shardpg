"""Run production marker/adoption predicates with checkpoint/clog shims.
This tests rejection and exact branch matching, not Raft durability or a live
native PREPARE. Those require the retained r143 transaction in the fixture.
"""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_boundary.c').read_text()
h=(root/'include/partition_wal_header.h').read_text()
marker=re.search(r'typedef struct TxnMarkerPayload\n\{.*?\} TxnMarkerPayload;',h,re.S).group()
slot=re.search(r'typedef struct ShardClogSlot\n\{.*?\} ShardClogSlot;',(root/'include/shard_clog.h').read_text(),re.S).group()
func='\n'.join(re.search(r'static bool\n'+n+r'\([^)]*\)\n\{.*?\n\}',s,re.S).group() for n in ('marker_branch_matches','terminal_marker_replayed','prepared_marker_identity','readonly_marker_matches'))
code=r'''
#include <stdint.h>
#include <stdbool.h>
#include <string.h>
#include <stddef.h>
#include <assert.h>
#include <stdio.h>
typedef uint64_t uint64; typedef uint32_t uint32,TransactionId,Oid;
typedef int64_t int64; typedef size_t Size;
#define PG_INT64_MAX INT64_MAX
#define InvalidTransactionId 0
#define TransactionIdIsNormal(x) ((x)>=3)
#define OidIsValid(x) ((x)>0)
#define PARTWAL_MARKER_HAS_SHARD_XID 1
#define PARTWAL_MARKER_HAS_ALLOC_WM 2
#define PARTWAL_MARKER_STS_IS_TSO 4
#define PARTWAL_MARKER_CTS_IS_TSO 8
#define PARTWAL_MARKER_KNOWN_FLAGS 15
#define TxnMarkerPayloadSize(n) (sizeof(TxnMarkerPayload)+(size_t)(n)*sizeof(TransactionId))
#define TxnMarkerPayloadSizeEx(n,f) (TxnMarkerPayloadSize(n)+(((f)&1?1:0)+((f)&2?1:0))*sizeof(uint32))
enum {TXN_COMMITTED=2,TXN_ABORTED=3};
'''+marker+'\n'+slot+r'''
typedef struct {uint64 durable_part_lsn;} ShardApplyCheckpoint;
static ShardClogSlot disk;
static uint64 applied;
static bool cp_valid=true,slot_valid=true;
static bool ReadApplyCheckpoint(Oid o,ShardApplyCheckpoint *cp,void *unused){assert(o==42&&!unused);cp->durable_part_lsn=applied;return cp_valid;}
static bool ShardClogReadSlot(Oid o,TransactionId x,ShardClogSlot *out){assert(o==42&&x==65536);*out=disk;return slot_valid;}
'''+func+r'''
static size_t pack(char *out,uint64 sts,uint64 cts,uint32 flags,uint32 sxid,uint32 nsub){
 TxnMarkerPayload m={sts,cts,nsub,flags};memcpy(out,&m,sizeof(m));
 uint32 subs[2]={99,100},wm=65537;assert(nsub<=2);
 memcpy(out+sizeof(m),subs,nsub*4);memcpy(out+TxnMarkerPayloadSize(nsub),&sxid,4);
 if(flags&2)memcpy(out+TxnMarkerPayloadSize(nsub)+4,&wm,4);
 return TxnMarkerPayloadSizeEx(nsub,flags);
}
int main(void){
 char buffer[128];char *data=buffer+1; /* deliberately unaligned */
 size_t len=pack(data,3400008,3400009,15,65536,2);
 assert(marker_branch_matches(data,len,65536,3400008,3400009));
 for(size_t n=0;n<len;n++)assert(!marker_branch_matches(data,n,65536,3400008,3400009));
 assert(!marker_branch_matches(data,len+1,65536,3400008,3400009));
 assert(!marker_branch_matches(data,len,65537,3400008,3400009));
 assert(!marker_branch_matches(data,len,65536,3400007,3400009));
 assert(!marker_branch_matches(data,len,65536,3400008,0));
 disk.global_xid=114689;disk.start_ts=3400008;disk.commit_ts=3400009;disk.status=2;applied=1064;
 assert(terminal_marker_replayed(42,1064,data,len,114689,65536,3400008,1,3400009));
 for(int k=0;k<7;k++){
  if(k==0)applied--;if(k==1)cp_valid=false;if(k==2)slot_valid=false;
  if(k==3)disk.global_xid++;if(k==4)disk.start_ts++;if(k==5)disk.commit_ts=0;if(k==6)disk.status=3;
  assert(!terminal_marker_replayed(42,1064,data,len,114689,65536,3400008,1,3400009));
  applied=1064;cp_valid=slot_valid=true;disk.global_xid=114689;disk.start_ts=3400008;disk.commit_ts=3400009;disk.status=2;
 }
 len=pack(data,3400008,0,7,65536,0);disk.commit_ts=0;
 assert(!terminal_marker_replayed(42,1064,data,len,114689,65536,3400008,1,0));
 disk.status=3;assert(terminal_marker_replayed(42,1064,data,len,114689,65536,3400008,2,0));
 for(uint32 f=0;f<32;f++){
  len=pack(data,3400008,3400009,f,65536,0);
  assert(marker_branch_matches(data,len,65536,3400008,3400009)==(f==13||f==15));
 }
 len=pack(data,3400008,0,7,65536,0);uint32 huge=UINT32_MAX;memcpy(data+16,&huge,4);
 assert(!marker_branch_matches(data,len,65536,3400008,0));
 len=pack(data,3400008,0,7,65536,2);uint32 decoded_xid=0;uint64 decoded_sts=0;
 assert(prepared_marker_identity(data,len,&decoded_xid,&decoded_sts));
 assert(decoded_xid==65536&&decoded_sts==3400008);
 for(size_t n=0;n<len;n++)assert(!prepared_marker_identity(data,n,&decoded_xid,&decoded_sts));
 assert(!prepared_marker_identity(data,len+1,&decoded_xid,&decoded_sts));
 len=pack(data,UINT64_MAX,0,7,65536,0);
 assert(!prepared_marker_identity(data,len,&decoded_xid,&decoded_sts));
 len=pack(data,3400008,3400009,15,65536,0);
 assert(!prepared_marker_identity(data,len,&decoded_xid,&decoded_sts));
 len=pack(data,3400008,0,7,2,0);
 assert(!prepared_marker_identity(data,len,&decoded_xid,&decoded_sts));
 len=pack(data,3400008,0,4,0,0);
 assert(readonly_marker_matches(data,len,3400008,0));
 for(size_t n=0;n<len;n++)assert(!readonly_marker_matches(data,n,3400008,0));
 len=pack(data,3400008,3400009,12,0,2);
 assert(readonly_marker_matches(data,len,3400008,3400009));
 assert(!readonly_marker_matches(data,len,3400008,0));
 len=pack(data,3400008,0,7,0,0);
 assert(readonly_marker_matches(data,len,3400008,0));
 len=pack(data,3400008,0,7,65536,0);
 assert(!readonly_marker_matches(data,len,3400008,0));
 len=pack(data,3400008,0,4|16,0,0);
 assert(!readonly_marker_matches(data,len,3400008,0));
 puts("PASS production replayed verdict predicates: exact unaligned marker/branch/TSO, durable checkpoint and original clog identity; zero-CTS COMMIT and malformed payload rejection; shims only");
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'test.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-Wno-misleading-indentation',str(p/'test.c'),'-o',str(p/'test')],check=True)
 subprocess.run([str(p/'test')],check=True)
