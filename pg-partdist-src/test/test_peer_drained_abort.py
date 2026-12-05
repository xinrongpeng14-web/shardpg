"""Exercise the production witness filter for an abort racing another physical writer."""
import re
import subprocess
import tempfile
from pathlib import Path

component = Path(__file__).resolve().parents[1]
source = (component / "src/raft_boundary.c").read_text()
witness = re.search(r"bool\nPartWALVerifyPeerDrainedHOT\([^)]*\)\n\{.*?\n\}", source, re.S)
assert witness
fixture = r"""
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
typedef unsigned Oid;
typedef uint64_t uint64, TimestampTz;
typedef struct {uint64 plsn,orig_lsn,gxid;unsigned char rmid,info,flags;unsigned len;char *data;} PartWALVerifyRecord;
typedef struct {unsigned magic,version,partition_id;uint64 partition_lsn,orig_lsn,gxid;unsigned rmid,info,flags,data_len;} PartWALRecord;
typedef struct {unsigned xl_xid,xl_tot_len,xl_info,xl_rmid;} XLogRecord;
typedef struct {uint64 last_part_lsn;} PartWALCheckpointFile;
enum {PARTWAL_MAGIC=123, PARTWAL_RECORD_VERSION_3=3, PARTWAL_FLAG_DATA=1, RM_HEAP_ID=10,
      XLOG_HEAP_OPMASK=0x70, XLOG_HEAP_HOT_UPDATE=0x40,SizeOfXLogRecord=sizeof(XLogRecord)};
#define Assert assert
#define LWLockHeldByMeInMode(a,b) true
#define palloc malloc
#define GxidNodeId(g) ((g)>>48)
#define GxidLocalXid(g) ((unsigned)(g))
static bool enableFsync=true,ConfigReloadPending=false,stable=true,found=true;
static TimestampTz PgReloadTime=1;
static uint64 checkpoint=13;
static PartWALRecord peer;
static XLogRecord native;
static bool ReadPartWALCheckpointDurable(Oid id,PartWALCheckpointFile *cp)
{
    assert(id==42);cp->last_part_lsn=checkpoint;return true;
}
static bool partwal_find_record(Oid id,uint64 pos,PartWALRecord *r,char **bytes)
{
    assert(id==42 && pos==13);*r=peer;*bytes=(char *)&native;return found;
}
static bool partwal_verify_present_batch_locked(Oid id,const PartWALVerifyRecord *v,int count,
                                                bool append,bool present,uint64 *through,uint64 tip)
{
    assert(id==42 && !append && present && v[0].plsn==11 && tip==checkpoint);
    for(int i=1;i<count;i++) if(v[i].plsn!=v[i-1].plsn+1)return false;
    if(!stable)PgReloadTime++;
    *through=v[count-1].plsn;
    return true;
}
"""
checks = r"""
int main(void)
{
    uint64 node=2ULL<<48;
    PartWALVerifyRecord original[]={{11,100,node+8,10,0x40,1,0,NULL},{12,200,node+8,10,0x40,1,0,NULL}};
    peer=(PartWALRecord){123,3,42,13,300,node+9,10,0x40,1,sizeof(native)};
    native=(XLogRecord){9,sizeof(native),0x40,10};
    assert(PartWALVerifyPeerDrainedHOT(42,original,2,13));
    checkpoint=12;assert(PartWALVerifyPeerDrainedHOT(42,original,2,12));
    checkpoint=30;assert(!PartWALVerifyPeerDrainedHOT(42,original,2,30)); /* inspection bound */
    checkpoint=13;original[1].plsn=11;assert(!PartWALVerifyPeerDrainedHOT(42,original,2,12));
    original[1].plsn=12;peer.flags=2;assert(!PartWALVerifyPeerDrainedHOT(42,original,2,13)); /* terminal or DDL */
    peer.flags=1;peer.gxid=node+8;assert(!PartWALVerifyPeerDrainedHOT(42,original,2,13));
    peer.gxid=(3ULL<<48)+9;assert(!PartWALVerifyPeerDrainedHOT(42,original,2,13));
    peer.gxid=node+9;native.xl_xid=10;assert(!PartWALVerifyPeerDrainedHOT(42,original,2,13));
    native.xl_xid=9;peer.orig_lsn=200;assert(!PartWALVerifyPeerDrainedHOT(42,original,2,13));
    peer.orig_lsn=300;found=false;assert(!PartWALVerifyPeerDrainedHOT(42,original,2,13));
    found=true;stable=false;assert(!PartWALVerifyPeerDrainedHOT(42,original,2,13));
    return 0;
}
"""
with tempfile.TemporaryDirectory() as tmp:
    path = Path(tmp) / "peer.c"
    binary = Path(tmp) / "peer"
    path.write_text(fixture + witness.group() + checks)
    subprocess.run(["cc", "-std=c11", "-Wall", "-Wextra", "-Werror", path, "-o", binary], check=True)
    subprocess.run([binary], check=True)
print("PASS exact drained HOT and independent later writer, missing and conflicting evidence, bounded suffix and reload")
