"""Exercise the production abort witness gate with a controlled WAL reader."""
import re
import subprocess
import tempfile
from pathlib import Path

source = (Path(__file__).resolve().parents[1] / "src/wal/partwal_sync.c").read_text()
witness = re.search(r"static bool\nPartWALVerifyOriginalAbort\([^)]*\)\n\{.*?\n\}", source, re.S)
assert witness
fixture = r"""
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
typedef uint64_t XLogRecPtr;
typedef unsigned TransactionId;
typedef struct {unsigned shard;} Epoch;
typedef struct {
    Epoch origin;
    XLogRecPtr upto, abort_start, flush_upto;
    TransactionId xid, shard_xid;
} AbortCaptureRequest;
typedef struct {XLogRecPtr ReadRecPtr, EndRecPtr;} XLogReaderState;
typedef struct {unsigned xl_xid, xl_rmid, xl_info;} XLogRecord;
typedef struct {unsigned len;} xl_xact_abort;
typedef struct {int nsubxacts, nshardxids; unsigned shard_commit_ts, *shardxids;} xl_xact_parsed_abort;
enum {RM_XACT_ID=1, XLOG_XACT_OPMASK=0x70, XLOG_XACT_ABORT=0x20, MinSizeOfXactAbort=8};
static bool reader_available=true, readable=true;
static int flushes, closes, parses;
static unsigned pair[]={711,12313};
static xl_xact_parsed_abort evidence={0,1,0,pair};
static XLogReaderState reader;
static XLogRecord native={101,1,0xa0};
static xl_xact_abort payload={8};
static int wal_segment_size=16;
#define XL_ROUTINE(...) NULL
#define XLogRecGetDataLen(r) ((void)(r),payload.len)
#define XLogRecGetData(r) ((void)(r),&payload)
static void XLogFlush(XLogRecPtr lsn){assert(lsn==230);flushes++;}
static XLogReaderState *XLogReaderAllocate(int size,void *a,void *b,void *c){
    assert(size==16&&!a&&!b&&!c);return reader_available? &reader:NULL;
}
static void XLogBeginRead(XLogReaderState *r,XLogRecPtr pos){assert(r==&reader&&pos==180);}
static XLogRecord *XLogReadRecord(XLogReaderState *r,char **err){
    assert(r==&reader&&err&&!*err);return readable? &native:NULL;
}
static void XLogReaderFree(XLogReaderState *r){assert(r==&reader);closes++;}
static void ParseAbortRecord(unsigned info,xl_xact_abort *rec,xl_xact_parsed_abort *out){
    assert((info&0x70)==0x20&&rec==&payload);*out=evidence;parses++;
}
"""
check = r"""
int main(void){
    AbortCaptureRequest req={{711},140,180,230,101,12313};
    reader=(XLogReaderState){180,230};
    assert(PartWALVerifyOriginalAbort(&req)&&flushes==1&&closes==1&&parses==1);
    req.upto=181;assert(!PartWALVerifyOriginalAbort(&req)&&flushes==1);
    req.upto=140;req.flush_upto=180;assert(!PartWALVerifyOriginalAbort(&req)&&flushes==1);
    req.flush_upto=230;reader_available=false;assert(!PartWALVerifyOriginalAbort(&req)&&closes==1);
    reader_available=true;readable=false;assert(!PartWALVerifyOriginalAbort(&req)&&closes==2);
    readable=true;reader.EndRecPtr++;assert(!PartWALVerifyOriginalAbort(&req)&&parses==1);
    reader.EndRecPtr--;reader.ReadRecPtr++;assert(!PartWALVerifyOriginalAbort(&req));
    reader.ReadRecPtr--;native.xl_xid++;assert(!PartWALVerifyOriginalAbort(&req));
    native.xl_xid--;native.xl_info=0;assert(!PartWALVerifyOriginalAbort(&req));
    native.xl_info=0xa0;native.xl_rmid=10;assert(!PartWALVerifyOriginalAbort(&req));
    native.xl_rmid=1;payload.len=7;assert(!PartWALVerifyOriginalAbort(&req));
    payload.len=8;evidence.nsubxacts=1;assert(!PartWALVerifyOriginalAbort(&req));
    evidence.nsubxacts=0;evidence.nshardxids=2;assert(!PartWALVerifyOriginalAbort(&req));
    evidence.nshardxids=1;evidence.shard_commit_ts=31;assert(!PartWALVerifyOriginalAbort(&req));
    evidence.shard_commit_ts=0;pair[0]++;assert(!PartWALVerifyOriginalAbort(&req));
    pair[0]--;pair[1]++;assert(!PartWALVerifyOriginalAbort(&req));
    pair[1]--;assert(PartWALVerifyOriginalAbort(&req));
}
"""
with tempfile.TemporaryDirectory() as tmp:
    directory = Path(tmp)
    cfile = directory / "abort_witness.c"
    binary = directory / "abort_witness"
    cfile.write_text(fixture + witness.group() + check)
    subprocess.run(["cc", "-std=c11", "-Wall", "-Wextra", "-Werror", str(cfile), "-o", str(binary)], check=True)
    subprocess.run([str(binary)], check=True)
print("PASS original abort witness, WAL range, writer and shard XID guards")
