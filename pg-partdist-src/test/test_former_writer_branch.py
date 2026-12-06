"""Check batch-level dependency closure; the database supplies independent image and receipt proofs."""
from pathlib import Path
import os
import re
import subprocess
import tempfile

partdist = Path(__file__).resolve().parents[1]
source = (partdist / 'src/replay/replica_log_image.c').read_text()
hot = re.search(r'static bool\nlocal_hot_branch_matches\(.*?\n\}', source, re.S)[0]
entry = re.search(r'bool\nPartDistVerifyLocalImagePrefix\(.*?\n\}', source, re.S)[0]
window = re.search(r'typedef struct OwnAbortWindow\n\{.*?\} OwnAbortWindow;', source, re.S)[0]
code = r'''
#include "postgres.h"
#include "access/xact.h"
#include "access/xlogreader.h"
#include "access/heapam_xlog.h"
#include "global_mvcc.h"
#include "access/rmgr.h"
#include "partition_wal_header.h"
#include "shard_native_storage.h"
#include "shard_replay.h"
#include "dtx_record.h"
#include <assert.h>
''' + window + r'''
static bool image=true, receipt=true, terminal=true, coordinator=true;
static int verified_abort = -1;
static bool verify_window(OwnAbortWindow *window) {
    if (verified_abort >= 0 && verified_abort < window->count)
        window->proven[verified_abort] = true;
    return image;
}
#define verify_shard_log_image(s,p,a,r,d,l,w) verify_window(w)
#define local_prepare_matches(...) receipt
#define local_terminal_matches(...) terminal
#define local_coordinator_matches(...) coordinator
#define local_freeze_matches(...) true
static bool decodable=true;
static TransactionId stamped=1234;
#undef elog
#define elog(...) abort()
#define XLogReaderAllocate(...) ((XLogReaderState *)1)
#define XLogReaderFree(reader) ((void)0)
#define palloc(size) malloc(size)
#define palloc0(size) calloc(1,size)
#define pfree(ptr) free(ptr)
#define DecodeXLogRecordRequiredSpace(len) 64
#define DecodeXLogRecord(...) decodable
#define ShardDataRecordShardXid(...) stamped
''' + hot + entry + r'''
int main(void)
{
    PartWALVerifyRecord stream[] = {
        {.gxid=71, .flags=PARTWAL_FLAG_DATA, .rmid=RM_HEAP_ID},
        {.gxid=71, .flags=PARTWAL_FLAG_DTX, .info=DTX_PREPARE},
        {.gxid=71, .flags=PARTWAL_FLAG_MARKER, .info=XLOG_XACT_PREPARE},
        {.flags=PARTWAL_FLAG_DTX, .info=DTX_COMMIT_DECISION},
        {.flags=PARTWAL_FLAG_DTX, .info=DTX_DECISION},
        {.gxid=71, .flags=PARTWAL_FLAG_MARKER, .info=XLOG_XACT_COMMIT},
        {.flags=PARTWAL_FLAG_DTX, .info=DTX_FORGET}
    };
    /* The recognizer, native image and native decision readers are separate
     * necessary conditions. No one of them alone can verify this prefix. */
    #define accept() PartDistVerifyLocalImagePrefix(123, 40, 30, stream, 7)
    XLogRecord wal = {.xl_rmid=RM_HEAP_ID, .xl_info=XLOG_HEAP_HOT_UPDATE,
                      .xl_tot_len=SizeOfXLogRecord, .xl_xid=71};
    PartWALVerifyRecord data = {.gxid=71,.len=SizeOfXLogRecord,.data=(char *)&wal};
    assert(local_hot_branch_matches(123,&data,1234));
    assert(!local_hot_branch_matches(123,&data,1235));
    data.gxid++; assert(!local_hot_branch_matches(123,&data,1234)); data.gxid--;
    decodable=false; assert(!local_hot_branch_matches(123,&data,1234)); decodable=true;
    wal.xl_tot_len++; assert(!local_hot_branch_matches(123,&data,1234));
    assert(accept());
    receipt=false; assert(!accept()); receipt=true;
    image=false; assert(!accept()); image=true;
    terminal=false; assert(!accept()); terminal=true;
    coordinator=false; assert(!accept()); coordinator=true;
    stream[1].gxid=9; assert(!accept()); stream[1].gxid=71;
    stream[2].gxid=9; assert(!accept()); stream[2].gxid=71;
    stream[2].info=XLOG_XACT_ABORT; assert(!accept());
    PartWALVerifyRecord aborted[] = {
        {.gxid=71,.flags=PARTWAL_FLAG_DATA,.rmid=RM_HEAP_ID},
        {.gxid=71,.flags=PARTWAL_FLAG_MARKER,.info=XLOG_XACT_ABORT}
    };
    terminal=false;
    assert(!PartDistVerifyLocalImagePrefix(123,40,30,aborted,2));
    verified_abort=0;
    assert(!PartDistVerifyLocalImagePrefix(123,40,30,aborted,2));
    verified_abort=1;
    assert(PartDistVerifyLocalImagePrefix(123,40,30,aborted,2));
    assert(!PartDistVerifyLocalImagePrefix(123,40,30,aborted,1));
    assert(!PartDistVerifyLocalImagePrefix(123,40,30,aborted,2*SHARD_FOLLOWER_BATCH_RECORDS+1));
    image=false;
    assert(!PartDistVerifyLocalImagePrefix(123,40,30,aborted,2));
    return 0;
}
'''
headers = subprocess.check_output([os.environ.get('PG_CONFIG', 'pg_config'), '--includedir-server'], text=True).strip()
with tempfile.TemporaryDirectory() as work:
    src = Path(work) / 'branch.c'
    exe = Path(work) / 'branch'
    src.write_text(code)
    subprocess.run(['cc', '-std=gnu11', '-I' + headers, '-I' + str(partdist / 'include'), str(src), '-o', str(exe)], check=True)
    subprocess.run([str(exe)], check=True)
print('PASS former writer rejects missing disk image, prepared receipt, terminal slot, coordinator outcome and mismatched transport')
