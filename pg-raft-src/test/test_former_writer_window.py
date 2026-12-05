"""Exercise the production follower window, with the already-decoded RDL input supplied by a fixture."""
import os
from pathlib import Path
import re
import subprocess
import tempfile

raft = Path(__file__).resolve().parents[1]
source = (raft / "src/raft_consensus.c").read_text()


def definition(pattern):
    match = re.search(pattern, source, re.S)
    assert match, pattern
    return match.group()


wire = "\n".join(definition(r"typedef struct " + name + r"\n\{.*?\n} " + name + ";")
                 for name in ("DataPhysicalDescriptor", "FollowerReplayWindow"))
functions = "\n".join(definition(r"static bool\n" + name + r"\(.*?\n\}")
                      for name in ("follower_metadata_control", "follower_local_hot", "follower_local_image_record",
                                   "follower_window_record"))

fixture = r'''
#include "postgres.h"
#include "access/rmgr.h"
#include "access/xact.h"
#include "access/heapam_xlog.h"
#include "access/xlogrecord.h"
#include "catalog/pg_control.h"
#include "dtx_record.h"
#include "partition_wal_header.h"
#include "shard_native_storage.h"
#include "shard_replay.h"
#include <assert.h>
#include <stdlib.h>
#include <string.h>

#define RAFT_OP_PARWAL "OP_PARWAL"
#define FOLLOWER_BATCH_RECORDS 32
#define FOLLOWER_BATCH_BYTES (256 * 1024)
#define palloc malloc
#define pfree free
typedef struct { const char *op_type, *payload; } RaftLogEntry;
static int pg_raft_node_id = 2;
'''
mocks = r'''
static DataPhysicalDescriptor current;
static bool data_descriptor_parse(const char *payload, DataPhysicalDescriptor *d)
{
    (void)payload;
    *d = current;
    return true;
}
static bool raft_journal_decode(uint64 index, uint64 term, const void *bytes,
                                size_t len, RaftLogEntry *out, char **hex)
{
    (void)index; (void)term; (void)out;
    const unsigned char *p = bytes;
    const char alphabet[] = "0123456789abcdef";
    *hex = malloc(2 * len + 1);
    for (size_t i=0; i<len; i++)
    {
        (*hex)[2*i] = alphabet[p[i] >> 4];
        (*hex)[2*i+1] = alphabet[p[i] & 15];
    }
    (*hex)[2*len] = 0;
    return true;
}
static unsigned decode(char c) { return c<='9' ? c-'0' : c-'a'+10; }
static size_t fixture_decode(const char *s, size_t n, char *out)
{
    for (size_t i=0; i<n; i+=2) *out++ = (decode(s[i])<<4) | decode(s[i+1]);
    return n/2;
}
#define hex_decode fixture_decode
'''
cases = r'''
static uint64 gxid;
static uint64 fixture_term=4;
static void visit(FollowerReplayWindow *w, uint64 pos, bool known, bool foreign,
                  uint8 flags, uint8 rmid, uint8 info, const void *body, size_t len)
{
    RaftLogEntry entry = {RAFT_OP_PARWAL, ""};
    current = (DataPhysicalDescriptor){.plsn=pos, .gxid=gxid, .flags=flags, .rmid=rmid, .info=info, .nbytes=len};
    assert(follower_window_record(w,known,foreign,pos+10,fixture_term,body,len,&entry));
}
static void begin(FollowerReplayWindow *w, int target)
{
    PartWALCtrlFilesetUpdate hdr = {.flags=PARTWAL_FSUPD_FULL_BASELINE,.reserved=target};
    visit(w,11,true,false,PARTWAL_FLAG_CTRL,PARTWAL_CTRL_RMID,PARTWAL_CTRL_FILESET_UPDATE,&hdr,sizeof(hdr));
}
static void page(FollowerReplayWindow *w,uint64 pos,bool known,bool foreign,uint8 rmid)
{
    char byte=0;
    visit(w,pos,known,foreign,PARTWAL_FLAG_DATA,rmid,XLOG_FPI,&byte,1);
}
int main(void)
{
    PartWALCtrlBaselineEnd end = {.base_plsn=11};
    FollowerReplayWindow w = {.after=10};
    begin(&w,4);
    page(&w,12,true,false,RM_XLOG_ID);
    visit(&w,13,true,false,PARTWAL_FLAG_CTRL,PARTWAL_CTRL_RMID,PARTWAL_CTRL_BASELINE_END,&end,sizeof(end));
    page(&w,14,true,true,RM_HEAP_ID);
    assert(w.local_image_prefix && w.local_baseline_end_term && !w.baseline && !w.unsafe && w.count==3);

    /* An exported page can have a newer local HOT version on disk. Native
     * proofs must compare the end of this whole local run before dispatch. */
    FollowerReplayWindow mixed = {.after=10};
    begin(&mixed,4); page(&mixed,12,true,false,RM_XLOG_ID);
    visit(&mixed,13,true,false,PARTWAL_FLAG_CTRL,PARTWAL_CTRL_RMID,PARTWAL_CTRL_BASELINE_END,&end,sizeof(end));
    FollowerReplayWindow unknown_hot=mixed, gap_hot=mixed, ddl=mixed, changed_term=mixed;
    gxid=281474976711685ULL;
    visit(&unknown_hot,14,false,false,PARTWAL_FLAG_DATA,RM_HEAP_ID,XLOG_HEAP_HOT_UPDATE,"x",1);
    visit(&gap_hot,15,true,false,PARTWAL_FLAG_DATA,RM_HEAP_ID,XLOG_HEAP_HOT_UPDATE,"x",1);
    visit(&ddl,14,true,false,PARTWAL_FLAG_CTRL,PARTWAL_CTRL_RMID,PARTWAL_CTRL_DDL_HINT,"x",1);
    assert(unknown_hot.count==3 && unknown_hot.stopped && gap_hot.count==3 && gap_hot.stopped &&
           ddl.count==3 && ddl.stopped);
    fixture_term=5;
    visit(&changed_term,14,true,false,PARTWAL_FLAG_DATA,RM_HEAP_ID,XLOG_HEAP_HOT_UPDATE,"x",1);
    assert(changed_term.stopped && changed_term.count==3 && !changed_term.local_hot);
    fixture_term=4;
    visit(&mixed,14,true,false,PARTWAL_FLAG_DATA,RM_HEAP_ID,XLOG_HEAP_HOT_UPDATE,"x",1);
    assert(mixed.count==4 && mixed.local_hot && !mixed.stopped && !mixed.local_baseline_end_term &&
           !mixed.reached_foreign);
    /* A newly elected writer may append the original terminal after the
     * local PREPARE. The proof can read it, but the worker still stops at
     * the last local record. Any gap or different transport is excluded. */
    FollowerReplayWindow cross=mixed;
    char marker[TxnMarkerPayloadSizeEx(0,PARTWAL_MARKER_KNOWN_FLAGS)]={0};
    visit(&cross,15,true,false,PARTWAL_FLAG_MARKER,RM_XACT_ID,XLOG_XACT_PREPARE,marker,sizeof(marker));
    FollowerReplayWindow marker_gap=cross,other_branch=cross,unknown_writer=cross;
    visit(&cross,16,true,true,PARTWAL_FLAG_MARKER,RM_XACT_ID,XLOG_XACT_COMMIT,marker,sizeof(marker));
    assert(cross.terminal_witness && cross.stopped && cross.reached_foreign && cross.count==5 &&
           cross.records[cross.count-1].plsn==15 && cross.records[cross.count].plsn==16);
    visit(&marker_gap,17,true,true,PARTWAL_FLAG_MARKER,RM_XACT_ID,XLOG_XACT_COMMIT,marker,sizeof(marker));
    visit(&unknown_writer,16,false,true,PARTWAL_FLAG_MARKER,RM_XACT_ID,XLOG_XACT_COMMIT,marker,sizeof(marker));
    gxid++;
    visit(&other_branch,16,true,true,PARTWAL_FLAG_MARKER,RM_XACT_ID,XLOG_XACT_COMMIT,marker,sizeof(marker));
    gxid--;
    assert(!marker_gap.terminal_witness && !other_branch.terminal_witness && !unknown_writer.terminal_witness);
    page(&mixed,15,true,true,RM_HEAP_ID);
    assert(mixed.count==4 && mixed.reached_foreign && mixed.stopped && !mixed.unsafe);
    gxid=0;

    w=(FollowerReplayWindow){.after=10}; begin(&w,2);
    assert(w.unsafe && !w.local_baseline_end_term);
    w=(FollowerReplayWindow){.after=10}; begin(&w,4); page(&w,13,true,false,RM_XLOG_ID);
    assert(w.unsafe && w.count==1);
    w=(FollowerReplayWindow){.after=10}; begin(&w,4); page(&w,12,true,true,RM_XLOG_ID);
    assert(w.unsafe && w.count==1);
    w=(FollowerReplayWindow){.after=10}; begin(&w,4); page(&w,12,true,false,RM_HEAP_ID);
    assert(w.unsafe && w.count==1);
    w=(FollowerReplayWindow){.after=10}; begin(&w,4);
    visit(&w,12,true,false,PARTWAL_FLAG_CTRL,PARTWAL_CTRL_RMID,PARTWAL_CTRL_DDL_HINT,"x",1);
    assert(w.unsafe && !w.local_baseline_end_term);
    w=(FollowerReplayWindow){.after=10}; begin(&w,4); end.base_plsn++;
    visit(&w,12,true,false,PARTWAL_FLAG_CTRL,PARTWAL_CTRL_RMID,PARTWAL_CTRL_BASELINE_END,&end,sizeof(end));
    assert(w.unsafe && !w.local_baseline_end_term);
    w=(FollowerReplayWindow){.after=10}; page(&w,11,false,false,RM_HEAP_ID);
    assert(!w.local_image_prefix && w.count==0);
    w=(FollowerReplayWindow){.after=10}; page(&w,11,true,false,RM_HEAP_ID);
    assert(w.unsafe && !w.local_baseline_end_term && w.count==0);
    /* The previous durable batch ended immediately before a local FREEZE. */
    end.base_plsn=11;
    w=(FollowerReplayWindow){.after=13};
    visit(&w,13,true,false,PARTWAL_FLAG_CTRL,PARTWAL_CTRL_RMID,PARTWAL_CTRL_BASELINE_END,&end,sizeof(end));
    visit(&w,14,true,false,PARTWAL_FLAG_CTRL,PARTWAL_CTRL_RMID,PARTWAL_CTRL_FREEZE_UPDATE,&end,sizeof(end));
    page(&w,15,true,true,RM_XLOG_ID);
    assert(w.freeze_after_local_end && w.prior_local_end_base==11 && w.count==1 && w.stopped && !w.unsafe);
    w=(FollowerReplayWindow){.after=13}; end.base_plsn=13;
    visit(&w,13,true,false,PARTWAL_FLAG_CTRL,PARTWAL_CTRL_RMID,PARTWAL_CTRL_BASELINE_END,&end,sizeof(end));
    visit(&w,14,true,false,PARTWAL_FLAG_CTRL,PARTWAL_CTRL_RMID,PARTWAL_CTRL_FREEZE_UPDATE,&end,sizeof(end));
    assert(!w.freeze_after_local_end); end.base_plsn=11;
    w=(FollowerReplayWindow){.after=13};
    visit(&w,13,true,true,PARTWAL_FLAG_CTRL,PARTWAL_CTRL_RMID,PARTWAL_CTRL_BASELINE_END,&end,sizeof(end));
    visit(&w,14,true,false,PARTWAL_FLAG_CTRL,PARTWAL_CTRL_RMID,PARTWAL_CTRL_FREEZE_UPDATE,&end,sizeof(end));
    assert(!w.freeze_after_local_end);
    w=(FollowerReplayWindow){.after=13,.prior_local_end_term=3};
    visit(&w,14,true,false,PARTWAL_FLAG_CTRL,PARTWAL_CTRL_RMID,PARTWAL_CTRL_FREEZE_UPDATE,&end,sizeof(end));
    assert(!w.freeze_after_local_end);
    w=(FollowerReplayWindow){.after=13,.prior_local_end_term=4};
    page(&w,14,true,false,RM_XLOG_ID);
    assert(!w.freeze_after_local_end && w.unsafe);
    /* The two writes in the captured 78/102 incident share this shape.
     * Window acceptance only authorizes the subsequent physical verifier. */
    w=(FollowerReplayWindow){.after=78};
    PartWALCtrlFilesetUpdate mapping={.flags=PARTWAL_FSUPD_PRIMARY_HANDOVER};
    visit(&w,79,true,false,PARTWAL_FLAG_CTRL,PARTWAL_CTRL_RMID,PARTWAL_CTRL_FILESET_UPDATE,&mapping,sizeof(mapping));
    char body[75]={0};
    gxid=281474976711685ULL;
    visit(&w,80,true,false,PARTWAL_FLAG_DATA,RM_HEAP_ID,XLOG_HEAP_HOT_UPDATE,body,sizeof(body));
    DtxRecordPayload prep={.dtxid=13,.coord_gsid=102008};
    visit(&w,81,true,false,PARTWAL_FLAG_DTX,RM_XACT_ID,DTX_PREPARE,&prep,sizeof(prep));
    visit(&w,82,true,false,PARTWAL_FLAG_MARKER,RM_XACT_ID,XLOG_XACT_PREPARE,body,32);
    gxid=0;
    struct { DtxRecordPayload header; int64 participants[2]; } choice={
        {.dtxid=13,.coord_gsid=102008,.verdict=DTX_VERDICT_COMMIT,.nparticipants=2},{102008,102009}};
    visit(&w,83,true,false,PARTWAL_FLAG_DTX,RM_XACT_ID,DTX_COMMIT_DECISION,&choice,sizeof(choice));
    choice.header.commit_ts=26;
    visit(&w,84,true,false,PARTWAL_FLAG_DTX,RM_XACT_ID,DTX_DECISION,&choice,sizeof(choice));
    /* A different GXID may abort between the HOT and its PREPARE. Only a
     * terminal ABORT with an explicit participant list and zero CTS qualifies. */
    DtxRecordPayload *decision=&choice.header;
    current.info=DTX_DECISION; decision->verdict=DTX_VERDICT_ABORT;
    assert(!follower_local_image_record(&w,&current,(const char *)&choice));
    decision->commit_ts=0;
    assert(follower_local_image_record(&w,&current,(const char *)&choice));
    current.info=DTX_COMMIT_DECISION;
    assert(!follower_local_image_record(&w,&current,(const char *)&choice));
    gxid=281474976711685ULL;
    visit(&w,85,true,false,PARTWAL_FLAG_MARKER,RM_XACT_ID,XLOG_XACT_COMMIT,body,32);
    assert(!w.unsafe && !w.stopped && !w.reached_foreign && w.count==7);
    FollowerReplayWindow gap=w, unknown=w;
    page(&gap,87,true,true,RM_HEAP_ID);
    page(&unknown,86,false,false,RM_HEAP_ID);
    assert(gap.unsafe && !gap.reached_foreign && unknown.unsafe && !unknown.reached_foreign);
    page(&w,86,true,true,RM_HEAP_ID);
    assert(w.reached_foreign && w.stopped && w.count==7 && !w.unsafe);
    w=(FollowerReplayWindow){.after=79};
    gxid=0;
    visit(&w,80,true,false,PARTWAL_FLAG_DATA,RM_HEAP_ID,XLOG_HEAP_HOT_UPDATE,body,sizeof(body));
    assert(w.unsafe && w.count==0);

    /* An oversized local prefix must not be checkpointed as if the next
     * record had come from a separately elected writer. */
    w=(FollowerReplayWindow){.after=200};
    gxid=281474976711685ULL;
    for (int i=1;i<=SHARD_FOLLOWER_BATCH_RECORDS+1;i++)
        visit(&w,200+i,true,false,PARTWAL_FLAG_DATA,RM_HEAP_ID,XLOG_HEAP_HOT_UPDATE,body,sizeof(body));
    assert(w.unsafe && w.stopped && !w.reached_foreign && w.count==SHARD_FOLLOWER_BATCH_RECORDS);
    return 0;
}
'''
headers = subprocess.check_output([os.environ.get("PG_CONFIG", "pg_config"), "--includedir-server"], text=True).strip()
with tempfile.TemporaryDirectory() as temp:
    path = Path(temp)
    (path / "window.c").write_text(fixture + wire + mocks + functions + cases)
    subprocess.run(["cc", "-std=gnu11", "-I" + headers, "-I" + str(raft.parent / "pg-partdist-src/include"),
                    str(path / "window.c"), "-o", str(path / "window")], check=True)
    subprocess.run([str(path / "window")], check=True)
print("PASS former-writer export, ordinary and mixed HOT windows, epoch boundary and unsupported effects")
