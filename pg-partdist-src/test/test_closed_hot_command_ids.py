"""Compile the production page comparator and exercise its exact evidence boundary."""
import os
from pathlib import Path
import re
import subprocess
import tempfile

project = Path(__file__).resolve().parents[1]
source = (project / "src/replay/replica_log_image.c").read_text()
compare = re.search(r"static bool\nimage_normalize_closed_hot\(.*?\n\}", source, re.S)[0]
structs = "\n".join(re.search(r"typedef struct " + name + r"\n\{.*?\n\} " + name + ";",
                              source, re.S)[0] for name in ("ImagePage", "ImageOutcome"))
harness = r'''
#include "postgres.h"
#include "access/htup_details.h"
#include "storage/bufpage.h"
#include "shard_clog.h"
#include "common/sha2.h"
#include <assert.h>
typedef struct { uint32 relation, fork, block; } ImageKey;
typedef struct { uint64 local_window_start; void *outcomes; } ImageProof;
'''
cases = r'''
static ImageOutcome slot;
static void *lookup(void *table,const void *key,int flags,bool *found)
{ return table && *(const TransactionId *)key == slot.xid ? &slot : NULL; }
#define hash_search lookup
#define HASH_FIND 0
'''
main = r'''
int main(void)
{
    PGAlignedBlock actual = {0}, original, expected;
    Page page = actual.data;
    PageHeader hdr = (PageHeader)page;
    ImageProof proof = {.local_window_start=180,.outcomes=&slot};
    ImagePage last = {.image_at=226,.hot_plsn=226,.hot_writer=99,.hot_xid=4100,.hot_old=1,.hot_new=2};
    HeapTupleHeader old,newtuple;
    hdr->pd_lower=SizeOfPageHeaderData+2*sizeof(ItemIdData);
    hdr->pd_upper=BLCKSZ-64;hdr->pd_special=BLCKSZ;
    ItemIdSetNormal(PageGetItemId(page,1),BLCKSZ-32,32);
    ItemIdSetNormal(PageGetItemId(page,2),BLCKSZ-64,32);
    old=(HeapTupleHeader)PageGetItem(page,PageGetItemId(page,1));
    newtuple=(HeapTupleHeader)PageGetItem(page,PageGetItemId(page,2));
    HeapTupleHeaderSetXmin(old,3900);HeapTupleHeaderSetXmax(old,4100);
    HeapTupleHeaderSetXmin(newtuple,4100);HeapTupleHeaderSetXmax(newtuple,0);
    HeapTupleHeaderSetCmax(old,FirstCommandId,false);HeapTupleHeaderSetCmin(newtuple,FirstCommandId);
    expected=actual;
    HeapTupleHeaderSetCmax(old,1,false);HeapTupleHeaderSetCmin(newtuple,1);
    original=actual;
    slot.xid=4100;slot.prepared_writer=99;slot.prepared_sts=33;slot.known=slot.terminal_verified=true;
    slot.expected=(ShardClogSlot){.global_xid=99,.start_ts=33,.commit_ts=37,.status=TXN_COMMITTED};
    slot.actual=slot.expected;
    assert(image_normalize_closed_hot(&proof,&last,page) && !memcmp(page,expected.data,BLCKSZ));
    actual=original;
    slot.terminal_verified=false;
    assert(!image_normalize_closed_hot(&proof,&last,page));slot.terminal_verified=true;
    slot.actual.commit_ts++;assert(!image_normalize_closed_hot(&proof,&last,page));slot.actual=slot.expected;
    slot.unresolved_terminal=true;assert(!image_normalize_closed_hot(&proof,&last,page));slot.unresolved_terminal=false;
    slot.prepared_writer++;assert(!image_normalize_closed_hot(&proof,&last,page));slot.prepared_writer--;
    proof.local_window_start=0;assert(!image_normalize_closed_hot(&proof,&last,page));proof.local_window_start=180;
    proof.local_window_start=227;assert(!image_normalize_closed_hot(&proof,&last,page));proof.local_window_start=180;
    last.image_at++;assert(!image_normalize_closed_hot(&proof,&last,page));last.image_at--;
    HeapTupleHeaderSetCmin(newtuple,2);assert(!image_normalize_closed_hot(&proof,&last,page));actual=original;
    HeapTupleHeaderSetCmax(old,1,true);assert(!image_normalize_closed_hot(&proof,&last,page));actual=original;
    HeapTupleHeaderSetXmax(newtuple,4200);assert(!image_normalize_closed_hot(&proof,&last,page));actual=original;
    HeapTupleHeaderSetXmax(old,4200);assert(!image_normalize_closed_hot(&proof,&last,page));actual=original;
    /* All non-command fields still participate in the product's bytewise digest. */
    page[BLCKSZ-1] ^= 2;
    assert(image_normalize_closed_hot(&proof,&last,page) && memcmp(page,expected.data,BLCKSZ));
    return 0;
}
'''
headers = subprocess.check_output([os.getenv("PG_CONFIG", "pg_config"), "--includedir-server"], text=True).strip()
with tempfile.TemporaryDirectory() as tmp:
    root = Path(tmp)
    (root / "compare.c").write_text(harness + structs + cases + compare + main)
    subprocess.run(["cc", "-std=gnu11", "-I" + headers, "-I" + str(project / "include"),
                    str(root / "compare.c"), "-o", str(root / "compare")], check=True)
    subprocess.run([str(root / "compare")], check=True)
print("PASS closed HOT command pair, required branch evidence, exact remaining bytes and rejection cases")
