#!/usr/bin/env python3
"""Run the real single-open prefix copy and batching loop with file/PG boundaries instrumented. Exact physical validation is stubbed; this verifies ordering, coverage, memory bounds and absence of an RDL lock during SPI/physical checks."""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1];s=(root/'src/raft_consensus.c').read_text()
# Compile the current entry visitor, dispatcher and streamed verifier together.
patterns = (r'typedef struct RaftPhysicalCopy\n.*?\n} RaftPhysicalCopy;',
            r'static int\ndata_verification_copy_entry\(.*?\n\}',
            r'static bool\ndata_group_verify_physical_copy\(.*?\n\}',
            r'static bool\ndata_verify_rdl_physical_mode\(.*?\n\}',
            r'static bool\ndata_group_verify_rdl_physical\(.*?\n\}')
f = '\n'.join(re.search(pattern, s, re.S).group() for pattern in patterns)
code=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <sys/types.h>
#include <errno.h>
#include <limits.h>
#include <unistd.h>
#include "raft_cluster_identity.h"
#include "raft_membership_replay.h"
#include "raft_node_identity.h"
#define MaxAllocSize (1024U*1024U*1024U-1)
#define Min(a,b) ((a)<(b)?(a):(b))
#define Max(a,b) ((a)>(b)?(a):(b))
#define ERROR 1
#define LOG 15
static void fixture_log(int level,const char *format,...)
{
    (void)format;
    if (level==ERROR) abort();
}
#define elog fixture_log
#define errcode(code) ((void)(code))
#define errmsg(...) ((void)0)
#define ereport(level,details) do { (void)(details); abort(); } while (0)
typedef uint32_t uint32;
typedef uint32_t Oid;
typedef int64_t TimestampTz;
typedef void *MemoryContext;
static MemoryContext CurrentMemoryContext;
#define ALLOCSET_DEFAULT_SIZES 0
#define AllocSetContextCreate(parent, name, size) (parent)
#define MemoryContextSwitchTo(ctx) ((void)(ctx))
#define MemoryContextDelete(ctx) ((void)(ctx))
#define GetCurrentTimestamp() ((TimestampTz)0)
#define TimestampDifferenceExceeds(start,end,ms) ((void)(start), (void)(end), (void)(ms), false)
#define TimestampDifference(start,end,s,us) ((void)(*(s)=0), (void)(*(us)=0))
#define ERRCODE_LOCK_NOT_AVAILABLE 1
#define ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE 2
#define PARTWAL_FLAG_CTRL 4
#define PARTWAL_FLAG_DTX 8
typedef int64_t int64;typedef uint64_t uint64;typedef uintptr_t Datum;
#define PG_INT64_MAX INT64_MAX
#define RAFT_CONTROL_GROUP 0
#define RAFT_OP_PARWAL "OP_PARWAL"
#define lengthof(x) (sizeof(x)/sizeof((x)[0]))
#define palloc malloc
#define pfree free
#define CHECK_FOR_INTERRUPTS() ((void)0)
#define SpinLockAcquire(x) ((void)(x))
#define SpinLockRelease(x) ((void)(x))
#define PG_TRY(...) do {
#define PG_FINALLY(...) } while(0); do {
#define PG_CATCH(...) } while(0); if(0) {
#define PG_END_TRY(...) } while(0)
#define PG_RE_THROW() abort()
#define SPI_OK_SELECT 1
#define SPI_processed 1
#define DatumGetInt64(d) ((int64)(d))
static int geterrcode(void){return 0;}
typedef struct{int mutex;int64 base_index;} Log;
typedef struct { Oid admitted_local_oid; } Group;
typedef struct { int64 group_id; Log *log; Group *g; } RaftGroupCtx;
typedef struct{int64 index;char op_type[32];char payload[256];} RaftLogEntry;
typedef struct{void *journal;} RaftJournalGuard;
typedef struct{char*data;} StringInfoData;
static void initStringInfo(StringInfoData*s){s->data=malloc(16);}
static void appendStringInfo(StringInfoData*s,const char*f,...){(void)s;(void)f;}
static struct{void*vals[1];void*tupdesc;} table;
#define SPI_tuptable (&table)
enum { ORDINARY_RECORDS, LARGE_RECORDS, DUPLICATE_PLSN, NO_WRITER_EPOCH };
static int64 physical_count,inventory_count=-1;static int held,opened,closed,verified,fenced,case_id,missing_at,corrupt_at;
static int64 group_local_partition(RaftGroupCtx*c){(void)c;return 42;}
static bool raft_persist_spi_begin(bool*o){assert(!held);*o=true;return true;}
static void raft_persist_spi_end(bool o){assert(o&&!held);}
static int SPI_execute(const char*s,bool ro,int n){(void)s;(void)ro;(void)n;assert(!held);return 1;}
static Datum SPI_getbinval(void*a,void*b,int c,bool*n){(void)a;(void)b;(void)c;*n=false;return c==1&&inventory_count>=0?inventory_count:physical_count;}
static void data_verification_error(RaftGroupCtx*c,int e){(void)c;(void)e;fenced++;}
static void raft_hardstate_fail(RaftGroupCtx*c){(void)c;fenced++;}
static bool raft_journal_open(RaftGroupCtx*c,RaftJournalGuard*g){(void)c;assert(!held);held=1;opened++;g->journal=g;return true;}
static void raft_journal_close(RaftJournalGuard*g){if(g->journal){assert(held);held=0;closed++;g->journal=NULL;}}
typedef struct{unsigned char *data;size_t size,pos;} BufFile;
static BufFile*BufFileCreateTemp(bool shared){assert(!shared);return calloc(1,sizeof(BufFile));}
static void BufFileWrite(BufFile*f,const void*p,size_t n){assert(held);f->data=realloc(f->data,f->size+n);memcpy(f->data+f->size,p,n);f->size+=n;f->pos=f->size;}
static size_t BufFileRead(BufFile*f,void*p,size_t n){assert(!held);if(n>f->size-f->pos)n=f->size-f->pos;memcpy(p,f->data+f->pos,n);f->pos+=n;return n;}
static int BufFileSeek(BufFile*f,int file,off_t off,int whence){assert(!held&&!file);off_t pos=(whence==SEEK_SET?0:(off_t)f->pos)+off;assert(pos>=0&&(size_t)pos<=f->size);f->pos=pos;return 0;}
static void BufFileClose(BufFile*f){assert(!held);free(f->data);free(f);}
static int rdl_visit_evidence(void*j,uint64 first,size_t n,int(*visit)(void*,uint64,uint64,const void*,size_t),void*arg,uint64*last){
 (void)j;assert(held);*last=first-1;
 for(uint64 i=first;i<first+n;i++){
  if(missing_at && i==(uint64)missing_at+1)return -1;
  size_t len=case_id==LARGE_RECORDS?700000:32;char*b=calloc(1,len);memcpy(b,&i,sizeof(i));
  int rc=visit(arg,i,3,b,len);memset(b,0xcc,len);free(b);if(rc)return rc;*last=i;
 }
 return 0;
}
/* The database-specific edges below instrument a data group whose genesis voter is its writer.
 * The real membership replay, writer-epoch visitor and physical batching run
 * across those edges. Physical content matching is deliberately instrumented. */
static RniNodeIdentity control_local_identity = {.node_id=1,.system_identifier=10};
typedef struct { size_t identity_count; RniNodeIdentity seen_identities[1]; } TestIdentityLedger;
static TestIdentityLedger ledger = {
    .identity_count=1,.seen_identities={{.node_id=2,.system_identifier=20,.incarnation={2}}}
};
static TestIdentityLedger *control_node_ledger = &ledger;
static int batches, largest_batch, copied_entries, decoded_entries;
static bool storage_held;
static bool expect_foreign = true;

static bool control_identity_equal(const RniNodeIdentity *a,const RniNodeIdentity *b)
{
    return a->node_id==b->node_id && a->system_identifier==b->system_identifier &&
           memcmp(a->incarnation,b->incarnation,sizeof(a->incarnation))==0;
}
static bool raft_journal_decode(uint64 i,uint64 term,const void *bytes,size_t len,RaftLogEntry *entry,char **hex)
{
    uint64 copied_index;
    assert(term==3 && len>=sizeof(copied_index) && held==(hex==NULL));
    memcpy(&copied_index,bytes,sizeof(copied_index));
    assert(copied_index==i);
    entry->index=i;
    if (held) copied_entries++;
    else decoded_entries++;
    if (i==1 && case_id!=NO_WRITER_EPOCH)
    {
        char uuid[37];
        const RniNodeIdentity *writer=&ledger.seen_identities[0];
        rci_format_uuid(writer->incarnation,uuid);
        strcpy(entry->op_type,"OP_NOOP");
        snprintf(entry->payload,sizeof(entry->payload),
                 "{\"leader_node\":%u,\"leader_term\":3,\"system_identifier\":\"%llu\",\"node_incarnation\":\"%s\"}",
                 writer->node_id,(unsigned long long)writer->system_identifier,uuid);
        if (hex) *hex=strdup("");
    }
    else
    {
        uint64 pos=i-1;
        strcpy(entry->op_type,RAFT_OP_PARWAL);
        snprintf(entry->payload,sizeof(entry->payload),"%llu",(unsigned long long)(case_id==DUPLICATE_PLSN && pos>=3 ? pos-1 : pos));
        if (hex) *hex=strdup(pos==(uint64)corrupt_at ? "corrupt" : "exact");
    }
    return true;
}
static int entry_record_flags(const char *payload) { (void)payload; return 0; }
static int64 entry_partition_lsn(const char *payload) { return strtoll(payload,NULL,10); }
static bool data_group_replay_genesis(RaftGroupCtx *ctx,RaftMembershipConfig *g)
{
    g->identity.cluster_uuid[0]=9;
    g->identity.group_id=ctx->group_id;
    g->identity.group_generation=ctx->group_id+1;
    g->phase=RAFT_MEMBERSHIP_STABLE;
    g->old_count=1;
    g->old_voters[0]=2;
    return true;
}
static bool refresh_control_genesis(void) { return true; }
static int rdl_data_evidence_ready(void *j) { assert(j && held); return 0; }
static int rdl_commit_index(void *j,uint64 *out) { assert(j && held); *out=1000; return 0; }
static bool data_replay_cleanup_capability(void *j,RaftMembershipReplay *replay)
{
    assert(j && held && replay);
    return true;
}
typedef struct FollowerReplayWindow FollowerReplayWindow;
#define follower_window_record(...) (abort(), false)
typedef struct { int fd; struct { Oid relation; } origin; } NativePhysicalRead;
static RaftGroupCtx *native_physical_inventory_ctx;
static const NativePhysicalRead *native_physical_inventory_identity;
static bool data_storage_fence_held(Oid oid) { assert(oid==42); return storage_held; }
static void data_storage_fence_acquire(Oid oid) { assert(oid==42); storage_held=true; }
static bool native_physical_read_begin(RaftGroupCtx *ctx,Oid oid,NativePhysicalRead *guard)
{
    assert(!held && storage_held && ctx->g->admitted_local_oid==oid);
    guard->origin.relation=oid;
    return true;
}
static bool native_physical_read_check(const NativePhysicalRead *guard)
{
    assert(!held && storage_held && guard->origin.relation==42);
    return true;
}
static void native_writer_release_preparation(Oid oid) { assert(!held && oid==42); }
typedef void *ShardVerifyPresentPrefixV1;
static void **find_rendezvous_variable(const char *name)
{
    static void *unavailable;
    assert(strcmp(name,"partdist_verify_present_prefix_v1")==0);
    return &unavailable;
}
#define data_verify_present_copy(...) (abort(), (int64)0)
#define data_entry_verify_origin_and_fence_on_error(...) (abort(), false)
static bool data_entries_verify_with_origins(RaftGroupCtx *ctx,const RaftLogEntry *entries,
                                            char *const *hex,int n,bool proven,const bool *origins)
{
    assert(!held && storage_held && ctx==native_physical_inventory_ctx && !proven);
    assert(n<=32);
    if (n>0) batches++;
    if (n>largest_batch) largest_batch=n;
    for (int i=0;i<n;i++)
    {
        assert(!strcmp(entries[i].op_type,RAFT_OP_PARWAL) && origins[i]==expect_foreign);
        verified++;
        if (strcmp(hex[i],"exact")) return false;
    }
    return true;
}
'''+f+r'''
static void reset(void)
{
    held = opened = closed = verified = fenced = missing_at = corrupt_at = 0;
    batches = largest_batch = copied_entries = decoded_entries = 0;
    case_id = ORDINARY_RECORDS;
    inventory_count = -1;
    storage_held = false;
    expect_foreign = true;
}

int main(void)
{
    Group group = {.admitted_local_oid = 42};
    Log log = {0};
    RaftGroupCtx ctx = {12, &log, &group};
    int64 max = -1, physical = -1;

    /* The first Raft position establishes the writer. Each subsequent
     * position is a physical descriptor. */
    reset();
    physical_count = 97;
    assert(data_group_verify_rdl_physical(&ctx,98,&max,&physical));
    assert(max==97 && physical==97 && verified==97 && opened==1 && closed==1 && !fenced);
    assert(copied_entries==98 && decoded_entries==98 && batches==4 && largest_batch==32);

    reset();
    case_id = LARGE_RECORDS;
    physical_count = 3;
    assert(data_group_verify_rdl_physical(&ctx,4,&max,&physical));
    assert(opened==1 && closed==1 && verified==3 && largest_batch==1 && batches==3);

    reset();
    case_id = DUPLICATE_PLSN;
    physical_count = 4;
    assert(data_group_verify_rdl_physical(&ctx,6,&max,&physical));
    assert(verified==5 && max==4);

    reset();
    case_id = DUPLICATE_PLSN;
    physical_count = 4;
    corrupt_at = 3;
    max = -1;
    assert(!data_group_verify_rdl_physical(&ctx,6,&max,&physical));
    assert(verified==3 && fenced==1 && max==-1);

    reset();
    physical_count = 97;
    missing_at = 33;
    max = -1;
    assert(!data_group_verify_rdl_physical(&ctx,98,&max,&physical));
    assert(!verified && fenced==1 && max==-1 && opened==closed && !held);

    reset();
    physical_count = 97;
    corrupt_at = 34;
    max = -1;
    assert(!data_group_verify_rdl_physical(&ctx,98,&max,&physical));
    assert(verified==34 && fenced==1 && max==-1 && opened==closed && !held);

    reset();
    physical_count = 1;
    inventory_count = 0;
    assert(data_group_verify_rdl_physical(&ctx,0,&max,&physical));
    assert(max==0 && physical==1 && !opened && !verified);

    reset();
    physical_count = 2;
    assert(!data_group_verify_rdl_physical(&ctx,4,&max,&physical));
    assert(fenced==1);

    reset();
    case_id = NO_WRITER_EPOCH;
    physical_count = 1;
    max = -1;
    assert(!data_group_verify_rdl_physical(&ctx,2,&max,&physical));
    assert(fenced==1 && !verified && opened==closed && max==-1);

    reset();
    ledger.seen_identities[0].node_id = 3;
    assert(!data_group_verify_rdl_physical(&ctx,2,&max,&physical));
    assert(fenced==1 && !verified && opened==closed && max==-1);
    ledger.seen_identities[0].node_id = 2;

    reset();
    control_local_identity = ledger.seen_identities[0];
    expect_foreign = false;
    physical_count = 3;
    assert(data_group_verify_rdl_physical(&ctx,4,&max,&physical));
    assert(verified==3 && !fenced);

    puts("PASS physical proof batching, one-open prefix coverage, byte and record limits, "
         "writer origins, duplicate descriptors and failure fencing");
    return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 libraries = [root/'src'/name for name in ('raft_membership.c','raft_membership_replay.c','raft_control_membership.c','raft_cluster_identity.c')]
 subprocess.run(['cc','-D_GNU_SOURCE','-std=c11','-Wall','-Wextra','-I'+str(root/'include'),str(p/'case.c'),*map(str,libraries),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
