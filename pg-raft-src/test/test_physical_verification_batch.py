#!/usr/bin/env python3
"""Run the real single-open prefix copy and batching loop with file/PG boundaries instrumented. Exact physical validation is stubbed; this verifies ordering, coverage, memory bounds and absence of an RDL lock during SPI/physical checks."""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1];s=(root/'src/raft_consensus.c').read_text()
f='\n'.join(re.search(pattern,s,re.S).group() for pattern in (r'static int\ndata_verification_copy_entry\(.*?\n\}',r'static bool\ndata_group_verify_physical_copy\(.*?\n\}',r'static bool\ndata_group_verify_rdl_physical\(.*?\n\}'))
code=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <sys/types.h>
#define MaxAllocSize (1024U*1024U*1024U-1)
#define Max(a,b) ((a)>(b)?(a):(b))
#define ERROR 1
#define elog(level,...) abort()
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
#define PG_TRY() do {
#define PG_FINALLY() } while(0); do {
#define PG_CATCH() } while(0); if(0) {
#define PG_END_TRY() } while(0)
#define PG_RE_THROW() abort()
#define SPI_OK_SELECT 1
#define SPI_processed 1
#define DatumGetInt64(d) ((int64)(d))
static int geterrcode(void){return 0;}
typedef struct{int mutex;int64 base_index;} Log;
typedef struct{int64 group_id;Log*log;} RaftGroupCtx;
typedef struct{int64 index;char op_type[32];char payload[32];} RaftLogEntry;
typedef struct{void *journal;} RaftJournalGuard;
typedef struct{char*data;} StringInfoData;
static void initStringInfo(StringInfoData*s){s->data=malloc(16);}
static void appendStringInfo(StringInfoData*s,const char*f,...){(void)s;(void)f;}
static struct{void*vals[1];void*tupdesc;} table;
#define SPI_tuptable (&table)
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
static int rdl_visit_entries(void*j,uint64 first,size_t n,int(*visit)(void*,uint64,uint64,const void*,size_t),void*arg,uint64*last){
 (void)j;assert(held);*last=first-1;
 for(uint64 i=first;i<first+n;i++){
  if(i==(uint64)missing_at)return -1;
  size_t len=case_id==1?700000:32;char*b=calloc(1,len);memcpy(b,&i,sizeof(i));
  int rc=visit(arg,i,3,b,len);memset(b,0xcc,len);free(b);if(rc)return rc;*last=i;
 }
 return 0;
}
static bool raft_journal_decode(uint64 i,uint64 t,const void*b,size_t n,RaftLogEntry*e,char**hex){uint64 copied_index;assert(!held&&t==3&&n>=sizeof(copied_index));memcpy(&copied_index,b,sizeof(copied_index));assert(copied_index==i);e->index=i;strcpy(e->op_type,RAFT_OP_PARWAL);snprintf(e->payload,sizeof(e->payload),"%llu",(unsigned long long)(case_id==2&&i>=3?i-1:i));*hex=strdup(i==(uint64)corrupt_at?"corrupt":"exact");return true;}
static int64 entry_partition_lsn(const char*p){return strtoll(p,NULL,10);}
static bool data_entry_verify_and_fence_on_error(RaftGroupCtx*c,const char*p,const char*h){(void)c;(void)p;assert(!held);verified++;return !strcmp(h,"exact");}
static bool data_entries_verify_and_fence_on_error(RaftGroupCtx*c,const RaftLogEntry *e,char *const *h,int n){for(int i=0;i<n;i++)if(!strcmp(e[i].op_type,RAFT_OP_PARWAL)&&!data_entry_verify_and_fence_on_error(c,e[i].payload,h[i]))return false;return true;}
'''+f+r'''
static void reset(void){held=opened=closed=verified=fenced=case_id=missing_at=corrupt_at=0;inventory_count=-1;}
int main(void){
 Log l={0};RaftGroupCtx c={12,&l};int64 max=-1,physical=-1;
 reset();physical_count=97;assert(data_group_verify_rdl_physical(&c,97,&max,&physical));assert(max==97&&physical==97&&verified==97&&opened==1&&closed==1&&!fenced);
 reset();case_id=1;physical_count=3;assert(data_group_verify_rdl_physical(&c,3,&max,&physical));assert(opened==1&&closed==1&&verified==3);
 reset();case_id=2;physical_count=4;assert(data_group_verify_rdl_physical(&c,5,&max,&physical));assert(verified==5&&max==4); /* exact alias checked twice */
 reset();case_id=2;physical_count=4;corrupt_at=3;max=-1;assert(!data_group_verify_rdl_physical(&c,5,&max,&physical));assert(verified==3&&fenced==1&&max==-1); /* same PLSN with conflicting bytes is not an alias */
 reset();physical_count=97;missing_at=33;max=-1;assert(!data_group_verify_rdl_physical(&c,97,&max,&physical));assert(verified==0&&fenced==1&&max==-1&&opened==closed&&!held);
 reset();physical_count=97;corrupt_at=34;max=-1;assert(!data_group_verify_rdl_physical(&c,97,&max,&physical));assert(verified==34&&fenced==1&&max==-1&&opened==closed&&!held);
 reset();physical_count=1;inventory_count=0;assert(data_group_verify_rdl_physical(&c,0,&max,&physical));assert(max==0&&physical==1&&!opened&&!verified); /* orphan accounted by caller */
 reset();physical_count=2;assert(!data_group_verify_rdl_physical(&c,3,&max,&physical));assert(fenced==1);
 puts("PASS real verification batching: all 97 entries checked using one open; copied bytes survive handle release; 1 MiB decode batch bound; aliases checked; missing/corrupt entry and inventory mismatch rejected; no RDL lock during physical/SPI calls. File/PG shims; not a durability test.");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-D_GNU_SOURCE','-std=c11','-Wall','-Wextra',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
