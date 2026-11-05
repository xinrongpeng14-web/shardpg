"""Run the production orphan resolver and strict visibility decision together.
PG memory, connection and storage boundaries are instrumented, not a real
cluster or power-loss test. Durable SQL proof is exercised separately live.
"""
from pathlib import Path
import re, subprocess, tempfile
root=Path(__file__).resolve().parents[1]
pending=(root/'src/dtx_pending.c').read_text()
visibility=(root/'src/shard_visibility.c').read_text()
def function(source,name,result):
    match=re.search(r'(?:static )?'+result+r'\s*\n'+name+r'\([^;]*?\)\n\{.*?\n\}',source,re.S)
    assert match,name
    return match.group()
structs='\n'.join(re.search(r'typedef struct '+n+r'\n\{.*?\} '+n+';',pending,re.S).group() for n in ('DtxOrphanKey','DtxOrphanMemo'))
code=r'''
#define _GNU_SOURCE
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <setjmp.h>
typedef int64_t int64; typedef uint64_t uint64; typedef uint32_t uint32;
typedef uint32_t Oid; typedef uint32_t TransactionId; typedef int64_t TimestampTz;
typedef int XactEvent;
#define XACT_EVENT_COMMIT 1
#define XACT_EVENT_ABORT 2
#define XACT_EVENT_PREPARE 3
#define XACT_EVENT_PARALLEL_COMMIT 4
#define XACT_EVENT_PARALLEL_ABORT 5
#define FirstNormalTransactionId 3
#define InvalidTransactionId 0
#define OidIsValid(x) ((x)!=0)
#define TransactionIdIsNormal(x) ((x)>=3)
#define TransactionIdIsValid(x) ((x)!=0)
#define PGRES_TUPLES_OK 1
#define CONNECTION_OK 1
#define CONNECTION_BAD 2
#define PQTRANS_IDLE 0
#define HASH_ENTER 1
#define HASH_FIND 2
#define HASH_ELEM 4
#define HASH_BLOBS 8
#define HASH_CONTEXT 16
#define TopMemoryContext NULL
#define LW_SHARED 1
#define ERROR 1
#define LOG 0
#define INT64_FORMAT "%lld"
#define pfree free
#define ereport(level,args) longjmp(errors,1)
#define elog(...) ((void)0)
#define LWLockAcquire(l,m) ((void)(l),(void)(m))
#define LWLockRelease(l) ((void)(l))
static jmp_buf errors;
typedef struct {size_t keysize,entrysize;void*hcxt;} HASHCTL;
typedef struct {size_t keysize,entrysize,count; unsigned char*items[32];} HTAB;
static HTAB active_table;static HTAB *ShardCommitHash=&active_table,*orphan_memo;
static int ShardCommitLock; static uint64 xact_epoch=1; static int destroyed;
static HTAB*hash_create(const char*n,int cap,HASHCTL*c,int flags){(void)n;(void)cap;(void)flags;HTAB*h=calloc(1,sizeof(*h));h->keysize=c->keysize;h->entrysize=c->entrysize;return h;}
static void*hash_search(HTAB*h,const void*k,int mode,bool*found){
 if(h==ShardCommitHash)return NULL;
 for(size_t i=0;i<h->count;i++)if(!memcmp(h->items[i],k,h->keysize)){if(found)*found=true;return h->items[i];}
 if(found)*found=false;if(mode==HASH_FIND)return NULL;
 assert(h->count<32);void*p=calloc(1,h->entrysize);memcpy(p,k,h->keysize);h->items[h->count++]=p;return p;
}
static void hash_destroy(HTAB*h){for(size_t i=0;i<h->count;i++)free(h->items[i]);free(h);destroyed++;}
static void*reader_memo_get(int64 x,bool c){assert(!x&&!c);return NULL;}
typedef struct{int status,transaction;}PGconn;
typedef struct{int status,rows,fields;bool nulls[2];const char*values[2];}PGresult;
static PGconn connection={CONNECTION_OK,PQTRANS_IDLE};
static PGresult response;static int connect_calls,queries,connect_failure,allocation_failure,clog_writes;
static int PostPortNumber=18734;static Oid MyDatabaseId=5;
static char query[512];
static char*get_database_name(Oid d){assert(d==5);return strdup("test db ' quoted");}
static PGconn*PQconnectdbParams(const char*const*k,const char*const*v,int expand){
 assert(!expand&&!strcmp(k[0],"host")&&!strcmp(v[0],"127.0.0.1"));
 assert(!strcmp(v[1],"18734")&&!strcmp(v[2],"test db ' quoted"));
 assert(!strcmp(v[3],"postgres")&&!strcmp(v[4],"2")&&!strcmp(v[5],"-c statement_timeout=5000"));
 connect_calls++;if(allocation_failure)return NULL;
 connection.status=connect_failure?CONNECTION_BAD:CONNECTION_OK;return &connection;
}
static int PQstatus(PGconn*c){assert(c);return c->status;}
static int PQtransactionStatus(PGconn*c){return c->transaction;}
static void PQfinish(PGconn*c){assert(c==&connection);}
static PGresult*PQexec(PGconn*c,const char*s){assert(c==&connection);queries++;snprintf(query,sizeof query,"%s",s);return &response;}
static int PQresultStatus(PGresult*r){return r->status;}
static int PQntuples(PGresult*r){return r->rows;}
static int PQnfields(PGresult*r){return r->fields;}
static int PQgetisnull(PGresult*r,int row,int col){assert(row==0);return r->nulls[col];}
static char*PQgetvalue(PGresult*r,int row,int col){assert(!row);return (char*)r->values[col];}
static void PQclear(PGresult*r){assert(r==&response);}
''' + structs + '\n' + function(pending,'dtx_pending_xact_cb','void')+'\n'+function(pending,'dtx_reader_selfconn',r'PGconn \*')+'\n'+function(pending,'DtxReaderResolveOrphan','int')+r'''
typedef enum{SXID_MY_OWN,SXID_RUNNING,SXID_COMMITTED,SXID_ABORTED}SxidState;
typedef enum{TXN_RUNNING,TXN_COMMITTED,TXN_ABORTED}TxnStatus;
typedef struct{Oid shard;TransactionId sxid;}ShardCommitKey;
typedef struct{bool prepared;TransactionId native_xid;int64 commit_ts;}ShardCommitEntry;
typedef struct{uint64 global_xid,start_ts,commit_ts;uint32 status,parent_xid;}ShardClogSlot;
static ShardClogSlot slot;static int pending_answer=3,slot_reads;static bool concurrent_delivery;
static int shard_commit_wait_timeout_ms=1000;
static TransactionId ShardXidMineForShard(Oid s){assert(s==42);return 0;}
static int64 TsoGetStartTs(void){return 200;}
static TimestampTz GetCurrentTimestamp(void){return 10;}
static bool TimestampDifferenceExceeds(TimestampTz a,TimestampTz b,int t){(void)a;(void)b;(void)t;return false;}
static void pg_usleep(long t){(void)t;assert(!"unexpected active writer wait");}
static void ShardVacuumGetWatermarks(Oid s,TransactionId*f,void*x){assert(s==42&&!x);*f=0;}
static bool ShardXidPrecedes(TransactionId a,TransactionId b){return a<b;}
static bool ShardXidEnsureClaimed(Oid s){assert(s==42);return true;}
static bool ShardClogReadSlot(Oid s,TransactionId x,ShardClogSlot*out){assert(s==42&&x==7);*out=slot;if(++slot_reads>1&&concurrent_delivery){out->status=TXN_COMMITTED;out->commit_ts=120;}return true;}
static bool ShardTwoPhaseIsPrepared(Oid s,TransactionId x){assert(s==42&&x==7);return true;}
static int DtxReaderResolve(int64 gx,int64*cts){assert(gx==88);*cts=0;return pending_answer;}
static int DtxRecentVerdict(int64 gx,int64*cts){assert(gx==88||gx==0);*cts=0;return 0;}
static void ShardClogSetVerdict(Oid s,TransactionId x,bool v,int64 c){(void)s;(void)x;(void)v;(void)c;clog_writes++;}
''' + function(visibility,'shard_xid_state_ex','SxidState')+r'''
static void reset(void){
 dtx_pending_xact_cb(XACT_EVENT_ABORT,NULL);queries=clog_writes=0;slot_reads=0;concurrent_delivery=false;
 response=(PGresult){.status=PGRES_TUPLES_OK,.rows=1,.fields=2,.values={"1","120"}};
 slot=(ShardClogSlot){.global_xid=88,.start_ts=100,.status=TXN_RUNNING};pending_answer=3;
 connection.status=CONNECTION_OK;connection.transaction=PQTRANS_IDLE;
 connect_failure=allocation_failure=0;
}
static void unknown(void){int64 c=99;if(!setjmp(errors)){(void)shard_xid_state_ex(42,7,NULL,&c,true);assert(!"unknown decision must not become invisible RUNNING");}assert(!clog_writes);}
int main(void){int64 c;int q;
 reset();assert(shard_xid_state_ex(42,7,NULL,&c,true)==SXID_COMMITTED&&c==120&&!clog_writes&&queries==1);
 assert(!strcmp(query,"SELECT verdict,commit_ts FROM partdist.prepared_branch_decision(42::oid,7::bigint,100::bigint)"));
 response.rows=0;assert(shard_xid_state_ex(42,7,NULL,&c,true)==SXID_COMMITTED&&queries==1);
 dtx_pending_xact_cb(XACT_EVENT_PREPARE,NULL);assert(!orphan_memo);unknown();assert(queries==2);
 for(int e=XACT_EVENT_COMMIT;e<=XACT_EVENT_PARALLEL_ABORT;e++){reset();assert(DtxReaderResolveOrphan(42,7,100,&c)==1);dtx_pending_xact_cb(e,NULL);assert(!orphan_memo);}
 reset();response.values[0]="2";response.values[1]="0";assert(shard_xid_state_ex(42,7,NULL,&c,true)==SXID_ABORTED&&c==0&&!clog_writes);
 reset();response.rows=0;unknown();q=queries;response.rows=1;unknown();assert(queries==q);dtx_pending_xact_cb(XACT_EVENT_COMMIT,NULL);assert(shard_xid_state_ex(42,7,NULL,&c,true)==SXID_COMMITTED);
 const char*bad[][2]={{"0","0"},{"1","0"},{"1","-1"},{"2","1"},{"1","120x"},{"1","9223372036854775808"},{"1"," 120"}};
 for(size_t i=0;i<sizeof(bad)/sizeof(bad[0]);i++){reset();response.values[0]=bad[i][0];response.values[1]=bad[i][1];unknown();}
 reset();response.nulls[0]=true;unknown();reset();response.nulls[1]=true;unknown();
 reset();response.rows=2;unknown();reset();response.status=0;unknown();reset();connection.transaction=1;unknown();
 reset();connection.status=CONNECTION_BAD;connect_failure=1;unknown();assert(!queries);
 reset();connection.status=CONNECTION_BAD;allocation_failure=1;unknown();assert(!queries);
 reset();slot.global_xid=0;assert(shard_xid_state_ex(42,7,NULL,&c,true)==SXID_COMMITTED&&queries==1);
 reset();slot.start_ts=0;unknown();assert(!queries);
 reset();response.rows=0;concurrent_delivery=true;assert(shard_xid_state_ex(42,7,NULL,&c,true)==SXID_COMMITTED&&c==120);
 reset();pending_answer=4;unknown();assert(!queries);
 reset();response.rows=0;assert(shard_xid_state_ex(42,7,NULL,&c,false)==SXID_RUNNING&&!queries);
 reset();slot.start_ts=250;assert(shard_xid_state_ex(42,7,NULL,&c,true)==SXID_RUNNING&&!queries);
 assert(connect_calls>0&&destroyed>0);dtx_pending_xact_cb(XACT_EVENT_ABORT,NULL);
 puts("PASS actual orphan resolver + strict visibility: exact identity query, terminal COMMIT/ABORT, unknown refusal, no clog mutation, per-transaction/PREPARE memo reset, custom socket/current DB connection; PG boundaries instrumented");return 0;
}
'''
with tempfile.TemporaryDirectory(prefix='orphan-read-proof-') as d:
    p=Path(d);(p/'test.c').write_text(code)
    subprocess.run(['cc','-std=c11','-O2','-Wall','-Wextra','-Werror','-Wno-unused-parameter','-Wno-misleading-indentation','-Wno-unused-function',str(p/'test.c'),'-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test')],check=True)
