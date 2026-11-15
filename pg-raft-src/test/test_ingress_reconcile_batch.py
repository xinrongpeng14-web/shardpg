"""Production ingress reconciliation over actual RDL/membership recovery.
PG locks, memory and physical ParWAL verification are stubs. This tests the
integration ordering/identity checks, not actual PG crash or power loss.
"""
from pathlib import Path
import re, subprocess, tempfile

root = Path(__file__).resolve().parents[1]
source = (root / 'src/raft_consensus.c').read_text()
def extract(name, result):
    return re.search(r'static '+result+r'\s+'+name+r'\([^)]*\)\s*\{.*?\n\}', source, re.S).group()
body = source[source.index('#define RAFT_INGRESS_BATCH 32'):source.index('\n/*\n * Load durable log state into shared memory')]
from descriptor_fixture import include_descriptor_parser
extract = include_descriptor_parser(extract, source)
code = r'''
#define _GNU_SOURCE
#include "raft_durable_log.h"
#include "raft_membership_replay.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <sys/stat.h>
#include <unistd.h>
#include <ctype.h>
typedef uint32_t uint32;typedef uint64_t uint64;typedef int64_t int64;typedef uint32_t Oid;
#define PG_INT64_MAX INT64_MAX
#define RAFT_INGRESS_HEADER 24
#define RAFT_JOURNAL_ENTRY_HEADER 16
#define RAFT_LOG_CAPACITY 128
#define RAFT_OP_LEN 32
#define RAFT_PAYLOAD_MAX 768
#define RAFT_OP_PARWAL "OP_PARWAL"
#define RAFT_OP_CONFIG "OP_RAFT_CONFIG"
#define Min(a,b) ((a)<(b)?(a):(b))
#define palloc malloc
#define palloc0(n) calloc(1,n)
#define pfree free
#define CHECK_FOR_INTERRUPTS() ((void)0)
#define PG_TRY() ((void)0)
#define PG_FINALLY() ((void)0)
#define PG_END_TRY() ((void)0)
#define SpinLockAcquire(p) assert(++*(p)==1)
#define SpinLockRelease(p) assert(--*(p)==0)
#define WARNING 1
#define elog(...) ((void)0)
static int pg_raft_node_id=3;
typedef struct {int64 index,term;char op_type[32],payload[768];} RaftLogEntry;
typedef struct {int mutex;int64 last_log_index,commit_index;uint64 mutation_epoch;} Log;
typedef struct {bool ingress_pending,log_restored;uint64 membership_replayed_epoch;} Group;
typedef struct {Log*log;Group*g;int64 group_id;int fenced;} RaftGroupCtx;
typedef struct {RaftDurableLog*journal;} RaftJournalGuard;
static RdlIdentity identity;static char path[1024];static int handles,opens,physical_calls,physical_count,physical_error,resolve_error;
static bool raft_journal_open(RaftGroupCtx*c,RaftJournalGuard*g){assert(!handles);g->journal=rdl_open(path,&identity,c->log->commit_index);if(!g->journal)return false;handles++;opens++;return true;}
static void raft_journal_close(RaftJournalGuard*g){if(g->journal){assert(handles==1);handles--;rdl_close(g->journal);g->journal=NULL;}}
static int64 entry_partition_lsn(const char*p){const char*k=strstr(p,"\"partition_lsn\":");return k?strtoll(k+16,NULL,10):0;}
static bool payload_json_equal(const char*a,const char*b){return !strcmp(a,b);}
static bool data_local_epoch_payload(int64 t,char*out,size_t n){return snprintf(out,n,"epoch:%lld",(long long)t)>0;}
static int64 group_local_partition(RaftGroupCtx*c){assert(c);return 99;}
static bool data_entries_verify_and_fence_on_error(RaftGroupCtx*c,const RaftLogEntry*e,char*const*h,int n){
 assert(c&&!handles&&n>0&&n<=32);physical_calls++;physical_count+=n;
 for(int i=0;i<n;i++)assert(!strcmp(e[i].op_type,RAFT_OP_PARWAL)&&h[i]);
 return !physical_error;
}
static int64 log_append_locked(RaftGroupCtx*c,int64 term,const char*op,const char*p){assert(c->log->mutex&&term==7&&!strcmp(op,RAFT_OP_PARWAL)&&p);c->log->mutation_epoch++;return ++c->log->last_log_index;}
static void membership_publish_locked(RaftGroupCtx*c,const RaftMembershipMachine*m){assert(c->log->mutex&&m->log_commit_index==1);c->g->membership_replayed_epoch=c->log->mutation_epoch;}
static void raft_hardstate_fail(RaftGroupCtx*c){c->fenced++;}
static int fail_sync;
int __real_fdatasync(int);
int __wrap_fdatasync(int fd){if(fail_sync){fail_sync=0;errno=EIO;return -1;}return __real_fdatasync(fd);}
static int resolve(RaftDurableLog*j,uint64 p,uint64 t){if(resolve_error){resolve_error=0;fail_sync=1;}return rdl_resolve_ingress(j,p,t);}
#define rdl_resolve_ingress resolve
''' + '\n'.join(extract(n,t) for n,t in [('data_entry_size_matches_hex','bool'),('raft_journal_get32','uint32'),('raft_journal_get64','uint64'),('raft_journal_decode','bool')]) + '\n' + body + r'''
#undef rdl_resolve_ingress
static void put32(unsigned char*p,uint32 x){for(int i=0;i<4;i++)p[i]=(x>>(i*8))&255;}
static void put64(unsigned char*p,uint64 x){for(int i=0;i<8;i++)p[i]=(x>>(i*8))&255;}
static size_t encode(unsigned char*b,const char*op,const char*payload,const char*hex){
 size_t a=strlen(op),n=strlen(payload),h=strlen(hex);memcpy(b,"RLE1",4);put32(b+4,a);put32(b+8,n);put32(b+12,h);
 memcpy(b+16,op,a);memcpy(b+16+a,payload,n);memcpy(b+16+a+n,hex,h);return 16+a+n+h;
}
static void capture(RaftDurableLog*j,uint64 plsn,const char*hex){
 unsigned char b[1024]={0};char p[128];snprintf(p,sizeof p,"{\"partition_lsn\":%llu,\"orig_lsn\":\"0/1\",\"rmid\":1,\"info\":0,\"flags\":1,\"gxid\":0,\"nbytes\":2}",(unsigned long long)plsn);
 memcpy(b,"IGC1",4);put32(b+4,99);put64(b+8,1);put64(b+16,1);size_t n=encode(b+24,RAFT_OP_PARWAL,p,hex);
 assert(!rdl_stage_ingress(j,plsn,7,b,24+n));
}
static RaftMembershipConfig genesis;static Log logstate;static Group group;static RaftGroupCtx ctx={&logstate,&group,42,0};
static void setup(const char*dir,int which,int n,int first){
 char sub[1024];snprintf(sub,sizeof sub,"%s/%d",dir,which);assert(!mkdir(sub,0700));snprintf(path,sizeof path,"%s/%d/log",dir,which);
 memset(&identity,0,sizeof identity);identity.cluster_uuid[0]=7;identity.group=42;identity.generation=43;identity.node_id=3;identity.local_incarnation=1;
 memset(&genesis,0,sizeof genesis);genesis.identity.cluster_uuid[0]=7;genesis.identity.group_id=42;genesis.identity.group_generation=43;
 genesis.phase=RAFT_MEMBERSHIP_STABLE;genesis.old_count=1;genesis.old_voters[0]=3;
 logstate=(Log){.last_log_index=1,.commit_index=1};group=(Group){.ingress_pending=true,.log_restored=true};ctx.fenced=0;
 handles=opens=physical_calls=physical_count=physical_error=resolve_error=0;
 RaftDurableLog*j=rdl_create(path,&identity);assert(j);unsigned char b[512];size_t l=encode(b,"OP_NOOP","epoch:7","");assert(!rdl_append(j,1,7,b,l)&&!rdl_commit(j,1));
 for(int i=0;i<n;i++)capture(j,first+i,"1234");
 rdl_close(j);
}
static void verify(uint64 last,uint64 ingress){RaftDurableLog*j=rdl_open(path,&identity,1);assert(j);uint64 a,b,c;assert(!rdl_last_index(j,&a)&&a==last);assert(!rdl_commit_index(j,&b)&&b==1);assert(!rdl_first_ingress(j,&c)&&c==ingress);rdl_close(j);assert(!handles);}
int main(int argc,char**argv){assert(argc==2);
 setup(argv[1],1,32,1);physical_error=1;
 assert(!data_ingress_reconcile(&ctx,&genesis,99,true)&&ctx.fenced==1&&physical_calls==1);verify(1,1);
 physical_error=0;ctx.fenced=0;opens=physical_calls=physical_count=0;
 assert(data_ingress_reconcile(&ctx,&genesis,99,true)&&!ctx.fenced&&opens==2&&physical_calls==1&&physical_count==32);
 assert(logstate.last_log_index==33&&!group.ingress_pending);verify(33,0);
 assert(data_ingress_reconcile(&ctx,&genesis,99,true)&&physical_calls==1);verify(33,0);
 RaftDurableLog*j=rdl_open(path,&identity,1);assert(j);capture(j,17,"1234");rdl_close(j);
 assert(data_ingress_reconcile(&ctx,&genesis,99,true));verify(33,0);
 j=rdl_open(path,&identity,1);assert(j);capture(j,17,"ffff");rdl_close(j);physical_calls=0;
 assert(!data_ingress_reconcile(&ctx,&genesis,99,true)&&physical_calls==0&&ctx.fenced);verify(33,17);
 setup(argv[1],2,1,2);assert(!data_ingress_reconcile(&ctx,&genesis,99,true)&&!physical_calls);verify(1,2);
 setup(argv[1],3,33,1);assert(data_ingress_reconcile(&ctx,&genesis,99,true)&&physical_calls==2&&physical_count==33&&opens==4);verify(34,0);
 /* Resolve event fully written but its sync reports EIO. Both descriptors
  * and remaining ingress survive: reopen/retry resolves without duplication. */
 setup(argv[1],4,2,1);resolve_error=1;
 assert(!data_ingress_reconcile(&ctx,&genesis,99,true)&&ctx.fenced&&logstate.last_log_index==2);verify(2,2);
 ctx.fenced=0;assert(data_ingress_reconcile(&ctx,&genesis,99,true));verify(3,0);
 setup(argv[1],5,1,1);genesis.old_voters[0]=4;
 assert(!data_ingress_reconcile(&ctx,&genesis,99,true)&&!physical_calls);verify(1,1);
 puts("PASS real-RDL production ingress batching: 32 captures/one history scan/two opens, multi-batch, physical failure before append, exact retry, conflicting alias/gap/foreign-voter refusal, resolve sync-error and reopen recovery. PG/physical boundary stubs.");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p = Path(d); (p/'case.c').write_text(code)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',
                    '-I'+str(root/'include'),str(p/'case.c'),
                    str(root/'src/raft_durable_log.c'),str(root/'src/raft_membership.c'),
                    str(root/'src/raft_membership_replay.c'),
                    '-Wl,--wrap=fdatasync','-o',str(p/'case')], check=True)
    subprocess.run([str(p/'case'),str(p)], check=True)
