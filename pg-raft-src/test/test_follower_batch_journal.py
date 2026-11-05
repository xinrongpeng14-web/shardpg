"""Production follower batch append over the actual durable journal.
PG locks, memory and physical ParWAL verification are stubs. This tests the
integration ordering/identity checks, not actual PG crash or power loss.
"""
from pathlib import Path
import re, subprocess, tempfile

root = Path(__file__).resolve().parents[1]
source = (root / 'src/raft_consensus.c').read_text()
def extract(name, result):
    return re.search(r'static '+result+r'\s+'+name+r'\([^)]*\)\s*\{.*?\n\}', source, re.S).group()
body = extract('append_data_batch_locked', 'int')
code = r'''
#define _GNU_SOURCE
#include "raft_durable_log.h"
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
typedef uint32_t uint32;typedef uint64_t uint64;typedef int64_t int64;typedef uintptr_t Datum;
#define PG_INT64_MAX INT64_MAX
#define RAFT_JOURNAL_ENTRY_HEADER 16
#define RAFT_LOG_CAPACITY 128
#define RAFT_OP_LEN 32
#define RAFT_PAYLOAD_MAX 768
#define RAFT_OP_PARWAL "OP_PARWAL"
#define palloc malloc
#define palloc0(n) calloc(1,n)
#define pfree free
#define CHECK_FOR_INTERRUPTS() ((void)0)
#define PG_TRY() do {
#define PG_CATCH() } while(0); if(0) {
#define PG_END_TRY() }
#define PG_RE_THROW() abort()
#define SpinLockAcquire(p) assert(++*(p)==1)
#define SpinLockRelease(p) assert(--*(p)==0)
#define DatumGetInt64(v) ((int64)(v))
#define TextDatumGetCString(v) strdup((char*)(v))
static size_t strlcpy(char*d,const char*s,size_t n){size_t k=strlen(s);assert(k<n);memcpy(d,s,k+1);return k;}
static int geterrcode(void){return EIO;}
typedef struct{int64 index,term;char op_type[32],payload[768];} RaftLogEntry;
typedef struct{int mutex;int64 last_log_index,commit_index;uint64 mutation_epoch;} Log;
typedef struct{uint64 membership_replayed_epoch;} Group;
typedef struct{Log*log;Group*g;int fenced;} RaftGroupCtx;
typedef struct{int unused;} RaftMembershipMachine;
typedef struct{RaftDurableLog*journal;} RaftJournalGuard;
static RdlIdentity identity;static char path[1024];static RaftDurableLog*current;
static int opens,physical_calls,physical_count,physical_error,fail_append;
static int64 physical=0;
static bool raft_journal_open(RaftGroupCtx*c,RaftJournalGuard*g){assert(!current);g->journal=rdl_open(path,&identity,c->log->commit_index);current=g->journal;opens++;return current!=NULL;}
static void raft_journal_close(RaftJournalGuard*g){if(g->journal){assert(current==g->journal);rdl_close(g->journal);current=NULL;g->journal=NULL;}}
static int64 entry_partition_lsn(const char*p){const char*k=strstr(p,"\"partition_lsn\":");return k?strtoll(k+16,NULL,10):0;}
static bool payload_json_equal(const char*a,const char*b){return !strcmp(a,b);}
static int64 data_local_flush_plsn(RaftGroupCtx*c){assert(c);return physical;}
static bool data_entries_verify_and_fence_on_error(RaftGroupCtx*c,const RaftLogEntry*e,char*const*h,int n){
 assert(c&&!current&&n>0&&n<=32);physical_calls++;physical_count+=n;
 for(int i=0;i<n;i++)assert(!strcmp(e[i].op_type,RAFT_OP_PARWAL)&&h[i]);
 if(!physical_error)physical=entry_partition_lsn(e[n-1].payload);
 return !physical_error;
}
static int64 log_append_locked(RaftGroupCtx*c,int64 term,const char*op,const char*p){
 assert(c->log->mutex&&term==7&&!strcmp(op,RAFT_OP_PARWAL)&&p&&current);
 uint64 t;const void*b;size_t n;assert(!rdl_get(current,c->log->last_log_index+1,&t,&b,&n)&&t==7);
 c->log->mutation_epoch++;return ++c->log->last_log_index;
}
static bool membership_preview_locked(RaftGroupCtx*c,bool*a,RaftMembershipMachine*m,uint64*epoch){assert(c->log->mutex);*a=true;*m=(RaftMembershipMachine){0};*epoch=c->log->mutation_epoch;return true;}
static void membership_publish_locked(RaftGroupCtx*c,const RaftMembershipMachine*m){assert(c->log->mutex&&m);c->g->membership_replayed_epoch=c->log->mutation_epoch;}
static void raft_hardstate_fail(RaftGroupCtx*c){c->fenced++;}
static void data_verification_error(RaftGroupCtx*c,int e){assert(e);c->fenced++;}
static bool handle_append_entries_inner(RaftGroupCtx*c,int64 term,int leader,int64 prev,int64 pt,int64 commit,int64 idx,int64 et,const char*op,const char*pl,const char*hex,int64*out,int*ok,bool proof){
 assert(c&&term==7&&leader==49&&prev==1&&pt==5&&commit==0&&!idx&&!et&&!op&&!pl&&!hex&&!proof&&!current);
 *out=7;*ok=1;return true;
}
static int fail_sync;
int __real_fdatasync(int);
int __wrap_fdatasync(int fd){if(fail_sync){fail_sync=0;errno=EIO;return -1;}return __real_fdatasync(fd);}
static int append(RaftDurableLog*j,uint64 i,uint64 t,const void*b,size_t n){if((int)i==fail_append){fail_append=0;fail_sync=1;}return rdl_append(j,i,t,b,n);}
#define rdl_append append
''' + '\n'.join(extract(n,t) for n,t in [('data_entry_size_matches_hex','bool'),('raft_journal_put32','void'),('raft_journal_get32','uint32'),('raft_journal_encode',r'unsigned char \*'),('raft_journal_decode','bool'),('raft_journal_command_matches','bool')]) + '\n' + body + r'''
#undef rdl_append
static Log logstate;static Group group;static RaftGroupCtx ctx={&logstate,&group,0};
static Datum indexes[32],payloads[32],hexes[32];static bool nil[32];static char payload[32][128];
static void setup(const char*dir,int which,int prefix,int term){
 char sub[1024];snprintf(sub,sizeof sub,"%s/%d",dir,which);assert(!mkdir(sub,0700));snprintf(path,sizeof path,"%s/%d/log",dir,which);
 memset(&identity,0,sizeof identity);identity.cluster_uuid[0]=7;identity.group=42;identity.generation=43;identity.node_id=3;identity.local_incarnation=1;
 logstate=(Log){.last_log_index=prefix+1,.commit_index=1};group=(Group){0};ctx.fenced=0;
 opens=physical_calls=physical_count=physical_error=fail_append=0;physical=prefix;
 RaftDurableLog*j=rdl_create(path,&identity);assert(j);size_t l;unsigned char*b=raft_journal_encode("OP_NOOP","epoch:7","",&l);assert(!rdl_append(j,1,5,b,l)&&!rdl_commit(j,1));free(b);
 for(int i=0;i<32;i++){
  snprintf(payload[i],sizeof(payload[i]),"{\"partition_lsn\":%d,\"nbytes\":2}",i+1);indexes[i]=i+2;payloads[i]=(Datum)payload[i];hexes[i]=(Datum)"1234";
  if(i<prefix){b=raft_journal_encode(RAFT_OP_PARWAL,payload[i],"1234",&l);assert(!rdl_append(j,i+2,term,b,l));free(b);}
 }
 rdl_close(j);
}
static int run(void){int64 term=0;return append_data_batch_locked(&ctx,7,49,1,5,7,32,indexes,payloads,hexes,nil,nil,nil,&term);}
static void verify(uint64 last){RaftDurableLog*j=rdl_open(path,&identity,1);assert(j);uint64 a,b;assert(!rdl_last_index(j,&a)&&a==last);assert(!rdl_commit_index(j,&b)&&b==1);rdl_close(j);assert(!current&&!logstate.mutex);}
int main(int argc,char**argv){assert(argc==2);
 setup(argv[1],1,0,7);assert(run()==1&&!ctx.fenced&&opens==1&&physical_calls==1&&physical_count==32);verify(33);
 opens=physical_calls=0;assert(run()==1&&opens==1&&physical_calls==1&&logstate.last_log_index==33);verify(33);
 setup(argv[1],2,17,7);assert(run()==1&&opens==1&&physical_calls==1);verify(33);
 setup(argv[1],3,2,6);assert(run()==-1&&!physical_calls&&!ctx.fenced);verify(3);
 setup(argv[1],4,2,7);hexes[1]=(Datum)"ffff";assert(run()==0&&!physical_calls);verify(3);
 setup(argv[1],5,0,7);physical_error=1;assert(run()==0&&ctx.fenced&&physical_calls==1);verify(33);
 ctx.fenced=physical_error=0;assert(run()==1);verify(33);
 setup(argv[1],6,0,7);fail_append=3;assert(run()==0&&ctx.fenced&&!physical_calls&&logstate.last_log_index==2);verify(3);
 /* Reopening recovers the fully-written event with unknown sync result.
  * The actual runtime reloads this cache under its recovery protocol. */
 logstate.last_log_index=3;ctx.fenced=0;assert(run()==1);verify(33);
 setup(argv[1],7,0,7);indexes[1]=5;assert(run()==-1&&!opens&&!physical_calls);verify(1);
 setup(argv[1],8,0,7);logstate.mutation_epoch=UINT64_MAX-1;assert(run()==-1&&!physical_calls);verify(1);
 puts("PASS production follower batch with real RDL: durable-before-cache publication, one open/physical batch, exact lost-reply retry, suffix extension, term-conflict fallback, byte-conflict refusal, physical failure, append sync EIO/reopen, index gaps and epoch overflow. PG/ParWAL boundaries instrumented; not power-loss proof.");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'case.c').write_text(code)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-I'+str(root/'include'),str(p/'case.c'),str(root/'src/raft_durable_log.c'),'-Wl,--wrap=fdatasync','-o',str(p/'case')],check=True)
    subprocess.run([str(p/'case'),str(p)],check=True)
