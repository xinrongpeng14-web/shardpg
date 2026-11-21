"""Production follower prefix checker over real independent RDL files.
PostgreSQL locks and the pending-ingress recovery callback are instrumented.
This checks proof reuse within one guarded open, never cache-only ACK, and
rechecking after ingress recovery. It does not prove physical ParWAL recovery.
"""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1]
source=(root/'src/raft_consensus.c').read_text()
def extract(name,kind):
    m=re.search(r'static '+kind+r'\s+'+name+r'\([^)]*\)\s*\{.*?\n\}',source,re.S)
    assert m,name
    return m.group()
from descriptor_fixture import include_descriptor_parser
extract = include_descriptor_parser(extract, source)
code=r'''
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
#include <fcntl.h>
#include <ctype.h>
typedef int64_t int64;typedef uint64_t uint64;typedef uint32_t uint32;
#define PG_INT64_MAX INT64_MAX
#define RAFT_CONTROL_GROUP 0
#define RAFT_JOURNAL_ENTRY_HEADER 16
#define RAFT_OP_LEN 32
#define RAFT_PAYLOAD_MAX 768
#define RAFT_OP_PARWAL "OP_PARWAL"
#define palloc malloc
#define pfree free
#define CHECK_FOR_INTERRUPTS() ((void)0)
#define PG_TRY() do {
#define PG_FINALLY() } while(0); do {
#define PG_END_TRY() } while(0)
#define SpinLockAcquire(p) assert(++*(p)==1)
#define SpinLockRelease(p) assert(--*(p)==0)
typedef struct{int64 index,term;char op_type[32],payload[768];} RaftLogEntry;
typedef struct{int mutex;int64 base_index,base_term,last_log_index,commit_index;} Log;
typedef struct{bool ingress_pending;} Group;
typedef struct{Log*log;Group*g;int64 group_id;int fenced;} RaftGroupCtx;
typedef struct{RaftDurableLog*journal;} RaftJournalGuard;
static bool enableFsync=true;
static bool raft_log_is_restored(RaftGroupCtx*c){return !c->fenced && !c->g->ingress_pending;}
static RdlIdentity identity;static char path[1024];static RaftDurableLog*current;
static int opens,recovers,fail_recovery,keep_pending;
static void raft_hardstate_fail(RaftGroupCtx*c){c->fenced++;}
static bool raft_journal_open(RaftGroupCtx*c,RaftJournalGuard*g){assert(!current);opens++;g->journal=rdl_open(path,&identity,c->log->commit_index);current=g->journal;if(!current)c->fenced++;return current!=NULL;}
static void raft_journal_close(RaftJournalGuard*g){assert(current&&current==g->journal);rdl_close(current);current=g->journal=NULL;}
static bool restore_persistent_log_if_needed(RaftGroupCtx*c){
 assert(!current&&c->g->ingress_pending&&!c->log->mutex);recovers++;
 if(fail_recovery)return false;
 if(keep_pending)return true;
 RaftDurableLog*j=rdl_open(path,&identity,c->log->commit_index);assert(j);
 uint64 p,t;const void*b;size_t n;assert(!rdl_first_ingress(j,&p)&&p);
 assert(!rdl_get_ingress(j,p,&t,&b,&n));
 assert(!rdl_append(j,c->log->last_log_index+1,t,b,n));
 assert(!rdl_resolve_ingress(j,p,t));rdl_close(j);
 c->log->last_log_index++;c->g->ingress_pending=false;return true;
}
'''+'\n'.join(extract(n,t) for n,t in [('data_entry_size_matches_hex','bool'),('raft_journal_put32','void'),('raft_journal_get32','uint32'),('raft_journal_encode',r'unsigned char \*'),('raft_journal_decode','bool'),('append_prefix_visit','int'),('append_prefix_durable','bool')])+r'''
static Log logstate;static Group group;static RaftGroupCtx ctx={&logstate,&group,42,0};
static void setup(const char*dir,int which,int bad){
 char sub[1024];snprintf(sub,sizeof sub,"%s/%d",dir,which);assert(!mkdir(sub,0700));snprintf(path,sizeof path,"%s/%d/log",dir,which);
 identity=(RdlIdentity){.group=42,.generation=43,.node_id=3,.local_incarnation=1};identity.cluster_uuid[0]=7;
 logstate=(Log){.last_log_index=3,.commit_index=2};group=(Group){0};ctx.group_id=42;ctx.fenced=0;
 opens=recovers=fail_recovery=keep_pending=0;enableFsync=true;
 RaftDurableLog*j=rdl_create(path,&identity);assert(j);
 for(int i=1;i<=3;i++){size_t n;unsigned char*b=raft_journal_encode("OP_NOOP","{}",NULL,&n);if(bad==1&&i==3)b[0]='X';assert(!rdl_append(j,i,4+i,b,n));free(b);}
 assert(!rdl_commit(j,2));rdl_close(j);
}
static void stage(void){RaftDurableLog*j=rdl_open(path,&identity,2);assert(j);size_t n;unsigned char*b=raft_journal_encode("OP_NOOP","{}",NULL,&n);assert(!rdl_stage_ingress(j,4,7,b,n));free(b);rdl_close(j);}
static void unchanged(uint64 last,uint64 commit){RaftDurableLog*j=rdl_open(path,&identity,commit);assert(j);uint64 a,b;assert(!rdl_last_index(j,&a)&&a==last);assert(!rdl_commit_index(j,&b)&&b==commit);rdl_close(j);assert(!current&&!logstate.mutex);}
int main(int argc,char**argv){assert(argc==2);
 setup(argv[1],1,0);assert(append_prefix_durable(&ctx,3,7)&&opens==1&&!ctx.fenced);unchanged(3,2);
 opens=0;assert(!append_prefix_durable(&ctx,3,6)&&opens==1&&!ctx.fenced);unchanged(3,2);
 opens=0;assert(!append_prefix_durable(&ctx,4,7)&&opens==1&&!ctx.fenced);
 opens=0;assert(append_prefix_durable(&ctx,0,0)&&opens==1&&!ctx.fenced);
 logstate.last_log_index=4;assert(!append_prefix_durable(&ctx,3,7)&&ctx.fenced);logstate.last_log_index=3;unchanged(3,2);
 setup(argv[1],2,1);assert(!append_prefix_durable(&ctx,3,7)&&ctx.fenced);unchanged(3,2);
 setup(argv[1],3,0);RaftDurableLog*regress=rdl_open(path,&identity,2);assert(regress);size_t rn;unsigned char*rb=raft_journal_encode("OP_NOOP","{}",NULL,&rn);assert(rdl_append(regress,4,6,rb,rn)<0);free(rb);rdl_close(regress);assert(append_prefix_durable(&ctx,3,7)&&!ctx.fenced);unchanged(3,2);
 setup(argv[1],4,0);stage();assert(append_prefix_durable(&ctx,3,7)&&opens==2&&recovers==1&&!group.ingress_pending&&!ctx.fenced);unchanged(4,2);
 setup(argv[1],5,0);stage();fail_recovery=1;assert(!append_prefix_durable(&ctx,3,7)&&opens==1&&recovers==1&&group.ingress_pending);unchanged(3,2);
 opens=recovers=fail_recovery=0;assert(append_prefix_durable(&ctx,3,7)&&opens==2&&recovers==1);unchanged(4,2);
 setup(argv[1],6,0);stage();keep_pending=1;assert(!append_prefix_durable(&ctx,3,7)&&opens==2&&recovers==1&&group.ingress_pending);unchanged(3,2);
 setup(argv[1],7,0);enableFsync=false;assert(!append_prefix_durable(&ctx,3,7)&&!opens);enableFsync=true;
 RaftDurableLog*j=rdl_open(path,&identity,2);assert(j&&!rdl_snapshot(j,2,6,"state",5,1));rdl_close(j);logstate.base_index=2;logstate.base_term=6;assert(!append_prefix_durable(&ctx,3,7)&&!ctx.fenced);
 setup(argv[1],8,0);int fd=open(path,O_RDWR);assert(fd>=0);unsigned char c;assert(pread(fd,&c,1,130)==1);c^=1;assert(pwrite(fd,&c,1,130)==1&&!fsync(fd)&&!close(fd));assert(!append_prefix_durable(&ctx,3,7)&&ctx.fenced&&!current);
 puts("PASS production prefix checker with real RDL: single guarded proof, wrong term/missing entry/cache mismatch/corruption fail closed, ingress recovered then freshly rechecked, unfinished recovery and unproved snapshot rejected; PG/recovery boundaries instrumented");return 0;
}
'''
with tempfile.TemporaryDirectory(prefix='append-prefix-guard-') as d:
    p=Path(d);(p/'test.c').write_text(code)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'test.c'),str(root/'src/raft_durable_log.c'),'-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test'),d],check=True)
