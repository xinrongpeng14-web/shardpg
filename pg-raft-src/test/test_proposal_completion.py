"""Production completion checks over real RDL files, including replacement of
an uncommitted index. PG memory/JSON/lock boundaries are stubs; no cluster claim.
"""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1]
source=(root/'src/raft_consensus.c').read_text()
def extract(name,result):
 m=re.search(r'static '+result+r'\s+'+name+r'\([^)]*\)\s*\{.*?\n\}',source,re.S)
 assert m,name
 return m.group()
from descriptor_fixture import include_descriptor_parser
extract = include_descriptor_parser(extract, source)
c=r'''
#include "raft_durable_log.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <errno.h>
#include <stdio.h>
typedef uint32_t uint32;typedef uint64_t uint64;typedef int64_t int64;
#define PG_INT64_MAX INT64_MAX
#define RAFT_LOG_CAPACITY 128
#define CHECK_FOR_INTERRUPTS() ((void)0)
#define Min(a,b) ((a)<(b)?(a):(b))
#define ERROR 1
#define ERRCODE_INVALID_PARAMETER_VALUE 1
#define ereport(level,args) abort()
typedef int LOCKTAG;
static size_t __attribute__((unused)) strlcpy(char*d,const char*s,size_t n){size_t l=strlen(s);if(n){size_t k=l<n-1?l:n-1;memcpy(d,s,k);d[k]=0;}return l;}

#define RAFT_JOURNAL_ENTRY_HEADER 16
#define RAFT_OP_LEN 32
#define RAFT_PAYLOAD_MAX 768
#define RAFT_OP_PARWAL "OP_PARWAL"
#define palloc malloc
#define pfree free
#define PG_TRY() ((void)0)
#define PG_FINALLY() ((void)0)
#define PG_END_TRY() ((void)0)
typedef struct {int64 index,term;char op_type[32],payload[768];} RaftLogEntry;
typedef struct {RaftDurableLog *log;int handles,transition,fenced,physical,physical_failure;} RaftGroupCtx;
typedef struct {RaftDurableLog *journal;RaftGroupCtx *owner;} RaftJournalGuard;
static bool raft_journal_open(RaftGroupCtx*c,RaftJournalGuard*g){
 if(!c->log) return false;
 assert(c->handles==0);c->handles++;g->journal=c->log;g->owner=c;return true;
}
static void raft_journal_close(RaftJournalGuard*g){if(g->journal){assert(g->owner->handles==1);g->owner->handles--;g->journal=NULL;}}
static LOCKTAG raft_transition_lock(RaftGroupCtx*c){assert(c);return 1;}
static int locked;
static void raft_transition_acquire(LOCKTAG*l){assert(*l==1&&!locked);locked=1;}
static void raft_transition_release(LOCKTAG*l){assert(*l==1&&locked);locked=0;}
static int64 entry_partition_lsn(const char*p){const char*k=strstr(p,"\"partition_lsn\":");return k?strtoll(k+16,NULL,10):0;}
static void raft_hardstate_fail(RaftGroupCtx*c){c->fenced++;}
static bool data_entries_verify_and_fence_on_error(RaftGroupCtx*c,const RaftLogEntry*e,char*const*h,int n,bool proven){
 (void)proven;
 assert(locked&&!c->handles&&n>0&&n<=32);for(int i=0;i<n;i++)assert(!strcmp(e[i].op_type,RAFT_OP_PARWAL)&&h[i]);
 c->physical+=n;return !c->physical_failure;
}
static bool payload_json_equal(const char*a,const char*b){return !strcmp(a,b);}
'''+'\n'.join(extract(n,t) for n,t in [('data_entry_size_matches_hex','bool'),('raft_journal_get32','uint32'),('raft_journal_decode','bool'),('raft_journal_command_matches','bool'),('raft_proposal_committed','bool'),('raft_batch_proposals_committed','int')])+r'''
static bool raft_journal_read(RaftGroupCtx*c,int64 index,RaftLogEntry*e,char**hex){
 RaftJournalGuard g={0};uint64 t;const void*b;size_t n;bool ok;
 if(!raft_journal_open(c,&g))return false;
 ok=rdl_get(g.journal,index,&t,&b,&n)==0&&raft_journal_decode(index,t,b,n,e,hex);
 raft_journal_close(&g);return ok;
}
'''+source[source.index('typedef struct RaftExistingBatch'):source.index('/* Bind locally authored data terms')]+r'''
static void put32(unsigned char*p,uint32 x){for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
static void append(RaftGroupCtx*c,uint64 i,uint64 t,const char*op,const char*body,const char*hex){
 unsigned char b[1024]={0};size_t a=strlen(op),n=strlen(body),h=hex?strlen(hex):0;
 memcpy(b,"RLE1",4);put32(b+4,a);put32(b+8,n);put32(b+12,h);
 memcpy(b+16,op,a);memcpy(b+16+a,body,n);if(h)memcpy(b+16+a+n,hex,h);
 assert(!rdl_append(c->log,i,t,b,16+a+n+h));
}
int main(int argc,char**argv){
 RdlIdentity id={0};RaftGroupCtx c={0};
 const char *body="{\"partition_lsn\":1,\"orig_lsn\":\"0/1\",\"rmid\":1,\"info\":0,\"flags\":1,\"gxid\":0,\"nbytes\":2}";
 assert(argc==2);id.cluster_uuid[0]=7;id.group=102012;id.generation=102013;id.node_id=3;id.local_incarnation=1;
 c.log=rdl_create(argv[1],&id);assert(c.log);
 append(&c,1,1,"OP_PARWAL",body,"01ff");
 assert(!raft_proposal_committed(&c,1,"OP_PARWAL",body,"01ff"));
 assert(!rdl_commit(c.log,1));
 assert(raft_proposal_committed(&c,1,"OP_PARWAL",body,"01ff"));
 assert(!raft_proposal_committed(&c,1,"OP_PARWAL",body,"01fe"));
 assert(!raft_proposal_committed(&c,1,"OP_PARWAL",body,NULL));
 assert(!raft_proposal_committed(&c,1,"OP_OTHER",body,"01ff"));
 append(&c,2,1,"OP_NODE_STATUS","{\"node_id\":49}",NULL);
 assert(!raft_proposal_committed(&c,2,"OP_NODE_STATUS","{\"node_id\":49}",NULL));
 assert(!rdl_truncate(c.log,1));append(&c,2,2,"OP_NODE_STATUS","{\"node_id\":51}",NULL);assert(!rdl_commit(c.log,2));
 assert(!raft_proposal_committed(&c,2,"OP_NODE_STATUS","{\"node_id\":49}",NULL));
 rdl_close(c.log);c.log=rdl_open(argv[1],&id,2);assert(c.log);
 assert(raft_proposal_committed(&c,1,"OP_PARWAL",body,"01ff"));
 assert(raft_proposal_committed(&c,2,"OP_NODE_STATUS","{\"node_id\":51}",NULL));
 assert(!raft_proposal_committed(&c,2,"OP_NODE_STATUS","{\"node_id\":51}","01ff"));
 {
  int64 indexes[2]={3,4};
  char *bodies[2]={"{\"partition_lsn\":2,\"orig_lsn\":\"0/1\",\"rmid\":1,\"info\":0,\"flags\":1,\"gxid\":0,\"nbytes\":0}","{\"partition_lsn\":3,\"orig_lsn\":\"0/1\",\"rmid\":1,\"info\":0,\"flags\":1,\"gxid\":0,\"nbytes\":2}"};
  char *hexes[2]={"","1234"};
  append(&c,3,2,"OP_PARWAL",bodies[0],hexes[0]);append(&c,4,2,"OP_PARWAL",bodies[1],hexes[1]);
  assert(!rdl_commit(c.log,3));
  assert(raft_proposal_committed(&c,3,"OP_PARWAL",bodies[0],""));
  assert(!raft_proposal_committed(&c,3,"OP_PARWAL",bodies[0],NULL));
  assert(raft_batch_proposals_committed(&c,2,indexes,bodies,hexes)==1);
  assert(!rdl_truncate(c.log,3));append(&c,4,3,"OP_PARWAL",bodies[1],"ffff");assert(!rdl_commit(c.log,4));
  assert(raft_batch_proposals_committed(&c,2,indexes,bodies,hexes)==1);
  hexes[1]="ffff";assert(raft_batch_proposals_committed(&c,2,indexes,bodies,hexes)==2);
  rdl_close(c.log);c.log=rdl_open(argv[1],&id,4);assert(c.log);
  assert(raft_batch_proposals_committed(&c,2,indexes,bodies,hexes)==2);
 }
 {
  int64 idx[3]={0};bool fallback=false;
  char *bodies[3]={"{\"partition_lsn\":1,\"orig_lsn\":\"0/1\",\"rmid\":1,\"info\":0,\"flags\":1,\"gxid\":0,\"nbytes\":2}","{\"partition_lsn\":2,\"orig_lsn\":\"0/1\",\"rmid\":1,\"info\":0,\"flags\":1,\"gxid\":0,\"nbytes\":0}","{\"partition_lsn\":3,\"orig_lsn\":\"0/1\",\"rmid\":1,\"info\":0,\"flags\":1,\"gxid\":0,\"nbytes\":2}"};
  char *hexes[3]={"01ff","","ffff"};
  assert(raft_existing_batch(&c,3,bodies,hexes,idx,3,&fallback)==3);
  assert(idx[0]==1&&idx[1]==3&&idx[2]==4&&fallback&&c.physical==3&&!c.fenced&&!locked&&!c.handles);
  c.physical_failure=1;assert(raft_existing_batch(&c,3,bodies,hexes,idx,3,&fallback)==-1&&c.fenced==1&&!locked&&!c.handles);c.physical_failure=0;
  /* An identical retry alias retains the first position; it cannot turn an
   * old-term/gapped sequence into a current-term contiguous wire batch. */
  append(&c,5,3,"OP_PARWAL",bodies[2],hexes[2]);
  assert(raft_existing_batch(&c,3,bodies,hexes,idx,3,&fallback)==3&&idx[2]==4&&fallback);
  char *next[2]={"{\"partition_lsn\":3,\"orig_lsn\":\"0/1\",\"rmid\":1,\"info\":0,\"flags\":1,\"gxid\":0,\"nbytes\":2}","{\"partition_lsn\":4,\"orig_lsn\":\"0/1\",\"rmid\":1,\"info\":0,\"flags\":1,\"gxid\":0,\"nbytes\":0}"};char *nh[2]={"ffff",""};
  assert(raft_existing_batch(&c,2,next,nh,idx,3,&fallback)==1&&idx[0]==4&&idx[1]==0&&!fallback);
  append(&c,6,3,"OP_PARWAL","{\"partition_lsn\":5,\"orig_lsn\":\"0/1\",\"rmid\":1,\"info\":0,\"flags\":1,\"gxid\":0,\"nbytes\":0}","");
  assert(raft_existing_batch(&c,2,next,nh,idx,3,&fallback)==-1&&c.fenced==2&&!locked&&!c.handles);
 }
 assert(!c.handles);rdl_close(c.log);c.log=NULL;
 assert(!raft_proposal_committed(&c,1,"OP_PARWAL",body,"01ff"));return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),str(root/'src/raft_durable_log.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case'),str(p/'journal')],check=True)
 print('PASS exact original command/physical bytes, uncommitted rejection, legitimate replacement rejection and reopen; real RDL, PG boundaries stubbed')
