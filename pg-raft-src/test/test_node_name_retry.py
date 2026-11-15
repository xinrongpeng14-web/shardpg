"""Actual exact-command lookup over reopened RDL; not a network test."""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1];s=(root/'src/raft_consensus.c').read_text()
def extract(name,ret):
 m=re.search(r'static '+ret+r'\s+'+name+r'\([^)]*\)\s*\{.*?\n\}',s,re.S);assert m,name;return m.group()+'\n'
from descriptor_fixture import include_descriptor_parser
extract = include_descriptor_parser(extract, s)
c=r'''
#include "raft_durable_log.h"
#include <assert.h>
#include <stdint.h>
#include <stdbool.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <errno.h>
#include <ctype.h>
typedef uint32_t uint32;typedef uint64_t uint64;typedef int64_t int64;
#define PG_INT64_MAX INT64_MAX
#define RAFT_JOURNAL_ENTRY_HEADER 16
#define RAFT_OP_LEN 32
#define RAFT_PAYLOAD_MAX 768
#define RAFT_OP_PARWAL "OP_PARWAL"
#define PG_RAFT_OP_PARTITION_PRIMARY "OP_PARTITION_PRIMARY"
#define PG_RAFT_OP_PARTITION_PRIMARY_BATCH "OP_PARTITION_PRIMARY_BATCH"
#define PG_RAFT_OP_TABLE_ACTIVATE "OP_TABLE_ACTIVATE"
#define PG_RAFT_OP_PARTITION_SECONDARIES "OP_PARTITION_SECONDARIES"
#define PG_RAFT_OP_NODE_STATUS "OP_NODE_STATUS"
#define RAFT_CONTROL_GROUP 0
#define palloc(n) malloc(n)
typedef struct {int64 index,term;char op_type[32],payload[768];} RaftLogEntry;
typedef struct {int64 group_id;const char *path;RdlIdentity id;int failed;} RaftGroupCtx;
typedef struct {RaftDurableLog *journal;} RaftJournalGuard;
static bool raft_journal_open(RaftGroupCtx *c,RaftJournalGuard *g){g->journal=rdl_open(c->path,&c->id,0);return g->journal!=NULL;}
static void raft_journal_close(RaftJournalGuard *g){rdl_close(g->journal);}
static void raft_hardstate_fail(RaftGroupCtx *c){c->failed=1;}
'''
for name,ret in [('data_entry_size_matches_hex','bool'),('raft_journal_get32','uint32'),('raft_journal_decode','bool'),('raft_routing_report_operation','bool')]:c+=extract(name,ret)
c+=re.search(r'typedef struct RaftRoutingReportScan\s*\{.*?\} RaftRoutingReportScan;',s,re.S).group()+'\n'
for name,ret in [('raft_routing_report_visit','int'),('raft_routing_report_lookup','int'),('raft_routing_report_committed','bool')]:c+=extract(name,ret)
c+=r'''
static void put32(unsigned char *p,uint32 x){for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
static void append(RaftDurableLog *j,uint64 i,const char *payload){
 unsigned char bytes[1024]={0};size_t n=strlen(payload),op=strlen(PG_RAFT_OP_NODE_STATUS);
 memcpy(bytes,"RLE1",4);put32(bytes+4,op);put32(bytes+8,n);memcpy(bytes+16,PG_RAFT_OP_NODE_STATUS,op);memcpy(bytes+16+op,payload,n);
 assert(!rdl_append(j,i,1,bytes,16+op+n));
}
int main(int argc,char **argv){
 assert(argc==2);RaftGroupCtx c={.path=argv[1]};c.id.cluster_uuid[0]=1;c.id.generation=1;
 const char *a="{\"node_id\":47,\"display_name\":\"A\"}";
 const char *b="{\"node_id\":47,\"display_name\":\"B\",\"name_request\":\"request-b\"}";
 const char *a2="{\"node_id\":47,\"display_name\":\"A\",\"name_request\":\"request-a2\"}";
 int64 idx;bool committed;RaftDurableLog *j=rdl_create(c.path,&c.id);assert(j);
 append(j,1,a);assert(!rdl_commit(j,1));append(j,2,b);rdl_close(j);
 assert(!raft_routing_report_operation(PG_RAFT_OP_NODE_STATUS,"{\"node_id\":47,\"status\":\"active\"}"));
 assert(raft_routing_report_lookup(&c,PG_RAFT_OP_NODE_STATUS,a,&idx,&committed)==1&&idx==1&&committed);
 assert(raft_routing_report_committed(&c,1,PG_RAFT_OP_NODE_STATUS,a));
 assert(!raft_routing_report_committed(&c,2,PG_RAFT_OP_NODE_STATUS,b));
 assert(raft_routing_report_lookup(&c,PG_RAFT_OP_NODE_STATUS,b,&idx,&committed)==1&&idx==2&&!committed);
 assert(raft_routing_report_lookup(&c,PG_RAFT_OP_NODE_STATUS,a2,&idx,&committed)==0);
 j=rdl_open(c.path,&c.id,1);assert(j);assert(!rdl_truncate(j,1));append(j,2,a2);assert(!rdl_commit(j,2));rdl_close(j);
 assert(raft_routing_report_lookup(&c,PG_RAFT_OP_NODE_STATUS,b,&idx,&committed)==0);
 assert(raft_routing_report_lookup(&c,PG_RAFT_OP_NODE_STATUS,a2,&idx,&committed)==1&&idx==2&&committed);
 assert(!raft_routing_report_committed(&c,2,PG_RAFT_OP_NODE_STATUS,b));
 assert(raft_routing_report_lookup(&c,PG_RAFT_OP_NODE_STATUS,a,&idx,&committed)==1&&idx==1&&committed);
 assert(!c.failed);puts("PASS original committed/pending name retry, versioned A-B-A, legal suffix replacement, exact post-wait check, ordinary liveness excluded");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'test.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'test.c'),str(root/'src/raft_durable_log.c'),'-o',str(p/'test')],check=True)
 subprocess.run([str(p/'test'),str(p/'journal')],check=True)
