"""Actual routing-report lookup/confirmation over independent RDL; no network or business claim."""
from pathlib import Path
import re, subprocess, tempfile
root=Path(__file__).resolve().parents[1]/'pg-raft-src';s=(root/'src/raft_consensus.c').read_text()
def extract(name,ret):
 m=re.search(r'static '+ret+r'\s+'+name+r'\([^)]*\)\s*\{.*?\n\}',s,re.S);assert m,name;return m.group(0)
c=r'''
#include "raft_durable_log.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <ctype.h>
typedef uint32_t uint32;typedef uint64_t uint64;typedef int64_t int64;
#define PG_INT64_MAX INT64_MAX
#define RAFT_CONTROL_GROUP 0
#define RAFT_JOURNAL_ENTRY_HEADER 16
#define RAFT_OP_LEN 32
#define RAFT_PAYLOAD_MAX 768
#define RAFT_OP_PARWAL "OP_PARWAL"
#define PG_RAFT_OP_PARTITION_PRIMARY "OP_PARTITION_PRIMARY"
#define PG_RAFT_OP_PARTITION_PRIMARY_BATCH "OP_PARTITION_PRIMARY_BATCH"
#define PG_RAFT_OP_PARTITION_SECONDARIES "OP_PARTITION_SECONDARIES"
#define PG_RAFT_OP_TABLE_ACTIVATE "OP_TABLE_ACTIVATE"
#define palloc malloc
typedef struct {int64 index,term;char op_type[32],payload[768];} RaftLogEntry;
typedef struct {int64 group_id;} RaftGroupCtx;
typedef struct {RaftDurableLog *journal;} RaftJournalGuard;
static RaftDurableLog *logdata;static int fences;
static bool raft_journal_open(RaftGroupCtx *c,RaftJournalGuard *g){assert(!c->group_id);g->journal=logdata;return logdata!=NULL;}
static void raft_journal_close(RaftJournalGuard *g){(void)g;}
static void raft_hardstate_fail(RaftGroupCtx *c){(void)c;fences++;}
''' + extract('data_entry_size_matches_hex','bool')+'\n'+extract('raft_journal_get32','uint32')+'\n'+extract('raft_journal_decode','bool')+'\n'+extract('raft_routing_report_operation','bool')+'\n'+re.search(r'typedef struct RaftRoutingReportScan\s*\{.*?\} RaftRoutingReportScan;',s,re.S).group(0)+'\n'+extract('raft_routing_report_visit','int')+'\n'+extract('raft_routing_report_lookup','int')+'\n'+extract('raft_routing_report_committed','bool')+r'''
static void put32(unsigned char *p,uint32 x){for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
static void append(uint64 i,uint64 t,const char *op,const char *body){
 unsigned char r[1024]={0};size_t a=strlen(op),b=strlen(body);memcpy(r,"RLE1",4);put32(r+4,a);put32(r+8,b);memcpy(r+16,op,a);memcpy(r+16+a,body,b);assert(!rdl_append(logdata,i,t,r,16+a+b));
}
int main(int argc,char **argv){
 RdlIdentity id={0};RaftGroupCtx c={0};int64 found;bool committed;uint64 last;
 const char *op=PG_RAFT_OP_PARTITION_PRIMARY_BATCH,*body="{\"pp\":[[102010,2,13,2,[]]]}";
 assert(argc==2);id.cluster_uuid[0]=9;id.generation=1;logdata=rdl_create(argv[1],&id);assert(logdata);
 assert(raft_routing_report_lookup(&c,op,body,&found,&committed)==0);
 append(1,1,op,body);
 for(int i=0;i<10;i++)assert(raft_routing_report_lookup(&c,op,body,&found,&committed)==1&&found==1&&!committed);
 assert(!rdl_last_index(logdata,&last)&&last==1);
 assert(!raft_routing_report_committed(&c,1,op,body));
 assert(!rdl_truncate(logdata,0));append(1,2,op,"different report");assert(!rdl_commit(logdata,1));
 assert(!raft_routing_report_committed(&c,1,op,body)); /* same index now committed by another term */
 assert(raft_routing_report_lookup(&c,op,body,&found,&committed)==0);
 append(2,2,op,body);assert(!rdl_commit(logdata,2));rdl_close(logdata);logdata=rdl_open(argv[1],&id,2);assert(logdata);
 assert(raft_routing_report_lookup(&c,op,body,&found,&committed)==1&&found==2&&committed);
 assert(raft_routing_report_committed(&c,2,op,body));assert(!fences);
 const char *route="{\"partition_id\":102012,\"config_generation\":102013,\"config_index\":198,\"primary_term\":37,\"secondary_nodes\":[49]}";
 assert(raft_routing_report_operation(PG_RAFT_OP_PARTITION_SECONDARIES,route));
 assert(!raft_routing_report_operation(PG_RAFT_OP_PARTITION_SECONDARIES,"{}"));
 append(3,2,PG_RAFT_OP_PARTITION_SECONDARIES,route);
 assert(raft_routing_report_lookup(&c,PG_RAFT_OP_PARTITION_SECONDARIES,route,&found,&committed)==1&&found==3&&!committed);
 assert(!rdl_commit(logdata,3));rdl_close(logdata);logdata=rdl_open(argv[1],&id,3);assert(logdata);
 assert(raft_routing_report_lookup(&c,PG_RAFT_OP_PARTITION_SECONDARIES,route,&found,&committed)==1&&found==3&&committed);
 assert(raft_routing_report_committed(&c,3,PG_RAFT_OP_PARTITION_SECONDARIES,route));
 const char *activation="{\"operation_id\":\"11111111-2222-3333-4444-555555555555\"}";
 append(4,3,PG_RAFT_OP_TABLE_ACTIVATE,activation);
 assert(raft_routing_report_lookup(&c,PG_RAFT_OP_TABLE_ACTIVATE,activation,&found,&committed)==1&&found==4&&!committed);
 assert(!rdl_truncate(logdata,3));append(4,4,PG_RAFT_OP_TABLE_ACTIVATE,"different activation");assert(!rdl_commit(logdata,4));
 assert(!raft_routing_report_committed(&c,4,PG_RAFT_OP_TABLE_ACTIVATE,activation));
 append(5,4,PG_RAFT_OP_TABLE_ACTIVATE,activation);assert(!rdl_commit(logdata,5));
 rdl_close(logdata);logdata=rdl_open(argv[1],&id,5);assert(logdata);
 assert(raft_routing_report_lookup(&c,PG_RAFT_OP_TABLE_ACTIVATE,activation,&found,&committed)==1&&found==5&&committed);
 c.group_id=102010;assert(raft_routing_report_lookup(&c,op,body,&found,&committed)<0);
 c.group_id=0;assert(raft_routing_report_lookup(&c,"OP_PARWAL",body,&found,&committed)<0);
 rdl_close(logdata);return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),str(root/'src/raft_durable_log.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case'),str(p/'journal')],check=True)
 print('PASS production routing report lookup: pending retry, committed retry, restart, legitimate truncation and reused-index rejection; real RDL, no network claim')
