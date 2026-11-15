"""Production handover lookup on real RDL: durable/pending epoch and fileset identity, no network claim."""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1];s=(root/'src/raft_consensus.c').read_text()
def extract(name,ret):
 m=re.search(r'static '+ret+r'\s+'+name+r'\([^)]*\)\s*\{.*?\n\}',s,re.S);assert m,name;return m.group(0)
from descriptor_fixture import include_descriptor_parser
extract = include_descriptor_parser(extract, s)
c=r'''
#include "raft_durable_log.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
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
#define PARTWAL_FLAG_DATA 1
#define palloc malloc
#define pfree free
#define CHECK_FOR_INTERRUPTS() ((void)0)
typedef struct {int64 index,term;char op_type[32],payload[768];} RaftLogEntry;
'''
c+='\n'+re.search(r'typedef struct RaftHandoverScan\s*\{.*?\} RaftHandoverScan;',s,re.S).group(0)
for name,ret in [('data_entry_size_matches_hex','bool'),('raft_journal_get32','uint32'),('raft_journal_decode','bool'),('entry_int_field','int'),('entry_record_flags','int'),('entry_record_info','int'),('data_handover_visit','int'),('data_handover_lookup','int')]:c+='\n'+extract(name,ret)
c+=r'''
static void put32(unsigned char*p,uint32 x){for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
static void append(RaftDurableLog*l,uint64 i,uint64 t,const char*op,const char*body,const char*hex){
 unsigned char b[2048]={0};size_t a=strlen(op),n=strlen(body),h=strlen(hex);memcpy(b,"RLE1",4);put32(b+4,a);put32(b+8,n);put32(b+12,h);memcpy(b+16,op,a);memcpy(b+16+a,body,n);memcpy(b+16+a+n,hex,h);assert(!rdl_append(l,i,t,b,16+a+n+h));
}
int main(int argc,char**argv){
 assert(argc==2);RdlIdentity id={.group=42,.generation=43,.node_id=7,.local_incarnation=1};id.cluster_uuid[0]=9;
 RaftDurableLog*l=rdl_create(argv[1],&id);assert(l);
 const char*epoch="local epoch7",*body="{\"partition_lsn\":1,\"orig_lsn\":\"0/1\",\"rmid\":1,\"flags\":4,\"info\":1,\"gxid\":0,\"nbytes\":2}";
 assert(data_handover_lookup(l,7,epoch,"aabb")==-2);
 append(l,1,7,"OP_NOOP",epoch,"");assert(data_handover_lookup(l,7,epoch,"aabb")==-2);assert(!rdl_commit(l,1));
 assert(data_handover_lookup(l,7,epoch,"aabb")==0);
 append(l,2,7,"OP_PARWAL",body,"aabb");assert(data_handover_lookup(l,7,epoch,"aabb")==-1);
 assert(!rdl_commit(l,2));assert(data_handover_lookup(l,7,epoch,"aabb")==1);
 assert(data_handover_lookup(l,7,"foreign identity","aabb")==-2);
 assert(data_handover_lookup(l,8,"new epoch","aabb")==-2);
 assert(!rdl_checkpoint(l));rdl_close(l);l=rdl_open(argv[1],&id,2);assert(l);assert(data_handover_lookup(l,7,epoch,"aabb")==1);
 /* A later differing FILESET, even pending, must supersede the old match. */
 append(l,3,7,"OP_PARWAL",body,"bbcc");assert(data_handover_lookup(l,7,epoch,"aabb")==-1);
 assert(!rdl_commit(l,3));assert(data_handover_lookup(l,7,epoch,"aabb")==0);assert(data_handover_lookup(l,7,epoch,"bbcc")==1);
 /* Other commands retain an exact already committed fileset only once their
  * pending tail is resolved. Captured but unmaterialized bytes also block. */
 append(l,4,7,"OP_PARWAL","{\"partition_lsn\":2,\"orig_lsn\":\"0/1\",\"rmid\":1,\"flags\":4,\"info\":2,\"gxid\":0,\"nbytes\":2}","aaaa");assert(data_handover_lookup(l,7,epoch,"bbcc")==-1);
 assert(!rdl_truncate(l,3));assert(data_handover_lookup(l,7,epoch,"bbcc")==1);
 assert(!rdl_stage_ingress(l,10,7,"opaque pending",14));assert(data_handover_lookup(l,7,epoch,"bbcc")==-1);assert(!rdl_resolve_ingress(l,10,7));
 append(l,4,8,"OP_NOOP","new epoch","");assert(!rdl_commit(l,4));assert(data_handover_lookup(l,8,"new epoch","bbcc")==0);
 append(l,5,8,"OP_PARWAL",body,"bbcc");assert(!rdl_commit(l,5));assert(data_handover_lookup(l,8,"new epoch","bbcc")==1);
 rdl_close(l);puts("PASS production handover lookup with real RDL: commit/pending, exact bytes, last fileset, term/identity, checkpoint/reopen, truncation and captured ingress. No network or power-loss claim.");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),str(root/'src/raft_durable_log.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case'),str(p/'journal')],check=True)
