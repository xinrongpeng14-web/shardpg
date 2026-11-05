"""Production committed-reader callback, with PG tuple/file boundaries stubbed.
A writer filter reduces SQL materialization without skipping prefix/hex checks.
This is a component test, not evidence of cluster durability.
"""
from pathlib import Path
import re,subprocess,tempfile
s=(Path(__file__).resolve().parents[1]/'src/raft_consensus.c').read_text()
parts=[]
for name in ('entry_int_field','entry_partition_lsn','data_entry_size_matches_hex','committed_data_writer','committed_data_entry'):
 m=re.search(r'static (?:bool|int|int64)\s+'+name+r'\([^;]*?\)\s*\{.*?\n\}',s,re.S);assert m,name;parts.append(m.group())
code=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <ctype.h>
#include <errno.h>
#include <setjmp.h>
typedef int64_t int64;typedef uint64_t uint64;typedef uintptr_t Datum;
typedef struct{char op_type[32],payload[768];} RaftLogEntry;
typedef struct { int64 from,upto,previous;void*desc,*store;bool with_descriptor;int64 writer;} CommittedDataRead;
#define RAFT_OP_PARWAL "OP_PARWAL"
#define CHECK_FOR_INTERRUPTS() ((void)0)
#define pfree free
#define Int64GetDatum(v) ((Datum)(v))
#define Int32GetDatum(v) ((Datum)(v))
#define CStringGetTextDatum(v) ((Datum)strdup(v))
#define CStringGetDatum(v) ((Datum)(v))
#define DatumGetPointer(v) ((void*)(v))
#define DirectFunctionCall1(f,v) ((Datum)strdup((const char*)(v)))
static jmp_buf err;
#define ereport(...) longjmp(err,1)
static const char*input_hex;static RaftLogEntry input;
static bool raft_journal_decode(uint64 i,uint64 t,const void*b,size_t n,RaftLogEntry*e,char**h){(void)i;(void)t;(void)b;(void)n;*e=input;*h=strdup(input_hex);return true;}
static unsigned rows;static int64 returned;
static void tuplestore_putvalues(void*s,void*d,Datum*v,bool*n){(void)s;(void)d;(void)n;rows++;returned=v[0];}
'''+ '\n'.join(parts)+r'''
static void entry(CommittedDataRead*r,int64 plsn,int64 writer,const char*hex,int size){
 strcpy(input.op_type,RAFT_OP_PARWAL);snprintf(input.payload,sizeof(input.payload),"{\"partition_lsn\":%lld,\"info\":16,\"flags\":2,\"gxid\":%lld,\"nbytes\":%d}",(long long)plsn,(long long)writer,size);input_hex=hex;
 committed_data_entry(r,1,1,NULL,0);
}
int main(void){
 int64 writer=-1;
 assert(committed_data_writer("{\"gxid\":9223372036854775807}",&writer)&&writer==INT64_MAX);
 assert(committed_data_writer("{\"gxid\":0,\"flags\":8}",&writer)&&writer==0);
 const char*bad[]={"{}","{\"gxid\":-1}","{\"gxid\":9223372036854775808}","{\"gxid\":1.0}","{\"gxid\":1e2}","{\"gxid\":\"1\"}","{\"gxid\":1,\"gxid\":2}","{\"gxid\":+1}"};
 for(unsigned i=0;i<sizeof(bad)/sizeof(*bad);i++)assert(!committed_data_writer(bad[i],&writer));
 CommittedDataRead r={0,5,0,NULL,NULL,true,123};
 entry(&r,1,456,"1234",2);assert(!rows&&r.previous==1);
 entry(&r,2,123,"12ab",2);assert(rows==1&&returned==2&&r.previous==2);
 entry(&r,3,0,"",0);assert(rows==1&&r.previous==3);
 /* A corrupt foreign writer is still a corrupt prefix, never filtered out. */
 if(!setjmp(err)){entry(&r,4,456,"xx",1);assert(!"invalid foreign hex accepted");}
 assert(rows==1&&r.previous==3);
 if(!setjmp(err)){entry(&r,5,456,"12",1);assert(!"gap accepted");}
 assert(rows==1&&r.previous==3);
 entry(&r,4,456,"12",1);entry(&r,5,123,"34",1);assert(rows==2&&returned==5);
 r=(CommittedDataRead){0,1,0,NULL,NULL,true,0};entry(&r,1,456,"12",1);assert(rows==3);
 puts("PASS production writer filter preserves complete prefix validation, exact writer, descriptor byte-size checks and rejection of malformed foreign records. PG/file shims only.");
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-D_GNU_SOURCE','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
