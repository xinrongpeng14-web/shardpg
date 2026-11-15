"""Production committed-reader callback, with PG tuple/file boundaries stubbed.
Writer and prepare-candidate filters skip unrelated SQL materialization while
preserving prefix/hex checks and existing in-range descriptor JSON parsing.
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
typedef struct { int64 from,upto,previous;void*desc,*store;bool with_descriptor;int64 writer;bool prepare_candidates;} CommittedDataRead;
#define RAFT_OP_PARWAL "OP_PARWAL"
#define CHECK_FOR_INTERRUPTS() ((void)0)
#define pfree free
#define Int64GetDatum(v) ((Datum)(v))
#define Int32GetDatum(v) ((Datum)(v))
#define CStringGetTextDatum(v) ((Datum)strdup(v))
#define CStringGetDatum(v) ((Datum)(v))
#define DatumGetPointer(v) ((void*)(v))
static jmp_buf err;
#define ereport(...) longjmp(err,1)
/* Instrument the PostgreSQL JSON boundary; this fixture deliberately rejects
 * malformed JSON and verifies the production callback invokes it even for
 * in-range records excluded by the new output filter. */
static Datum fake_jsonb(Datum v){
 const char *s=(const char*)v;size_t n=strlen(s);
 if(!n || s[0]!='{' || s[n-1]!='}')longjmp(err,1);
 return (Datum)strdup(s);
}
#define DirectFunctionCall1(f,v) fake_jsonb(v)
static const char*input_hex;static RaftLogEntry input;
static bool raft_journal_decode(uint64 i,uint64 t,const void*b,size_t n,RaftLogEntry*e,char**h){(void)i;(void)t;(void)b;(void)n;*e=input;*h=strdup(input_hex);return true;}
static unsigned rows;static int64 returned;
static void tuplestore_putvalues(void*s,void*d,Datum*v,bool*n){(void)s;(void)d;(void)n;rows++;returned=v[0];}
'''+ '\n'.join(parts)+r'''
static void entry_kind(CommittedDataRead*r,int64 plsn,int64 writer,const char*hex,int size,int info,int flags){
 strcpy(input.op_type,RAFT_OP_PARWAL);snprintf(input.payload,sizeof(input.payload),"{\"partition_lsn\":%lld,\"info\":%d,\"flags\":%d,\"gxid\":%lld,\"nbytes\":%d}",(long long)plsn,info,flags,(long long)writer,size);input_hex=hex;
 committed_data_entry(r,1,1,NULL,0);
}
static void entry(CommittedDataRead*r,int64 plsn,int64 writer,const char*hex,int size){entry_kind(r,plsn,writer,hex,size,16,2);}
int main(void){
 int64 writer=-1;
 assert(committed_data_writer("{\"gxid\":9223372036854775807}",&writer)&&writer==INT64_MAX);
 assert(committed_data_writer("{\"gxid\":0,\"flags\":8}",&writer)&&writer==0);
 assert(committed_data_writer("{\"gxid\":-9223372036854775808}",&writer)&&writer==INT64_MIN);
 const char*bad[]={"{}","{\"gxid\":-9223372036854775809}","{\"gxid\":9223372036854775808}","{\"gxid\":1.0}","{\"gxid\":1e2}","{\"gxid\":\"1\"}","{\"gxid\":1,\"gxid\":2}","{\"gxid\":+1}"};
 for(unsigned i=0;i<sizeof(bad)/sizeof(*bad);i++)assert(!committed_data_writer(bad[i],&writer));
 CommittedDataRead r={0,5,0,NULL,NULL,true,123,false};
 entry(&r,1,456,"1234",2);assert(!rows&&r.previous==1);
 entry(&r,2,123,"12ab",2);assert(rows==1&&returned==2&&r.previous==2);
 entry(&r,3,0,"",0);assert(rows==1&&r.previous==3);
 /* A corrupt foreign writer is still a corrupt prefix, never filtered out. */
 if(!setjmp(err)){entry(&r,4,456,"xx",1);assert(!"invalid foreign hex accepted");}
 assert(rows==1&&r.previous==3);
 if(!setjmp(err)){entry(&r,5,456,"12",1);assert(!"gap accepted");}
 assert(rows==1&&r.previous==3);
 entry(&r,4,456,"12",1);entry(&r,5,123,"34",1);assert(rows==2&&returned==5);
 r=(CommittedDataRead){0,1,0,NULL,NULL,true,0,false};entry(&r,1,456,"12",1);assert(rows==3);
 /* Candidate filter behaves exactly like the SQL predicate, after checking
  * every unrelated descriptor and respecting the physical-position range. */
 r=(CommittedDataRead){1,7,0,NULL,NULL,true,0,true};
 entry_kind(&r,1,456,"aa",1,1,8);assert(rows==3); /* outside range */
 entry_kind(&r,2,456,"bb",1,1,8);assert(rows==4&&returned==2);
 entry_kind(&r,3,123,"cc",1,17,2);assert(rows==5&&returned==3); /* info mask */
 entry_kind(&r,4,456,"dd",1,0,1);assert(rows==5); /* ordinary data */
 entry_kind(&r,5,456,"ee",1,0,2);assert(rows==5); /* terminal marker */
 if(!setjmp(err)){entry_kind(&r,6,456,"xx",1,0,1);assert(!"invalid filtered hex accepted");}
 assert(rows==5&&r.previous==5);
 if(!setjmp(err)){entry_kind(&r,6,456,"ff",2,0,1);assert(!"filtered size mismatch accepted");}
 assert(rows==5&&r.previous==5);
 if(!setjmp(err)){entry_kind(&r,6,456,"ff",1,0,256);assert(!"filtered invalid flags accepted");}
 assert(rows==5&&r.previous==5);
 if(!setjmp(err)){entry_kind(&r,7,456,"ff",1,0,1);assert(!"filtered gap accepted");}
 assert(rows==5&&r.previous==5);
 entry_kind(&r,6,456,"ff",1,2,8);assert(rows==5); /* DTX non-PREPARE */
 entry_kind(&r,7,456,"00",1,16,2);assert(rows==6&&returned==7);
 /* All earlier per-field checks accept this truncated JSON: it has valid
  * fields and nbytes followed by a comma. JSON parsing must still reject it
  * even though ordinary DATA is not a prepare candidate. */
 r=(CommittedDataRead){0,1,0,NULL,NULL,true,0,true};
 strcpy(input.op_type,RAFT_OP_PARWAL);
 strcpy(input.payload,"{\"partition_lsn\":1,\"info\":0,\"flags\":1,\"gxid\":456,\"nbytes\":1,\"broken\":");
 input_hex="aa";
 if(!setjmp(err)){committed_data_entry(&r,1,1,NULL,0);assert(!"malformed filtered JSON accepted");}
 assert(rows==6);
 r=(CommittedDataRead){0,1,0,NULL,NULL,true,INT64_MIN,false};
 entry(&r,1,INT64_MIN,"00",1);assert(rows==7&&returned==1);
 puts("PASS production writer and prepare filters retain prefix validation, reject malformed unrelated records and return only matching candidates. PG/file shims only.");
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-D_GNU_SOURCE','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
