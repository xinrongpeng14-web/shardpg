"""Production SQL batch dispatcher, instrumented PG/inner boundaries.

Verify request-local prefix proofs, lock scope, partial rejection and final
identity admission. This is not a journal durability or quorum test.
"""
from pathlib import Path
import re
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = (root/'src/raft_consensus.c').read_text()
body = re.search(r'Datum\npg_raft_append_entries_batch\([^)]*\)\n\{.*?\n\}', source, re.S).group()
code = r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
typedef int64_t int64;
typedef uintptr_t Datum;
typedef int64_t TimestampTz;
typedef int LOCKTAG;
typedef struct {int unused;} RaftGroupCtx;
typedef struct {Datum *values; bool *nulls; int n;} ArrayType;
#define PG_FUNCTION_ARGS void
#define PG_GETARG_INT64(n) args[n]
#define PG_GETARG_INT32(n) ((int)args[n])
#define PG_GETARG_ARRAYTYPE_P(n) arrays[n]
#define PG_RETURN_TEXT_P(p) return (Datum)(p)
#define RAFT_OP_PARWAL "OP_PARWAL"
#define INT8OID 20
#define TEXTOID 25
#define FLOAT8PASSBYVAL 1
#define TYPALIGN_DOUBLE 8
#define TYPALIGN_INT 4
#define ERROR 1
#define LOG 0
#define ereport(level,msg) abort()
#define pfree free
#define DatumGetInt64(d) ((int64)(d))
#define TextDatumGetCString(d) strdup((char *)(d))
#define PG_TRY() do {
#define PG_FINALLY() } while(0); do {
#define PG_END_TRY() } while(0)
static int64 args[10];
static ArrayType *arrays[10];
static void *RaftGroups=(void *)1;
static bool pg_raft_raft_enabled=true;
static int locked, acquires, releases, identity_calls, calls, reject_at, retire_at;
static bool proofs[129];
static int batch_mode=-1;
static char result[64];
static char *cstring_to_text(const char *p){strcpy(result,p);return result;}
static TimestampTz GetCurrentTimestamp(void){static int64 t;return ++t;}
static bool raft_peer_allowed(int n){return n==49;}
static void raft_rpc_bound_lock_wait(void){}
static void parse_peers(void){}
static bool raft_group_ensure(int64 g,void*p,int n,RaftGroupCtx*c,bool h){(void)p;(void)n;(void)c;return h&&g==102013;}
static bool group_resolve_membership(RaftGroupCtx*c){(void)c;return true;}
static void deconstruct_array(ArrayType*a,int oid,int size,bool pass,int align,Datum**v,bool**nulls,int*n){(void)oid;(void)size;(void)pass;(void)align;*v=a->values;*nulls=a->nulls;*n=a->n;}
static LOCKTAG raft_transition_lock(RaftGroupCtx*c){(void)c;return 1;}
static void raft_transition_acquire(LOCKTAG*t){assert(*t==1&&!locked);locked=1;acquires++;}
static void raft_transition_release(LOCKTAG*t){assert(*t==1&&locked);locked=0;releases++;}
static bool refresh_control_genesis(void){assert(locked);return ++identity_calls!=retire_at;}
static void elog(int level,const char *fmt,...){(void)level;(void)fmt;}
static bool handle_append_entries_inner(RaftGroupCtx*c,int64 term,int leader,int64 prev,int64 pt,int64 commit,int64 idx,int64 et,const char*op,const char*pl,const char*hex,int64*out,int*ok,bool proof){
 (void)c;assert(locked&&term==58&&leader==49&&pt==58);
 proofs[calls]=proof;calls++;*out=58;*ok=(calls!=reject_at);
 if(idx){assert(idx==prev+1&&et==58&&commit==101);assert(!strcmp(op,RAFT_OP_PARWAL)&&!strcmp(pl,"payload")&&!strcmp(hex,"00"));}
 else {assert(prev==103&&commit==101&&!op&&!pl&&!hex);}
 return true;
}
static int append_data_batch_locked(RaftGroupCtx*c,int64 t,int leader,int64 prev,int64 pt,int64 et,int n,Datum*i,Datum*p,Datum*h,bool*ni,bool*np,bool*nh,int64*out){
 (void)c;(void)t;(void)leader;(void)prev;(void)pt;(void)et;(void)n;(void)i;(void)p;(void)h;(void)ni;(void)np;(void)nh;
 assert(locked);if(batch_mode>=0)*out=58;return batch_mode;
}
''' + body + r'''
static void reset(void){locked=acquires=releases=identity_calls=calls=reject_at=retire_at=0;batch_mode=-1;memset(proofs,0,sizeof(proofs));}
int main(void){
 Datum idx[]={101,102,103}, pl[]={(Datum)"payload",(Datum)"payload",(Datum)"payload"}, hex[]={(Datum)"00",(Datum)"00",(Datum)"00"};
 bool nil[]={false,false,false};ArrayType a={idx,nil,3},b={pl,nil,3},c={hex,nil,3};
 args[0]=58;args[1]=49;args[2]=100;args[3]=58;args[4]=101;args[5]=102013;args[7]=58;arrays[6]=&a;arrays[8]=&b;arrays[9]=&c;
 reset();pg_raft_append_entries_batch();assert(!strcmp(result,"58 1")&&calls==4&&!proofs[0]&&proofs[1]&&proofs[2]&&proofs[3]);assert(acquires==1&&releases==1&&!locked&&identity_calls==2);
 reset();reject_at=2;pg_raft_append_entries_batch();assert(!strcmp(result,"58 0")&&calls==2&&identity_calls==1&&!locked);
 reset();nil[2]=true;pg_raft_append_entries_batch();assert(!strcmp(result,"58 0")&&calls==2&&!locked);nil[2]=false;
 reset();retire_at=2;pg_raft_append_entries_batch();assert(!strcmp(result,"58 0")&&calls==3&&!locked);
 reset();retire_at=1;pg_raft_append_entries_batch();assert(!strcmp(result,"0 0")&&calls==0&&!locked);
 reset();pg_raft_append_entries_batch();assert(!strcmp(result,"58 1")&&!proofs[0]);
 reset();batch_mode=1;pg_raft_append_entries_batch();assert(!strcmp(result,"58 1")&&calls==1&&proofs[0]&&identity_calls==2&&!locked);
 reset();batch_mode=0;pg_raft_append_entries_batch();assert(!strcmp(result,"58 0")&&!calls&&identity_calls==1&&!locked);
 reset();batch_mode=1;retire_at=2;pg_raft_append_entries_batch();assert(!strcmp(result,"58 0")&&!calls&&!locked);
 puts("PASS production batch lock scope, first-prefix revalidation on retry, partial rejection, final identity rejection; PG/inner shims only");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p = Path(d)
    (p/'case.c').write_text(code)
    subprocess.run(['cc', '-D_GNU_SOURCE', '-std=c11', '-Wall', '-Wextra', str(p/'case.c'), '-o', str(p/'case')], check=True)
    subprocess.run([str(p/'case')], check=True)
