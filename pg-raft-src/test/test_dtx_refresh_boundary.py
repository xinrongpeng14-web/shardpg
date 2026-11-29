"""Production DTX refresh/decision dispatch with PG and network boundaries stubbed.
Background projection must not append/replicate a barrier or wait on PREPARE;
real decision selection must still establish its current-term barrier first.
"""
from pathlib import Path
import re,subprocess,tempfile
source=(Path(__file__).resolve().parents[1]/'src/raft_consensus.c').read_text()
functions=[]
for name,result in [('dtx_refresh_committed_index','static void'),('dtx_settle_captured_prefix','static void'),('dtx_decision_barrier','static void'),('pg_raft_dtx_refresh','Datum'),('pg_raft_dtx_refresh_required','Datum')]:
 m=re.search(result+r'\s+'+name+r'\([^)]*\)\s*\{.*?\n\}',source,re.S);assert m,name;functions.append(m.group())
code=r'''
#include <assert.h>
#include <setjmp.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <stdarg.h>
#include <string.h>
typedef uint64_t uint64;typedef int64_t int64;typedef int Datum;typedef unsigned Oid;
#define PG_FUNCTION_ARGS void
#define PG_GETARG_INT64(i) 42
#define PG_RETURN_BOOL(b) return (b)
#define PG_TRY() ((void)0)
#define PG_FINALLY() ((void)0)
#define PG_END_TRY() ((void)0)
#define SpinLockAcquire(p) assert(++*(p)==1)
#define SpinLockRelease(p) assert(--*(p)==0)
#define ERROR 1
#define elog(level,...) abort()
static jmp_buf error_jump;
#define ereport(level,...) longjmp(error_jump, 1)
#define pfree free
#define SPI_OK_SELECT 1
#define RDL_CAP_DTX_DRIVER 1
typedef struct{int mutex;int64 current_term;} Cons;
typedef struct{int64 group_id;Cons*cons;} RaftGroupCtx;
typedef struct{char*data;} StringInfoData;
static Cons cons={0,7};static bool in_txn_replication;
static int busy,leader=1,barriers,projected,claims,releases,order,required_claims,tail_confirmed,visible,tail_failure;
static bool ingress_checked,healthy=true;
static uint64 caps;
static int driver_projected;
static bool data_local_cleanup_capabilities(RaftGroupCtx*c,uint64*out){assert(c->group_id==42);*out=caps;return true;}
static bool raft_admission_healthy(RaftGroupCtx*c){assert(c->group_id==42);return healthy;}
static bool dtx_coord_ctx(int64 g,RaftGroupCtx*c,int64*oid,bool ingress){ingress_checked=ingress;assert(g==42);*c=(RaftGroupCtx){42,&cons};*oid=99;return leader;}
static bool replicate_try_claim(RaftGroupCtx*c){assert(c->group_id==42);claims++;return !busy;}
static void replicate_claim(RaftGroupCtx*c){assert(c->group_id==42);required_claims++;busy=0;}
static void replicate_release(RaftGroupCtx*c){assert(c->group_id==42&&!in_txn_replication);releases++;}
static int64 group_local_partition(RaftGroupCtx*c){assert(c->group_id==42);return 99;}
static int64 control_term_barrier(RaftGroupCtx*c,int64 t){assert(c->group_id==42&&t==7);barriers++;assert(order==0);order=1;return 5;}
static int64 data_local_flush_plsn(RaftGroupCtx*c){assert(c->group_id==42&&order==1);return 9;}
static void replicate_group_upto(RaftGroupCtx*c,int64 tail,Oid oid){assert(c->group_id==42&&tail==9&&oid==99&&order==1);if(tail_failure)longjmp(error_jump,1);tail_confirmed++;order=2;}
static void CommandCounterIncrement(void){visible++;}
static bool raft_persist_spi_begin(bool*owned){*owned=true;return true;}
static void raft_persist_spi_end(bool owned){assert(owned);}
static void initStringInfo(StringInfoData*s){s->data=malloc(1024);}
static void appendStringInfo(StringInfoData*s,const char*f,...){va_list a;va_start(a,f);vsnprintf(s->data,1024,f,a);va_end(a);}
static int SPI_execute(const char*q,bool ro,long n){assert(!ro&&!n);
 if(!strcmp(q,"SELECT partdist.dtx_driver_reindex_committed(42,99::oid,partdist.pg_raft_group_committed_plsn(42))")){
  assert(caps&RDL_CAP_DTX_DRIVER);driver_projected++;return SPI_OK_SELECT;
 }
 assert(!strcmp(q,"SELECT partdist.dtx_reindex_committed(42,99::oid,partdist.pg_raft_group_committed_plsn(42))"));projected++;order=3;return SPI_OK_SELECT;}
'''+ '\n'.join(functions)+r'''
int main(void){
 assert(pg_raft_dtx_refresh()&&claims==1&&releases==1&&projected==1&&!barriers&&!in_txn_replication);
 assert(!ingress_checked);healthy=false;assert(!pg_raft_dtx_refresh()&&claims==1);healthy=true;
 busy=1;assert(!pg_raft_dtx_refresh()&&claims==2&&releases==1&&projected==1&&!barriers);
 leader=0;assert(!pg_raft_dtx_refresh()&&claims==2&&projected==1&&!barriers);
 if (!setjmp(error_jump)){pg_raft_dtx_refresh_required();assert(!"required refresh must reject a nonleader");}
 assert(!required_claims&&projected==1&&releases==1);
 leader=1;busy=1;assert(pg_raft_dtx_refresh_required()&&required_claims==1&&releases==2&&projected==2&&!barriers&&!in_txn_replication);
 assert(ingress_checked);
 RaftGroupCtx c={42,&cons};order=0;dtx_decision_barrier(&c);
 assert(barriers==1&&projected==3&&order==3&&tail_confirmed==1&&visible==3);
 order=0;tail_failure=1;
 if(!setjmp(error_jump)){dtx_decision_barrier(&c);assert(!"unconfirmed old tail must not authorize absence");}
 assert(projected==3&&visible==3&&tail_confirmed==1);
 caps=RDL_CAP_DTX_DRIVER;assert(pg_raft_dtx_refresh()&&driver_projected==1&&projected==4&&visible==5);
 puts("PASS production DTX refresh uses committed projection only and nonblocking claim; required foreground refresh claims or raises, decision writers settle the captured prefix before refresh and publish its command visibility. PG/network stubs, not a cluster test.");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
