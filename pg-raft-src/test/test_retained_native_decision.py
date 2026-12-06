"""Execute the production native recovery decision reader with SPI boundaries.
Proves positive proof validation, null/absent/invalid outcomes remain unknown,
and a corrupt committed proof propagates rather than selecting another outcome.
Actual RDL/ParWAL validation is exercised by the isolated cluster separately.
"""
from pathlib import Path
import re,subprocess,tempfile
s=(Path(__file__).resolve().parents[1]/'src/raft_consensus.c').read_text()
fn=re.search(r'static int\ndtx_retained_verdict\([^;]*?\)\n\{.*?\n\}',s,re.S).group()
c=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
#include <string.h>
#include <setjmp.h>
typedef int64_t int64,Datum;typedef int Oid;
#define INT8OID 20
#define Int64GetDatum(x) (x)
#define DatumGetInt64(x) (x)
#define DatumGetInt32(x) ((int)(x))
#define SPI_OK_SELECT 5
static struct {int vals[1],tupdesc;} table;
static typeof(table) *SPI_tuptable=&table;
static int SPI_processed,verdict,proofs,ends;
static int64 cts;
static bool connect_ok=true,vnull,cnull,corrupt;
static jmp_buf failure;
static bool raft_persist_spi_begin(bool *o){*o=true;return connect_ok;}
static void raft_persist_spi_end(bool o){assert(o);ends++;}
static int SPI_execute_with_args(const char *sql,int n,Oid *t,Datum *v,void *nulls,bool ro,int limit){
 assert(n==2&&t[0]==20&&t[1]==20&&v[0]==102013&&v[1]==122881&&!nulls&&!ro&&limit==1);
 /* A cached outcome alone cannot be the answer. SQL must run the exact
  * committed-descriptor/ParWAL verifier using that outcome as its locator. */
 assert(strstr(sql,"CROSS JOIN LATERAL partdist.dtx_peek(o.coord_gsid,o.dtxid)")&&strstr(sql,"o.decided_plsn>0"));
 proofs++;if(corrupt)longjmp(failure,1);return SPI_OK_SELECT;
}
static Datum SPI_getbinval(int row,int desc,int col,bool *isnull){
 assert(!row&&!desc&&(col==1||col==2));*isnull=col==1?vnull:cnull;return col==1?verdict:cts;
}
'''+fn+r'''
int main(void){
 int64 observed_cts=-1;
 SPI_processed=1;verdict=1;cts=77;assert(dtx_retained_verdict(102013,122881,&observed_cts)==1 && observed_cts==77);
 verdict=2;cts=0;assert(dtx_retained_verdict(102013,122881,&observed_cts)==2 && observed_cts==0);
 for(int v=-1;v<=3;v++)for(int t=-1;t<=1;t++){
  verdict=v;cts=t;
  observed_cts=-1;
  int expected=((v==1&&t>0)||(v==2&&t==0))?v:0;
  assert(dtx_retained_verdict(102013,122881,&observed_cts)==expected);
  assert(observed_cts==(expected?cts:-1));
 }
 verdict=1;cts=77;vnull=true;assert(dtx_retained_verdict(102013,122881,&observed_cts)==0);
 vnull=false;cnull=true;assert(dtx_retained_verdict(102013,122881,&observed_cts)==0);cnull=false;
 verdict=1;cts=133;assert(dtx_retained_verdict(102013,122881,NULL)==1);
 SPI_processed=0;assert(dtx_retained_verdict(102013,122881,&observed_cts)==0);
 int p=proofs,e=ends;connect_ok=false;assert(dtx_retained_verdict(102013,122881,&observed_cts)==0&&proofs==p&&ends==e);
 connect_ok=true;SPI_processed=1;corrupt=true;
 if(!setjmp(failure)){dtx_retained_verdict(102013,122881,&observed_cts);assert(!"corrupt proof must propagate");}
 assert(proofs==p+1&&ends==e); /* PG abort owns failed SPI cleanup */
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c)
 subprocess.run(['cc','-std=gnu11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
print('PASS production retained native decision reader; SPI boundary test, not cluster durability proof')
