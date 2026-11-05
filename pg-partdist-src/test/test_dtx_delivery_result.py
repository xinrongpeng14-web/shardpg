"""Actual pending-delivery reducer with PG/shared memory and delivery stubbed.
Exercise partial success, quorum rejection and retry; not a cluster test.
"""
from pathlib import Path
import re, subprocess, tempfile
source = (Path(__file__).resolve().parents[1]/'src/dtx_pending.c').read_text()
m = re.search(r'int\s+DtxApplyDecisionByDtxid\([^)]*\)\s*\{.*?\n\}', source, re.S)
assert m
code = r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
#include <stdio.h>
typedef int64_t int64;
#define DTX_PENDING_MAX 8
typedef struct {int64 gxid, dtxid;} DtxPendingEntry;
typedef struct {int mutex; DtxPendingEntry e[DTX_PENDING_MAX];} Pending;
static Pending ctl;
static Pending *PendingCtl = &ctl;
#define SpinLockAcquire(p) assert(++*(p)==1)
#define SpinLockRelease(p) assert(--*(p)==0)
static int64 fail_gxid;
static int delivered, attempted;
static bool dtx_pending_apply_verdict(const DtxPendingEntry *e, int v, int64 c) {
 assert(!ctl.mutex && (v==1 || v==2) && (v!=1 || c>0));
 attempted++;
 if(e->gxid==fail_gxid) return false;
 for(int i=0;i<DTX_PENDING_MAX;i++)
  if(ctl.e[i].gxid==e->gxid) ctl.e[i].gxid=0;
 delivered++;return true;
}
''' + m.group() + r'''
int main(void) {
 ctl.e[0]=(DtxPendingEntry){11,99};ctl.e[1]=(DtxPendingEntry){12,99};
 ctl.e[2]=(DtxPendingEntry){13,100};fail_gxid=12;
 assert(DtxApplyDecisionByDtxid(99,1,999)==-1);
 assert(attempted==2 && delivered==1 && ctl.e[0].gxid==0 && ctl.e[1].gxid==12 && ctl.e[2].gxid==13);
 fail_gxid=0;assert(DtxApplyDecisionByDtxid(99,1,999)==1);
 assert(delivered==2 && DtxApplyDecisionByDtxid(99,1,999)==0);
 fail_gxid=13;assert(DtxApplyDecisionByDtxid(100,2,0)==-1);
 assert(ctl.e[2].gxid==13);fail_gxid=0;
 assert(DtxApplyDecisionByDtxid(100,2,0)==1);
 assert(DtxApplyDecisionByDtxid(99,1,0)==-1);
 assert(DtxApplyDecisionByDtxid(99,3,0)==-1);
 PendingCtl=NULL;assert(DtxApplyDecisionByDtxid(99,2,0)==-1);
 puts("PASS production delivery result preserves partial failures and retries only pending branches; stubbed boundary, not a cluster test");
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d); (p/'case.c').write_text(code)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
    subprocess.run([str(p/'case')],check=True)
