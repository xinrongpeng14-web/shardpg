"""Production dispatcher regression for control->physical->data nested calls.
PG lock/context primitives stubbed; real handover replay is verified separately.
"""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_consensus.c').read_text()
f=re.search(r'static void\s+group_apply_pending\([^)]*\)\s*\{.*?\n\}',s,re.S).group(0)
c=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
typedef int LOCKTAG;
typedef struct {int group_id;} RaftGroupCtx;
#define RAFT_CONTROL_GROUP 0
#define PG_TRY() ((void)0)
#define PG_FINALLY() ((void)0)
#define PG_END_TRY() ((void)0)
static bool ctrl_autocommit_apply=true,raft_apply_dispatch_active;
static int64_t ctrl_xact_applied_from=-1;
static int calls,locks,claims,nested;
static void group_apply_pending(RaftGroupCtx *);
static LOCKTAG raft_transition_lock(RaftGroupCtx *ctx){return ctx->group_id;}
static void raft_transition_acquire(LOCKTAG *tag){assert(*tag>0);assert(!locks);locks++;}
static void raft_transition_release(LOCKTAG *tag){assert(*tag>0 && locks==1);locks--;}
static bool raft_admission_healthy(RaftGroupCtx *ctx){return ctx->group_id!=999;}
static void group_apply_pending_inner(RaftGroupCtx *ctx) {
 RaftGroupCtx data={102010},control={0};calls++;
 if(!nested) {
  nested=1;
  group_apply_pending(&data);group_apply_pending(&control);group_apply_pending(ctx);
  nested=0;
 }
 assert(ctrl_xact_applied_from<0);ctrl_xact_applied_from=10;claims++;
}
'''+f+r'''
int main(void) {
 RaftGroupCtx control={0},data={102010},unhealthy={999};
 group_apply_pending(&control);assert(calls==1 && claims==1 && !locks && !raft_apply_dispatch_active);
 group_apply_pending(&data);group_apply_pending(&control);assert(calls==1 && claims==1);
 ctrl_xact_applied_from=-1;group_apply_pending(&data);
 assert(calls==2 && claims==2 && !locks && !raft_apply_dispatch_active);
 ctrl_xact_applied_from=-1;group_apply_pending(&unhealthy);
 assert(calls==2 && claims==2 && !locks && !raft_apply_dispatch_active);
 ctrl_autocommit_apply=false;group_apply_pending(&data);group_apply_pending(&control);
 assert(calls==2 && claims==2 && !locks && !raft_apply_dispatch_active);
 return 0;
}
'''
with tempfile.TemporaryDirectory(prefix='apply-dispatch-') as d:
 p=Path(d);(p/'test.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'test.c'),'-o',str(p/'test')],check=True)
 subprocess.run([str(p/'test')],check=True)
print('PASS production dispatcher: one group per transaction, nested control/data proposals defer apply')
