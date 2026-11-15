#!/usr/bin/env python3
"""Check the production hardstate state predicates; no real recovery or vote."""
from pathlib import Path
import subprocess
import tempfile

source = (Path(__file__).resolve().parents[1] / 'src/raft_consensus.c').read_text()
start = source.index('static bool\nraft_hardstate_healthy(')
end = source.index('\n/* The caller must hold the group', start)
functions = source[start:end]
code = r'''
#include <assert.h>
#include <stdbool.h>
typedef struct {bool hs_loaded,hs_failed;} Group;
typedef struct {int mutex;} Consensus;
typedef struct {Group *g;Consensus *cons;} RaftGroupCtx;
static bool enableFsync=true,ConfigReloadPending=false;
#define SpinLockAcquire(x) ((void)(x))
#define SpinLockRelease(x) ((void)(x))
''' + functions + r'''
int main(void) {
 Group g={0};Consensus c={0};RaftGroupCtx ctx={&g,&c};
 /* Retry after lock contention has no loaded state and grants no vote. */
 assert(!raft_hardstate_healthy(&ctx) && raft_hardstate_recoverable(&ctx));
 g.hs_loaded=true;assert(raft_hardstate_healthy(&ctx) && raft_hardstate_recoverable(&ctx));
 g.hs_failed=true;assert(!raft_hardstate_healthy(&ctx) && !raft_hardstate_recoverable(&ctx));
 g.hs_failed=false;enableFsync=false;assert(!raft_hardstate_healthy(&ctx) && !raft_hardstate_recoverable(&ctx));
 enableFsync=true;ConfigReloadPending=true;assert(!raft_hardstate_healthy(&ctx) && !raft_hardstate_recoverable(&ctx));
 ConfigReloadPending=false;assert(raft_hardstate_healthy(&ctx));
 return 0;
}
'''
with tempfile.TemporaryDirectory(prefix='raft-hardstate-availability-') as tmp:
    p=Path(tmp);(p/'test.c').write_text(code)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'test.c'),'-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test')],check=True)
print('hardstate loaded/retry/corrupt/fsync/reload predicates passed; fixture is not a real recovery or vote')
