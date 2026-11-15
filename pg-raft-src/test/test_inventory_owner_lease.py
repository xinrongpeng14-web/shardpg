#!/usr/bin/env python3
"""Exercise production dead-owner decisions with real child processes.

Locks and the RDL guard are fixture stubs; this is not a live PostgreSQL test.
"""
from pathlib import Path
import subprocess
import tempfile

source = (Path(__file__).resolve().parents[1] / "src/raft_consensus.c").read_text()
start = source.index("static int\ndata_inventory_recover_dead(")
end = source.index("\n/* Returns 1 after a complete inventory", start)
helper = source[start:end]
program = r'''
#include <assert.h>
#include <stdbool.h>
#include <errno.h>
#include <signal.h>
#include <stdint.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
typedef uint64_t uint64;
typedef struct {int ingress_inventory_pid; uint64 ingress_inventory_lease,slot_generation; int ingress_inventory_recovery_required;} Group;
typedef struct {int mutex;} Log;
typedef struct {Group *g; Log *log;} RaftGroupCtx;
typedef struct {int unused;} RaftJournalGuard;
static int opens, race_mode;
static int raft_journal_open(RaftGroupCtx *ctx,RaftJournalGuard *guard) {
  (void)guard;opens++;
  if(opens==2 && race_mode==1) ctx->g->ingress_inventory_lease++;
  if(opens==2 && race_mode==2) ctx->g->slot_generation++;
  return 1;
}
static void raft_journal_close(RaftJournalGuard *g) {(void)g;}
#define SpinLockAcquire(x) ((void)(x))
#define SpinLockRelease(x) ((void)(x))
''' + helper + r'''
int main(void) {
  Group group={0};Log log={0};RaftGroupCtx ctx={&group,&log};
  pid_t child=fork();int status;
  assert(child>=0);
  if(child==0) {for(;;) pause();}
  group.ingress_inventory_pid=child;group.ingress_inventory_lease=1;group.slot_generation=1;
  opens=0;assert(data_inventory_recover_dead(&ctx)==0);
  assert(group.ingress_inventory_pid==child);
  assert(kill(child,SIGKILL)==0);assert(waitpid(child,&status,0)==child && WIFSIGNALED(status));
  opens=0;race_mode=1;assert(data_inventory_recover_dead(&ctx)==0);
  assert(group.ingress_inventory_pid==child && group.ingress_inventory_lease==2);
  opens=0;race_mode=2;assert(data_inventory_recover_dead(&ctx)==0);
  assert(group.ingress_inventory_pid==child && group.slot_generation==2);
  opens=0;race_mode=0;assert(data_inventory_recover_dead(&ctx)==1);
  assert(group.ingress_inventory_pid==0 && group.ingress_inventory_lease==2 &&
         group.ingress_inventory_recovery_required==1);
  group.ingress_inventory_pid=getpid();group.ingress_inventory_lease=3;
  opens=0;assert(data_inventory_recover_dead(&ctx)==0);
  assert(group.ingress_inventory_pid==getpid());
  return 0;
}
'''
with tempfile.TemporaryDirectory(prefix="inventory-owner-lease-") as tmp:
    p = Path(tmp)
    (p / "test.c").write_text(program)
    subprocess.run(["cc", "-D_POSIX_C_SOURCE=200809L", "-std=c11", "-Wall", "-Wextra",
                    "-Werror", str(p / "test.c"), "-o", str(p / "test")], check=True)
    subprocess.run([str(p / "test")], check=True)
print("SIGKILL, active PID and simulated lease/slot reuse passed; fixture locks are not PostgreSQL")
