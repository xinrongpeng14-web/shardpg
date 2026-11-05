"""Production pin release and closing admission with instrumented PG boundaries.
This checks the live-pointer protocol, not persistence or full SQL retirement.
"""
from pathlib import Path
import re, subprocess, tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_consensus.c').read_text()
def f(name,t):
 return re.search(r'static '+t+r'\s+'+name+r'\([^)]*\)\s*\{.*?\n\}',s,re.S).group()
code=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
typedef uint64_t uint64;typedef uint32_t uint32;
#define RAFT_MAX_GROUPS 3
#define RAFT_CONTROL_GROUP 0
#define RAFT_PIN_TRANSACTION 1U
#define RAFT_PIN_SCOPE 2U
#define Assert assert
#define HOLD_INTERRUPTS() ((void)0)
#define RESUME_INTERRUPTS() ((void)0)
#define SpinLockAcquire(p) assert(++*(p)==1)
#define SpinLockRelease(p) assert(--*(p)==0)
typedef struct{uint64 generation;unsigned flags;} RaftLocalPin;
typedef struct{bool in_use;int64_t group_id;uint64 slot_generation;uint32 lifetime_pins;bool closing,retirement_durable;int cons,log;} RaftGroupState;
typedef struct{int mutex,n_groups;RaftGroupState groups[3];} Table;
typedef struct{int64_t group_id;uint64 slot_generation;RaftGroupState*g;int*cons,*log;} RaftGroupCtx;
static Table table;static Table*RaftGroups=&table;
static RaftLocalPin pins[3],*raft_local_pins=pins;
static unsigned raft_pin_scope_depth;
static void *TopTransactionResourceOwner;
''' + f('raft_pins_release','void')+'\n'+f('raft_group_ctx_locked','bool')+r'''
static void reset(void){memset(&table,0,sizeof(table));memset(pins,0,sizeof(pins));table.n_groups=2;table.groups[0]=(RaftGroupState){.in_use=true,.group_id=0,.slot_generation=1};table.groups[1]=(RaftGroupState){.in_use=true,.group_id=42,.slot_generation=7};TopTransactionResourceOwner=(void*)1;raft_pin_scope_depth=0;}
int main(void){RaftGroupCtx c;
 reset();assert(raft_group_ctx_locked(1,&c));assert(c.slot_generation==7&&table.groups[1].lifetime_pins==1);
 table.groups[1].closing=true;assert(raft_group_ctx_locked(1,&c)); /* same transaction retains its valid context */
 raft_pins_release(RAFT_PIN_TRANSACTION);assert(table.groups[1].in_use&&table.groups[1].lifetime_pins==0&&!table.groups[1].retirement_durable);
 assert(!raft_group_ctx_locked(1,&c)); /* fresh holder cannot reopen a closing group */
 reset();assert(raft_group_ctx_locked(1,&c));TopTransactionResourceOwner=NULL;raft_pin_scope_depth=1;assert(raft_group_ctx_locked(1,&c));
 table.groups[1].closing=table.groups[1].retirement_durable=true;raft_pins_release(RAFT_PIN_TRANSACTION);assert(table.groups[1].in_use&&table.groups[1].lifetime_pins==1&&pins[1].flags==RAFT_PIN_SCOPE);
 raft_pins_release(RAFT_PIN_SCOPE);assert(!table.groups[1].in_use&&!table.groups[1].lifetime_pins&&table.n_groups==1&&!pins[1].generation);
 raft_pins_release(RAFT_PIN_SCOPE|RAFT_PIN_TRANSACTION);assert(table.n_groups==1); /* cleanup idempotency */
 assert(!raft_group_ctx_locked(1,&c));
 /* The normal slot initializer assigns a new generation on reuse. The old
  * callback owns no remaining pin and cannot decrement this new lifetime. */
 table.groups[1]=(RaftGroupState){.in_use=true,.group_id=43,.slot_generation=8};table.n_groups=2;TopTransactionResourceOwner=(void*)1;assert(raft_group_ctx_locked(1,&c)&&c.slot_generation==8);
 raft_pins_release(RAFT_PIN_TRANSACTION);assert(table.groups[1].in_use&&table.n_groups==2&&!table.groups[1].lifetime_pins);
 reset();assert(raft_group_ctx_locked(1,&c));table.groups[1].lifetime_pins++;table.groups[1].closing=table.groups[1].retirement_durable=true;
 raft_pins_release(RAFT_PIN_TRANSACTION);assert(table.groups[1].in_use&&table.groups[1].lifetime_pins==1&&table.n_groups==2); /* another backend still owns the slot */
 reset();TopTransactionResourceOwner=NULL;assert(!raft_group_ctx_locked(1,&c));assert(raft_group_ctx_locked(0,&c)&&!table.groups[0].lifetime_pins);
 puts("PASS production lifetime helpers: closing rejects new holders, existing scopes finish, retirement waits for final release, failed retirement retains slot, cleanup idempotency and reused generation isolation. PG/other-backend boundaries instrumented.");return 0;}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
