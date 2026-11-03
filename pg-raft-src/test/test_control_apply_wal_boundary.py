#!/usr/bin/env python3
"""Actual post-commit publication ordering; IO mocked, real PG boundary evidence separate."""
from pathlib import Path
import re,subprocess,tempfile
s=(Path(__file__).resolve().parents[1]/'src/raft_consensus.c').read_text()
f=re.search(r'static void\s+ctrl_apply_finish\(bool committed\)\s*\{.*?\n\}',s,re.S);assert f
body=f.group(0).replace('PG_TRY();','PG_TRY()').replace('PG_CATCH();','PG_CATCH()')
c=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <setjmp.h>
#include <stddef.h>
typedef int64_t int64;typedef uint64_t XLogRecPtr;
#define RAFT_CONTROL_GROUP 0
#define WARNING 1
#define elog(...) ((void)0)
#define SpinLockAcquire(p) ((void)(p))
#define SpinLockRelease(p) ((void)(p))
#define XLogRecPtrIsInvalid(p) ((p)==0)
static jmp_buf catcher;
#define PG_TRY() if(setjmp(catcher)==0)
#define PG_CATCH() else
#define PG_END_TRY() ((void)0)
#define FlushErrorState() ((void)0)
typedef struct {int mutex,apply_owner_pid;int64 last_applied,commit_index;} Log;
typedef struct {Log *log;} RaftGroupCtx;
static Log logdata={0,12,6,7};static int MyProcPid=12;static int *RaftGroups=&MyProcPid;
static int64 ctrl_xact_applied_from=6,ctrl_xact_applied_upto=7;
static XLogRecPtr XactLastCommitEnd=8192;
static int flushes,stores,fences;static bool fail_flush,admitted=true;
static bool raft_group_ctx(int64 g,RaftGroupCtx *c){assert(!g);c->log=&logdata;return true;}
static bool refresh_control_genesis(void){return admitted;}
static void XLogFlush(XLogRecPtr p){assert(p==8192);assert(logdata.last_applied==6);flushes++;if(fail_flush)longjmp(catcher,1);}
static void raft_hardstate_fail(RaftGroupCtx *c){(void)c;fences++;}
static bool persist_hard_state_unlocked(RaftGroupCtx *c){assert(c->log->last_applied==7);stores++;return true;}
''' + body + r'''
static void reset(void){logdata=(Log){0,12,6,7};ctrl_xact_applied_from=6;ctrl_xact_applied_upto=7;flushes=stores=fences=0;fail_flush=false;admitted=true;XactLastCommitEnd=8192;}
int main(void){
 reset();ctrl_apply_finish(true);assert(flushes==1 && stores==1 && !fences && logdata.last_applied==7 && !logdata.apply_owner_pid);
 reset();ctrl_apply_finish(false);assert(!flushes && !stores && !fences && logdata.last_applied==6 && !logdata.apply_owner_pid);
 reset();fail_flush=true;ctrl_apply_finish(true);assert(flushes==1 && !stores && fences==1 && logdata.last_applied==6 && !logdata.apply_owner_pid);
 reset();XactLastCommitEnd=0;ctrl_apply_finish(true);assert(!flushes && stores==1 && !fences && logdata.last_applied==7);
 reset();admitted=false;ctrl_apply_finish(true);assert(!flushes && !stores && logdata.last_applied==6);
 reset();logdata.apply_owner_pid=13;ctrl_apply_finish(true);assert(!stores && fences==1 && logdata.last_applied==6 && logdata.apply_owner_pid==13);
 return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
 print('PASS actual control apply callback: own commit end, abort/prepare, no-WAL commit, flush failure, ownership loss; mocked IO')
