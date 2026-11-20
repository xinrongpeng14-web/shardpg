"""Real RDL flock/IO errors plus production PG opener with lock/interrupt shims.
This exercises real file locks and recovery; live PG cancellation is separate.
"""
from pathlib import Path
import re, subprocess, tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_consensus.c').read_text()
body=s[s.index('typedef struct RaftJournalGuard'):s.index('static bool\ncontrol_database_operation(')]
acquire=re.search(r'static bool\nraft_journal_acquire\(LWLock \*lock\)\n\{.*?\n\}',s,re.S).group()
c=r'''
#define _GNU_SOURCE
#include "raft_durable_log.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <fcntl.h>
#include <setjmp.h>
#include <sys/file.h>
#include <unistd.h>
typedef int64_t int64;typedef uint64_t uint64;typedef int LWLock;
typedef struct {int mutex;int64 commit_index;} Log;
typedef struct {Log*log;int64 group_id;uint64 slot_generation;} RaftGroupCtx;
#define MAXPGPATH 1024
#define LW_EXCLUSIVE 1
#define WARNING 1
#define LOG 2
#define elog(...) ((void)0)
#define SpinLockAcquire(x) assert(++*(x)==1)
#define SpinLockRelease(x) assert(--*(x)==0)
static RdlIdentity identity;static char filename[1024],manifest[1024];
static int lw,fences,sleeps,identity_checks,cancel_at,holder=-1,sync_error,dir_error;
static bool hardstate_held,deny_conditional;
static jmp_buf cancel;
static void LWLockAcquire(LWLock*l,int mode){assert(mode==1&&++*l==1);}
static bool LWLockHeldByMe(LWLock*l){return *l!=0;}
static bool LWLockConditionalAcquire(LWLock*l,int mode){if(deny_conditional)return false;LWLockAcquire(l,mode);return true;}
static bool raft_any_hardstate_lock_held(void){return hardstate_held;}
#define ereport(...) abort()
static void LWLockRelease(LWLock*l){assert(--*l==0);}
static LWLock*raft_journal_lock(RaftGroupCtx*c){assert(c);return &lw;}
static bool raft_journal_identity(RaftGroupCtx*c,RdlIdentity*i){assert(c);*i=identity;identity_checks++;return true;}
static void raft_journal_path(RaftGroupCtx*c,char*p,size_t n){assert(c);snprintf(p,n,"%s",filename);}
static void raft_hardstate_fail(RaftGroupCtx*c){assert(c);fences++;}
static void interrupts(void){assert(!lw);if(cancel_at&&sleeps>=cancel_at)longjmp(cancel,1);}
#define CHECK_FOR_INTERRUPTS() interrupts()
static void pg_usleep(long n){assert(!lw&&n>0&&holder>=0);sleeps++;if(!cancel_at&&sleeps==3){assert(!close(holder));holder=-1;}}
int __real_fdatasync(int);int __real_fsync(int);
int __wrap_fdatasync(int fd){if(sync_error){errno=sync_error;sync_error=0;return -1;}return __real_fdatasync(fd);}
int __wrap_fsync(int fd){if(dir_error){errno=dir_error;dir_error=0;return -1;}return __real_fsync(fd);}
''' + acquire + body + r'''
static void hold(const char*p){holder=open(p,O_RDWR);assert(holder>=0&&!flock(holder,LOCK_EX|LOCK_NB));}
int main(int argc,char**argv){
 assert(argc==2);snprintf(filename,sizeof filename,"%s/log",argv[1]);snprintf(manifest,sizeof manifest,"%s/.raft-group-%016llx.lock",argv[1],(unsigned long long)42);
 identity.cluster_uuid[0]=3;identity.group=42;identity.generation=43;identity.node_id=7;identity.local_incarnation=2;
 RaftDurableLog*l=rdl_create(filename,&identity);assert(l&&!rdl_append(l,1,1,"data",4)&&!rdl_commit(l,1));rdl_close(l);
 for(int which=0;which<2;which++){
  hold(which?filename:manifest);int busy=9;assert(!rdl_open_status(filename,&identity,1,&busy)&&busy==1&&(errno==EAGAIN||errno==EWOULDBLOCK));
  assert(!close(holder));holder=-1;busy=9;l=rdl_open_status(filename,&identity,1,&busy);assert(l&&!busy);rdl_close(l);
 }
 int busy=9;sync_error=EAGAIN;assert(!rdl_open_status(filename,&identity,1,&busy)&&!busy&&errno==EAGAIN);
 busy=9;dir_error=EAGAIN;assert(!rdl_open_status(filename,&identity,1,&busy)&&!busy&&errno==EAGAIN);
 busy=9;assert(!rdl_open_status(NULL,&identity,1,&busy)&&!busy&&errno==EINVAL);
 Log log={0,1};RaftGroupCtx ctx={&log,42,1};static RaftJournalGuard guard;
 for(int which=0;which<2;which++){
  hold(which?filename:manifest);sleeps=identity_checks=0;assert(raft_journal_open(&ctx,&guard));assert(!fences&&sleeps==3&&identity_checks==4&&lw==1);
  const void*bytes;size_t len;uint64 term;assert(!rdl_get(guard.journal,1,&term,&bytes,&len)&&term==1&&len==4&&!memcmp(bytes,"data",4));raft_journal_close(&guard);assert(!lw);
 }
 hold(manifest);sleeps=0;cancel_at=2;
 if(!setjmp(cancel)){(void)raft_journal_open(&ctx,&guard);assert(!"cancellation must unwind");}
 assert(!lw&&!guard.lock&&!guard.journal&&!fences);assert(!close(holder));holder=-1;cancel_at=0;
 hardstate_held=deny_conditional=true;
 assert(!raft_journal_open(&ctx,&guard)&&errno==EAGAIN&&!guard.lock&&!fences);
 deny_conditional=false;hold(manifest);sleeps=0;
 assert(!raft_journal_open(&ctx,&guard)&&errno==EAGAIN&&!lw&&!fences&&!sleeps);
 assert(!close(holder));holder=-1;hardstate_held=false;
 assert(raft_journal_open(&ctx,&guard));raft_journal_close(&guard);
 /* Test cold-open sync errors independently from a validated parked view. */
 raft_journal_views_forget(&ctx);
 sync_error=EAGAIN;assert(!raft_journal_open(&ctx,&guard)&&fences==1&&!lw);
 dir_error=EIO;assert(!raft_journal_open(&ctx,&guard)&&fences==2&&!lw);
 int fd=open(filename,O_RDWR);assert(fd>=0);char b;assert(pread(fd,&b,1,0)==1);char bad=b^1;assert(pwrite(fd,&bad,1,0)==1&&!fdatasync(fd));
 assert(!raft_journal_open(&ctx,&guard)&&fences==3&&!lw);assert(pwrite(fd,&b,1,0)==1&&!fdatasync(fd)&&!close(fd));
 assert(raft_journal_open(&ctx,&guard));raft_journal_close(&guard);
 assert(!unlink(filename));busy=9;assert(!rdl_open_status(filename,&identity,1,&busy)&&!busy&&errno==ENOENT);
 puts("PASS real manifest/data flock, exact contention classification, production opener retries with no LWLock or ACK, cancellation, unchanged committed bytes, EAGAIN sync/EIO/corruption/missing history still fail closed");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),str(root/'src/raft_durable_log.c'),'-Wl,--wrap=fdatasync','-Wl,--wrap=fsync','-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case'),d],check=True)
