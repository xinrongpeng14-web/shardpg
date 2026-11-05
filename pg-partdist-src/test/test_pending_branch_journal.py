"""Run production pending reducers and journal I/O against real temporary files.
PG memory/error/lock primitives are shims. This checks subset closure, replay,
uncertain sync retry and refusal of damaged history, not real PG crash safety.
"""
from pathlib import Path
import re
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = (root / 'src/dtx_pending.c').read_text()
header = (root / 'include/dtx_pending.h').read_text()
entry = re.search(r'typedef struct DtxPendingEntry\n\{.*?\} DtxPendingEntry;', header, re.S).group()
record = re.search(r'typedef struct DtxJrnlRec\n\{.*?\} DtxJrnlRec;', source, re.S).group()
names = ('dtx_jrnl_path', 'dtx_jrnl_ensure_dir', 'dtx_jrnl_append',
         'pending_find_in', 'pending_identity_equal', 'pending_entry_valid',
         'pending_insert_into', 'pending_insert_check', 'pending_remove_from',
         'pending_remove_pairs_from', 'dtx_jrnl_load', 'DtxPendingRegister',
         'DtxPendingReRegister', 'DtxPendingFinalizePairs')
functions = []
for name in names:
    match = re.search(r'(?:static )?(?:void|int|bool|DtxPendingEntry \*)\s*\n' + name + r'\([^)]*\)\n\{.*?\n\}', source, re.S)
    assert match, name
    functions.append(match.group())
code = r'''
#define _GNU_SOURCE
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <unistd.h>
#include <fcntl.h>
#include <errno.h>
#include <sys/stat.h>
#include <setjmp.h>
typedef int64_t int64;
typedef uint32_t uint32;
typedef int32_t int32;
typedef size_t Size;
#define DTX_PENDING_MAX 4
#define DTX_PENDING_MAX_PAIRS 4
#define FirstNormalTransactionId 3
#define DTX_JRNL_MAGIC 0x44545850
#define DTX_JRNL_OPEN 1
#define DTX_JRNL_CLOSE 2
#define DTX_JRNL_CLOSE_PAIRS 3
#define PENDING_INS_OK 0
#define PENDING_INS_FULL 1
#define PENDING_INS_PAIRS_FULL 2
#define PENDING_INS_IDENTITY 3
#define PENDING_INS_INVALID 4
#define MAXPGPATH 1024
#define PG_BINARY 0
#define PG_BINARY_R "rb"
#define ERROR 1
#define LOG 0
#define LW_EXCLUSIVE 1
static jmp_buf *exception_stack;
#define PG_TRY() do { jmp_buf local; jmp_buf *old=exception_stack; volatile int error=0; if ((error=setjmp(local))==0) { exception_stack=&local;
#define PG_FINALLY() } { exception_stack=old;
#define PG_END_TRY() } if(error)longjmp(*old,error); }while(0)
#define ereport(level,args) longjmp(*exception_stack,1)
#define elog(level,...) do {if(level==ERROR)longjmp(*exception_stack,1);}while(0)
#define palloc(n) malloc(n)
#define palloc0(n) calloc(1,n)
#define pfree(p) free(p)
#define AllocateFile(p,m) fopen(p,m)
#define FreeFile(p) fclose(p)
#define MakePGDirectory(p) mkdir(p,0700)
#define BasicOpenFile(p,f) open(p,f,0600)
static char *DataDir;
static int lock_value,spin_value,fault,dir_syncs;
static int *PendingJournalLock=&lock_value;
static void LWLockAcquire(int *p,int mode){assert(mode==LW_EXCLUSIVE && ++*p==1);}
static void LWLockRelease(int *p){assert(--*p==0);}
#define SpinLockAcquire(p) do {(void)(p);assert(++spin_value==1);}while(0)
#define SpinLockRelease(p) do {(void)(p);assert(--spin_value==0);}while(0)
static int pg_fsync(int fd){if(fault==1){fault=0;errno=EIO;return -1;}return fsync(fd);}
static void fsync_fname(const char *p,bool isdir){
 assert(!spin_value);
 if(isdir)dir_syncs++;
 if(fault==2 && isdir){fault=0;longjmp(*exception_stack,1);}
 int fd=open(p,O_RDONLY|(isdir?O_DIRECTORY:0));assert(fd>=0);
 assert(!fsync(fd)&&!close(fd));
}
''' + entry + r'''
typedef struct {
 int mutex,nused; bool journal_dirty,journal_known;
 DtxPendingEntry e[DTX_PENDING_MAX];
} Pending;
static Pending ctl;
static Pending *PendingCtl=&ctl;
''' + record + '\n' + '\n'.join(functions) + r'''
static DtxPendingEntry ent(int gxid,int shard,int sxid){
 DtxPendingEntry e={0};e.gxid=gxid;e.coord_gsid=8;e.dtxid=gxid+100;e.start_ts=17;
 e.nxids=1;e.pairs[0]=shard;e.pairs[1]=sxid;return e;
}
static void add(DtxPendingEntry e){
 DtxPendingRegister(e.gxid,e.coord_gsid,e.dtxid,e.start_ts,e.nxids,e.pairs);
}
static off_t size(const char *p){struct stat s;assert(!stat(p,&s));return s.st_size;}
int main(int argc,char **argv){
 assert(argc==2);DataDir=argv[1];jmp_buf top;exception_stack=&top;
 char path[MAXPGPATH];dtx_jrnl_path(path,sizeof(path));
 DtxPendingEntry a=ent(5,42,7),b=ent(5,43,8),c=ent(5,44,9),bad;
 add(a);off_t first=size(path);assert(dir_syncs>=2);
 DtxPendingReRegister(a.gxid,a.coord_gsid,a.dtxid,a.start_ts,a.nxids,a.pairs);
 assert(size(path)==first&&ctl.nused==1);
 add(b);DtxPendingEntry snapshot=ctl.e[0];add(c);
 DtxPendingFinalizePairs(&snapshot);
 assert(ctl.nused==1&&ctl.e[0].nxids==1&&ctl.e[0].pairs[0]==44);
 /* Reopening the actual file retains the branch added after the snapshot. */
 memset(ctl.e,0,sizeof(ctl.e));ctl.nused=0;dtx_jrnl_load();
 assert(ctl.nused==1&&ctl.e[0].nxids==1&&ctl.e[0].pairs[0]==44);
 off_t before=size(path);DtxPendingFinalizePairs(&snapshot);assert(size(path)==before);
 bad=c;bad.coord_gsid++;
 if(!setjmp(top)){add(bad);assert(!"foreign coordinator must fail");}
 assert(!lock_value&&!spin_value&&size(path)==before&&ctl.e[0].nxids==1);
 if(!setjmp(top)){DtxPendingFinalizePairs(&bad);assert(!"stale identity cannot close");}
 assert(!lock_value&&ctl.e[0].nxids==1);
 /* Full capacity rejection never partially adds the earlier pairs. */
 DtxPendingEntry many=c;many.nxids=4;
 for(int i=0;i<4;i++){many.pairs[2*i]=50+i;many.pairs[2*i+1]=20+i;}
 if(!setjmp(top)){add(many);assert(!"too many pairs must fail atomically");}
 assert(size(path)==before&&ctl.e[0].nxids==1&&!lock_value);
 /* A full write with failed sync remains unknown, then is certified by
  * production replay on the next identical request; no duplicate OPEN. */
 fault=1;
 if(!setjmp(top)){add(b);assert(!"fsync failure must propagate");}
 assert(ctl.journal_dirty&&!lock_value&&ctl.e[0].nxids==1);
 off_t uncertain=size(path);add(b);
 assert(!ctl.journal_dirty&&size(path)==uncertain&&ctl.e[0].nxids==2);
 fault=2;
 if(!setjmp(top)){DtxPendingFinalizePairs(&b);assert(!"directory sync failure must propagate");}
 assert(ctl.journal_dirty&&ctl.e[0].nxids==2&&!lock_value);
 uncertain=size(path);DtxPendingFinalizePairs(&b);
 assert(!ctl.journal_dirty&&size(path)==uncertain&&ctl.e[0].nxids==1);
 DtxPendingFinalizePairs(&c);assert(!ctl.nused);
 /* The next old snapshot cannot erase a subsequently registered branch. */
 add(b);DtxPendingFinalizePairs(&a);assert(ctl.nused==1&&ctl.e[0].pairs[0]==43);
 before=size(path);int fd=open(path,O_WRONLY|O_APPEND);assert(fd>=0);
 assert(write(fd,"broken",6)==6&&!fsync(fd)&&!close(fd));
 if(!setjmp(top)){dtx_jrnl_load();assert(!"partial tail must not become a compacted valid history");}
 assert(size(path)==before+6&&ctl.nused==1&&ctl.e[0].pairs[0]==43);
 /* Fixture-only restore of the deliberately damaged temp file. */
 assert(!truncate(path,before));
 fd=open(path,O_RDWR);assert(fd>=0);uint32 invalid=0;
 assert(pwrite(fd,&invalid,4,0)==4&&!close(fd));
 if(!setjmp(top)){dtx_jrnl_load();assert(!"bad header must fail without publishing partial replay");}
 assert(size(path)==before&&ctl.nused==1);
 /* Keep production operations append-only; a legacy whole-gxid CLOSE is
  * accepted only when replaying history produced by older binaries. */
 puts("PASS production pending journal: subset close, identity/capacity rejection, sync-result uncertainty retry, strict real-file replay; PG locks/errors shimmed, no crash/power-loss claim");
 return 0;
}
'''
with tempfile.TemporaryDirectory() as directory:
    path = Path(directory)
    (path / 'case.c').write_text(code)
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Wno-unused-parameter',
                    '-Wno-format-truncation', str(path / 'case.c'), '-o', str(path / 'case')], check=True)
    subprocess.run([str(path / 'case'), directory], check=True)
