"""Exercise actual shard marker helpers with real files and injected IO errors.

Run only in a disposable directory. PostgreSQL error handling and durable_rename
are shims; this is not a crash, cluster, or real power-loss test. Set
MARKER_TEST_DIR to retain the generated fixture, source and individual logs.
"""
from pathlib import Path
import os
import re
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = (root / 'src/wal/shard_fileset.c').read_text()
start = source.index('static void\nshard_marker_sync_dir(')
end = source.index('static void\nShardMarkDivergedUnlocked(', start)
helpers = source[start:end]
role_names = ('shard_promoted_path', 'ShardPromotedMarkWriteUnlocked', 'ShardPromotedMarkWrite',
              'ShardForeignMarkWriteUnlocked', 'ShardForeignMarkWrite',
              'ShardForeignMarkRead', 'ShardPromotedMarkRead')
role_functions = []
for name in role_names:
    match = re.search(r'(?:static void|void|bool)\n' + name + r'\([^)]*\)\n\{.*?\n\}', source, re.S)
    if not match:
        raise RuntimeError(f'missing production function {name}')
    role_functions.append(match.group())
base = Path(os.environ.get('MARKER_TEST_DIR') or tempfile.mkdtemp(prefix='marker-io-'))
base.mkdir(exist_ok=True)
program = r'''
#define _GNU_SOURCE
#include <sys/types.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
#include <errno.h>
#include <stdarg.h>
#include <stdint.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#define MAXPGPATH 1024
#define PG_BINARY 0
#define ERROR 1
#define PG_TRY() ((void)0)
#define PG_FINALLY() ((void)0)
#define PG_END_TRY() ((void)0)
#define ereport(level,args) do { fprintf(stderr,"ereport errno=%d line=%d\n",errno,__LINE__); exit(42); } while(0)
#define elog(level,...) do { fprintf(stderr,"elog line=%d\n",__LINE__); exit(42); } while(0)
typedef uint64_t uint64;
typedef unsigned Oid;
#define OidIsValid(x) ((x)!=0)
#define PARTITION_WAL_DIR "pg_parwal"
#define SHARD_PROMOTED_FILENAME "promoted"
#define SHARD_FOREIGN_FILENAME "foreign"
void ShardForeignMarkWrite(Oid, bool);
bool ShardForeignMarkRead(Oid);
bool ShardPromotedMarkRead(Oid);
static const char *DataDir;
static int MyProcPid, pg_dir_create_mode=0700;
static bool enableFsync=true;
static void shard_fileset_storage_enter(Oid shard) {(void) shard;}
static bool ShardStorageReleaseWriteLock(Oid shard) {(void) shard; return true;}
static int inject(const char *name) { const char *s=getenv("FAIL_IO"); return s && !strcmp(s,name); }
static void shard_checkpoint_demoted_writer(Oid shard) { if (inject("checkpoint")) exit(42); }
static size_t strlcpy(char *dst,const char *src,size_t sz) { size_t n=strlen(src); if(sz){size_t x=n<sz-1?n:sz-1;memcpy(dst,src,x);dst[x]=0;}return n; }
static int pg_mkdir_p(const char *dir,int mode) {char p[1024]; strlcpy(p,dir,sizeof(p)); for(char *c=p+1;*c;c++) if(*c=='/'){*c=0;if(mkdir(p,mode)&&errno!=EEXIST)return -1;*c='/';} return mkdir(p,mode) && errno!=EEXIST ? -1 : 0;}
static int fsync_fname_ext(const char *p,int isdir,int ignore,int level) {static int calls;int fd,r;(void)isdir;(void)ignore;(void)level;calls++;if(inject("dirsync") || (inject("dirsync_late") && calls==4) || (inject("dirsync_fifth") && calls==5)){errno=EIO;return -1;}fd=open(p,O_RDONLY|O_DIRECTORY);if(fd<0)return -1;r=fsync(fd);close(fd);return r;}
static int OpenTransientFile(const char *p,int flags) {static int collision;if(inject("open")){errno=EIO;return -1;}if(inject("openexist") && !collision++){errno=EEXIST;return -1;}return open(p,flags,0600);}
static int CloseTransientFile(int fd) {return close(fd);}
static int pg_fsync(int fd) {if(inject("filesync")){errno=EIO;return -1;}return fsync(fd);}
static int durable_rename(const char *a,const char *b,int level) {int r;(void)level;if(inject("rename")){errno=EIO;return -1;}r=rename(a,b);if(r==0 && inject("crash_rename"))_exit(99);return r;}
static ssize_t test_read(int fd,void *buf,size_t n) {if(inject("read")){errno=EIO;return -1;}return read(fd,buf,n);}
static ssize_t test_write(int fd,const void *buf,size_t n) {if(inject("write")){errno=ENOSPC;return -1;}if(inject("crash_write")){(void)write(fd,buf,n/2);_exit(99);}return write(fd,buf,n);}
#define read test_read
#define write test_write
''' + helpers + '\n'.join(role_functions) + r'''
int main(int argc,char **argv) {
 char path[1024],buf[512];int n;
 if(argc!=3)return 2;
 DataDir=argv[1];MyProcPid=getpid();
 if(getenv("FSYNC_OFF"))enableFsync=false;
 snprintf(path,sizeof(path),"%s/pg_parwal/42/marker",DataDir);
 if(!strcmp(argv[2],"write")){shard_marker_write(path,"1\n",2);return 0;}
 if(!strcmp(argv[2],"existing")){shard_marker_write_existing(path,"1\n",2);return 0;}
 if(!strcmp(argv[2],"remove")){shard_marker_remove(path);return 0;}
 if(!strcmp(argv[2],"bool")){printf("%d\n",shard_marker_read_bool(path));return 0;}
 if(!strcmp(argv[2],"read")){n=shard_marker_read(path,buf,sizeof(buf));printf("%d\n",n);return 0;}
 if(!strcmp(argv[2],"promote")){ShardPromotedMarkWrite(42,true);return 0;}
 if(!strcmp(argv[2],"demote")){ShardPromotedMarkWrite(42,false);return 0;}
 if(!strcmp(argv[2],"foreign")){ShardForeignMarkWrite(42,true);return 0;}
 if(!strcmp(argv[2],"role")){printf("%d %d\n",ShardPromotedMarkRead(42),ShardForeignMarkRead(42));return 0;}
 return 2;
}
'''
(base/'case.c').write_text(program)
subprocess.run(['cc','-std=c11','-g','-Wall','-Wextra','-Wno-unused-parameter',str(base/'case.c'),'-o',str(base/'case')], check=True)
data = base/'data'
data.mkdir(exist_ok=True)
marker = data/'pg_parwal/42/marker'
index = 0

def call(action, fail=None, expected=0):
    global index
    index += 1
    env = os.environ.copy()
    env.pop('FAIL_IO', None)
    env.pop('FSYNC_OFF', None)
    if fail == 'fsync_off': env['FSYNC_OFF'] = '1'
    elif fail: env['FAIL_IO'] = fail
    p = subprocess.run([str(base/'case'), str(data), action], env=env, capture_output=True, text=True)
    (base/f'{index:02}-{action}-{fail or "ok"}.log').write_text(f'rc={p.returncode}\nstdout={p.stdout}\nstderr={p.stderr}')
    assert p.returncode == expected, (action, fail, p.returncode, p.stderr)
    return p.stdout.strip()

call('existing', expected=42)
assert not marker.parent.exists(), 'existing-only write created a missing directory'
assert call('bool') == '0'
call('write')
assert marker.read_bytes() == b'1\n'
assert call('bool') == '1'
call('existing')
assert marker.read_bytes() == b'1\n'
call('write', 'openexist') # stale temp/PID collision must choose a new name
assert marker.read_bytes() == b'1\n'
for fault in ('write','filesync','rename','dirsync','fsync_off'):
    call('write', fault, 42)
    assert marker.read_bytes() == b'1\n', fault
# A post-rename directory sync error has an unknown durable outcome; the
# currently visible file is complete, and retry can finish it.
marker.write_bytes(b'old\n')
call('write', 'dirsync_late', 42)
assert marker.read_bytes() == b'1\n'
call('write')
# Process death, not power loss: before rename the old marker survives;
# after rename the complete new marker is visible, but durability is unknown.
marker.write_bytes(b'old\n')
call('write', 'crash_write', 99)
assert marker.read_bytes() == b'old\n'
call('write')
marker.write_bytes(b'old\n')
call('write', 'crash_rename', 99)
assert marker.read_bytes() == b'1\n'
call('write')
for fault in ('open','read'):
    call('bool', fault, 42)
marker.write_bytes(b'')
call('bool', expected=42)
marker.write_bytes(b'invalid\n')
call('bool', expected=42)
marker.unlink()
marker.symlink_to('/dev/null')
call('bool', expected=42)
marker.unlink()
call('write')
call('remove', 'dirsync', 42)
assert not marker.exists()
call('remove') # retry must sync the directory even though unlink returned ENOENT
assert call('bool') == '0'
# Exercise production role writers too, including an interrupted promotion.
call('promote')
assert call('role') == '1 0'
call('foreign', 'dirsync_late', 42)
assert call('role') == '1 1'  # visible after failed directory sync is unknown
call('foreign', 'filesync', 42)  # retry must not bypass an existing marker
call('foreign')
assert call('role') == '1 1'
call('promote', 'rename', 42)
assert call('role') == '1 1'  # replacement failed; foreign must survive
call('promote', 'dirsync_fifth', 42)
assert call('role') == '1 0'  # unknown outcome after foreign unlink
# This observed visible state after ERROR is not a proof of completed role
# publication; shared-memory publication and role concurrency need separate work.
call('promote')
call('demote', 'checkpoint', 42)
assert call('role') == '1 1'  # disk stays fenced until native crash redo is excluded
call('demote')
assert call('role') == '0 1'
print(f'PASS real marker file IO, process exit/retry, injected IO failures, malformed and symlink; fixture: {base}; PostgreSQL and rename wrappers are shims; no power-loss or database claim')
