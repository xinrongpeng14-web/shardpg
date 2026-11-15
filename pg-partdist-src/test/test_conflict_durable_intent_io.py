"""Exercise the production durable-intent IO helper with disposable files.

PostgreSQL errors and the separate CRC reader are stubs; this is not a
multi-node recovery test. CONF_TEST_DIR retains the compiled fixture/logs.
"""
import os
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
src = (root / 'src/wal/partwal_conflict.c').read_text()
start = src.index('bool\nPartWALConflictReadDurable(')
end = src.index('\nstatic void\nwrite_intent(', start)
helper = src[start:end]
sync_start = src.index('static int\nconflict_strict_fsync(')
sync_end = src.index('static int\nconflict_strict_fsync_dir(', sync_start)
sync_helper = src[sync_start:sync_end]
base = Path(os.environ.get('CONF_TEST_DIR') or tempfile.mkdtemp(prefix='conflict-sync-'))
base.mkdir(parents=True, exist_ok=True)
stub = r'''
#define _GNU_SOURCE
#include <errno.h>
#include <fcntl.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
#define MAXPGPATH 1024
#define CONFLICT_FILE "intent"
#define ERROR 1
#define PG_TRY() ((void)0)
#define PG_FINALLY() ((void)0)
#define PG_END_TRY() ((void)0)
#define ereport(level,args) do {fprintf(stderr,"error line %d errno %d\n",__LINE__,errno); exit(42);} while(0)
typedef unsigned Oid;
typedef struct { int unused; } PartWALConflictIntent;
static const char *DataDir;
static bool enableFsync = true;
static void conflict_paths(Oid id, char *dir, char *path) {
    snprintf(dir, MAXPGPATH, "%s/%u", DataDir,id);
    snprintf(path, MAXPGPATH, "%s/intent",dir);
}
static bool PartWALConflictRead(Oid id, PartWALConflictIntent *out) {
    char dir[MAXPGPATH], path[MAXPGPATH], b; int fd;
    (void)out; conflict_paths(id,dir,path); fd=open(path,O_RDONLY|O_NOFOLLOW);
    if(fd<0) return false;
    if(read(fd,&b,1)!=1 || b!='X') {close(fd); exit(42);}
    close(fd); return true;
}
static int pg_fsync(int fd) {
    if(getenv("FAIL_FILE")){errno=EIO;return -1;} return fsync(fd);
}
static int wrapped_fsync(int fd) {
    struct stat st;
    if(fstat(fd,&st)==0 && ((S_ISDIR(st.st_mode) && getenv("FAIL_DIR")) ||
                            (!S_ISDIR(st.st_mode) && getenv("FAIL_RAW_FILE"))))
        {errno=EIO;return -1;}
    return fsync(fd);
}
#define fsync wrapped_fsync
''' + sync_helper + helper + r'''
int main(int argc,char **argv) {
    PartWALConflictIntent v;
    if(argc!=2) return 2;
    DataDir=argv[1];
    if(getenv("FSYNC_OFF")) enableFsync=false;
    printf("present=%d\n",PartWALConflictReadDurable(42,&v));
    return 0;
}
'''
(base / 'case.c').write_text(stub)
subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', str(base/'case.c'), '-o', str(base/'case')], check=True)
data = base / 'data'
data.mkdir(exist_ok=True)
directory = data / '42'
intent = directory / 'intent'

def run(name, expected, flags=None, output=None):
    env = os.environ.copy()
    for key in ('FAIL_FILE','FAIL_RAW_FILE','FAIL_DIR','FSYNC_OFF'):
        env.pop(key, None)
    if flags:
        env[flags] = '1'
    p = subprocess.run([str(base/'case'), str(data)], env=env, capture_output=True, text=True)
    (base / (name + '.log')).write_text(f'rc={p.returncode}\nstdout={p.stdout}stderr={p.stderr}')
    assert p.returncode == expected, (name,p.returncode,p.stderr)
    if output is not None:
        assert p.stdout.strip() == output, (name,p.stdout)

run('missing-directory', 42)
directory.mkdir()
run('absent', 0, output='present=0')
run('absent-dirsync-failure', 42, 'FAIL_DIR')
intent.write_bytes(b'X')
run('present', 0, output='present=1')
run('file-sync-failure', 42, 'FAIL_FILE')
run('raw-file-sync-failure', 42, 'FAIL_RAW_FILE')
run('directory-sync-failure', 42, 'FAIL_DIR')
run('fsync-disabled', 42, 'FSYNC_OFF')
run('retry', 0, output='present=1')
intent.write_bytes(b'bad')
run('invalid', 42)
intent.unlink()
intent.symlink_to('/dev/null')
run('symlink', 42)
print('durable intent IO cases passed; CRC and PostgreSQL locks are stubs')
