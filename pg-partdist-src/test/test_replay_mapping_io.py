"""Production locmap recovery read against real files; PG I/O error shims.
No database crash or real power-loss claim.
"""
import re
import subprocess
import tempfile
from pathlib import Path

root = Path(__file__).resolve().parents[1]
source = (root/'src/replay/shard_replay.c').read_text()
header = (root/'include/shard_replay.h').read_text()
structs = '\n'.join(re.search(r'typedef struct '+name+r'\n\{.*?\} '+name+';', header, re.S).group()
                    for name in ('LocMapEntry', 'ReplayLocMapFile'))
functions = '\n'.join(re.search(r'bool\n'+name+r'\([^)]*\)\n\{.*?\n\}', source, re.S).group()
                      for name in ('ShardReplayReadLocMap','ShardReplayReadLocMapForRecovery'))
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
#include <sys/stat.h>
#include <errno.h>
#include <setjmp.h>
typedef uint8_t uint8;
typedef uint16_t uint16;
typedef uint32_t uint32,Oid;
typedef int32_t int32;
typedef uint64_t uint64;
typedef struct {Oid spcOid,dbOid,relNumber;} RelFileLocator;
#define MAXPGPATH 1024
#define PARTITION_WAL_DIR "pg_parwal"
#define REPLAY_LOCMAP_FILENAME "locmap"
#define REPLAY_LOCMAP_MAGIC UINT32_C(0x4C4D4150)
#define REPLAY_LOCMAP_VERSION UINT32_C(3)
#define SHARD_FILESET_MAX_RELS 32
#define PG_BINARY 0
static char *DataDir;
static bool enableFsync=true;
static int fault,closes;
static jmp_buf failed;
static int OpenTransientFile(const char *p,int f){return open(p,f);}
static int CloseTransientFile(int fd){int r=close(fd);closes++;if(fault==2&&closes==2){errno=EIO;return -1;}return r;}
static int pg_fsync(int fd){if(fault==1){errno=EIO;return -1;}return fsync(fd);}
static void fsync_fname(const char *dir,bool isdir){
 assert(isdir);if(fault==3)longjmp(failed,1);
 int fd=open(dir,O_RDONLY|O_DIRECTORY);assert(fd>=0&&fsync(fd)==0&&close(fd)==0);
 if(fault==4){char a[2048],b[2048];snprintf(a,sizeof(a),"%s/locmap",dir);snprintf(b,sizeof(b),"%s/old",dir);assert(!rename(a,b));int in=open(b,O_RDONLY),out=open(a,O_WRONLY|O_CREAT|O_EXCL,0600);assert(in>=0&&out>=0);char bytes[2048];ssize_t n=read(in,bytes,sizeof(bytes));assert(n>0&&write(out,bytes,n)==n);assert(!fsync(out)&&!close(in)&&!close(out));}
}
''' + structs + '\n' + functions + r'''
int main(int argc,char **argv){
 assert(argc==2);DataDir=argv[1];char p[2048],backup[2048];const char *reason=NULL;
 ReplayLocMapFile m={0},got;assert(sizeof(m)==920);
 snprintf(p,sizeof(p),"%s/pg_parwal",DataDir);assert(!mkdir(p,0700));
 snprintf(p,sizeof(p),"%s/pg_parwal/42",DataDir);assert(!mkdir(p,0700));
 assert(!ShardReplayReadLocMapForRecovery(42,&got,&reason)&&reason);
 snprintf(p,sizeof(p),"%s/pg_parwal/42/locmap",DataDir);
 m.magic=REPLAY_LOCMAP_MAGIC;m.version=3;m.shard_oid=42;m.npairs=1;m.base_part_lsn=577;
 int fd=open(p,O_WRONLY|O_CREAT|O_EXCL,0600);assert(fd>=0&&write(fd,&m,sizeof(m))==sizeof(m)&&!fsync(fd)&&!close(fd));
 assert(ShardReplayReadLocMapForRecovery(42,&got,&reason)&&!reason&&!memcmp(&m,&got,sizeof(m)));
 for(int f=1;f<=4;f++){
  fault=f;closes=0;
  if(!setjmp(failed)){assert(!ShardReplayReadLocMapForRecovery(42,&got,&reason));assert(f!=3);}
  else assert(f==3);
  fault=0;closes=0;assert(ShardReplayReadLocMapForRecovery(42,&got,&reason));
 }
 enableFsync=false;assert(!ShardReplayReadLocMapForRecovery(42,&got,&reason));enableFsync=true;
 snprintf(backup,sizeof(backup),"%s/pg_parwal/42/copy",DataDir);
 assert(!rename(p,backup)&&!symlink(backup,p));assert(!ShardReplayReadLocMapForRecovery(42,&got,&reason));assert(!unlink(p)&&!rename(backup,p));
 assert(!link(p,backup));assert(!ShardReplayReadLocMapForRecovery(42,&got,&reason));assert(!unlink(backup));
 assert(!truncate(p,sizeof(m)+1));assert(!ShardReplayReadLocMapForRecovery(42,&got,&reason));
 assert(!truncate(p,7));assert(!ShardReplayReadLocMapForRecovery(42,&got,&reason));
 puts("PASS locmap recovery real-file read: fsync/close/dirsync, concurrent replacement, disabled fsync, symlink/hardlink, length and missing-history refusal; no power-loss claim");
 return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p = Path(d)
    (p/'test.c').write_text(code)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Wno-format-truncation',str(p/'test.c'),'-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test'),d],check=True)
