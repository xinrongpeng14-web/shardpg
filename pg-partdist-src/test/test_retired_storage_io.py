"""Extract production retirement-marker I/O and run it against real temp files.
PG errors and CRC primitives are shims; this is not PG crash/power-loss proof.
"""
import re
import subprocess
import tempfile
from pathlib import Path

root = Path(__file__).resolve().parents[1]
source = (root/'src/replay/replay_schema.c').read_text()
marker = re.search(r'typedef struct RetiredStorageMarker\n\{.*?\} RetiredStorageMarker;', source, re.S).group()
functions = '\n'.join(re.search(r'(?:static (?:bool|void)|bool)\n'+name+r'\([^)]*\)\n\{.*?\n\}', source, re.S).group()
                      for name in ('retired_storage_read','PartDistReplayRetiredStoragePresent','retired_storage_write'))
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
typedef uint32_t uint32,Oid,pg_crc32c;
typedef uint64_t uint64;
typedef int64_t int64;
typedef struct {unsigned char data[16];} pg_uuid_t;
#define MAXPGPATH 1024
#define PARTITION_WAL_DIR "pg_parwal"
#define PG_BINARY 0
#define ERROR 1
#define OidIsValid(x) ((x)!=0)
static char *DataDir;
static uint64 system_id=1234;
#define GetSystemIdentifier() system_id
static jmp_buf failed;
#define ereport(level,args) longjmp(failed,1)
static uint32 checksum(uint32 c,const void *p,size_t n){
 const unsigned char *b=p;while(n--){c^=*b++;for(int i=0;i<8;i++)c=(c>>1)^((c&1)?0x82f63b78U:0);}return c;
}
#define INIT_CRC32C(c) ((c)=~0U)
#define COMP_CRC32C(c,p,n) ((c)=checksum(c,p,n))
#define FIN_CRC32C(c) ((c)^=~0U)
static int fault;
static int OpenTransientFile(const char *p,int flags){return open(p,flags,0600);}
static int CloseTransientFile(int fd){int r=close(fd);if(fault==3){fault=0;errno=EIO;return -1;}return r;}
static int pg_fsync(int fd){if(fault==2){fault=0;errno=EIO;return -1;}return fsync(fd);}
static ssize_t marker_write(int fd,const void *p,size_t n){
 if(fault==1){fault=0;return write(fd,p,n-1);}return write(fd,p,n);
}
static void durable_rename(const char *a,const char *b,int level){
 (void)level;if(fault==4){fault=0;errno=EIO;longjmp(failed,1);}
 assert(rename(a,b)==0);
 if(fault==5){fault=0;errno=EIO;longjmp(failed,1);}
 char dir[1024];snprintf(dir,sizeof(dir),"%s",b);*strrchr(dir,'/')=0;
 int fd=open(dir,O_RDONLY|O_DIRECTORY);assert(fd>=0&&fsync(fd)==0&&close(fd)==0);
}
#define write marker_write
''' + marker + '\n' + functions + r'''
#undef write
int main(int argc,char **argv){
 assert(argc==2);DataDir=argv[1];char p[2048];pg_uuid_t req={{1}};RetiredStorageMarker old,now;
 snprintf(p,sizeof(p),"%s/pg_parwal",DataDir);assert(!mkdir(p,0700));
 snprintf(p,sizeof(p),"%s/pg_parwal/42",DataDir);assert(!mkdir(p,0700));
 assert(!PartDistReplayRetiredStoragePresent(42));
 for(int i=1;i<=5;i++){
  fault=i;
  if(!setjmp(failed)){retired_storage_write(42,43,102013,&req);assert(!"fault must propagate");}
  fault=0;
  if(i<5)assert(!PartDistReplayRetiredStoragePresent(42));
  else assert(PartDistReplayRetiredStoragePresent(42)); /* rename done, reply unknown */
 }
 retired_storage_write(42,43,102013,&req);assert(retired_storage_read(42,&old));
 retired_storage_write(42,43,102013,&req);assert(retired_storage_read(42,&now)&&!memcmp(&old,&now,sizeof(old)));
 req.data[0]=2;
 if(!setjmp(failed)){retired_storage_write(42,43,102013,&req);assert(!"another request must be refused");}
 assert(retired_storage_read(42,&now)&&!memcmp(&old,&now,sizeof(old)));
 system_id++;
 if(!setjmp(failed)){retired_storage_read(42,&now);assert(!"foreign node must be refused");}
 system_id--;
 snprintf(p,sizeof(p),"%s/pg_parwal/42/retired_storage",DataDir);
 int fd=open(p,O_RDWR);assert(fd>=0);unsigned char b=99;assert(pwrite(fd,&b,1,20)==1&&fsync(fd)==0&&close(fd)==0);
 if(!setjmp(failed)){retired_storage_read(42,&now);assert(!"corrupt published history must not become missing");}
 assert(!truncate(p,7));
 if(!setjmp(failed)){retired_storage_read(42,&now);assert(!"partial published history must not become missing");}
 puts("PASS real-file retired marker: exact retry, foreign identity, CRC/partial history, short write/fsync/rename/directory-sync errors; PG error/CRC shims, no power-loss claim");
 return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p = Path(d)
    (p/'test.c').write_text(code)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Wno-format-truncation',
                    str(p/'test.c'),'-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test'),d],check=True)
