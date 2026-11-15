#!/usr/bin/env python3
"""Compile the real checkpoint reader/writer with PG error/allocator shims and injected POSIX failures. Does not model PostgreSQL page replay or power loss."""
from pathlib import Path
import re,subprocess,tempfile
base=Path(__file__).resolve().parents[1]
source=(base/'src/replay/replay_checkpoint.c').read_text()
source=re.sub(r'^#include .*\n','',source,flags=re.M)
def struct(name,header):
 s=(base/header).read_text();return re.search(r'typedef struct '+name+r'\n\{.*?\} '+name+';',s,re.S).group()
prefix=r'''
#define _GNU_SOURCE
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
#include <setjmp.h>
typedef uint32_t uint32,Oid,TransactionId,pg_crc32c;
typedef uint64_t uint64,XLogRecPtr,GlobalTransactionId;
#define MAXPGPATH 1024
#define PG_BINARY 0
#define PARTITION_WAL_DIR "pg_parwal"
#define APPLY_CHECKPOINT_FILENAME "apply_checkpoint"
#define APPLY_CHECKPOINT_MAGIC UINT32_C(0x4143484b)
#define APPLY_CHECKPOINT_VERSION 3
#define SHARD_XIDMAP_MAX_ENTRIES 1000000
#define OidIsValid(x) ((x)!=0)
#define palloc malloc
#define pfree free
static char *DataDir;
static jmp_buf error;
static int fault, seen_file, seen_dir;
static bool enableFsync=true;
#define PG_TRY() ((void)0)
#define PG_FINALLY() ((void)0)
#define PG_END_TRY() ((void)0)
#define ereport(level,args) longjmp(error,1)
#define elog(level,...) longjmp(error,1)
static bool ShardStorageTryWriteLock(Oid oid){(void)oid;return true;}
static bool ShardStorageReleaseWriteLock(Oid oid){(void)oid;return true;}
static uint32 crc32c(uint32 c,const char *p,size_t n){while(n--){c^=(unsigned char)*p++;for(int b=0;b<8;b++)c=(c>>1)^((c&1)?0x82f63b78:0);}return c;}
#define INIT_CRC32C(c) ((c)=0xffffffff)
#define COMP_CRC32C(c,p,n) ((c)=crc32c(c,p,n))
#define FIN_CRC32C(c) ((c)^=0xffffffff)
static int OpenTransientFile(const char*p,int f){if(fault==5&&(f&O_DIRECTORY)){errno=EACCES;return -1;}return open(p,f,0600);}
#define CloseTransientFile close
static int pg_fsync(int fd){struct stat st;assert(!fstat(fd,&st));if(S_ISDIR(st.st_mode)){seen_dir++;if(fault==2){errno=EIO;return -1;}}else {seen_file++;if(fault==1){errno=EIO;return -1;}}return fsync(fd);}
static ssize_t ck_read(int fd,void *p,size_t n){if(fault==3){fault=0;errno=EINTR;return -1;}if(n>7)n=7;return read(fd,p,n);}
static ssize_t ck_write(int fd,const void*p,size_t n){if(fault==4){errno=ENOSPC;return -1;}return write(fd,p,n);}
#define read ck_read
#define write ck_write
'''
main=r'''
#undef read
#undef write
#define MUST_ERROR(call) do {if(!setjmp(error)){call;assert(!"expected ERROR, not false or successful return");}}while(0)
int main(int argc,char**argv){
 assert(argc==2);DataDir=argv[1];char dir[MAXPGPATH],path[MAXPGPATH],backup[MAXPGPATH];
 snprintf(dir,sizeof(dir),"%s/pg_parwal",DataDir);assert(!mkdir(dir,0700));
 snprintf(dir,sizeof(dir),"%s/pg_parwal/42",DataDir);assert(!mkdir(dir,0700));
 snprintf(path,sizeof(path),"%s/pg_parwal/42/apply_checkpoint",DataDir);
 snprintf(backup,sizeof(backup),"%s/pg_parwal/42/saved",DataDir);
 ShardApplyCheckpoint in={.magic=APPLY_CHECKPOINT_MAGIC,.version=3,.shard_oid=42,.durable_part_lsn=73,.nxidmap=1},out;
 XidMapEntry x={.local_xid=27,.gxid=99},*xs=NULL;
 assert(!ReadApplyCheckpoint(42,&out,&xs));
 WriteApplyCheckpoint(&in,&x);assert(seen_file==1&&seen_dir==1);
 assert(ReadApplyCheckpoint(42,&out,&xs));assert(out.durable_part_lsn==73&&xs[0].gxid==99);free(xs);xs=NULL;
 assert(seen_file==2&&seen_dir==2);
 fault=3;assert(ReadApplyCheckpoint(42,&out,NULL));assert(fault==0); /* EINTR + short reads */
 for(int i=1;i<=2;i++){fault=i;MUST_ERROR(ReadApplyCheckpoint(42,&out,NULL));fault=0;}
 fault=5;MUST_ERROR(ReadApplyCheckpoint(42,&out,NULL));fault=0;
 for(int i=1;i<=2;i++){fault=i;MUST_ERROR(WriteApplyCheckpoint(&in,&x));fault=0;assert(ReadApplyCheckpoint(42,&out,NULL));}
 fault=4;MUST_ERROR(WriteApplyCheckpoint(&in,&x));fault=0;assert(ReadApplyCheckpoint(42,&out,NULL));
 fault=5;MUST_ERROR(WriteApplyCheckpoint(&in,&x));fault=0;assert(ReadApplyCheckpoint(42,&out,NULL));
 int fd=open(path,O_WRONLY|O_APPEND);assert(fd>=0&&write(fd,"x",1)==1);close(fd);MUST_ERROR(ReadApplyCheckpoint(42,&out,NULL));
 WriteApplyCheckpoint(&in,&x);fd=open(path,O_WRONLY);assert(fd>=0);assert(lseek(fd,sizeof(in)+8,SEEK_SET)>=0&&write(fd,"bad!",4)==4);close(fd);MUST_ERROR(ReadApplyCheckpoint(42,&out,NULL));
 WriteApplyCheckpoint(&in,&x);assert(!truncate(path,sizeof(in)-1));MUST_ERROR(ReadApplyCheckpoint(42,&out,NULL));
 WriteApplyCheckpoint(&in,&x);assert(!link(path,backup));MUST_ERROR(ReadApplyCheckpoint(42,&out,NULL));assert(!unlink(backup));
 assert(!rename(path,backup)&&!symlink(backup,path));MUST_ERROR(ReadApplyCheckpoint(42,&out,NULL));assert(!unlink(path)&&!rename(backup,path));
 pid_t pid=fork();assert(pid>=0);if(!pid){assert(ReadApplyCheckpoint(42,&out,NULL)&&out.durable_part_lsn==73);_exit(0);}int status;assert(waitpid(pid,&status,0)==pid&&WIFEXITED(status)&&!WEXITSTATUS(status));
 puts("PASS real checkpoint implementation: atomic round trip, independent-process read, EINTR/short read, CRC/length/truncation, links, file/directory sync, directory open and ENOSPC failures. PG error/allocator shims; no physical replay or power loss claim.");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(prefix+struct('XidMapEntry','include/shard_xidmap.h')+struct('ShardApplyCheckpoint','include/shard_replay.h')+source+main)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Wno-format-truncation',str(p/'case.c'),'-o',str(p/'case')],check=True)
 data=p/'data';data.mkdir();subprocess.run([str(p/'case'),str(data)],check=True)
