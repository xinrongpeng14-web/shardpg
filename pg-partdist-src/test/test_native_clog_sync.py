"""Run the production native-close slot verifier on a real temporary file.
PG error/directory hooks are shims; this is not cluster or power-loss evidence.
"""
from pathlib import Path
import re
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = (root / 'src/shard_clog.c').read_text()
function = re.search(r'bool\nShardClogVerifyAndSyncVerdict\([^)]*\)\n\{.*?\n\}', source, re.S).group()
slot = re.search(r'typedef struct ShardClogSlot\n\{.*?\} ShardClogSlot;',
                 (root / 'include/shard_clog.h').read_text(), re.S).group()
code = r'''
#define _POSIX_C_SOURCE 200809L
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <setjmp.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/types.h>
#include <unistd.h>
typedef uint64_t uint64;typedef uint32_t uint32,Oid,TransactionId;
#define OidIsValid(o) ((o)>0)
#define TransactionIdIsNormal(x) ((x)>=3)
#define SHARD_CLOG_XIDS_PER_SEGMENT 131072
#define SHARD_CLOG_SLOT_SIZE 32
#define TXN_COMMITTED 2
#define TXN_ABORTED 3
#define ERROR 1
#define ereport(level,args) longjmp(jump,1)
static jmp_buf jump;
static char filename[128];
static int fault,opened,closed,synced,dirs,rootdirs,reads;
static int ShardClogOpenSegFile(Oid o,uint32 s,bool create){
 assert(o==42&&s==0&&!create);int fd=open(filename,O_RDONLY);if(fd>=0)opened++;return fd;
}
static ssize_t pg_pread(int fd,void *p,size_t len,off_t off){
 reads++;if(fault==1&&reads==1){errno=EINTR;return -1;}
 if(fault==2){errno=EIO;return -1;}if(fault==3)return pread(fd,p,len-1,off);
 return pread(fd,p,len,off);
}
static int pg_fsync(int fd){synced++;if(fault==4){errno=EIO;return -1;}return fsync(fd);}
static int CloseTransientFile(int fd){closed++;int rc=close(fd);if(fault==7){errno=EIO;return -1;}return rc;}
static void ShardClogFsyncDir(Oid o){assert(o==42);dirs++;if(fault==5)longjmp(jump,1);}
static void fsync_fname(const char *p,bool isdir){assert(!strcmp(p,"pg_shard_clog")&&isdir);rootdirs++;if(fault==6)longjmp(jump,1);}
''' + slot + '\n' + function + r'''
static void reset(int f){fault=f;opened=closed=synced=dirs=rootdirs=reads=0;}
static void write_slot(const ShardClogSlot *s){
 int fd=open(filename,O_RDWR);assert(fd>=0);
 assert(pwrite(fd,s,sizeof(*s),65536*32)==sizeof(*s));assert(fsync(fd)==0);assert(close(fd)==0);
}
int main(void){
 strcpy(filename,"/tmp/shardpg-native-slot-XXXXXX");int fd=mkstemp(filename);assert(fd>=0);close(fd);
 ShardClogSlot s={0};s.global_xid=114689;s.start_ts=3400008;s.commit_ts=3400009;s.status=2;
 write_slot(&s);
 for(int f=0;f<=7;f++){
  reset(f);bool expected_error=f==2||f>=4;
  if(setjmp(jump)==0){
   bool ok=ShardClogVerifyAndSyncVerdict(42,65536,114689,562949953550440ULL,3400008,true,3400009);
   assert(!expected_error);assert(ok==(f!=3));
   if(ok)assert(synced==1&&dirs==1&&rootdirs==1);
  }else assert(expected_error);
  assert(opened==1&&closed==1);
 }
 for(int field=0;field<5;field++){
  ShardClogSlot bad=s;
  if(field==0)bad.global_xid++;if(field==1)bad.start_ts++;if(field==2)bad.commit_ts=0;
  if(field==3)bad.status=3;if(field==4)bad.status=0;
  write_slot(&bad);reset(0);
  assert(!ShardClogVerifyAndSyncVerdict(42,65536,114689,562949953550440ULL,3400008,true,3400009));
  assert(!synced&&!dirs&&opened==closed);
 }
 s.global_xid=562949953550440ULL;write_slot(&s);reset(0);
 assert(ShardClogVerifyAndSyncVerdict(42,65536,114689,s.global_xid,3400008,true,3400009));
 s.status=3;s.commit_ts=0;write_slot(&s);reset(0);
 assert(ShardClogVerifyAndSyncVerdict(42,65536,114689,s.global_xid,3400008,false,0));
 assert(!ShardClogVerifyAndSyncVerdict(42,65536,114689,s.global_xid,3400008,true,0));
 unlink(filename);reset(0);
 assert(!ShardClogVerifyAndSyncVerdict(42,65536,114689,s.global_xid,3400008,false,0));
 puts("PASS production native slot confirmation: original logical/physical identity, timestamp/status, short read, EINTR/EIO, file/child/root directory sync and close errors; real temporary file, PG shims");
}
'''
with tempfile.TemporaryDirectory() as d:
    p = Path(d)
    (p/'test.c').write_text(code)
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror', '-Wno-misleading-indentation',
                    str(p/'test.c'), '-o', str(p/'test')], check=True)
    subprocess.run([str(p/'test')], check=True)
