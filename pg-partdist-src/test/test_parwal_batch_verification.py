"""Production batch verifier over real temporary segment files.

PG checkpoint/catalog boundaries are instrumented; verifies byte comparisons,
one scan/sync, non-contiguous descriptors, missing/torn/conflicting records and I/O failure order.
Actual SQL recovery integration is tested separately in the disposable cluster.
"""
from pathlib import Path
import re
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = (root/'src/raft_boundary.c').read_text()
header = (root/'include/partition_wal_header.h').read_text()
interface = (root/'include/shard_native_storage.h').read_text()
def struct(s, name):
    return re.search(r'typedef struct '+name+r'\n\{.*?\} '+name+r';', s, re.S).group()
body = re.search(r'static bool\npartwal_verify_present_batch_locked\([^)]*\)\n\{.*?\n\}', source, re.S).group()
code = r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>
#include <setjmp.h>
#include <errno.h>
typedef uint8_t uint8;
typedef uint32_t Oid,RelFileNumber,uint32;
typedef uint64_t uint64,XLogRecPtr,GlobalTransactionId;
typedef char PartWALSegName[25];
#define MAXPGPATH 1024
#define PARTITION_WAL_DIR "pg_parwal"
#define PARTWAL_MAGIC UINT32_C(0x50415254)
#define PARTWAL_RECORD_VERSION_2 2
#define PARTWAL_RECORD_VERSION_3 3
#define lengthof(a) (sizeof(a)/sizeof((a)[0]))
#define palloc0(n) calloc(1,n)
#define PG_BINARY 0
#define PG_UINT64_MAX UINT64_MAX
static jmp_buf failure;
static jmp_buf *exception_target;
static void raise_error(void)
{
    if (exception_target)
        longjmp(*exception_target, 1);
    longjmp(failure, 1);
}
#define PG_TRY() do { jmp_buf local; jmp_buf *outer = exception_target; \
    int raised = setjmp(local); bool rethrow = false; \
    if (!raised) { exception_target = &local;
#define PG_CATCH() } else { exception_target = outer;
#define PG_FINALLY() } { exception_target = outer; rethrow = raised != 0;
#define PG_END_TRY() } exception_target = outer; if (rethrow) raise_error(); } while (0)
#define PG_RE_THROW() raise_error()
#define InvalidXLogRecPtr 0
#define ERROR 1
#define Min(a,b) ((a)<(b)?(a):(b))
#define pfree free
#define CHECK_FOR_INTERRUPTS() ((void)0)
#define ereport(level,args) raise_error()
#define elog(...) raise_error()
''' + struct(header,'PartWALRecord') + struct(header,'PartWALCheckpointFile') + struct(interface,'PartWALVerifyRecord') + r'''
static char *DataDir;
static char segment[MAXPGPATH];
static int scans,syncs,dirs,checkpoints,fail_kind;
static bool checkpoint_present=true;
static uint64 checkpoint_lsn=32;
static GlobalTransactionId PartWALRecordGxid(const PartWALRecord*r){return r->gxid;}
static void PartWALDeferSyncPartition(Oid p){assert(p==42);}
static bool ReadPartWALCheckpointDurable(Oid p,PartWALCheckpointFile*c){assert(p==42);memset(c,0,sizeof(*c));c->relfilenode=p;c->last_part_lsn=checkpoint_lsn;return checkpoint_present;}
static PartWALSegName *PartWALListSegmentsStrict(Oid p,int*n){assert(p==42);scans++;*n=1;PartWALSegName*s=calloc(1,sizeof(*s));strcpy(s[0],"000000010000000000000001");return s;}
static int OpenTransientFile(const char*p,int f){return open(p,f);}
static int CloseTransientFile(int f){int r=close(f);if(fail_kind==4){errno=EIO;return -1;}return r;}
static int partwal_strict_fsync(int f){syncs++;if(fail_kind==1){errno=EIO;return -1;}return fsync(f);}
static int partwal_strict_fsync_dir(const char*p){dirs++;if(fail_kind==2){errno=EIO;return -1;}int f=open(p,O_RDONLY|O_DIRECTORY);assert(f>=0);int r=fsync(f);close(f);return r;}
static void WritePartWALCheckpoint(Oid p,RelFileNumber r,XLogRecPtr w,uint64 n){(void)w;assert(p==42&&r==42&&syncs>0&&dirs>=1);if(fail_kind==3)raise_error();checkpoints++;checkpoint_lsn=n;}
static void partwal_read_exact_at(int fd,const char*p,void*b,size_t n,off_t off){(void)p;assert(pread(fd,b,n,off)==(ssize_t)n);}

typedef struct {int fd;uint64 last_partition_lsn;} PartitionWALWriter;
static int appended;
static PartitionWALWriter *CreatePartitionWALWriter(Oid p,RelFileNumber r){assert(p==42&&r==42);PartitionWALWriter*w=calloc(1,sizeof(*w));w->fd=open(segment,O_WRONLY|O_APPEND);assert(w->fd>=0);w->last_partition_lsn=checkpoint_lsn;return w;}
static bool AppendPartWALRecordAt(PartitionWALWriter*w,uint64 l,XLogRecPtr orig,uint8 rm,uint8 info,const char*body,uint32 n,GlobalTransactionId gx,uint8 flags){
 assert(l==w->last_partition_lsn+1);PartWALRecord r={.magic=PARTWAL_MAGIC,.partition_id=42,.orig_lsn=orig,.partition_lsn=l,.rmid=rm,.info=info,.version=3,.flags=flags,.data_len=n,.gxid=gx};
 assert(write(w->fd,&r,sizeof(r))==sizeof(r)&&write(w->fd,body,n)==n);w->last_partition_lsn=l;appended++;return true;
}
static void FlushPartitionWALWriter(PartitionWALWriter*w,bool sync){assert(sync);assert(!fsync(w->fd));checkpoint_lsn=w->last_partition_lsn;}
static void DestroyPartitionWALWriter(PartitionWALWriter*w){assert(w->fd<0);free(w);}
static void AbandonPartitionWALWriter(PartitionWALWriter*w){if(w->fd>=0)close(w->fd);free(w);}
''' + re.search(r'static int\npartwal_open_verified_segment\([^)]*\)\n\{.*?\n\}',source,re.S).group() + '\n' + source[source.index('#define PARTWAL_VERIFY_READ_WINDOW'):source.index('/*\n * Verify the RDL copy against physical ParWAL')] + body + r'''
static uint64 through;
static void reset(void){scans=syncs=dirs=checkpoints=fail_kind=0;checkpoint_present=true;checkpoint_lsn=32;}
static void emit(int count,bool duplicate,bool torn){
 int fd=open(segment,O_WRONLY|O_CREAT|O_TRUNC,0600);assert(fd>=0);
 for(int i=1;i<=count;i++){
  PartWALRecord r={.magic=PARTWAL_MAGIC,.partition_id=42,.orig_lsn=(uint64)i*100,.partition_lsn=i,.rmid=1,.info=2,.version=3,.flags=4,.data_len=8,.gxid=1000+i};
  uint64 bytes=5000+i;assert(write(fd,&r,sizeof(r))==sizeof(r));assert(write(fd,&bytes,8)==8);
  if(duplicate&&i==7){assert(write(fd,&r,sizeof(r))==sizeof(r));assert(write(fd,&bytes,8)==8);}
 }
 if(torn){assert(write(fd,"bad",3)==3);}
 assert(!fsync(fd));assert(!close(fd));
}
int main(int argc,char**argv){
 assert(argc==2);DataDir=argv[1];char p[MAXPGPATH];snprintf(p,sizeof(p),"%s/pg_parwal",DataDir);assert(!mkdir(p,0700));strcat(p,"/42");assert(!mkdir(p,0700));snprintf(segment,sizeof(segment),"%s/000000010000000000000001",p);
 PartWALVerifyRecord r[32];uint64 bytes[32];
 for(int i=0;i<32;i++){bytes[i]=5001+i;r[i]=(PartWALVerifyRecord){.plsn=i+1,.orig_lsn=(i+1)*100,.gxid=1001+i,.rmid=1,.info=2,.flags=4,.len=8,.data=(char*)&bytes[i]};}
 reset();emit(32,false,false);assert(partwal_verify_present_batch_locked(42,r,32,false,false,&through,0));assert(scans==1&&syncs==1&&dirs==2&&checkpoints==1&&through==32);
 reset();assert(partwal_verify_present_batch_locked(42,r,32,false,true,&through,0));
 assert(through==32&&scans==1&&syncs==1&&dirs==1&&checkpoints==0);
 reset();assert(partwal_verify_present_batch_locked(42,r,32,false,true,&through,32)&&through==32);
 reset();assert(!partwal_verify_present_batch_locked(42,r,31,false,true,&through,31));
 assert(!checkpoints&&!through); /* A physical suffix cannot be ignored by the peer-drain proof. */
 reset();checkpoint_lsn=31;assert(!partwal_verify_present_batch_locked(42,r,32,false,true,&through,0));
 assert(through==0&&scans==0&&checkpoints==0);
 reset();r[1]=r[0];assert(!partwal_verify_present_batch_locked(42,r,32,false,false,&through,0));
 assert(through==0&&scans==0&&checkpoints==0);r[1]=(PartWALVerifyRecord){.plsn=2,.orig_lsn=200,.gxid=1002,.rmid=1,.info=2,.flags=4,.len=8,.data=(char*)&bytes[1]};
 reset();checkpoint_lsn=31;assert(partwal_verify_present_batch_locked(42,r,32,false,false,&through,0)&&checkpoint_lsn==32);
 reset();emit(31,false,false);assert(!partwal_verify_present_batch_locked(42,r,32,false,false,&through,0)&&!checkpoints);
 reset();emit(32,false,true);assert(!partwal_verify_present_batch_locked(42,r,32,false,false,&through,0)&&!checkpoints);
 reset();checkpoint_present=false;assert(!partwal_verify_present_batch_locked(42,r,32,false,false,&through,0)&&!scans&&!checkpoints);
 reset();checkpoint_lsn=10;assert(!partwal_verify_present_batch_locked(42,r,32,false,false,&through,0)&&!scans&&!checkpoints);
 reset();emit(32,true,false);if(!setjmp(failure)){partwal_verify_present_batch_locked(42,r,32,false,false,&through,0);assert(!"duplicate physical record accepted");}assert(!checkpoints);
 reset();emit(32,false,false);bytes[15]^=1;if(!setjmp(failure)){partwal_verify_present_batch_locked(42,r,32,false,false,&through,0);assert(!"bad bytes accepted");}assert(!checkpoints);bytes[15]^=1;
 reset();r[15].gxid++;if(!setjmp(failure)){partwal_verify_present_batch_locked(42,r,32,false,false,&through,0);assert(!"bad header accepted");}assert(!checkpoints);r[15].gxid--;
 for(int f=1;f<=4;f++){reset();fail_kind=f;if(!setjmp(failure)){partwal_verify_present_batch_locked(42,r,32,false,false,&through,0);assert(!"I/O failure acknowledged");}assert(!checkpoints);}
 reset();assert(partwal_verify_present_batch_locked(42,r,32,false,false,&through,0)&&checkpoints==1);
 reset();emit(3,false,false);checkpoint_lsn=3;appended=0;assert(partwal_verify_present_batch_locked(42,r,32,true,false,&through,0)&&scans==1&&appended==29&&checkpoint_lsn==32);
 reset();appended=0;assert(partwal_verify_present_batch_locked(42,r,32,true,false,&through,0)&&appended==0);
 reset();emit(3,false,false);checkpoint_lsn=2;appended=0;
 assert(partwal_verify_present_batch_locked(42,r,32,true,false,&through,0)&&appended==29&&checkpoint_lsn==32);
 reset();emit(3,false,true);checkpoint_lsn=3;appended=0;assert(!partwal_verify_present_batch_locked(42,r,32,true,false,&through,0)&&appended==0);
 reset();emit(3,false,false);checkpoint_lsn=3;appended=0;r[3].plsn=5;assert(!partwal_verify_present_batch_locked(42,r,32,true,false,&through,0)&&appended==0);r[3].plsn=4;
 puts("PASS production ParWAL batch scan over real files: exact 32 records, present-only proof, repeated descriptor refusal, one segment sync, checkpoint ordering, missing/torn/duplicate/conflicting rejection and simulated sync/dir/checkpoint/close failures. PG boundaries instrumented; not power loss.");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p = Path(d)
    (p/'case.c').write_text(code)
    subprocess.run(['cc','-D_GNU_SOURCE','-std=c11','-Wall','-Wextra',str(p/'case.c'),'-o',str(p/'case')],check=True)
    subprocess.run([str(p/'case'), d],check=True)
