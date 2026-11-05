"""Production registration, DDL enumeration and WAL replay matching.
PG hash/locks and WAL decoder are stubbed; this is not a multi-node test.
"""
from pathlib import Path
import re, subprocess, tempfile
s=(Path(__file__).resolve().parents[1]/'src/wal/partwal_sync.c').read_text()
functions=[]
for typ,name in [('void','PartWALSyncRegister'),('bool','PartWALSyncIsRegistered'),
                 ('int','PartWALSyncListPartitions'),('static bool','RecordTouchesPartition')]:
    m=re.search(typ+r'\s+'+name+r'\([^)]*\)\s*\{.*?\n\}',s,re.S)
    assert m,name
    functions.append(m.group())
code=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <setjmp.h>
typedef uint32_t Oid;typedef uint8_t uint8;typedef int ForkNumber,BlockNumber;
typedef struct {Oid spcOid,dbOid,relNumber;} RelFileLocator;
typedef struct {RelFileLocator locator;Oid partition_id;} PartWALRelEntry;
static PartWALRelEntry entries[16];static int nentries,lock,PartWALRelHash;
static struct {int *lock;} ctl={&lock},*PartWALCtl=&ctl;
static Oid MyDatabaseId=5;
typedef struct {int next;} HASH_SEQ_STATUS;
#define HASH_FIND 0
#define HASH_ENTER 1
#define LW_SHARED 1
#define LW_EXCLUSIVE 2
#define LWLockAcquire(p,m) assert(++*(p)==1)
#define LWLockRelease(p) assert(--*(p)==0)
#define RelFileNumberIsValid(x) ((x)!=0)
#define OidIsValid(x) ((x)!=0)
static jmp_buf error;
#define ereport(level,args) do {assert(!lock);longjmp(error,1);} while(0)
static void hash_seq_init(HASH_SEQ_STATUS *s,void *h){assert(h);s->next=0;}
static void hash_seq_term(HASH_SEQ_STATUS *s){s->next=nentries;}
static void *hash_seq_search(HASH_SEQ_STATUS *s){return s->next<nentries?&entries[s->next++]:NULL;}
static void *hash_search(void *h,const void *key,int mode,bool *found){
 assert(h&&lock);*found=false;
 for(int i=0;i<nentries;i++)if(!memcmp(&entries[i].locator,key,sizeof(RelFileLocator))){*found=true;return &entries[i];}
 if(mode==HASH_FIND)return NULL;
 assert(nentries<16);entries[nentries].locator=*(const RelFileLocator*)key;return &entries[nentries++];
}
typedef struct {RelFileLocator rlocator;} xl_smgr_create,xl_smgr_truncate;
typedef struct {bool block;uint8 rmid,info;RelFileLocator locator;} XLogReaderState;
#define RM_SMGR_ID 2
#define XLR_RMGR_INFO_MASK 0xf0
#define XLOG_SMGR_CREATE 0x10
#define XLOG_SMGR_TRUNCATE 0x20
#define XLogRecHasAnyBlockRefs(r) ((r)->block)
#define XLogRecGetRmid(r) ((r)->rmid)
#define XLogRecGetInfo(r) ((r)->info)
#define XLogRecGetDataLen(r) sizeof(RelFileLocator)
#define XLogRecGetData(r) (&(r)->locator)
#define XLogRecMaxBlockId(r) 0
static bool XLogRecGetBlockTagExtended(XLogReaderState*r,uint8 i,RelFileLocator*l,ForkNumber*f,BlockNumber*b,void*x){assert(!i&&!x);*l=r->locator;*f=0;*b=1;return true;}
''' .replace('static PartWALRelEntry entries[16];static int nentries,lock,PartWALRelHash;',
'''static PartWALRelEntry entries[16];static int nentries,lock;
static void *PartWALRelHash=entries;''') + '\n'.join(functions)+r'''
int main(void){
 RelFileLocator a={1663,5,18038},b={1663,6,18038},c={9999,5,18038};Oid out[8];
 PartWALSyncRegister(100,&a);PartWALSyncRegister(100,&a);
 assert(nentries==1 && PartWALSyncIsRegistered(&a));
 assert(!PartWALSyncIsRegistered(&b)&&!PartWALSyncIsRegistered(&c));
 for(int block=0;block<2;block++)for(int mode=0;mode<2;mode++){
  XLogReaderState r={block,RM_SMGR_ID,mode?XLOG_SMGR_CREATE:XLOG_SMGR_TRUNCATE,a};
  assert(RecordTouchesPartition(&r,100));assert(!RecordTouchesPartition(&r,101));
  r.locator=b;assert(!RecordTouchesPartition(&r,100));
  r.locator=c;assert(!RecordTouchesPartition(&r,100));
 }
 assert(PartWALSyncListPartitions(out,8)==1&&out[0]==100);
 MyDatabaseId=6;assert(PartWALSyncListPartitions(out,8)==0);
 /* A second managed database cannot share the shard-OID storage namespace. */
 if(!setjmp(error)){PartWALSyncRegister(100,&b);abort();}
 assert(nentries==1&&!lock);
 if(!setjmp(error)){PartWALSyncRegister(200,&a);abort();}
 assert(entries[0].partition_id==100&&!lock);
 MyDatabaseId=5;PartWALSyncRegister(100,&c);assert(nentries==2);
 assert(PartWALSyncListPartitions(out,8)==1&&out[0]==100);
 puts("PASS production full-locator registration, DB-local enumeration, heap/SMGR recovery selection and collision rejection; PG boundaries stubbed");
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'case.c').write_text(code)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
    subprocess.run([str(p/'case')],check=True)
