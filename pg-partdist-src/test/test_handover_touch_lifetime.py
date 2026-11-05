"""Production touched-state lifetime: harmless handovers cannot mask physical WAL.
The extracted allocator/state helper is exercised across duplicate touches,
commit retry, transaction reset and capacity growth; this is not a cluster test.
"""
from pathlib import Path
import re,subprocess,tempfile
source=(Path(__file__).resolve().parents[1]/'src/wal/partwal_sync.c').read_text()
def extract(name):
 m=re.search(r'(?:static )?(?:void|bool)\s+'+name+r'\([^)]*\)\s*\{.*?\n\}',source,re.S)
 assert m,name
 return m.group()
code=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
typedef uint32_t Oid;
typedef uint8_t uint8;
typedef uint32_t uint32;
#define TransactionIdIsNormal(x) ((x)>=3)
#define PARTWAL_CTRL_FILESET_UPDATE 1
#define PARTWAL_CTRL_ABORT_METADATA 10
#define PARTWAL_FSUPD_PRIMARY_HANDOVER 4
#define SHARD_FILESET_MAX_RELS 32
#define PARTWAL_ABORT_METADATA_LIMIT 4096
typedef struct { uint32_t nrels; uint16_t flags,reserved; } PartWALCtrlFilesetUpdate;
typedef struct { uint32_t version,count; } PartWALCtrlAbortMetadata;
typedef struct { uint32_t sxid,reserved; uint64_t start_ts; } PartWALAbortMetadataEntry;
#define PartWALCtrlFilesetUpdateSize(n) (sizeof(PartWALCtrlFilesetUpdate)+(size_t)(n)*16)
typedef void *MemoryContext;
#define TopMemoryContext NULL
#define palloc malloc
#define repalloc realloc
static MemoryContext MemoryContextSwitchTo(MemoryContext m){return m;}
static Oid *partwal_my_touched;
static bool *partwal_my_may_modify;
static int partwal_my_ntouched,partwal_my_touched_cap;
'''+extract('PartWALCtrlMayModifyPages')+'\n'+extract('PartWALNoteTouchedMode')+'\n'+extract('PartWALNoteTouched')+'\n'+extract('PartWALNoteMetadataPartition')+r'''
int main(void){
 struct { PartWALCtrlAbortMetadata header; PartWALAbortMetadataEntry entries[2]; }
 repair={{1,2},{{100,0,777},{101,0,888}}};
 char handover[24]={0};
 PartWALCtrlFilesetUpdate *h=(void *)handover;h->nrels=1;h->flags=PARTWAL_FSUPD_PRIMARY_HANDOVER;
 assert(!PartWALCtrlMayModifyPages(PARTWAL_CTRL_FILESET_UPDATE,handover,sizeof(handover)));
 h->reserved=1;assert(PartWALCtrlMayModifyPages(PARTWAL_CTRL_FILESET_UPDATE,handover,sizeof(handover)));
 assert(!PartWALCtrlMayModifyPages(PARTWAL_CTRL_ABORT_METADATA,(void *)&repair,sizeof(repair)));
 PartWALNoteTouchedMode(8,PartWALCtrlMayModifyPages(PARTWAL_CTRL_ABORT_METADATA,(void *)&repair,sizeof(repair)));
 assert(partwal_my_ntouched==1&&!partwal_my_may_modify[0]);
 PartWALNoteTouched(8);
 PartWALNoteTouchedMode(8,PartWALCtrlMayModifyPages(PARTWAL_CTRL_ABORT_METADATA,(void *)&repair,sizeof(repair)));
 assert(partwal_my_may_modify[0]); /* real DATA cannot be hidden by repair */
 partwal_my_ntouched=0;
 assert(PartWALCtrlMayModifyPages(PARTWAL_CTRL_ABORT_METADATA,NULL,0));
 assert(PartWALCtrlMayModifyPages(PARTWAL_CTRL_ABORT_METADATA,(void *)&repair,sizeof(repair)-1));
 repair.header.count=4097;assert(PartWALCtrlMayModifyPages(10,(void *)&repair,sizeof(repair)));repair.header.count=2;
 repair.header.version=2;assert(PartWALCtrlMayModifyPages(10,(void *)&repair,sizeof(repair)));repair.header.version=1;
 repair.entries[1].sxid=100;assert(PartWALCtrlMayModifyPages(10,(void *)&repair,sizeof(repair)));repair.entries[1].sxid=101;
 repair.entries[0].reserved=1;assert(PartWALCtrlMayModifyPages(10,(void *)&repair,sizeof(repair)));repair.entries[0].reserved=0;
 repair.entries[0].start_ts=0;assert(PartWALCtrlMayModifyPages(10,(void *)&repair,sizeof(repair)));repair.entries[0].start_ts=777;
 assert(PartWALCtrlMayModifyPages(99,(void *)&repair,sizeof(repair)));

 PartWALNoteTouchedMode(7,false);
 assert(partwal_my_ntouched==1 && !partwal_my_may_modify[0]);
 /* PRE_COMMIT sees the same classification after the emitter scope ended. */
 PartWALNoteTouchedMode(7,false);
 assert(partwal_my_ntouched==1 && !partwal_my_may_modify[0]);
 PartWALNoteTouched(7);
 PartWALNoteTouchedMode(7,false);
 assert(partwal_my_ntouched==1 && partwal_my_may_modify[0]);
 for(Oid i=10;i<80;i++) PartWALNoteTouchedMode(i,i%2);
 for(int i=1;i<partwal_my_ntouched;i++)
  assert(partwal_my_may_modify[i]==(bool)(partwal_my_touched[i]%2));
 partwal_my_ntouched=0;
 PartWALNoteMetadataPartition(88);PartWALNoteMetadataPartition(88);
 assert(partwal_my_ntouched==1&&!partwal_my_may_modify[0]);
 PartWALNoteTouched(88);PartWALNoteMetadataPartition(88);
 assert(partwal_my_may_modify[0]); /* recovery cannot hide real physical work */
 partwal_my_ntouched=0; /* transaction end: reused slots must be reclassified */
 PartWALNoteTouchedMode(99,false);
 assert(partwal_my_ntouched==1 && !partwal_my_may_modify[0]);
 PartWALNoteTouched(100);PartWALNoteTouchedMode(100,false);
 assert(partwal_my_may_modify[1]);
 free(partwal_my_touched);free(partwal_my_may_modify);
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
print('PASS production metadata-only CTRL classification, touched lifetime and DATA precedence')
