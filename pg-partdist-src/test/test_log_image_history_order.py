"""Actual C ordering regression: original PG WAL segment order is not the
replicated partition LSN order across writers. This tests only the bounded
index ordering/continuity check; real file and page proof is a cluster test.
"""
from pathlib import Path
import re,subprocess,tempfile
source=(Path(__file__).resolve().parents[1]/'src/replay/replica_log_image.c').read_text()
def fn(name):
 m=re.search(r'static (?:void|int)\s+'+name+r'\(.*?\n\}',source,re.S)
 assert m,name
 return m.group()
code=r'''
#include <assert.h>
#include <stdint.h>
#include <stdlib.h>
#include <setjmp.h>
typedef uint64_t uint64;
typedef struct { struct {uint64 partition_lsn;} header;long offset;int segment;} ImageHistoryEntry;
typedef struct {unsigned shard;ImageHistoryEntry *entries;int count;} ImageHistory;
static jmp_buf trap;
#define ereport(...) longjmp(trap,1)
'''+fn('image_history_cmp')+'\n'+fn('image_history_order')+r'''
#define REJECT(expr) do {if(!setjmp(trap)){expr;assert(!"invalid history accepted");}}while(0)
int main(void){
 ImageHistoryEntry records[1166];ImageHistory h={27054,records,1166};
 int slot=0;
 /* Actual order seen in the three retained physical streams: new leader
  * appends 1145..1147 in a PG WAL segment named before 1113..1144. */
 for(int i=1;i<=1112;i++)records[slot++]=(ImageHistoryEntry){{i},i*40,0};
 for(int i=1145;i<=1147;i++)records[slot++]=(ImageHistoryEntry){{i},i*40,1};
 for(int i=1113;i<=1144;i++)records[slot++]=(ImageHistoryEntry){{i},i*40,2};
 for(int i=1148;i<=1166;i++)records[slot++]=(ImageHistoryEntry){{i},i*40,3};
 assert(slot==1166);image_history_order(&h);
 for(int i=0;i<1166;i++)assert(records[i].header.partition_lsn==(uint64)i+1 && records[i].offset==(i+1)*40);
 assert(records[1144].segment==1 && records[1112].segment==2);
 records[1144].header.partition_lsn=1144;REJECT(image_history_order(&h));
 for(int i=0;i<1166;i++)records[i].header.partition_lsn=i+1;
 records[1165].header.partition_lsn=1167;REJECT(image_history_order(&h));
 records[1165].header.partition_lsn=UINT64_MAX;REJECT(image_history_order(&h));
 records[0].header.partition_lsn=0;REJECT(image_history_order(&h));
 return 0;
}
'''
with tempfile.TemporaryDirectory() as tmp:
 p=Path(tmp);(p/'test.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'test.c'),'-o',str(p/'test')],check=True)
 subprocess.run([str(p/'test')],check=True)
print('actual C cross-writer ordering and duplicate/gap rejection PASS')
