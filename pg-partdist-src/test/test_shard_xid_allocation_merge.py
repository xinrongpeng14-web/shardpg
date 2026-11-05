"""Production ring merge: delayed decision watermarks must not reuse local XIDs.
Exhaustive short-ring intervals include wrap; this does not emulate PG disk I/O.
"""
from pathlib import Path
import subprocess,tempfile
root=Path(__file__).resolve().parents[1]
code=r'''
#include "shard_xid_math.h"
#include <assert.h>
#include <stdio.h>
int main(void){
 uint32_t out=0;
#if SHARD_XID_TEST_BITS == 32
 assert(ShardXidMergeAlloc(0,16384,16384,8193,&out)&&out==16384);
 assert(ShardXidMergeAlloc(0,8193,16384,0,&out)&&out==16384);
 assert(ShardXidMergeAlloc(0,8193,16384,8194,&out)&&out==16384);
 assert(ShardXidMergeAlloc(0,16384,16384,20480,&out)&&out==20480);
 assert(!ShardXidMergeAlloc(0,8193,UINT32_C(0x80000003),0,&out));
 assert(!ShardXidMergeAlloc(0,8193,16384,1,&out));
 assert(ShardXidMergeAlloc(UINT32_MAX-20,8,UINT32_MAX-3,6,&out)&&out==8);
#else
 for(uint32_t anchor=3;anchor<=SHARD_XID_MASK;anchor++)
  for(uint32_t a=0;a<SHARD_XID_HALF;a++)
   for(uint32_t c=0;c<SHARD_XID_HALF;c++){
    uint32_t av=(anchor+a)&SHARD_XID_MASK,cv=(anchor+c)&SHARD_XID_MASK;
    if(av<3||cv<3)continue;
    for(uint32_t r=0;r<SHARD_XID_HALF;r+=11){
     uint32_t rv=(anchor+r)&SHARD_XID_MASK;if(rv<3)continue;
     uint32_t wanted=a>c?a:c;wanted=wanted>r?wanted:r;
     assert(ShardXidMergeAlloc(anchor,av,cv,rv,&out));
     assert(ShardXidDistance(anchor,out)==wanted);
    }
   }
#endif
 assert(ShardXidMergeAlloc(0,0,0,0,&out)&&out==3);
 puts("PASS production allocation/claim/received merge: no regression, conservative upgrade, wrap and half-circle rejection");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 for bits in (32,8):
  exe=p/f'case{bits}'
  subprocess.run(['cc','-O2','-std=c11','-Wall','-Wextra','-Werror',f'-DSHARD_XID_TEST_BITS={bits}','-I'+str(root/'include'),str(p/'case.c'),'-o',str(exe)],check=True)
  subprocess.run([str(exe)],check=True)
