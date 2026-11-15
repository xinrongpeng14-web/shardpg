"""Compile and exercise the exact production flat descriptor parser in a disposable container."""
import hashlib
import json
import os
from pathlib import Path
import subprocess
import time
import traceback

root=Path('/work/scale-e2e-v8')
run_name=os.environ.get('SHARDPG_DESCRIPTOR_TEST_RUN','data-descriptor-r649')
assert run_name.startswith('data-descriptor-r') and '/' not in run_name
out=root/run_name
assert os.geteuid()!=0 and Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not out.exists()
out.mkdir()
source=Path('/source/pg-raft-src/src/raft_consensus.c').read_text()
begin=source.index('typedef struct DataPhysicalDescriptor\n')
end=source.index('\n/* An existing descriptor is never ACK proof',begin)
helper=source[begin:end]
result={'scope':__doc__,'source_sha256':hashlib.sha256(source.encode()).hexdigest(),
        'parser_sha256':hashlib.sha256(helper.encode()).hexdigest(),'started':time.time(),'passed':False}
module=r'''
#include <stdint.h>
#include <stdbool.h>
#include <stddef.h>
#include <string.h>
#include <ctype.h>
#include <stdio.h>
#define uint64 uint64_t
#define uint8 uint8_t
#define PG_INT64_MAX INT64_MAX
#define PARTWAL_FLAG_DATA 1
#define PARTWAL_FLAG_CTRL 4
#define PARTWAL_FLAG_DTX 8
''' + helper + r'''
int main(void) {
 DataPhysicalDescriptor d;
 const char *good[] = {
  "{\"partition_lsn\":1,\"orig_lsn\":\"0/1\",\"rmid\":2,\"info\":3,\"flags\":1,\"gxid\":42,\"nbytes\":0}",
  " { \"nbytes\": 4, \"gxid\": 0, \"flags\": 8, \"info\": 6, \"rmid\": 255, \"orig_lsn\": \"FFFFFFFF/abcdefAB\", \"partition_lsn\": 9223372036854775807 } "
 };
 const char *bad[] = {
  "{\"partition_lsn\":1,\"orig_lsn\":\"0/1\",\"rmid\":2,\"rmid\":2,\"info\":3,\"flags\":1,\"gxid\":42,\"nbytes\":0}",
  "{\"partition_lsn\":9223372036854775808,\"orig_lsn\":\"0/1\",\"rmid\":2,\"info\":3,\"flags\":1,\"gxid\":42,\"nbytes\":0}",
  "{\"partition_lsn\":1,\"orig_lsn\":\"000000000/1\",\"rmid\":2,\"info\":3,\"flags\":1,\"gxid\":42,\"nbytes\":0}",
  "{\"partition_lsn\":1,\"orig_lsn\":\"0/1\",\"rmid\":256,\"info\":3,\"flags\":1,\"gxid\":42,\"nbytes\":0}",
  "{\"partition_lsn\":1,\"orig_lsn\":\"0/1\",\"rmid\":2,\"info\":3,\"flags\":3,\"gxid\":42,\"nbytes\":0}",
  "{\"partition_lsn\":1,\"orig_lsn\":\"0/1\",\"rmid\":2,\"info\":3,\"flags\":1,\"gxid\":42x,\"nbytes\":0}",
  "{\"partition_lsn\":1,\"orig_lsn\":\"0/1\",\"rmid\":2,\"info\":3,\"flags\":1,\"gxid\":42,\"nbytes\":0,}",
  "{\"partition_lsn\":1,\"orig_lsn\":\"0/1\",\"rmid\":2,\"info\":3,\"flags\":1,\"gxid\":42,\"nbytes\":0} trailing",
  "{\"partition_lsn\":1,\"orig_lsn\":\"0/1\",\"rmid\":2,\"info\":3,\"flags\":1,\"gxid\":-9223372036854775809,\"nbytes\":0}",
  "{\"partition_lsn\":1,\"orig_lsn\":\"0/1\",\"rmid\":2,\"info\":3,\"flags\":1,\"gxid\":42,\"nbytes\":0,\"extra\":0}",
  "{\"partition_lsn\":1,\"orig_lsn\":\"0/1\",\"rmid\":2,\"info\":3,\"flags\":1,\"gxid\":42}",
  "{\"partition_lsn\":01,\"orig_lsn\":\"0/1\",\"rmid\":2,\"info\":3,\"flags\":1,\"gxid\":42,\"nbytes\":0}"
 };
 size_t i;
 for(i=0;i<sizeof(good)/sizeof(*good);i++)if(!data_descriptor_parse(good[i],&d)){fprintf(stderr,"valid %zu rejected\n",i);return 1;}
 if(d.plsn!=INT64_MAX || d.orig_lsn!=UINT64_C(0xffffffffabcdefab) || d.rmid!=255 || d.flags!=8)return 2;
 if(!data_descriptor_parse("{\"partition_lsn\":1,\"orig_lsn\":\"0/1\",\"rmid\":2,\"info\":3,\"flags\":1,\"gxid\":-9223372036854775808,\"nbytes\":0}",&d) || d.gxid!=UINT64_C(0x8000000000000000))return 4;
 for(i=0;i<sizeof(bad)/sizeof(*bad);i++)if(data_descriptor_parse(bad[i],&d)){fprintf(stderr,"invalid %zu accepted\n",i);return 3;}
 puts("PASS: exact parser, valid and invalid original descriptor bytes");return 0;
}'''
try:
    (out/'test.c').write_text(module)
    for label,cmd in [('compile',['cc','-std=c11','-O2','-Wall','-Wextra','-Werror',str(out/'test.c'),'-o',str(out/'test')]),
                      ('test',[str(out/'test')])]:
        p=subprocess.run(cmd,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=120)
        (out/(label+'.log')).write_text(p.stdout)
        if p.returncode:raise RuntimeError(label+' exit '+str(p.returncode))
    result['passed']=True
except BaseException:
    result['error']=traceback.format_exc()
    raise
finally:
    result['finished']=time.time();(out/'result.json').write_text(json.dumps(result,indent=2))
