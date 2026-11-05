"""Production cache admission/publication + real RDL; no network or power-loss claim."""
from pathlib import Path
import re
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = (root / 'src/raft_consensus.c').read_text()
def extract(name, result):
    m = re.search(r'static '+result+r'\s+'+name+r'\([^)]*\)\s*\{.*?\n\}', source, re.S)
    assert m, name
    return m.group(0) + chr(10)

code = r'''
#define _GNU_SOURCE
#include "raft_durable_log.h"
#include <assert.h>
#include <stdint.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
typedef int64_t int64;
#define RAFT_LOG_CAPACITY 128
#define RAFT_OP_LEN 32
#define RAFT_PAYLOAD_MAX 768
#define PG_INT64_MAX INT64_MAX
#define WARNING 1
#define elog(...) ((void)0)
#define strlcpy(d,s,n) ((void)snprintf(d,n,"%s",s))
typedef struct {int64 index,term;char op_type[32],payload[768];} RaftLogEntry;
typedef struct {int64 last_log_index,commit_index;uint64_t mutation_epoch;RaftLogEntry ring[128];} Log;
typedef struct {Log *log;int64 group_id;} RaftGroupCtx;
static RaftLogEntry *log_slot(RaftGroupCtx *c,int64 i){return &c->log->ring[(i-1)%128];}
static int fail_sync;
int __real_fdatasync(int);
int __wrap_fdatasync(int fd){if(fail_sync){fail_sync=0;errno=EIO;return -1;}return __real_fdatasync(fd);}
'''
code += extract('log_append_has_room_locked', 'bool')
code += extract('log_append_locked', 'int64')
code += r'''
static int append(RaftGroupCtx *c,RaftDurableLog *j,int64 term,const char *op) {
    RaftLogEntry e={.index=c->log->last_log_index+1,.term=term};
    if(!log_append_has_room_locked(c,term,op))return 0;
    strlcpy(e.op_type,op,sizeof(e.op_type));strlcpy(e.payload,"retained",sizeof(e.payload));
    /* The production append path likewise publishes only after RDL sync. */
    if(rdl_append(j,e.index,term,&e,sizeof(e)))return -1;
    assert(log_append_locked(c,term,op,e.payload)==e.index);return 1;
}
int main(int argc,char **argv) {
    assert(argc==2);RdlIdentity id={.group=42,.generation=43,.node_id=2,.local_incarnation=1};id.cluster_uuid[0]=9;
    Log log={0};RaftGroupCtx c={.group_id=42,.log=&log};RaftDurableLog *j=rdl_create(argv[1],&id);assert(j);
    assert(append(&c,j,1,"OP_PARWAL")==1);assert(!rdl_commit(j,1));log.commit_index=1;
    for(int i=2;i<=128;i++)assert(append(&c,j,1,"OP_PARWAL")==1);
    assert(!append(&c,j,1,"OP_PARWAL")&&!append(&c,j,1,"OP_NOOP")&&!append(&c,j,0,"OP_NOOP"));
    assert(append(&c,j,2,"OP_NOOP")==1);assert(log.last_log_index==129&&log.commit_index==1);
    assert(!append(&c,j,2,"OP_NOOP")&&!append(&c,j,2,"OP_CONFIG"));
    /* A second election may evict an uncommitted cache entry, never its RDL. */
    assert(append(&c,j,3,"OP_NOOP")==1);assert(log_slot(&c,2)->index==130);
    uint64_t t,last;const void *p;size_t n;
    assert(!rdl_get(j,2,&t,&p,&n)&&t==1&&n==sizeof(RaftLogEntry)&&((const RaftLogEntry *)p)->index==2);
    fail_sync=1;assert(append(&c,j,4,"OP_NOOP")==-1);assert(log.last_log_index==130);
    rdl_close(j);j=rdl_open(argv[1],&id,1);assert(j);assert(!rdl_last_index(j,&last)&&last==131);
    memset(log.ring,0,sizeof(log.ring));
    for(uint64_t i=1;i<=last;i++){assert(!rdl_get(j,i,&t,&p,&n));assert(n==sizeof(RaftLogEntry));*log_slot(&c,i)=*(const RaftLogEntry *)p;}
    log.last_log_index=last;
    assert(!append(&c,j,4,"OP_NOOP")&&!append(&c,j,4,"OP_PARWAL"));
    /* The test supplies commit authority here; actual quorum is a cluster test. */
    assert(!rdl_commit(j,last));log.commit_index=last;assert(append(&c,j,4,"OP_PARWAL")==1);
    rdl_close(j);j=rdl_open(argv[1],&id,last);assert(j);
    for(uint64_t i=1;i<=last;i++){assert(!rdl_get(j,i,&t,&p,&n));assert(((const RaftLogEntry *)p)->index==(int64)i);}
    rdl_close(j);puts("PASS real RDL + production full-window predicate: business backpressure, one barrier per newer term, cache eviction retains old uncommitted entries, sync-error unknown outcome/reopen, no publication before sync; no network claim");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p = Path(d)
    (p / 'case.c').write_text(code)
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror', '-I'+str(root/'include'),
                    str(p/'case.c'), str(root/'src/raft_durable_log.c'), '-Wl,--wrap=fdatasync',
                    '-o', str(p/'case')], check=True)
    subprocess.run([str(p/'case'), str(p/'journal')], check=True)
