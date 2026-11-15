#!/usr/bin/env python3
"""Exercise real RDL ownership checks during control-prefix export/match."""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = r'''
#include "raft_control_prefix.h"
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

static unsigned visit_count, inject_visit;
static const char *replace_path;
typedef struct { RdlCommittedVisitor visit; void *arg; } Wrapped;
int __real_rdl_visit_committed(RaftDurableLog *,uint64_t,size_t,
                              RdlCommittedVisitor,void *,uint64_t *);
static int replace_after_entry(void *arg,uint64_t index,uint64_t term,
                               const void *bytes,size_t len) {
 Wrapped *w=arg; int rc=w->visit(w->arg,index,term,bytes,len);
 if(rc==0 && index==1) {
  char renamed[4096]; int fd;
  assert(snprintf(renamed,sizeof renamed,"%s.moved",replace_path)>0);
  assert(!rename(replace_path,renamed));
  fd=open(replace_path,O_WRONLY|O_CREAT|O_EXCL,0600);assert(fd>=0);assert(!close(fd));
 }
 return rc;
}
int __wrap_rdl_visit_committed(RaftDurableLog *log,uint64_t first,size_t max,
                               RdlCommittedVisitor visit,void *arg,uint64_t *last) {
 Wrapped w={visit,arg}; visit_count++;
 if(visit_count==inject_visit)
  return __real_rdl_visit_committed(log,first,max,replace_after_entry,&w,last);
 return __real_rdl_visit_committed(log,first,max,visit,arg,last);
}
static RaftDurableLog *fixture(const char *path,const RdlIdentity *id) {
 unsigned char raw[25]={0}; RaftDurableLog *log=rdl_create(path,id);assert(log);
 memcpy(raw,"RLE1",4);raw[4]=7;raw[8]=2;
 memcpy(raw+16,"OP_NOOP{}",9);
 assert(!rdl_append(log,1,1,raw,sizeof raw));assert(!rdl_commit(log,1));return log;
}
static void failed_build(const char *path,const RdlIdentity *id,const RniGenesis *g,
                         unsigned which) {
 RaftDurableLog *log=fixture(path,id);unsigned char *bytes=(unsigned char *)(uintptr_t)1;
 size_t length=1234;uint64_t index;
 visit_count=0;inject_visit=which;replace_path=path;errno=0;
 assert(rcp_build(log,g,1,1,&bytes,&length)<0);assert(errno==ESTALE);
 assert(bytes==(unsigned char *)(uintptr_t)1 && length==1234);
 assert(rdl_commit_index(log,&index)<0);rdl_close(log);
}
int main(int argc,char **argv) {
 RniGenesis g={0};RdlIdentity id={0};RaftDurableLog *src,*dst;
 unsigned char *bytes=NULL;size_t len=0;RcpProof proof={0};
 assert(argc==5);g.cluster_uuid[0]=9;g.count=1;g.voters[0].node_id=1;
 g.voters[0].system_identifier=100;g.voters[0].incarnation[0]=1;
 memcpy(id.cluster_uuid,g.cluster_uuid,16);id.generation=1;
 failed_build(argv[1],&id,&g,1);failed_build(argv[2],&id,&g,2);
 src=fixture(argv[3],&id);dst=fixture(argv[4],&id);
 visit_count=0;inject_visit=0;assert(!rcp_build(src,&g,1,1,&bytes,&len));
 assert(!rcp_decode(bytes,len,&g,1,1,&proof));
 visit_count=0;inject_visit=1;replace_path=argv[4];errno=0;
 assert(rcp_matches_committed(dst,&proof)<0);assert(errno==ESTALE);
 rcp_release(&proof);free(bytes);rdl_close(src);rdl_close(dst);return 0;
}
'''
with tempfile.TemporaryDirectory() as directory:
    p = Path(directory)
    paths = []
    for name in ('first', 'second', 'source', 'target'):
        (p / name).mkdir()
        paths.append(str(p / name / 'log'))
    (p / 'case.c').write_text(source)
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror',
                    '-I' + str(root / 'include'), str(p / 'case.c'),
                    *[str(root / 'src' / name) for name in
                      ('raft_control_prefix.c', 'raft_node_identity.c',
                       'raft_membership.c', 'raft_membership_replay.c',
                       'raft_control_membership.c', 'raft_durable_log.c')],
                    '-Wl,--wrap=rdl_visit_committed', '-o', str(p / 'case')], check=True)
    subprocess.run([str(p / 'case'), *paths], check=True)
    print('PASS: RDL file replacement during each export pass and prefix match is rejected; no output is published')
