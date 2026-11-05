"""Real RDL traversal, including pending history; never a quorum assertion."""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = r'''
#define _GNU_SOURCE
#define _FILE_OFFSET_BITS 64
#include "raft_durable_log.h"
#include <assert.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
typedef struct {uint64_t next, stop, fail; const char *path; int replace;} Scan;
static int visit(void *arg,uint64_t index,uint64_t term,const void *data,size_t len){
 Scan *s=arg;char expected[64];assert(index==s->next++ && term==1+index/100);
 snprintf(expected,sizeof(expected),"entry-%llu",(unsigned long long)index);
 assert(len==strlen(expected)&&!memcmp(data,expected,len));
 if(s->replace){char target[1024];snprintf(target,sizeof(target),"%s.held",s->path);assert(!rename(s->path,target));s->replace=0;}
 if(index==s->fail){errno=EDOM;return -1;}
 return index==s->stop;
}
int main(int argc,char **argv){
 assert(argc==2);RdlIdentity id={0};id.generation=1;id.cluster_uuid[0]=5;
 RaftDurableLog *l=rdl_create(argv[1],&id);assert(l);
 uint64_t visited,commit;char data[64];Scan s={.next=1};
 assert(!rdl_visit_entries(l,1,1,visit,&s,&visited)&&!visited&&s.next==1);
 for(uint64_t i=1;i<=500;i++){snprintf(data,sizeof(data),"entry-%llu",(unsigned long long)i);assert(!rdl_append(l,i,1+i/100,data,strlen(data)));}
 assert(!rdl_commit(l,250));rdl_close(l);l=rdl_open(argv[1],&id,250);assert(l);
 assert(!rdl_visit_committed(l,1,1000,visit,&s,&visited)&&visited==250&&s.next==251);
 s.next=1;assert(!rdl_visit_entries(l,1,1000,visit,&s,&visited)&&visited==500&&s.next==501);
 assert(!rdl_commit_index(l,&commit)&&commit==250); /* reading pending is not committing */
 s.next=490;assert(!rdl_visit_entries(l,490,SIZE_MAX,visit,&s,&visited)&&visited==500);
 s.next=1;s.stop=17;assert(!rdl_visit_entries(l,1,500,visit,&s,&visited)&&visited==17);
 s.next=1;s.stop=0;s.fail=19;assert(rdl_visit_entries(l,1,500,visit,&s,&visited)<0&&errno==EDOM&&visited==18);
 s.next=501;s.fail=0;assert(!rdl_visit_entries(l,501,1,visit,&s,&visited)&&visited==500);
 assert(rdl_visit_entries(l,502,1,visit,&s,&visited)<0);
 assert(rdl_visit_entries(l,0,1,visit,&s,&visited)<0);
 assert(rdl_visit_entries(l,1,0,visit,&s,&visited)<0);
 assert(rdl_visit_entries(NULL,1,1,visit,&s,&visited)<0);
 assert(!rdl_truncate(l,350));s.next=1;assert(!rdl_visit_entries(l,1,500,visit,&s,&visited)&&visited==350);
 assert(!rdl_checkpoint(l));rdl_close(l);l=rdl_open(argv[1],&id,250);assert(l);
 s.next=1;s.stop=10;s.path=argv[1];s.replace=1;
 assert(rdl_visit_entries(l,1,500,visit,&s,&visited)<0&&errno==ESTALE);
 assert(rdl_get(l,1,NULL,NULL,NULL)<0);rdl_close(l);
 puts("PASS real RDL traversal: pending/commit separation, exact bytes, bounds, cancellation, truncate/checkpoint, changed named inode fences result");
}
'''
with tempfile.TemporaryDirectory() as directory:
    d = Path(directory)
    (d/'case.c').write_text(source)
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror',
                    '-I'+str(root/'include'), str(d/'case.c'),
                    str(root/'src/raft_durable_log.c'), '-o', str(d/'case')], check=True)
    subprocess.run([str(d/'case'), str(d/'journal')], check=True)
