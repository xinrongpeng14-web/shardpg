#!/usr/bin/env python3
"""Exercise node-local staging fence; no control quorum or publication."""
from pathlib import Path
import subprocess
import tempfile
root = Path(__file__).resolve().parents[1]
c = r'''
#include "raft_local_incarnation.h"
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
int main(int argc,char **argv){
 RliIdentity id={0};RliRecord r;RliAnchorPending inspect={0};unsigned char inc[16]={4},req[16]={9},other[16]={10};
 unsigned char *before=NULL,*after=NULL;size_t bn=0,an=0;uint64_t seq;
 char a[1024],b[1024],p[1200],temp[1250];pid_t child;int status,fd;
 assert(argc==2);id.system_identifier=100;id.node_id=1;id.cluster_uuid[0]=2;
 snprintf(a,sizeof a,"%s/a",argv[1]);snprintf(b,sizeof b,"%s/b",argv[1]);assert(!mkdir(a,0700));assert(!mkdir(b,0700));
 assert(!rli_create(a,&id));assert(!rli_create(b,&id));
 assert(rli_anchor_inspect(a,&id,&inspect)==0);
 assert(!rli_export_history(a,&id,&before,&bn,&seq) && seq==0);
 assert(!rli_transition(b,&id,42,1,0,RLI_STATE_STAGING,0,1,1,req,&r));
 assert(!rli_export_history(b,&id,&after,&an,&seq) && seq==1);
 assert(rli_anchor_stage(a,&id,inc,other,before,bn,after,an)<0);
 assert(!rli_anchor_stage(a,&id,inc,req,before,bn,after,an));
 assert(!rli_anchor_stage(a,&id,inc,req,before,bn,after,an));
 assert(rli_get(a,&id,42,&r)<0 && errno==EBUSY);
 assert(rli_try_get(a,&id,42,&r)<0 && errno==EBUSY);
 assert(rli_validate_store(a,&id)<0 && errno==EBUSY);
 assert(rli_transition(a,&id,42,1,0,RLI_STATE_STAGING,0,1,1,req,&r)<0 && errno==EBUSY);
 inc[0]=5;assert(rli_anchor_stage(a,&id,inc,req,before,bn,after,an)<0 && errno==EEXIST);
 inc[0]=4;child=fork();assert(child>=0);
 if(child==0) _exit(rli_get(a,&id,42,&r)<0 && errno==EBUSY ? 0 : 1);
 assert(waitpid(child,&status,0)==child && WIFEXITED(status) && WEXITSTATUS(status)==0);
 snprintf(p,sizeof p,"%s/pg_raft_local_incarnation.pending",a);
 snprintf(temp,sizeof temp,"%s.repair.crash",p);assert(!link(p,temp));
 assert(rli_anchor_inspect(a,&id,&inspect)==1);
 assert(inspect.previous_len==bn && inspect.target_len==an && !memcmp(inspect.previous,before,bn) &&
        !memcmp(inspect.target,after,an) && !memcmp(inspect.node_incarnation,inc,16) &&
        !memcmp(inspect.request_id,req,16));
 rli_anchor_pending_free(&inspect);assert(access(temp,F_OK)<0 && errno==ENOENT);
 assert(!link(p,temp));
 assert(!rli_anchor_stage(a,&id,inc,req,before,bn,after,an));
 assert(access(temp,F_OK)<0 && errno==ENOENT);
 fd=open(p,O_WRONLY|O_TRUNC);assert(fd>=0);assert(write(fd,"broken",6)==6);assert(!fsync(fd));assert(!close(fd));
 assert(rli_get(a,&id,42,&r)<0 && errno==EBUSY);
 assert(rli_anchor_inspect(a,&id,&inspect)<0 && errno==EILSEQ);
 assert(rli_anchor_stage(a,&id,inc,req,before,bn,after,an)<0 && errno==EILSEQ);
 free(before);free(after);return 0;
}
'''
with tempfile.TemporaryDirectory(prefix='rli-stage-') as tmp:
    tmp = Path(tmp);(tmp/'test.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(tmp/'test.c'),str(root/'src/raft_local_incarnation.c'),'-o',str(tmp/'test')],check=True)
    subprocess.run([str(tmp/'test'),str(tmp)],check=True)
print('RLI durable stage fences ordinary readers/writers; no publication or quorum tested')
