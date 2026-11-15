#!/usr/bin/env python3
"""Control AUTH RDL format marker only; no peer authentication/quorum claim."""
from pathlib import Path
import os
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
base = Path(os.environ.get("CONTROL_AUTH_CAP_TEST_DIR") or tempfile.mkdtemp(prefix="control-auth-cap-"))
base.mkdir(parents=True, exist_ok=True)
case = r'''
#include "raft_durable_log.h"
#include <assert.h>
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
static int fail_rename, fail_dirsync;
int __real_renameat(int,const char*,int,const char*);
int __wrap_renameat(int a,const char *b,int c,const char *d) {
 if(fail_rename){fail_rename=0;errno=EIO;return -1;}return __real_renameat(a,b,c,d);
}
int __real_fsync(int);
int __wrap_fsync(int fd) {
 struct stat st;if(fail_dirsync && !fstat(fd,&st) && S_ISDIR(st.st_mode))
 {fail_dirsync=0;errno=EIO;return -1;}return __real_fsync(fd);
}
static void old_check(const char *bin,const char *path,int accept) {
 pid_t p;int status;if(!bin)return;p=fork();assert(p>=0);
 if(!p){execl(bin,bin,path,accept?"accept":"reject",(char*)0);_exit(127);}
 assert(waitpid(p,&status,0)==p && WIFEXITED(status) && WEXITSTATUS(status)==0);
}
int main(int argc,char **argv) {
 RdlIdentity id={.group=0,.generation=1};RaftDurableLog *l;uint64_t caps;size_t n;const void *p;
 char sibling[1024];const char *old=argc==3?argv[2]:NULL;
 assert(argc==2||argc==3);id.cluster_uuid[0]=9;
 l=rdl_create(argv[1],&id);assert(l);
 assert(!rdl_append(l,1,2,"control",7) && !rdl_commit(l,1));
 assert(!rdl_enable_capabilities(l,RDL_CAP_CONTROL_ANCHOR|RDL_CAP_CONTROL_DB_BIND));rdl_close(l);
 old_check(old,argv[1],1);
 l=rdl_open(argv[1],&id,1);assert(l);
 fail_rename=1;assert(rdl_enable_capabilities(l,RDL_CAP_CONTROL_AUTH)<0 && errno==EIO);
 assert(!rdl_get_capabilities(l,&caps) && caps==(RDL_CAP_CONTROL_ANCHOR|RDL_CAP_CONTROL_DB_BIND));rdl_close(l);
 old_check(old,argv[1],1);
 l=rdl_open(argv[1],&id,1);assert(l);
 fail_dirsync=1;assert(rdl_enable_capabilities(l,RDL_CAP_CONTROL_AUTH)<0 && errno==EIO);
 assert(rdl_get_capabilities(l,&caps)<0);rdl_close(l);
 old_check(old,argv[1],0);
 l=rdl_open(argv[1],&id,1);assert(l);
 assert(!rdl_get_capabilities(l,&caps) && caps==(RDL_CAP_CONTROL_ANCHOR|RDL_CAP_CONTROL_DB_BIND|RDL_CAP_CONTROL_AUTH));
 assert(!rdl_enable_capabilities(l,RDL_CAP_CONTROL_AUTH));
 assert(!rdl_get(l,1,0,&p,&n) && n==7 && !memcmp(p,"control",7));
 assert(!rdl_snapshot(l,1,2,"snapshot",8,1));
 assert(!rdl_checkpoint(l) && !rdl_checkpoint(l));rdl_close(l);
 old_check(old,argv[1],0);
 l=rdl_open(argv[1],&id,1);assert(l);
 assert(!rdl_get_capabilities(l,&caps) && caps==(RDL_CAP_CONTROL_ANCHOR|RDL_CAP_CONTROL_DB_BIND|RDL_CAP_CONTROL_AUTH));rdl_close(l);
 assert(snprintf(sibling,sizeof(sibling),"%s-data",argv[1])<(int)sizeof(sibling));
 id.group=42;id.generation=43;id.node_id=1;id.local_incarnation=1;
 l=rdl_create(sibling,&id);assert(l);
 assert(!rdl_append(l,1,2,"entry",5) && !rdl_commit(l,1));
 assert(rdl_enable_capabilities(l,RDL_CAP_CONTROL_AUTH)<0 && errno==EINVAL);rdl_close(l);
 puts("PASS control AUTH capability, old reader rejection, fault/retry and compaction; no quorum or power-loss claim");return 0;
}
'''
legacy = r'''
#include "raft_durable_log.h"
#include <errno.h>
#include <string.h>
int main(int argc,char **argv) {
 RdlIdentity id={.group=0,.generation=1};RaftDurableLog *l;id.cluster_uuid[0]=9;
 if(argc!=3)return 2;
 l=rdl_open(argv[1],&id,1);
 if(l){rdl_close(l);return !strcmp(argv[2],"accept")?0:3;}
 return !strcmp(argv[2],"reject") && errno==EILSEQ?0:4;
}
'''
(base / "case.c").write_text(case)
subprocess.run(["cc", "-std=c11", "-Wall", "-Wextra", "-Werror", "-I" + str(root / "include"),
                str(base / "case.c"), str(root / "src/raft_durable_log.c"),
                "-Wl,--wrap=renameat", "-Wl,--wrap=fsync", "-o", str(base / "case")], check=True)
args = [str(base / "case"), str(base / "journal")]
preauth = os.environ.get("RDL_PRE_AUTH_SOURCE")
if preauth:
    (base / "preauth.c").write_text(legacy)
    subprocess.run(["cc", "-std=c11", "-Wall", "-Wextra", "-Werror", "-I" + str(root / "include"),
                    str(base / "preauth.c"), preauth, "-o", str(base / "preauth")], check=True)
    args.append(str(base / "preauth"))
else:
    print("SKIP pre-auth reader: set RDL_PRE_AUTH_SOURCE")
subprocess.run(args, check=True)
print("fixture:", base)
