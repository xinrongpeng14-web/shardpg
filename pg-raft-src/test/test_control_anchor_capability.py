#!/usr/bin/env python3
"""Control RDL capability storage only; no quorum or leader proof."""
from pathlib import Path
import os
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
base = Path(os.environ.get('CONTROL_CAP_TEST_DIR') or tempfile.mkdtemp(prefix='control-cap-'))
base.mkdir(exist_ok=True)
source = r'''
#include "raft_durable_log.h"
#include <assert.h>
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
static int fail_rename,fail_dirsync;
int __real_renameat(int,const char*,int,const char*);
int __wrap_renameat(int a,const char*b,int c,const char*d){if(fail_rename){fail_rename=0;errno=EIO;return -1;}return __real_renameat(a,b,c,d);}
int __real_fsync(int);
int __wrap_fsync(int fd){struct stat st;if(fail_dirsync && !fstat(fd,&st) && S_ISDIR(st.st_mode)){fail_dirsync=0;errno=EIO;return -1;}return __real_fsync(fd);}
static void old_check(const char *bin,const char *path,int accept){pid_t p;int s;if(!bin)return;p=fork();assert(p>=0);if(!p){execl(bin,bin,path,accept?"accept":"reject",(char*)0);_exit(127);}assert(waitpid(p,&s,0)==p && WIFEXITED(s) && WEXITSTATUS(s)==0);}
int main(int argc,char **argv){
 RdlIdentity id={.group=0,.generation=1};RaftDurableLog*l;uint64_t caps;size_t n;const void *p;
 assert(argc>=2&&argc<=4);id.cluster_uuid[0]=9;l=rdl_create(argv[1],&id);assert(l);
 /* Empty CONTROL readers must persist a known metadata format before seed
  * import. This never consumes a DATA group's first-context authority and
  * must neither invent log progress nor enable the separate AUTH protocol. */
 char empty[1100],empty_dir[1024];uint64_t index,commit;
 assert(snprintf(empty_dir,sizeof empty_dir,"%s-empty-control",argv[1])<(int)sizeof empty_dir);
 assert(!mkdir(empty_dir,0700));assert(snprintf(empty,sizeof empty,"%s/journal",empty_dir)<(int)sizeof empty);
 RaftDurableLog *seed=rdl_create(empty,&id);assert(seed);
 assert(!rdl_enable_capabilities(seed,RDL_CAP_CONTROL_ANCHOR|RDL_CAP_CONTROL_DB_BIND));
 assert(!rdl_last_index(seed,&index) && index==0);
 assert(!rdl_commit_index(seed,&commit) && commit==0);
 assert(rdl_enable_capabilities(seed,RDL_CAP_CONTROL_AUTH)<0 && errno==EPERM);
 rdl_close(seed);seed=rdl_open(empty,&id,0);assert(seed);
 assert(!rdl_get_capabilities(seed,&caps) && caps==(RDL_CAP_CONTROL_ANCHOR|RDL_CAP_CONTROL_DB_BIND));
 assert(!rdl_last_index(seed,&index) && index==0 && !rdl_commit_index(seed,&commit) && commit==0);
 assert(!rdl_append(seed,1,2,"seed",4) && !rdl_commit(seed,1));rdl_close(seed);
 assert(!rdl_append(l,1,2,"control",7) && !rdl_commit(l,1));
 assert(rdl_enable_capabilities(l,RDL_CAP_CLEANUP_FENCE)<0 && errno==EINVAL);
 assert(rdl_enable_capabilities(l,RDL_CAP_DTX_DRIVER)<0 && errno==EINVAL);
 fail_rename=1;assert(rdl_enable_capabilities(l,RDL_CAP_CONTROL_ANCHOR)<0 && errno==EIO);
 assert(!rdl_get_capabilities(l,&caps) && caps==0);rdl_close(l);
 old_check(argc>=3?argv[2]:NULL,argv[1],1);
 l=rdl_open(argv[1],&id,1);assert(l);
 fail_dirsync=1;assert(rdl_enable_capabilities(l,RDL_CAP_CONTROL_ANCHOR)<0 && errno==EIO);
 assert(rdl_get_capabilities(l,&caps)<0);rdl_close(l);
 old_check(argc>=3?argv[2]:NULL,argv[1],0);
 old_check(argc==4?argv[3]:NULL,argv[1],1);
 l=rdl_open(argv[1],&id,1);assert(l);assert(!rdl_get_capabilities(l,&caps) && caps==RDL_CAP_CONTROL_ANCHOR);
 assert(!rdl_get(l,1,0,&p,&n) && n==7 && !memcmp(p,"control",7));
 assert(!rdl_enable_capabilities(l,RDL_CAP_CONTROL_DB_BIND));
 assert(!rdl_get_capabilities(l,&caps) && caps==(RDL_CAP_CONTROL_ANCHOR|RDL_CAP_CONTROL_DB_BIND));
 assert(!rdl_checkpoint(l) && !rdl_checkpoint(l));rdl_close(l);
 old_check(argc>=3?argv[2]:NULL,argv[1],0);
 old_check(argc==4?argv[3]:NULL,argv[1],0);
 l=rdl_open(argv[1],&id,1);assert(l);assert(!rdl_get_capabilities(l,&caps) && caps==(RDL_CAP_CONTROL_ANCHOR|RDL_CAP_CONTROL_DB_BIND));rdl_close(l);
 puts("PASS control capability persistence and old reader refusal; no quorum proof");return 0;
}
'''
legacy = r'''
#include "raft_durable_log.h"
#include <errno.h>
#include <string.h>
int main(int argc,char **argv){RdlIdentity id={.group=0,.generation=1};id.cluster_uuid[0]=9;if(argc!=3)return 2;RaftDurableLog*l=rdl_open(argv[1],&id,1);if(l){rdl_close(l);return !strcmp(argv[2],"accept")?0:3;}return !strcmp(argv[2],"reject") && errno==EILSEQ?0:4;}
'''
(base/'case.c').write_text(source)
subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(base/'case.c'),str(root/'src/raft_durable_log.c'),'-Wl,--wrap=renameat','-Wl,--wrap=fsync','-o',str(base/'case')],check=True)
args=[str(base/'case'),str(base/'journal')]
old=os.environ.get('RDL_LEGACY_SOURCE')
if old:
    (base/'legacy.c').write_text(legacy)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(base/'legacy.c'),old,'-o',str(base/'legacy')],check=True)
    args.append(str(base/'legacy'))
else:
    print('SKIP old reader: set RDL_LEGACY_SOURCE')
anchor_only=os.environ.get('RDL_ANCHOR_ONLY_SOURCE')
if anchor_only:
    if not old:
        raise RuntimeError('anchor-only test also requires RDL_LEGACY_SOURCE')
    (base/'anchor_only.c').write_text(legacy)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(base/'anchor_only.c'),anchor_only,'-o',str(base/'anchor_only')],check=True)
    args.append(str(base/'anchor_only'))
else:
    print('SKIP anchor-only reader: set RDL_ANCHOR_ONLY_SOURCE')
subprocess.run(args,check=True)
print('fixture:',base)
