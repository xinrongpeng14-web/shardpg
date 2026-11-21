#!/usr/bin/env python3
"""RDL capability image replacement and old-reader checks; no voting claim."""
from pathlib import Path
import os, subprocess, tempfile
root=Path(__file__).resolve().parents[1]
base=Path(os.environ.get('RDL_CAP_TEST_DIR') or tempfile.mkdtemp(prefix='rdl-cap-'))
base.mkdir(exist_ok=True)
code=r'''
#define _GNU_SOURCE
#include "raft_durable_log.h"
#include <assert.h>
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
static int fail_rename,fail_dirsync;
int __real_renameat(int,const char*,int,const char*);
int __wrap_renameat(int a,const char*b,int c,const char*d){if(fail_rename){fail_rename=0;errno=EIO;return -1;}return __real_renameat(a,b,c,d);}
int __real_fsync(int);
int __wrap_fsync(int fd){struct stat st;if(fail_dirsync && !fstat(fd,&st) && S_ISDIR(st.st_mode)){fail_dirsync=0;errno=EIO;return -1;}return __real_fsync(fd);}
static void old_check(const char *bin,const char *path,int accept){if(!bin)return;pid_t p=fork();assert(p>=0);if(!p){execl(bin,bin,path,accept?"accept":"reject",(char*)0);_exit(127);}int s;assert(waitpid(p,&s,0)==p && WIFEXITED(s) && WEXITSTATUS(s)==0);}
int main(int argc,char **argv){
 RdlIdentity id={.group=42,.generation=43,.node_id=7,.local_incarnation=2};RaftDurableLog*l;uint64_t caps,idx,term;size_t n;const void*b;
 assert(argc==2||argc==3);id.cluster_uuid[0]=9;l=rdl_create(argv[1],&id);assert(l);
 assert(rdl_enable_capabilities(l,RDL_CAP_CLEANUP_FENCE)<0 && errno==EPERM);
 assert(!rdl_append(l,1,5,"epoch",5) && !rdl_commit(l,1));
 assert(rdl_enable_capabilities(l,2)<0 && errno==EINVAL);
 assert(rdl_enable_capabilities(l,RDL_CAP_CONTROL_DB_BIND)<0 && errno==EINVAL);
 fail_rename=1;assert(rdl_enable_capabilities(l,RDL_CAP_CLEANUP_FENCE)<0 && errno==EIO);
 assert(!rdl_get_capabilities(l,&caps) && caps==0);rdl_close(l);
 old_check(argc==3?argv[2]:NULL,argv[1],1);
 l=rdl_open(argv[1],&id,1);assert(l);
 assert(!rdl_append_follower_ingress(l,2,5,7,"bytes",5));
 fail_dirsync=1;assert(rdl_enable_capabilities(l,RDL_CAP_CLEANUP_FENCE)<0 && errno==EIO);
 assert(rdl_get_capabilities(l,&caps)<0);rdl_close(l);
 old_check(argc==3?argv[2]:NULL,argv[1],0);
 l=rdl_open(argv[1],&id,1);assert(l);
 assert(!rdl_get_capabilities(l,&caps) && caps==RDL_CAP_CLEANUP_FENCE);
 assert(!rdl_get_follower_ingress(l,7,&idx,&term,&b,&n) && idx==2 && term==5 && n==5 && !memcmp(b,"bytes",5));
 assert(!rdl_enable_capabilities(l,RDL_CAP_CLEANUP_FENCE));
 assert(!rdl_checkpoint(l));assert(rdl_snapshot(l,1,5,"snapshot",8,1)<0 && errno==EBUSY);
 assert(!rdl_resolve_follower_ingress(l,7,2,5,"bytes",5));assert(!rdl_commit(l,2));
 assert(!rdl_snapshot(l,1,5,"snapshot",8,1));assert(!rdl_checkpoint(l));rdl_close(l);
 old_check(argc==3?argv[2]:NULL,argv[1],0);
 l=rdl_open(argv[1],&id,2);assert(l);assert(!rdl_get_capabilities(l,&caps) && caps==RDL_CAP_CLEANUP_FENCE);
 assert(!rdl_checkpoint(l) && !rdl_checkpoint(l) && !rdl_checkpoint(l));rdl_close(l);
 old_check(argc==3?argv[2]:NULL,argv[1],0);
 /* An intermediate reader understands cleanup but must reject driver-seal
  * records. Its path is independent of the older capability-blind reader. */
 const char *pre_dtx=getenv("RDL_PRE_DTX_READER");
 old_check(pre_dtx,argv[1],1);
 l=rdl_open(argv[1],&id,2);assert(l);
 fail_rename=1;assert(rdl_enable_capabilities(l,RDL_CAP_DTX_DRIVER)<0 && errno==EIO);
 assert(!rdl_get_capabilities(l,&caps) && caps==RDL_CAP_CLEANUP_FENCE);rdl_close(l);
 old_check(pre_dtx,argv[1],1);
 l=rdl_open(argv[1],&id,2);assert(l);
 fail_dirsync=1;assert(rdl_enable_capabilities(l,RDL_CAP_DTX_DRIVER)<0 && errno==EIO);
 assert(rdl_get_capabilities(l,&caps)<0);rdl_close(l);
 old_check(pre_dtx,argv[1],0);
 l=rdl_open(argv[1],&id,2);assert(l);
 assert(!rdl_get_capabilities(l,&caps) && caps==(RDL_CAP_CLEANUP_FENCE|RDL_CAP_DTX_DRIVER));
 assert(!rdl_enable_capabilities(l,RDL_CAP_DTX_DRIVER));
 assert(!rdl_snapshot(l,1,5,"snapshot",8,1));
 assert(!rdl_checkpoint(l) && !rdl_checkpoint(l));rdl_close(l);
 old_check(pre_dtx,argv[1],0);
 l=rdl_open(argv[1],&id,2);assert(l);
 assert(!rdl_get_capabilities(l,&caps) && caps==(RDL_CAP_CLEANUP_FENCE|RDL_CAP_DTX_DRIVER));rdl_close(l);
 /* Capability is per identity-bound data group, never a global inference. */
 char sibling[1024];assert(snprintf(sibling,sizeof(sibling),"%s-sibling",argv[1])<(int)sizeof(sibling));
 id.group=44;id.generation=45;l=rdl_create(sibling,&id);assert(l);
 assert(!rdl_get_capabilities(l,&caps) && caps==0);
 fail_rename=1;assert(rdl_initial_voter_context(l,"origin",6)<0 && errno==EIO);
 rdl_close(l);l=rdl_open(sibling,&id,0);assert(l);
 assert(!rdl_get_initial_context(l,&b,&n) && n==0);
 assert(!rdl_get_capabilities(l,&caps) && caps==0);
 fail_dirsync=1;assert(rdl_initial_voter_context(l,"origin",6)<0 && errno==EIO);
 rdl_close(l);l=rdl_open(sibling,&id,0);assert(l);
 assert(!rdl_get_initial_context(l,&b,&n) && n==6 && !memcmp(b,"origin",6));
 assert(!rdl_get_capabilities(l,&caps) &&
        caps==(RDL_CAP_CLEANUP_FENCE|RDL_CAP_DTX_DRIVER));
 assert(!rdl_initial_voter_context(l,"origin",6));
 assert(rdl_initial_voter_context(l,"changed",7)<0 && errno==EEXIST);
 rdl_close(l);
 puts("PASS RDL capability replacement, rename/directory-sync errors, idempotence, ingress/snapshot/compaction retention and old reader refusal; no peer negotiation or power-loss claim");return 0;
}
'''
legacy_code=r'''#include "raft_durable_log.h"
#include <errno.h>
#include <string.h>
int main(int argc,char **argv){RdlIdentity id={.group=42,.generation=43,.node_id=7,.local_incarnation=2};id.cluster_uuid[0]=9;if(argc!=3)return 2;RaftDurableLog*l=rdl_open(argv[1],&id,1);if(l){rdl_close(l);return !strcmp(argv[2],"accept")?0:3;}return !strcmp(argv[2],"reject") && errno==EILSEQ?0:4;}
'''
(base/'case.c').write_text(code)
subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(base/'case.c'),str(root/'src/raft_durable_log.c'),'-Wl,--wrap=renameat','-Wl,--wrap=fsync','-o',str(base/'case')],check=True)
args=[str(base/'case'),str(base/'journal')]
legacy=os.environ.get('RDL_LEGACY_SOURCE')
if legacy:
 (base/'legacy.c').write_text(legacy_code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(base/'legacy.c'),legacy,'-o',str(base/'legacy')],check=True)
 args.append(str(base/'legacy'))
else: print('SKIP old-reader validation: set RDL_LEGACY_SOURCE')
subprocess.run(args,check=True)
print('fixture:',base)
