#!/usr/bin/env python3
"""Exercise the actual RDL follower atomic frame, not Raft/ParWAL integration.

The optional RDL_FOLLOWER_TEST_DIR retains compiler output and journal files.
The test simulates a complete write followed by fdatasync failure; it does not
simulate a torn sector, process crash, or power loss.
"""
from pathlib import Path
import os, subprocess, tempfile
root = Path(__file__).resolve().parents[1]
base = Path(os.environ.get('RDL_FOLLOWER_TEST_DIR') or tempfile.mkdtemp(prefix='rdl-follower-'))
base.mkdir(exist_ok=True)
code = r'''
#define _GNU_SOURCE
#include "raft_durable_log.h"
#include <assert.h>
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>
static int fail_sync;
int __real_fdatasync(int);
int __wrap_fdatasync(int fd) { if(fail_sync){fail_sync=0;errno=EIO;return -1;}return __real_fdatasync(fd); }
static void old_check(const char *binary,const char *path,int accept) {
 if(!binary)return;
 pid_t p=fork();assert(p>=0);
 if(!p){execl(binary,binary,path,accept?"accept":"reject",(char *)0);_exit(127);}
 int status;assert(waitpid(p,&status,0)==p && WIFEXITED(status) && WEXITSTATUS(status)==0);
}
int main(int argc,char **argv) {
 RdlIdentity id={.group=42,.generation=43,.node_id=7,.local_incarnation=2};
 RaftDurableLog *l; const void *b; uint64_t ix,term,v; size_t n;
 assert(argc==2 || argc==3);id.cluster_uuid[0]=9;l=rdl_create(argv[1],&id);assert(l);
 assert(!rdl_append(l,1,5,"epoch",5));assert(!rdl_commit(l,1));
 assert(!rdl_stage_ingress(l,7,5,"IGC1-local",10));
 assert(rdl_append_follower_ingress(l,2,5,7,"bytes",5)<0 && errno==EEXIST);
 assert(!rdl_resolve_ingress(l,7,5));
 assert(!rdl_append_follower_ingress(l,2,5,7,"bytes",5));
 assert(!rdl_append_follower_ingress(l,2,5,7,"bytes",5));
 assert(rdl_append_follower_ingress(l,2,5,7,"wrong",5)<0 && errno==EEXIST);
 assert(!rdl_get(l,2,&term,&b,&n) && term==5 && n==5 && !memcmp(b,"bytes",5));
 rdl_close(l);old_check(argc==3?argv[2]:NULL,argv[1],0);
 l=rdl_open(argv[1],&id,1);assert(l);
 assert(!rdl_get_follower_ingress(l,7,&ix,&term,&b,&n) && ix==2 && term==5 && n==5 && !memcmp(b,"bytes",5));
 assert(rdl_resolve_ingress(l,7,5)<0 && errno==EPERM);
 assert(rdl_commit(l,2)<0 && errno==EBUSY);
 assert(rdl_resolve_follower_ingress(l,7,2,5,"wrong",5)<0 && errno==EINVAL);
 assert(rdl_snapshot(l,1,5,"snap",4,1)<0 && errno==EBUSY);
 assert(!rdl_stage_ingress(l,8,5,"IGC1-second",11));
 assert(!rdl_checkpoint(l));rdl_close(l);
 old_check(argc==3?argv[2]:NULL,argv[1],0);
 l=rdl_open(argv[1],&id,1);assert(l);
 assert(!rdl_get_follower_ingress(l,7,&ix,&term,&b,&n) && ix==2 && term==5 && n==5 && !memcmp(b,"bytes",5));
 assert(!rdl_get_ingress(l,8,&term,&b,&n) && n==11 && !memcmp(b,"IGC1-second",11));
 assert(!rdl_resolve_ingress(l,8,5));
 /* Complete atomic event followed by reported fsync error: both descriptor
  * and pending provenance must reappear together after validated reopen. */
 fail_sync=1;assert(rdl_append_follower_ingress(l,3,5,9,"later",5)<0 && errno==EIO);
 assert(rdl_last_index(l,&v)<0);rdl_close(l);
 l=rdl_open(argv[1],&id,1);assert(l);
 assert(!rdl_get(l,3,&term,&b,&n) && term==5 && n==5 && !memcmp(b,"later",5));
 assert(!rdl_get_follower_ingress(l,9,&ix,&term,&b,&n) && ix==3 && n==5);
 assert(!rdl_resolve_follower_ingress(l,9,3,5,"later",5));
 assert(rdl_resolve_follower_ingress(l,9,3,5,"later",5)<0 && errno==ENOENT);
 /* A new PLSN reuse cannot replace a still-existing RDL entry. */
 assert(rdl_append_follower_ingress(l,3,5,9,"other",5)<0 && errno==EINVAL);
 assert(!rdl_truncate(l,1));
 assert(!rdl_get_follower_ingress(l,7,&ix,&term,&b,&n) && ix==2 && n==5 && !memcmp(b,"bytes",5));
 assert(rdl_resolve_follower_ingress(l,7,2,5,"bytes",5)<0 && errno==EINVAL);
 assert(!rdl_checkpoint(l));rdl_close(l);
 l=rdl_open(argv[1],&id,1);assert(l);
 assert(!rdl_last_index(l,&v) && v==1);
 assert(!rdl_get_follower_ingress(l,7,&ix,&term,&b,&n) && ix==2 && n==5);
 /* Different request cannot silently adopt the truncated source intent. */
 assert(rdl_append_follower_ingress(l,2,6,7,"other",5)<0 && errno==EEXIST);
 RdlFollowerConflictProof proof={.group=42,.generation=43,.local_incarnation=2,
  .system_identifier=99,.node_id=7,.partition_oid=800123,.conflict_index=2,
  .keep_plsn=6,.old_term=5,.replacement_term=6,.entry_index=2,.entry_term=5,.stage=1};
 proof.cluster_uuid[0]=9;
 RdlFollowerConflictProof bad=proof;bad.generation++;
 assert(rdl_abandon_follower_ingress(l,7,"bytes",5,&bad)<0 && errno==EINVAL);
 assert(rdl_abandon_follower_ingress(l,7,"wrong",5,&proof)<0 && errno==EINVAL);
 /* Complete write followed by sync error has unknown outcome; reopening must
  * recover the pending physical-conflict fence and full identity tuple. */
 fail_sync=1;assert(rdl_abandon_follower_ingress(l,7,"bytes",5,&proof)<0 && errno==EIO);
 rdl_close(l);old_check(argc==3?argv[2]:NULL,argv[1],0);
 l=rdl_open(argv[1],&id,1);assert(l);
 RdlFollowerConflictProof recovered;assert(!rdl_first_follower_conflict(l,&v,&recovered) && v==7 && recovered.entry_index==2);
 assert(rdl_checkpoint(l)<0 && errno==EBUSY);
 assert(rdl_enable_capabilities(l,RDL_CAP_CLEANUP_FENCE)<0 && errno==EBUSY);
 assert(!rdl_get_capabilities(l,&v) && v==0);
 assert(rdl_snapshot(l,1,5,"snap",4,1)<0 && errno==EBUSY);
 assert(rdl_complete_follower_conflict(l,7,&proof,7)<0 && errno==EINVAL);
 /* Persisted old FGI is abandoned, allowing replacement under the same PLSN. */
 assert(!rdl_append_follower_ingress(l,2,6,7,"other",5));
 assert(rdl_truncate(l,1)<0 && errno==EBUSY);
 assert(rdl_commit(l,2)<0 && errno==EBUSY);
 assert(!rdl_resolve_follower_ingress(l,7,2,6,"other",5));
 fail_sync=1;assert(rdl_complete_follower_conflict(l,7,&proof,7)<0 && errno==EIO);
 rdl_close(l);l=rdl_open(argv[1],&id,1);assert(l);
 assert(rdl_first_follower_conflict(l,&v,&recovered)<0 && errno==ENOENT);
 assert(!rdl_commit(l,2));
 /* A lost original leader must not permanently block a durable empty cut:
  * caller has independently resolved the physical intent at keep. */
 assert(!rdl_append_follower_ingress(l,3,6,8,"tail",4));
 assert(!rdl_truncate(l,2));
 proof.conflict_index=3;proof.keep_plsn=7;proof.old_term=6;
 proof.replacement_term=7;proof.entry_index=3;proof.entry_term=6;
 assert(!rdl_abandon_follower_ingress(l,8,"tail",4,&proof));
 assert(!rdl_first_follower_conflict(l,&v,&recovered) && v==8);
 assert(!rdl_complete_follower_conflict(l,8,&proof,7));
 assert(rdl_first_follower_conflict(l,&v,&recovered)<0 && errno==ENOENT);
 /* A leader in term 10 may retain a term-7 entry where a minority
  * previously appended an uncommitted term-9 entry. Retained index 2 is term 6. */
 assert(!rdl_append_follower_ingress(l,3,9,8,"minority",8));
 assert(!rdl_truncate(l,2));
 proof.conflict_index=3;proof.keep_plsn=7;proof.old_term=9;proof.entry_index=3;proof.entry_term=9;
 proof.replacement_term=9;assert(rdl_abandon_follower_ingress(l,8,"minority",8,&proof)<0);
 proof.replacement_term=0;assert(rdl_abandon_follower_ingress(l,8,"minority",8,&proof)<0);
 proof.replacement_term=7;
 assert(!rdl_abandon_follower_ingress(l,8,"minority",8,&proof));
 rdl_close(l);l=rdl_open(argv[1],&id,2);assert(l);
 assert(!rdl_first_follower_conflict(l,&v,&recovered) && recovered.old_term==9 && recovered.replacement_term==7);
 assert(!rdl_append_follower_ingress(l,3,7,8,"elected",7));
 assert(!rdl_resolve_follower_ingress(l,8,3,7,"elected",7));
 assert(!rdl_complete_follower_conflict(l,8,&proof,8));
 assert(!rdl_commit(l,3));
 assert(!rdl_checkpoint(l));rdl_close(l);
 old_check(argc==3?argv[2]:NULL,argv[1],1);
 puts("PASS RDL follower atomic ingress, compaction, old-reader, truncation, staged-conflict fence and unknown-outcome recovery; no physical ParWAL or power-loss claim");
 return 0;
}
'''
(base/'case.c').write_text(code)
subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(base/'case.c'),str(root/'src/raft_durable_log.c'),'-Wl,--wrap=fdatasync','-o',str(base/'case')],check=True)
legacy = os.environ.get('RDL_LEGACY_SOURCE')
args = [str(base/'case'), str(base/'journal')]
if legacy:
    (base/'legacy.c').write_text(r"""#include "raft_durable_log.h"
#include <errno.h>
#include <string.h>
int main(int argc,char **argv) {RdlIdentity id={.group=42,.generation=43,.node_id=7,.local_incarnation=2};id.cluster_uuid[0]=9;if(argc!=3)return 2;RaftDurableLog*l=rdl_open(argv[1],&id,1);if(l){rdl_close(l);return !strcmp(argv[2],"accept")?0:3;}return !strcmp(argv[2],"reject") && errno==EILSEQ?0:4;}
""")
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(base/'legacy.c'),legacy,'-o',str(base/'legacy')],check=True)
    args.append(str(base/'legacy'))
else:
    print('SKIP old-reader validation: set RDL_LEGACY_SOURCE')
subprocess.run(args,check=True)
print('fixture:',base)
