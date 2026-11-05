#!/usr/bin/env python3
"""Actual RDL local-capture storage tests. These do not establish Raft authority or exercise the still-pending writer/recovery integration."""
from pathlib import Path
import subprocess,tempfile
root=Path(__file__).resolve().parents[1]
code=r'''
#define _GNU_SOURCE
#include "raft_durable_log.h"
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>
static int fail_sync;
int __real_fdatasync(int);
int __wrap_fdatasync(int fd){if(fail_sync){fail_sync=0;errno=EIO;return -1;}return __real_fdatasync(fd);}
int main(int argc,char **argv){
 assert(argc==2);RdlIdentity id={.group=42,.generation=43,.node_id=7,.local_incarnation=1};id.cluster_uuid[0]=9;
 RaftDurableLog*l=rdl_create(argv[1],&id);assert(l);uint64_t x,t;size_t n;const void*b;
 assert(!rdl_append(l,1,5,"local-epoch",11)&&!rdl_commit(l,1));
 assert(!rdl_stage_ingress(l,42,5,"exact raw bytes",15));
 assert(!rdl_stage_ingress(l,41,5,"previous record",16));
 assert(!rdl_last_index(l,&x)&&x==1&&!rdl_commit_index(l,&x)&&x==1);
 struct stat st1,st2;assert(!stat(argv[1],&st1));
 assert(!rdl_stage_ingress(l,42,5,"exact raw bytes",15));assert(!stat(argv[1],&st2)&&st1.st_size==st2.st_size);
 assert(rdl_stage_ingress(l,42,5,"wrong raw bytes",15)<0&&errno==EEXIST);
 assert(rdl_stage_ingress(l,42,6,"exact raw bytes",15)<0&&errno==EEXIST);
 assert(!rdl_first_ingress(l,&x)&&x==41);
 assert(!rdl_checkpoint(l));rdl_close(l);
 l=rdl_open(argv[1],&id,1);assert(l);
 assert(!rdl_get_ingress(l,42,&t,&b,&n)&&t==5&&n==15&&!memcmp(b,"exact raw bytes",15));
 assert(rdl_snapshot(l,1,5,"snapshot",9,1)<0&&errno==EBUSY);
 assert(rdl_resolve_ingress(l,41,6)<0&&errno==EINVAL);
 assert(!rdl_resolve_ingress(l,41,5)&&!rdl_resolve_ingress(l,41,5));
 assert(!rdl_append(l,2,5,"exact raw bytes",15));
 assert(!rdl_resolve_ingress(l,42,5));assert(!rdl_first_ingress(l,&x)&&x==0);
 /* Same PLSN may be recaptured only after explicit resolution, with a new
  * origin term. A delayed old-term cleanup cannot erase that new capture. */
 assert(!rdl_stage_ingress(l,42,6,"new epoch bytes",16));assert(rdl_resolve_ingress(l,42,5)<0&&errno==EINVAL);
 assert(!rdl_truncate(l,1));assert(!rdl_checkpoint(l));rdl_close(l);
 l=rdl_open(argv[1],&id,1);assert(l);assert(!rdl_first_ingress(l,&x)&&x==42);
 assert(!rdl_get_ingress(l,42,&t,&b,&n)&&t==6&&n==16&&!memcmp(b,"new epoch bytes",16));
 assert(!rdl_resolve_ingress(l,42,6));assert(!rdl_snapshot(l,1,5,"snapshot",9,1));
 fail_sync=1;assert(rdl_stage_ingress(l,43,7,"reply unknown",14)<0&&errno==EIO);
 assert(rdl_last_index(l,&x)<0);rdl_close(l);
 /* Complete write followed by a simulated sync error is an unknown result.
  * Reopen validates/syncs it; it is not silently appended a second time. */
 l=rdl_open(argv[1],&id,1);assert(l);assert(!rdl_get_ingress(l,43,&t,&b,&n)&&t==7&&n==14);
 assert(!rdl_stage_ingress(l,43,7,"reply unknown",14));assert(!rdl_resolve_ingress(l,43,7));assert(!rdl_checkpoint(l));rdl_close(l);
 l=rdl_open(argv[1],&id,1);assert(l);assert(!rdl_first_ingress(l,&x)&&x==0);assert(!rdl_last_index(l,&x)&&x==1&&!rdl_commit_index(l,&x)&&x==1);rdl_close(l);
 puts("PASS real RDL ingress storage: independent capture does not advance consensus; exact retry; conflict/stale resolution rejection; checkpoint/reopen/truncate retention; snapshot waits for reconciliation; complete write plus sync-error unknown outcome recovered. No integrated Raft/ParWAL or power-loss claim.");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),str(root/'src/raft_durable_log.c'),'-Wl,--wrap=fdatasync','-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case'),str(p/'journal')],check=True)
