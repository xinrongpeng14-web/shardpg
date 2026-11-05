#!/usr/bin/env python3
"""Actual independent RDL admission storage. Simulated I/O/process exit, not power loss."""
from pathlib import Path
import subprocess,tempfile
root=Path(__file__).resolve().parents[1]
c=r'''
#define _GNU_SOURCE
#include "raft_durable_log.h"
#include <assert.h>
#include <errno.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <sys/stat.h>
#include <sys/wait.h>
static int sync_fault,dir_fault;
int __real_fdatasync(int);int __real_fsync(int);
int __wrap_fdatasync(int fd){int r;if(sync_fault==1){errno=EIO;return -1;}r=__real_fdatasync(fd);if(!r&&sync_fault==2)_exit(73);return r;}
int __wrap_fsync(int fd){struct stat st;assert(!fstat(fd,&st));if(dir_fault&&S_ISDIR(st.st_mode)){errno=EIO;return -1;}return __real_fsync(fd);}
static void inspect(RaftDurableLog *l){const void *p;size_t n;assert(!rdl_get_initial_context(l,&p,&n));assert(n==6&&!memcmp(p,"proof1",6));}
int main(int argc,char **argv){
 RdlIdentity id={0};RaftDurableLog *l;char path[1024];const void *p;size_t n;uint64_t last;int status;pid_t child;assert(argc==2);
 id.cluster_uuid[0]=8;id.group=102010;id.generation=102011;id.node_id=2;id.local_incarnation=1;
 snprintf(path,sizeof path,"%s/log",argv[1]);l=rdl_create(path,&id);assert(l);
 assert(!rdl_get_initial_context(l,&p,&n)&&!p&&!n);
 assert(!rdl_initial_context(l,"proof1",6));inspect(l);assert(!rdl_initial_context(l,"proof1",6));
 assert(rdl_initial_context(l,"proof2",6)<0&&errno==EEXIST);
 assert(!rdl_last_index(l,&last)&&!last);assert(!rdl_append(l,1,1,"one",3));assert(!rdl_append(l,2,1,"two",3));
 assert(!rdl_truncate(l,1));inspect(l);assert(!rdl_commit(l,1));assert(!rdl_checkpoint(l));rdl_close(l);
 l=rdl_open(path,&id,1);assert(l);inspect(l);assert(!rdl_initial_context(l,"proof1",6));
 assert(!rdl_snapshot(l,1,1,"state",5,1));assert(!rdl_checkpoint(l));rdl_close(l);
 l=rdl_open(path,&id,1);assert(l);inspect(l);rdl_close(l);
 id.group++;id.generation++;snprintf(path,sizeof path,"%s/used",argv[1]);l=rdl_create(path,&id);assert(l);
 assert(!rdl_append(l,1,1,"entry",5));assert(!rdl_truncate(l,0));assert(rdl_initial_context(l,"proof1",6)<0);
 assert(!rdl_checkpoint(l));rdl_close(l);l=rdl_open(path,&id,0);assert(l);assert(rdl_initial_context(l,"proof1",6)<0);rdl_close(l);
 id.group++;id.generation++;snprintf(path,sizeof path,"%s/unknown",argv[1]);l=rdl_create(path,&id);assert(l);
 sync_fault=1;assert(rdl_initial_context(l,"proof1",6)<0);assert(rdl_get_initial_context(l,&p,&n)<0);rdl_close(l);sync_fault=0;
 l=rdl_open(path,&id,0);assert(l);inspect(l);assert(!rdl_initial_context(l,"proof1",6));rdl_close(l);
 id.group++;id.generation++;snprintf(path,sizeof path,"%s/replylost",argv[1]);l=rdl_create(path,&id);assert(l);rdl_close(l);
 child=fork();assert(child>=0);if(!child){l=rdl_open(path,&id,0);assert(l);sync_fault=2;rdl_initial_context(l,"proof1",6);_exit(1);}
 assert(waitpid(child,&status,0)==child&&WIFEXITED(status)&&WEXITSTATUS(status)==73);
 l=rdl_open(path,&id,0);assert(l);inspect(l);dir_fault=1;assert(rdl_checkpoint(l)<0);rdl_close(l);dir_fault=0;
 l=rdl_open(path,&id,0);assert(l);inspect(l);rdl_close(l);
 id.group=0;id.generation=1;id.node_id=0;id.local_incarnation=0;snprintf(path,sizeof path,"%s/control",argv[1]);l=rdl_create(path,&id);assert(l);assert(rdl_initial_context(l,"proof1",6)<0);rdl_close(l);
 return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),str(root/'src/raft_durable_log.c'),'-Wl,--wrap=fdatasync','-Wl,--wrap=fsync','-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case'),str(p)],check=True)
 print('PASS RDL initial admission: immutable, identity-bound, before history, truncation/snapshot/rotation, sync error, lost reply, directory sync error; no power-loss claim')
