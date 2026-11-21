#!/usr/bin/env python3
"""Durable snapshot retry tests; this does not implement InstallSnapshot."""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
c = r'''
#define _XOPEN_SOURCE 700
#include "raft_durable_log.h"
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <unistd.h>

static int sync_mode,write_fail,dir_fail;
static void put32(unsigned char *p,uint32_t n){for(unsigned i=0;i<4;i++)p[i]=(unsigned char)(n>>(8*i));}
static void put64(unsigned char *p,uint64_t n){for(unsigned i=0;i<8;i++)p[i]=(unsigned char)(n>>(8*i));}
static uint32_t crc_step(uint32_t c,const unsigned char *p,size_t n) {
 for(size_t i=0;i<n;i++){c^=p[i];for(unsigned j=0;j<8;j++)
  c=(c>>1)^(UINT32_C(0xedb88320)&(uint32_t)-(int32_t)(c&1));}return c;
}
int __real_fdatasync(int);int __real_fsync(int);
ssize_t __real_pwrite(int,const void *,size_t,off_t);
ssize_t __real_pwrite64(int,const void *,size_t,off_t);
int __wrap_fdatasync(int fd) {
 int rc=__real_fdatasync(fd);assert(!rc);
 if(sync_mode==2)_exit(73);
 if(sync_mode==1){sync_mode=0;errno=EIO;return -1;}
 return rc;
}
int __wrap_fsync(int fd) {
 struct stat s;assert(!fstat(fd,&s));
 if(dir_fail && S_ISDIR(s.st_mode)){dir_fail=0;errno=EIO;return -1;}
 return __real_fsync(fd);
}
ssize_t __wrap_pwrite(int fd,const void *p,size_t n,off_t off) {
 if(write_fail){write_fail=0;errno=ENOSPC;return -1;}
 return __real_pwrite(fd,p,n,off);
}
ssize_t __wrap_pwrite64(int fd,const void *p,size_t n,off_t off) {
 if(write_fail){write_fail=0;errno=ENOSPC;return -1;}
 return __real_pwrite64(fd,p,n,off);
}
static RaftDurableLog *setup(const char *path,const RdlIdentity *id) {
 RaftDurableLog *l=rdl_create(path,id);assert(l);
 assert(!rdl_append(l,1,1,"one",3));assert(!rdl_commit(l,1));
 assert(!rdl_append(l,2,1,"uncommitted",11));return l;
}
static void inspect(RaftDurableLog *l,uint64_t expected_base,uint64_t expected_last) {
 const void *data;size_t n;uint64_t base,term,last,committed;
 assert(!rdl_get_snapshot(l,&base,&term,&data,&n));
 assert(base==expected_base && term==(base?1:0));
 if(base){assert(n==5 && !memcmp(data,"state",5));}else{assert(!data && !n);}
 assert(!rdl_last_index(l,&last)&&last==expected_last);
 assert(!rdl_commit_index(l,&committed)&&committed==1);
}
static void retry(const char *path,const RdlIdentity *id) {
 struct stat before,after;const void *cfg;size_t n;uint64_t ci,ct;
 RaftDurableLog *l=rdl_open(path,id,1);assert(l);inspect(l,1,2);
 /* A retry of the same full snapshot is not a new full snapshot.  Even if it
  * discards an uncommitted suffix, it must not erase a subsequently created
  * configuration checkpoint at this same committed boundary. */
 assert(!rdl_config_snapshot(l,1,1,"cfg",3));
 assert(!stat(path,&before));
 assert(!rdl_snapshot(l,1,1,"state",5,1));assert(!stat(path,&after)&&before.st_size==after.st_size);
 assert(!rdl_get_config_snapshot(l,&ci,&ct,&cfg,&n) && ci==1 && ct==1 && n==3 && !memcmp(cfg,"cfg",3));
 errno=0;assert(rdl_snapshot(l,1,1,"other",5,1)<0&&errno==EEXIST);
 errno=0;assert(rdl_snapshot(l,1,1,"other",5,0)<0&&errno==EEXIST);
 errno=0;assert(rdl_snapshot(l,1,2,"state",5,1)<0&&errno==EINVAL);
 inspect(l,1,2);assert(!rdl_snapshot(l,1,1,"state",5,0));inspect(l,1,1);
 assert(!rdl_get_config_snapshot(l,&ci,&ct,&cfg,&n) && ci==1 && ct==1 && n==3 && !memcmp(cfg,"cfg",3));rdl_close(l);
 l=rdl_open(path,id,1);assert(l);inspect(l,1,1);
 assert(!rdl_get_config_snapshot(l,&ci,&ct,&cfg,&n) && ci==1 && ct==1 && n==3 && !memcmp(cfg,"cfg",3));
 assert(!rdl_snapshot(l,1,1,"state",5,0));
 assert(!rdl_get_config_snapshot(l,&ci,&ct,&cfg,&n) && ci==1 && ct==1 && n==3 && !memcmp(cfg,"cfg",3));
 /* Advancing to a genuinely new full snapshot still invalidates the cache. */
 assert(!rdl_append(l,2,1,"two",3));assert(!rdl_commit(l,2));
 assert(!rdl_snapshot(l,2,1,"later",5,1));
 assert(!rdl_get_config_snapshot(l,&ci,&ct,&cfg,&n) && !ci && !ct && !cfg && !n);rdl_close(l);
 l=rdl_open(path,id,2);assert(l);
 assert(!rdl_get_config_snapshot(l,&ci,&ct,&cfg,&n) && !ci && !ct && !cfg && !n);rdl_close(l);
}
int main(int argc,char **argv) {
 RdlIdentity id={0};RaftDurableLog *l;pid_t child;int status;
 assert(argc==7);id.cluster_uuid[0]=9;id.generation=1;
 /* A snapshot replacing a suffix must preserve the established commit term,
  * including after the earlier boundary has become the only term witness. */
 { const char *path=argv[6];uint64_t base,term,commit;
   l=rdl_create(path,&id);assert(l);
   assert(!rdl_append(l,1,3,"first",5) && !rdl_commit(l,1));
   assert(rdl_snapshot(l,1,4,"state",5,0)<0 && errno==EINVAL);
   assert(rdl_snapshot(l,2,2,"later",5,0)<0 && errno==EINVAL);
   assert(!rdl_base_index(l,&base,&term) && !base);
   assert(!rdl_snapshot(l,1,3,"state",5,0));rdl_close(l);
   l=rdl_open(path,&id,1);assert(l);
   assert(rdl_snapshot(l,3,2,"later",5,0)<0 && errno==EINVAL);
   assert(!rdl_commit_index(l,&commit) && commit==1);
   assert(!rdl_snapshot(l,3,4,"later",5,0));rdl_close(l);
   l=rdl_open(path,&id,3);assert(l);
   assert(!rdl_base_index(l,&base,&term) && base==3 && term==4);rdl_close(l);
 }
 /* A failed write does not publish an in-memory snapshot. */
 l=setup(argv[1],&id);write_fail=1;assert(rdl_snapshot(l,1,1,"state",5,1)<0&&errno==ENOSPC);
 assert(rdl_last_index(l,&(uint64_t){0})<0);rdl_close(l);
 l=rdl_open(argv[1],&id,1);assert(l);inspect(l,0,2);
 assert(!rdl_snapshot(l,1,1,"state",5,1));rdl_close(l);retry(argv[1],&id);
 /* Completed sync followed by an error leaves an unknown result; reopen
  * reconciles it and the same request does not append a duplicate. */
 l=setup(argv[2],&id);sync_mode=1;assert(rdl_snapshot(l,1,1,"state",5,1)<0&&errno==EIO);
 assert(rdl_last_index(l,&(uint64_t){0})<0);rdl_close(l);retry(argv[2],&id);
 /* Same completed sync, but the process exits before publishing a reply. */
 l=setup(argv[3],&id);rdl_close(l);child=fork();assert(child>=0);
 if(!child){l=rdl_open(argv[3],&id,1);assert(l);sync_mode=2;rdl_snapshot(l,1,1,"state",5,1);_exit(1);}
 assert(waitpid(child,&status,0)==child&&WIFEXITED(status)&&WEXITSTATUS(status)==73);retry(argv[3],&id);
 /* A directory-sync error after checkpoint rename has an unknown outcome. */
 l=rdl_create(argv[4],&id);assert(l);for(uint64_t i=1;i<=256;i++)assert(!rdl_append(l,i,1,"x",1));
 assert(!rdl_commit(l,256));dir_fail=1;assert(rdl_snapshot(l,256,1,"large",5,1)<0&&errno==EIO);
 rdl_close(l);l=rdl_open(argv[4],&id,256);assert(l);
 {const void *p;size_t n;uint64_t b,t;assert(!rdl_get_snapshot(l,&b,&t,&p,&n));
  assert(b==256&&t==1&&n==5&&!memcmp(p,"large",5));}
 assert(!rdl_snapshot(l,256,1,"large",5,1));rdl_close(l);
 /* Old writers allowed a second state at the same boundary. Preserve replay
  * compatibility without allowing a new conflicting write. */
 l=setup(argv[5],&id);assert(!rdl_snapshot(l,1,1,"state",5,1));rdl_close(l);
 { unsigned char identity[32]={0},h[44]={0};uint32_t crc;int fd;
  identity[0]=9;put64(identity+24,1);put32(h,UINT32_C(0x314c4452));put32(h+4,4);
  put64(h+8,5);put64(h+16,1);put64(h+24,1);put32(h+32,5);put32(h+36,1);
  crc=crc_step(UINT32_MAX,identity,sizeof identity);crc=crc_step(crc,h,40);
  crc=crc_step(crc,(const unsigned char *)"other",5);put32(h+40,~crc);
  fd=open(argv[5],O_WRONLY|O_APPEND);assert(fd>=0);
  assert(write(fd,h,sizeof h)==sizeof h&&write(fd,"other",5)==5&&!fsync(fd)&&!close(fd)); }
 l=rdl_open(argv[5],&id,1);assert(l);
 {const void *p;size_t n;assert(!rdl_get_snapshot(l,NULL,NULL,&p,&n));
  assert(n==5&&!memcmp(p,"other",5));}
 errno=0;assert(rdl_snapshot(l,1,1,"state",5,1)<0&&errno==EEXIST);
 assert(!rdl_snapshot(l,1,1,"other",5,1));rdl_close(l);
 puts("PASS real RDL snapshots: write failure, sync error, post-sync process exit, directory-sync error, reopen, exact retry, conflict rejection, explicit suffix removal and legacy replay; not a full snapshot or power-loss claim");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p = Path(d)
    (p / 'case.c').write_text(c)
    paths = []
    for i in range(6):
        directory = p / ('case' + str(i))
        directory.mkdir()
        paths.append(str(directory / 'journal'))
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror',
                    '-I' + str(root / 'include'), str(p / 'case.c'),
                    str(root / 'src' / 'raft_durable_log.c'),
                    '-Wl,--wrap=fdatasync', '-Wl,--wrap=fsync', '-Wl,--wrap=pwrite', '-Wl,--wrap=pwrite64',
                    '-o', str(p / 'case')], check=True)
    subprocess.run([str(p / 'case'), *paths], check=True)
