#!/usr/bin/env python3
"""Actual RDL buffered recovery: boundaries, interrupted reads and retained CRC checks."""
from pathlib import Path
import subprocess,tempfile
root=Path(__file__).resolve().parents[1]
c=r'''
#define _GNU_SOURCE
#define _FILE_OFFSET_BITS 64
#include "raft_durable_log.h"
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
static int reads,mode;
ssize_t __real_pread64(int,void*,size_t,off_t);
ssize_t __wrap_pread64(int fd,void *b,size_t n,off_t off){
 reads++;
 if(mode==1){mode=0;errno=EINTR;return -1;}
 if(mode==2){mode=0;return __real_pread64(fd,b,n>7?7:n,off);}
 if(mode==3){errno=EIO;return -1;}
 if(mode==4)return 0;
 return __real_pread64(fd,b,n,off);
}
int main(int argc,char **argv){
 RdlIdentity id={0};RaftDurableLog *l;unsigned char small[257],*big=malloc(132123);
 const void *got;size_t len;uint64_t term,last,commit;int count,fd;unsigned char byte;
 assert(argc==2&&big);id.cluster_uuid[0]=9;id.generation=1;
 for(size_t i=0;i<sizeof(small);i++)small[i]=(unsigned char)(i*11);
 for(size_t i=0;i<132123;i++)big[i]=(unsigned char)(i*7+19);
 l=rdl_create(argv[1],&id);assert(l);
 for(int i=1;i<=500;i++)assert(!rdl_append(l,i,1,small,sizeof(small)));
 assert(!rdl_append(l,501,2,big,65500));assert(!rdl_append(l,502,2,big,132123));assert(!rdl_commit(l,502));rdl_close(l);
 reads=0;l=rdl_open(argv[1],&id,502);assert(l);count=reads;
 assert(!rdl_last_index(l,&last)&&last==502&&!rdl_commit_index(l,&commit)&&commit==502);
 for(int i=1;i<=500;i++){assert(!rdl_get(l,i,&term,&got,&len));assert(term==1&&len==sizeof(small)&&!memcmp(got,small,len));}
 assert(!rdl_get(l,501,&term,&got,&len)&&term==2&&len==65500&&!memcmp(got,big,len));
 assert(!rdl_get(l,502,&term,&got,&len)&&len==132123&&!memcmp(got,big,len));
 assert(count<20); /* bounded windows; old per-entry reads exceed 1000 */
 assert(!rdl_checkpoint(l));rdl_close(l);
 for(int i=1;i<=2;i++){mode=i;l=rdl_open(argv[1],&id,502);assert(l);rdl_close(l);}
 for(int i=3;i<=4;i++){mode=i;assert(!rdl_open(argv[1],&id,502));}mode=0;
 l=rdl_open(argv[1],&id,502);assert(l);rdl_close(l);
 fd=open(argv[1],O_RDWR);assert(fd>=0&&pread(fd,&byte,1,65536)==1);byte^=128;
 assert(pwrite(fd,&byte,1,65536)==1&&!fdatasync(fd));assert(!rdl_open(argv[1],&id,502));
 byte^=128;assert(pwrite(fd,&byte,1,65536)==1&&!fdatasync(fd));
 l=rdl_open(argv[1],&id,502);assert(l);rdl_close(l);
 off_t size=lseek(fd,0,SEEK_END);assert(size>1&&!ftruncate(fd,size-1)&&!fdatasync(fd)&&!close(fd));
 assert(!rdl_open(argv[1],&id,502));
 printf("PASS buffered real RDL: 502 entries, %d pread calls, multi-window payloads, EINTR/short read/EIO/EOF, CRC at window boundary, truncated tail\n",count);
 free(big);return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),str(root/'src/raft_durable_log.c'),'-Wl,--wrap=pread64','-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case'),str(p/'journal')],check=True)
