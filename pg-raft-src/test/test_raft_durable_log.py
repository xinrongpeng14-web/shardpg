#!/usr/bin/env python3
"""Exercise the physical event log in isolation; no database is touched.

These tests do not prove consensus, hardstate ordering, actual power loss,
snapshot application, or integration with ParWAL and cannot enable CONFIG.
"""
from pathlib import Path
import os
import shutil
import subprocess
import tempfile
import unittest

ROOT = Path(__file__).resolve().parents[1]


class DurableLogTest(unittest.TestCase):
    def test_reuse_preserves_full_recovery_boundaries(self):
        cc = shutil.which(os.environ.get("CC", "cc"))
        if cc is None:
            self.skipTest("C compiler unavailable")
        program = r"""
#define _GNU_SOURCE
#include "raft_durable_log.h"
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
static int syncs, fail_sync;
int __real_fdatasync(int);
int __wrap_fdatasync(int fd) {
    syncs++;
    if (fail_sync) { errno=EIO; return -1; }
    return __real_fdatasync(fd);
}
int main(int argc,char **argv) {
    char path[1024],c; int busy,n,fd,status; uint64_t value;
    RdlIdentity id={.group=5,.generation=6,.node_id=7,.local_incarnation=1};
    RaftDurableLog *parked=NULL,*l,*other;
    assert(argc==2);id.cluster_uuid[0]=1;
    snprintf(path,sizeof(path),"%s/log",argv[1]);
    l=rdl_create(path,&id);assert(l);
    assert(!rdl_append(l,1,1,"one",3) && !rdl_commit(l,1));
    rdl_reuse_park(&parked,l);assert(parked); n=syncs;
    for(int i=0;i<20;i++) {
        l=rdl_reuse_open(&parked,path,&id,1,&busy);assert(l && !busy && !parked);
        assert(!rdl_commit_index(l,&value) && value==1);
        rdl_reuse_park(&parked,l);assert(parked);
    }
    assert(syncs==n); /* Re-reading unchanged durable bytes does not fsync. */
    other=rdl_open(path,&id,1);assert(other); /* Park must release flock. */
    l=rdl_reuse_open(&parked,path,&id,1,&busy);assert(!l && busy && parked);
    assert(!rdl_append(other,2,1,"two",3));rdl_close(other);n=syncs;
    l=rdl_reuse_open(&parked,path,&id,1,&busy);assert(l && syncs>n);
    assert(!rdl_last_index(l,&value) && value==2);
    assert(!rdl_truncate(l,1));rdl_reuse_park(&parked,l);assert(!parked);
    n=syncs;l=rdl_reuse_open(&parked,path,&id,1,&busy);assert(l && syncs>n);
    assert(!rdl_snapshot(l,1,1,"state",5,1));
    rdl_reuse_park(&parked,l);assert(!parked);
    l=rdl_reuse_open(&parked,path,&id,1,&busy);assert(l);
    rdl_reuse_park(&parked,l);assert(parked);
    /* A different identity cannot inherit an old validated view. */
    id.local_incarnation=2;errno=0;
    l=rdl_reuse_open(&parked,path,&id,1,&busy);assert(!l && !busy && !parked);
    id.local_incarnation=1;l=rdl_reuse_open(&parked,path,&id,1,&busy);assert(l);
    fail_sync=1;assert(rdl_append(l,2,2,"unknown",7)<0);
    rdl_reuse_park(&parked,l);assert(!parked);
    l=rdl_reuse_open(&parked,path,&id,1,&busy);assert(!l && !busy);
    fail_sync=0;l=rdl_reuse_open(&parked,path,&id,1,&busy);assert(l);
    assert(!rdl_last_index(l,&value) && value==2);
    rdl_reuse_park(&parked,l);assert(parked);
    /* A fork cannot reuse its parent's recovered/synchronized state. */
    assert((fd=fork())>=0);
    if(fd==0) { n=syncs;l=rdl_reuse_open(&parked,path,&id,1,&busy);
        assert(l && syncs>n);rdl_close(l);_exit(0); }
    assert(waitpid(fd,&status,0)==fd && WIFEXITED(status) && !WEXITSTATUS(status));
    fd=open(path,O_RDWR);assert(fd>=0 && pread(fd,&c,1,0)==1);
    c^=1;assert(pwrite(fd,&c,1,0)==1);assert(!fsync(fd));close(fd);
    errno=0;l=rdl_reuse_open(&parked,path,&id,1,&busy);
    assert(!l && !busy && !parked && errno==EILSEQ);
    /* Ordinary baselines exceed 1 MiB on disk. An explicitly budgeted
     * resident view may reuse them; the default small-view owner still
     * rejects an oversized allocation. No durability checks are skipped. */
    {
        char dir[1024],large_path[1200];size_t length=1536*1024;
        unsigned char *body=malloc(length);const void *actual;size_t actual_length;
        assert(body);memset(body,0x5a,length);
        snprintf(dir,sizeof(dir),"%s/large",argv[1]);assert(!mkdir(dir,0700));
        snprintf(large_path,sizeof(large_path),"%s/log",dir);id.group=9;id.generation=10;
        l=rdl_create(large_path,&id);assert(l);
        assert(!rdl_append(l,1,1,body,length) && !rdl_commit(l,1));
        assert(rdl_reuse_charge(l)>=length && rdl_reuse_charge(l)<2*length);
        rdl_reuse_park(&parked,l);assert(!parked);
        l=rdl_open(large_path,&id,1);assert(l);
        rdl_reuse_park_bounded(&parked,l,2*length);assert(parked);n=syncs;
        l=rdl_reuse_open(&parked,large_path,&id,1,&busy);assert(l && syncs==n);
        assert(!rdl_get(l,1,&value,&actual,&actual_length) && actual_length==length &&
               !memcmp(actual,body,length));
        rdl_reuse_park_bounded(&parked,l,1);assert(!parked);
        n=syncs;l=rdl_open(large_path,&id,1);assert(l && syncs>n);
        rdl_close(l);free(body);
    }
    puts("PASS synced view reuse and mandatory recovery after change/error/truncate/snapshot/fork");
    return 0;
}
"""
        with tempfile.TemporaryDirectory(prefix="raft-rdl-reuse-", dir=os.environ.get("TEST_TMPDIR")) as td:
            tmp = Path(td)
            cfile, binary = tmp / "reuse.c", tmp / "reuse"
            cfile.write_text(program)
            built = subprocess.run([cc, "-std=c11", "-Wall", "-Wextra", "-Werror", "-O2",
                "-I", str(ROOT / "include"), str(cfile), str(ROOT / "src/raft_durable_log.c"),
                "-Wl,--wrap=fdatasync", "-o", str(binary)], capture_output=True, text=True, timeout=60)
            self.assertEqual(built.returncode, 0, built.stdout+built.stderr)
            ran = subprocess.run([str(binary), str(tmp)], capture_output=True, text=True, timeout=60)
            self.assertEqual(ran.returncode, 0, ran.stdout+ran.stderr)
            self.assertIn("PASS synced view", ran.stdout)
            print(ran.stdout, end="")

    def test_recovery_and_fault_boundaries(self):
        cc = shutil.which(os.environ.get("CC", "cc"))
        if cc is None:
            self.skipTest("C compiler unavailable")
        program = r"""
#define _GNU_SOURCE
#define _FILE_OFFSET_BITS 64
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

static int write_mode, sync_mode, filesync_mode, dirsync_mode, rename_mode, target_fail, target_syncs;
static dev_t target_dev; static ino_t target_ino;
ssize_t __real_pwrite64(int, const void *, size_t, off_t);
int __real_fdatasync(int);
int __real_fsync(int);
int __real_renameat(int,const char *,int,const char *);
ssize_t __wrap_pwrite64(int fd, const void *buf, size_t n, off_t off) {
    if (write_mode==1) { write_mode=2; return __real_pwrite64(fd,buf,n>7?7:n,off); }
    if (write_mode==2) { errno=EIO; return -1; }
    if (write_mode==3) { write_mode=0; errno=EINTR; return -1; }
    if (write_mode==4) { write_mode=0; return __real_pwrite64(fd,buf,n>7?7:n,off); }
    return __real_pwrite64(fd,buf,n,off);
}
int __wrap_fdatasync(int fd) {
    struct stat s;
    if (!fstat(fd,&s) && target_ino && s.st_dev==target_dev && s.st_ino==target_ino) {
        target_syncs++;
        if (target_fail) { errno=EIO; return -1; }
    }
    if (sync_mode==1) { errno=EIO; return -1; }
    if (sync_mode==2) { int r=__real_fdatasync(fd); if (r==0) _exit(73); return r; }
    return __real_fdatasync(fd);
}
int __wrap_fsync(int fd) {
    struct stat s; int r; assert(!fstat(fd,&s));
    if (filesync_mode==1 && S_ISREG(s.st_mode)) { errno=EIO; return -1; }
    if (filesync_mode==2 && S_ISREG(s.st_mode)) {
        r=__real_fsync(fd); if (r==0) _exit(76); return r;
    }
    if (dirsync_mode==1 && S_ISDIR(s.st_mode)) { errno=EIO; return -1; }
    r=__real_fsync(fd);
    if (dirsync_mode==3 && S_ISDIR(s.st_mode) && r==0) _exit(74);
    return r;
}
int __wrap_renameat(int oldfd,const char *oldname,int newfd,const char *newname) {
    int r;
    if (rename_mode==1) { errno=EIO; return -1; }
    r=__real_renameat(oldfd,oldname,newfd,newname);
    if (rename_mode==2 && r==0) _exit(75);
    if (rename_mode==3 && r==0) { errno=EINTR; return -1; }
    return r;
}
static uint64_t last(RaftDurableLog *l) { uint64_t v=999; assert(rdl_last_index(l,&v)==0); return v; }
static uint64_t committed(RaftDurableLog *l) { uint64_t v=999; assert(rdl_commit_index(l,&v)==0); return v; }
static void content(RaftDurableLog *l, uint64_t i, uint64_t term, const void *want, size_t n) {
    const void *p; size_t len; uint64_t got; assert(!rdl_get(l,i,&got,&p,&len));
    assert(got==term && len==n && (!n || !memcmp(p,want,n)));
}
struct Visit { unsigned count; int stop_at; int fail_at; };
static int visit(void *arg, uint64_t i, uint64_t term, const void *payload, size_t n) {
    struct Visit *v=arg; v->count++;
    assert((i==1 && term==1 && n==1 && !memcmp(payload,"a",1)) ||
           (i==2 && term==2 && n==1 && !memcmp(payload,"b",1)));
    if ((int)i==v->fail_at) { errno=EPERM; return -1; }
    return (int)i==v->stop_at ? 1 : 0;
}
static void path(char *out, size_t n, const char *dir, const char *name) {
    int r=snprintf(out,n,"%s/%s",dir,name); assert(r>0 && (size_t)r<n);
}
static void put32(unsigned char *p, uint32_t x) {
    for (int i=0;i<4;i++) p[i]=(unsigned char)(x>>(8*i));
}
static void put64(unsigned char *p, uint64_t x) {
    for (int i=0;i<8;i++) p[i]=(unsigned char)(x>>(8*i));
}
static uint32_t old_crc(const unsigned char *h,size_t hn,const unsigned char *tail,size_t tn) {
    uint32_t c=UINT32_MAX;
    for (int section=0;section<2;section++) {
        const unsigned char *a=section?tail:h; size_t n=section?tn:hn;
        for (size_t i=0;i<n;i++) {
            c^=a[i];
            for (int bit=0;bit<8;bit++)
                c=(c>>1)^(UINT32_C(0xedb88320)&(uint32_t)-(int32_t)(c&1));
        }
    }
    return ~c;
}
static RdlIdentity identity(uint64_t group, uint64_t generation) {
    RdlIdentity id={0}; id.group=group; id.generation=generation;
    if (group) { id.node_id=7; id.local_incarnation=11; }
    for (int i=0;i<16;i++) id.cluster_uuid[i]=(unsigned char)(i+1);
    return id;
}
static off_t header_size(uint64_t group) { return group ? 64 : 52; }
static RaftDurableLog *test_create(const char *p,uint64_t g,uint64_t v) {
    RdlIdentity id=identity(g,v); return rdl_create(p,&id);
}
static RaftDurableLog *test_open(const char *p,uint64_t g,uint64_t v,uint64_t floor) {
    RdlIdentity id=identity(g,v); return rdl_open(p,&id,floor);
}
static RaftDurableLog *test_open_identity(const char *p,const RdlIdentity *id,uint64_t floor) {
    return rdl_open(p,id,floor);
}
#define rdl_create test_create
#define rdl_open test_open
int main(int argc, char **argv) {
    assert(argc==2); char p[4096], q[4096]; uint64_t got; RaftDurableLog *l,*x;
    unsigned char binary[]={0,1,0,255}; struct stat st; int fd; pid_t child; int status;
    path(p,sizeof(p),argv[1],"normal");
    { RdlIdentity zero={0}; zero.group=0; zero.generation=100;
      errno=0; assert(!test_open_identity(p,&zero,0) && errno==EINVAL); }
    l=rdl_create(p,0,100); assert(l && last(l)==0 && committed(l)==0);
    errno=0; assert(!rdl_create(p,0,100) && (errno==EWOULDBLOCK || errno==EAGAIN));
    errno=0; x=rdl_open(p,0,100,0); assert(!x && (errno==EWOULDBLOCK || errno==EAGAIN));
    write_mode=3; assert(!rdl_append(l,1,1,"a",1));
    write_mode=4; assert(!rdl_append(l,2,1,binary,sizeof(binary)));
    assert(!rdl_commit(l,1)); assert(!rdl_commit(l,1));
    errno=0; assert(rdl_append(l,4,1,"gap",3)==-1 && errno==EINVAL);
    errno=0; assert(rdl_append(l,3,0,"x",1)==-1 && errno==EINVAL);
    errno=0; assert(rdl_commit(l,3)==-1 && errno==EINVAL);
    errno=0; assert(rdl_truncate(l,0)==-1 && errno==EINVAL);
    assert(last(l)==2 && committed(l)==1); content(l,2,1,binary,sizeof(binary));
    assert(!rdl_truncate(l,1)); assert(!rdl_append(l,2,2,"b",1));
    assert(!rdl_commit(l,2)); rdl_close(l);
    errno=0; assert(!rdl_create(p,0,100) && errno==EEXIST);
    errno=0; assert(!rdl_open(p,0,101,0) && errno==EILSEQ);
    l=rdl_open(p,0,100,2); assert(l && last(l)==2 && committed(l)==2);
    content(l,1,1,"a",1); content(l,2,2,"b",1);
    { struct Visit v={0}; uint64_t seen=99;
      assert(!rdl_visit_committed(l,1,1,visit,&v,&seen) && seen==1 && v.count==1);
      v.count=0; assert(!rdl_visit_committed(l,2,4,visit,&v,&seen) && seen==2 && v.count==1);
      v.count=0; assert(!rdl_visit_committed(l,3,4,visit,&v,&seen) && seen==2 && v.count==0);
      v.count=0; v.stop_at=1; assert(!rdl_visit_committed(l,1,4,visit,&v,&seen) && seen==1 && v.count==1);
      v.stop_at=0; v.fail_at=2; v.count=0; errno=0;
      assert(rdl_visit_committed(l,1,4,visit,&v,&seen)==-1 && errno==EPERM && seen==1 && v.count==2);
      errno=0; assert(rdl_visit_committed(l,4,4,visit,&v,&seen)==-1 && errno==EINVAL);
    }
    rdl_close(l);
    { RdlIdentity wrong=identity(0,100); wrong.cluster_uuid[0] ^= 0x80;
      errno=0; assert(!test_open_identity(p,&wrong,0) && errno==EILSEQ); }

    /* Data-group history is bound to a specific physical node and local
     * replica incarnation. A replacement replica cannot inherit its journal. */
    path(p,sizeof(p),argv[1],"v4-identity");
    { RdlIdentity id=identity(20,9), wrong=id; unsigned char h[64];
      l=rdl_create(p,20,9); assert(l && !rdl_append(l,1,1,"x",1));
      assert(!rdl_commit(l,1)); assert(!rdl_checkpoint(l)); rdl_close(l);
      fd=open(p,O_RDONLY); assert(fd>=0);
      assert(pread(fd,h,sizeof(h),0)==(ssize_t)sizeof(h)); close(fd);
      assert(!memcmp(h,"SRLOG004",8) && h[8]==4 && h[48]==7 && h[52]==11);
      wrong.node_id=8; errno=0;
      assert(!test_open_identity(p,&wrong,1) && errno==EILSEQ);
      wrong=id; wrong.local_incarnation=12; errno=0;
      assert(!test_open_identity(p,&wrong,1) && errno==EILSEQ);
      wrong=id; wrong.node_id=0; errno=0;
      assert(!test_open_identity(p,&wrong,1) && errno==EINVAL);
      wrong=id; wrong.local_incarnation=0; errno=0;
      assert(!test_open_identity(p,&wrong,1) && errno==EINVAL);
      l=test_open_identity(p,&id,1); assert(l && last(l)==1 && committed(l)==1);
      content(l,1,1,"x",1); rdl_close(l);
    }
    /* A valid historical data v3 image still fails closed. The new format
     * must not reinterpret it or create a fresh log over its old manifest. */
    path(p,sizeof(p),argv[1],"legacy-v3-data");
    { RdlIdentity id=identity(21,9); unsigned char h[52]={0}; char lockpath[4096];
      const char *name="legacy-v3-data"; size_t namelen=strlen(name);
      path(lockpath,sizeof(lockpath),argv[1],".raft-group-0000000000000015.lock");
      memcpy(h,"SRLCK003",8); put32(h+8,3); put32(h+12,(uint32_t)namelen);
      put64(h+16,21); put64(h+24,9); memcpy(h+32,id.cluster_uuid,16);
      put32(h+48,old_crc(h,48,(const unsigned char *)name,namelen));
      fd=open(lockpath,O_WRONLY|O_CREAT|O_EXCL,0600); assert(fd>=0);
      assert(write(fd,h,sizeof(h))==(ssize_t)sizeof(h));
      assert(write(fd,name,namelen)==(ssize_t)namelen); assert(!fsync(fd)); close(fd);
      memset(h,0,sizeof(h)); memcpy(h,"SRLOG003",8); put32(h+8,3);
      put64(h+16,21); put64(h+24,9); memcpy(h+32,id.cluster_uuid,16);
      put32(h+48,old_crc(h,48,NULL,0));
      fd=open(p,O_WRONLY|O_CREAT|O_EXCL,0600); assert(fd>=0);
      assert(write(fd,h,sizeof(h))==(ssize_t)sizeof(h)); assert(!fsync(fd)); close(fd);
      errno=0; assert(!test_open_identity(p,&id,0) && errno==EILSEQ);
      errno=0; assert(!rdl_create(p,21,9) && errno==EEXIST);
    }

    /* The exact compacted state and boundary must survive recovery; legal
     * suffixes remain readable, while the included prefix is inaccessible. */
    path(p,sizeof(p),argv[1],"snapshot"); l=rdl_create(p,77,9); assert(l);
    assert(!rdl_append(l,1,1,"one",3));
    assert(!rdl_append(l,2,2,"two",3));
    assert(!rdl_append(l,3,2,"three",5));
    assert(!rdl_commit(l,2));
    assert(!rdl_snapshot(l,2,2,binary,sizeof(binary),1));
    errno=0; assert(rdl_snapshot(l,2,9,"wrong",5,0)==-1 && errno==EINVAL);
    assert(last(l)==3 && committed(l)==2);
    errno=0; assert(rdl_get(l,2,NULL,NULL,NULL)==-1 && errno==ENOENT);
    content(l,3,2,"three",5); rdl_close(l);
    l=rdl_open(p,77,9,2); assert(l && last(l)==3 && committed(l)==2);
    { uint64_t bi=0,bt=0; const void *snap=NULL; size_t n=0;
      assert(!rdl_get_snapshot(l,&bi,&bt,&snap,&n));
      assert(bi==2 && bt==2 && n==sizeof(binary) && !memcmp(snap,binary,n)); }
    assert(!rdl_truncate(l,2));
    assert(!rdl_append(l,3,3,"replacement",11));
    assert(!rdl_commit(l,3)); rdl_close(l);
    l=rdl_open(p,77,9,3); assert(l && last(l)==3 && committed(l)==3);
    content(l,3,3,"replacement",11); rdl_close(l);

    /* Applying a snapshot at an already applied prefix may retain a later
     * committed suffix; compaction must not roll the commit floor backward. */
    path(p,sizeof(p),argv[1],"snapshot-prefix"); l=rdl_create(p,79,9); assert(l);
    assert(!rdl_append(l,1,1,"a",1));
    assert(!rdl_append(l,2,1,"b",1));
    assert(!rdl_append(l,3,2,"c",1));
    assert(!rdl_commit(l,3));
    assert(!rdl_snapshot(l,2,1,"state-two",9,1));
    assert(last(l)==3 && committed(l)==3);
    content(l,3,2,"c",1); rdl_close(l);
    l=rdl_open(p,79,9,3); assert(l && last(l)==3 && committed(l)==3);
    { uint64_t bi=0,bt=0; assert(!rdl_base_index(l,&bi,&bt));
      assert(bi==2 && bt==1); } rdl_close(l);

    /* A replacement snapshot must replace the incompatible suffix and
     * preserve its own exact bytes, index and term across a process restart. */
    path(p,sizeof(p),argv[1],"snapshot-replace"); l=rdl_create(p,78,9); assert(l);
    assert(!rdl_append(l,1,1,"a",1));
    assert(!rdl_append(l,2,2,"old",3));
    assert(!rdl_commit(l,1));
    assert(!rdl_snapshot(l,4,3,"state-at-four",13,0));
    assert(last(l)==4 && committed(l)==4);
    assert(!rdl_append(l,5,3,"next",4)); rdl_close(l);
    l=rdl_open(p,78,9,4); assert(l && last(l)==5 && committed(l)==4);
    content(l,5,3,"next",4);
    { struct Visit v={0}; uint64_t seen=99;
      assert(!rdl_visit_committed(l,5,8,visit,&v,&seen) && seen==4 && v.count==0);
      errno=0; assert(rdl_visit_committed(l,4,8,visit,&v,&seen)==-1 && errno==EINVAL);
    }
    rdl_close(l);

    /* Copy-on-write checkpoint retains the exact snapshot, retained suffix,
     * and commit cursor while removing obsolete append/truncate history. */
    path(p,sizeof(p),argv[1],"checkpoint"); l=rdl_create(p,81,9); assert(l);
    assert(!rdl_append(l,1,1,"one",3)); assert(!rdl_commit(l,1));
    for (int j=0;j<12;j++) {
        assert(!rdl_append(l,2,(uint64_t)j+2,"old",3));
        assert(!rdl_truncate(l,1));
    }
    assert(!rdl_append(l,2,15,"two",3));
    assert(!rdl_append(l,3,15,binary,sizeof(binary)));
    assert(!rdl_commit(l,3));
    assert(!rdl_snapshot(l,1,1,binary,sizeof(binary),1));
    assert(!stat(p,&st)); off_t before=st.st_size;
    assert(!rdl_checkpoint(l)); assert(!stat(p,&st) && st.st_size<before);
    { uint64_t bi=0,bt=0; const void *snap=NULL; size_t n=0;
      assert(!rdl_get_snapshot(l,&bi,&bt,&snap,&n));
      assert(bi==1 && bt==1 && n==sizeof(binary) && !memcmp(snap,binary,n)); }
    assert(last(l)==3 && committed(l)==3); content(l,3,15,binary,sizeof(binary)); rdl_close(l);
    l=rdl_open(p,81,9,3); assert(l && last(l)==3 && committed(l)==3);
    content(l,2,15,"two",3); content(l,3,15,binary,sizeof(binary)); rdl_close(l);

    /* Automatic checkpoint after 256 post-checkpoint events must shrink a
     * repeatedly replaced uncommitted tail and recover without lost state. */
    path(p,sizeof(p),argv[1],"auto-checkpoint"); l=rdl_create(p,82,9); assert(l);
    assert(!rdl_append(l,1,1,"base",4)); assert(!rdl_commit(l,1));
    for (int j=0;j<130;j++) {
        assert(!rdl_append(l,2,(uint64_t)j+2,"replace",7));
        assert(!rdl_truncate(l,1));
    }
    assert(!stat(p,&st) && st.st_size<5000);
    assert(last(l)==1 && committed(l)==1); rdl_close(l);
    l=rdl_open(p,82,9,1); assert(l && last(l)==1 && committed(l)==1);
    content(l,1,1,"base",4); rdl_close(l);

    /* An optional checkpoint's private-file sync error must not prevent a
     * separately synced Raft append/truncate event from succeeding. */
    path(p,sizeof(p),argv[1],"auto-checkpoint-fault"); l=rdl_create(p,88,9); assert(l);
    assert(!rdl_append(l,1,1,"base",4)); assert(!rdl_commit(l,1));
    filesync_mode=1;
    for (int j=0;j<130;j++) {
        assert(!rdl_append(l,2,(uint64_t)j+2,"replace",7));
        assert(!rdl_truncate(l,1));
    }
    filesync_mode=0;
    assert(last(l)==1 && committed(l)==1); rdl_close(l);
    l=rdl_open(p,88,9,1); assert(l && last(l)==1 && committed(l)==1);
    content(l,1,1,"base",4); rdl_close(l);

    /* A large live suffix still has to be retained. It must not be copied
     * again just because many useful append events were written. */
    path(p,sizeof(p),argv[1],"live-suffix"); l=rdl_create(p,84,9); assert(l);
    assert(!stat(p,&st)); ino_t initial_ino=st.st_ino;
    for (int j=1;j<=258;j++) assert(!rdl_append(l,(uint64_t)j,1,"v",1));
    assert(!stat(p,&st) && st.st_ino==initial_ino);
    ino_t checkpoint_ino=st.st_ino;
    assert(!rdl_append(l,259,1,"v",1));
    assert(!rdl_append(l,260,1,"v",1));
    assert(!stat(p,&st) && st.st_ino==checkpoint_ino); rdl_close(l);
    l=rdl_open(p,84,9,0); assert(l && last(l)==260);
    content(l,1,1,"v",1); content(l,260,1,"v",1); rdl_close(l);

    /* A large snapshot or conflict truncate removes live history in one
     * event; checkpoint immediately so the next open does not rescan it. */
    path(p,sizeof(p),argv[1],"large-truncate"); l=rdl_create(p,85,9); assert(l);
    for (int j=1;j<=257;j++) assert(!rdl_append(l,(uint64_t)j,1,"v",1));
    assert(!rdl_truncate(l,0)); assert(!stat(p,&st) && st.st_size<1000);
    rdl_close(l); l=rdl_open(p,85,9,0); assert(l && last(l)==0); rdl_close(l);

    path(p,sizeof(p),argv[1],"large-snapshot"); l=rdl_create(p,86,9); assert(l);
    for (int j=1;j<=257;j++) assert(!rdl_append(l,(uint64_t)j,1,"v",1));
    assert(!rdl_commit(l,257));
    assert(!rdl_snapshot(l,257,1,binary,sizeof(binary),1));
    assert(!stat(p,&st) && st.st_size<1000); rdl_close(l);
    l=rdl_open(p,86,9,257); assert(l && last(l)==257 && committed(l)==257);
    { uint64_t bi=0,bt=0; const void *snap=NULL; size_t n=0;
      assert(!rdl_get_snapshot(l,&bi,&bt,&snap,&n));
      assert(bi==257 && bt==1 && n==sizeof(binary) && !memcmp(snap,binary,n)); }
    rdl_close(l);

    /* The checkpoint marker is part of the checksummed durable format. */
    path(p,sizeof(p),argv[1],"checkpoint-corrupt"); l=rdl_create(p,87,9); assert(l);
    assert(!rdl_append(l,1,1,"x",1)); assert(!rdl_commit(l,1));
    assert(!rdl_checkpoint(l)); rdl_close(l);
    fd=open(p,O_RDWR); assert(fd>=0 && !fstat(fd,&st));
    unsigned char corrupt=0xff; assert(pwrite(fd,&corrupt,1,st.st_size-1)==1);
    assert(!fdatasync(fd)); close(fd);
    errno=0; assert(!rdl_open(p,87,9,1) && errno==EILSEQ);

    /* Pre-rename write and file-sync failures leave the original image
     * intact. Post-rename directory-sync failure is an unknown outcome: the
     * handle is poisoned, but either complete image can be reopened. */
    path(p,sizeof(p),argv[1],"checkpoint-fault"); l=rdl_create(p,83,9); assert(l);
    assert(!rdl_append(l,1,1,"x",1)); assert(!rdl_commit(l,1));
    assert(!stat(p,&st)); ino_t old_ino=st.st_ino;
    write_mode=1; errno=0; assert(rdl_checkpoint(l)==-1 && errno==EIO); write_mode=0;
    assert(!stat(p,&st) && st.st_ino==old_ino && last(l)==1);
    filesync_mode=1; errno=0; assert(rdl_checkpoint(l)==-1 && errno==EIO); filesync_mode=0;
    assert(!stat(p,&st) && st.st_ino==old_ino && last(l)==1);
    rename_mode=1; errno=0; assert(rdl_checkpoint(l)==-1 && errno==EIO); rename_mode=0;
    assert(!stat(p,&st) && st.st_ino==old_ino && last(l)==1);
    rename_mode=3; assert(!rdl_checkpoint(l)); rename_mode=0;
    assert(!stat(p,&st) && st.st_ino!=old_ino);
    old_ino=st.st_ino;
    dirsync_mode=1; errno=0; assert(rdl_checkpoint(l)==-1 && errno==EIO); dirsync_mode=0;
    errno=0; assert(rdl_last_index(l,&got)==-1 && errno==EIO); rdl_close(l);
    l=rdl_open(p,83,9,1); assert(l && last(l)==1 && committed(l)==1);
    content(l,1,1,"x",1); rdl_close(l);

    /* Crash after the private image is synced but before rename: the old
     * named image remains authoritative; an orphan temp is ignored. */
    child=fork(); assert(child>=0);
    if (!child) { l=rdl_open(p,83,9,1); if (!l) _exit(80);
                  filesync_mode=2; (void)rdl_checkpoint(l); _exit(81); }
    assert(waitpid(child,&status,0)==child && WIFEXITED(status) && WEXITSTATUS(status)==76);
    l=rdl_open(p,83,9,1); assert(l && last(l)==1 && committed(l)==1);
    content(l,1,1,"x",1); rdl_close(l);

    /* Process exit just after rename, before directory sync. This models
     * process failure only: real power loss could expose old or new image. */
    child=fork(); assert(child>=0);
    if (!child) { l=rdl_open(p,83,9,1); if (!l) _exit(80);
                  rename_mode=2; (void)rdl_checkpoint(l); _exit(81); }
    assert(waitpid(child,&status,0)==child && WIFEXITED(status) && WEXITSTATUS(status)==75);
    l=rdl_open(p,83,9,1); assert(l && last(l)==1 && committed(l)==1);
    content(l,1,1,"x",1); rdl_close(l);

    /* The process can disappear after the replacement directory sync and
     * before the caller receives a response; reopening decides the outcome. */
    child=fork(); assert(child>=0);
    if (!child) { l=rdl_open(p,83,9,1); if (!l) _exit(80);
                  dirsync_mode=3; (void)rdl_checkpoint(l); _exit(81); }
    assert(waitpid(child,&status,0)==child && WIFEXITED(status) && WEXITSTATUS(status)==74);
    l=rdl_open(p,83,9,1); assert(l && last(l)==1 && committed(l)==1);
    content(l,1,1,"x",1); rdl_close(l);

    /* A complete-record suffix removal is detected using the separately
     * supplied durable commit floor; without that external floor the file
     * alone cannot prove a clean suffix ever existed. */
    path(p,sizeof(p),argv[1],"floor"); l=rdl_create(p,9,7); assert(l);
    assert(!rdl_append(l,1,1,"x",1)); assert(!rdl_commit(l,1)); rdl_close(l);
    fd=open(p,O_RDWR); assert(fd>=0 && !fstat(fd,&st)); assert(!ftruncate(fd,st.st_size-44)); close(fd);
    errno=0; assert(!rdl_open(p,9,7,1) && errno==EILSEQ);
    l=rdl_open(p,9,7,0); assert(l && last(l)==1 && committed(l)==0); rdl_close(l);
    path(q,sizeof(q),argv[1],"missing"); errno=0;
    assert(!rdl_open(q,1,1,1) && errno==ENOENT && access(q,F_OK)==-1);
    errno=0; assert(!rdl_open(q,1,1,0) && errno==ENOENT && access(q,F_OK)==-1);

    /* Valid records with a duplicate sequence are rejected, even when the
     * copied record retains a valid checksum. */
    path(p,sizeof(p),argv[1],"duplicate"); l=rdl_create(p,10,7); assert(l);
    assert(!rdl_append(l,1,1,"x",1)); rdl_close(l);
    fd=open(p,O_RDWR); assert(fd>=0 && !fstat(fd,&st)); unsigned char rec[45];
    assert(pread(fd,rec,sizeof(rec),header_size(10))==(ssize_t)sizeof(rec));
    assert(pwrite(fd,rec,sizeof(rec),st.st_size)==(ssize_t)sizeof(rec)); close(fd);
    errno=0; assert(!rdl_open(p,10,7,0) && errno==EILSEQ);

    path(p,sizeof(p),argv[1],"crc"); l=rdl_create(p,11,8); assert(l);
    assert(!rdl_append(l,1,1,"x",1)); rdl_close(l);
    fd=open(p,O_RDWR); assert(fd>=0); unsigned char bad='z';
    assert(pwrite(fd,&bad,1,header_size(11)+44)==1); close(fd);
    errno=0; assert(!rdl_open(p,11,8,0) && errno==EILSEQ);

    /* A short partial write followed by EIO poisons the active handle; no
     * recovery silently discards its partial tail. */
    path(p,sizeof(p),argv[1],"partial"); l=rdl_create(p,12,8); assert(l);
    write_mode=1; errno=0; assert(rdl_append(l,1,1,"x",1)==-1 && errno==EIO);
    write_mode=0; errno=0; assert(rdl_last_index(l,&got)==-1 && errno==EIO);
    assert(rdl_commit(l,0)==-1); rdl_close(l);
    errno=0; assert(!rdl_open(p,12,8,0) && errno==EILSEQ);

    /* fsync failure must not return a positive acknowledgement; the event
     * may nevertheless be present, so recovery treats the result as unknown. */
    path(p,sizeof(p),argv[1],"syncfail"); l=rdl_create(p,13,9); assert(l);
    sync_mode=1; assert(rdl_append(l,1,1,"x",1)==-1); sync_mode=0;
    assert(rdl_append(l,1,1,"x",1)==-1); rdl_close(l);
    assert(!stat(p,&st)); target_dev=st.st_dev; target_ino=st.st_ino; target_fail=1; target_syncs=0;
    errno=0; assert(!rdl_open(p,13,9,0) && errno==EIO && target_syncs==1);
    target_fail=0; target_syncs=0;
    l=rdl_open(p,13,9,0); assert(l && target_syncs==1 && last(l)==1);
    content(l,1,1,"x",1); rdl_close(l); target_ino=0;

    /* Actual process crash after the event sync but before function return:
     * next process must recover it without assuming the prior caller saw OK. */
    path(p,sizeof(p),argv[1],"after-sync"); l=rdl_create(p,14,9); assert(l); rdl_close(l);
    child=fork(); assert(child>=0);
    if (!child) { l=rdl_open(p,14,9,0); if (!l) _exit(80); sync_mode=2; (void)rdl_append(l,1,1,"y",1); _exit(81); }
    assert(waitpid(child,&status,0)==child && WIFEXITED(status) && WEXITSTATUS(status)==73);
    l=rdl_open(p,14,9,0); assert(l && last(l)==1); content(l,1,1,"y",1); rdl_close(l);

    path(p,sizeof(p),argv[1],"directory-sync"); dirsync_mode=1;
    assert(!rdl_create(p,15,9)); dirsync_mode=0;
    errno=0; assert(!rdl_open(p,15,9,0) && errno==ENOENT);
    errno=0; assert(!rdl_create(p,15,9) && errno==EEXIST);
    { RdlIdentity stage=identity(15,9);
      l=rdl_create_staged_resume(p,&stage);
      assert(l && last(l)==0 && committed(l)==0); rdl_close(l); }

    /* A failed initial manifest write leaves a short permanent lock. Only a
     * caller with separate never-voted STAGING proof may finish it. */
    path(p,sizeof(p),argv[1],"staged-manifest-short"); write_mode=1;
    assert(!rdl_create(p,120,9)); write_mode=0;
    { RdlIdentity stage=identity(120,9);
      l=rdl_create_staged_resume(p,&stage);
      assert(l && last(l)==0 && committed(l)==0); rdl_close(l); }

    /* A short header can be completed under the same proof; an already
     * complete journal is opened without discarding its entries. */
    path(p,sizeof(p),argv[1],"staged-data-short"); l=rdl_create(p,121,9);
    assert(l); rdl_close(l); fd=open(p,O_RDWR); assert(fd>=0);
    assert(!ftruncate(fd,7)); close(fd);
    { RdlIdentity stage=identity(121,9);
      l=rdl_create_staged_resume(p,&stage);
      assert(l && last(l)==0); assert(!rdl_append(l,1,1,"x",1)); rdl_close(l);
      l=rdl_create_staged_resume(p,&stage);
      assert(l && last(l)==1); content(l,1,1,"x",1); rdl_close(l); }

    /* A failed commit sync may leave a complete record in cache. Recovery
     * cannot expose it, or later report idempotent success, until that same
     * data file has itself passed a fresh successful fdatasync. */
    path(p,sizeof(p),argv[1],"commit-sync"); l=rdl_create(p,16,123); assert(l);
    assert(!rdl_append(l,1,1,"a",1)); sync_mode=1;
    assert(rdl_commit(l,1)==-1); sync_mode=0; rdl_close(l);
    assert(!stat(p,&st)); target_dev=st.st_dev; target_ino=st.st_ino;
    target_fail=1; target_syncs=0; errno=0;
    assert(!rdl_open(p,16,123,0) && errno==EIO && target_syncs==1);
    target_fail=0; target_syncs=0; l=rdl_open(p,16,123,0);
    assert(l && target_syncs==1 && committed(l)==1);
    assert(!rdl_commit(l,1)); rdl_close(l); target_ino=0;

    /* A data-file rename does not release the persistent group lock. The
     * old handle also detects that its pathname no longer denotes its fd. */
    path(p,sizeof(p),argv[1],"identity"); path(q,sizeof(q),argv[1],"identity.old");
    l=rdl_create(p,17,123); assert(l && !rdl_append(l,1,1,"a",1));
    assert(!rename(p,q)); errno=0;
    assert(!rdl_create(p,17,123) && (errno==EWOULDBLOCK || errno==EAGAIN));
    errno=0; assert(rdl_append(l,2,1,"b",1)==-1 && errno==ESTALE); rdl_close(l);
    errno=0; assert(!rdl_create(p,17,124) && errno==EEXIST);
    assert(!rename(q,p)); l=rdl_open(p,17,123,0); assert(l && last(l)==1); rdl_close(l);

    /* A checksum-valid record from another group must not validate here. */
    path(p,sizeof(p),argv[1],"cross-a"); path(q,sizeof(q),argv[1],"cross-b");
    l=rdl_create(p,18,9); assert(l && !rdl_append(l,1,1,"a",1)); rdl_close(l);
    l=rdl_create(q,19,9); assert(l && !rdl_append(l,1,1,"b",1)); rdl_close(l);
    fd=open(q,O_RDONLY); assert(fd>=0 &&
       pread(fd,rec,sizeof(rec),header_size(19))==(ssize_t)sizeof(rec)); close(fd);
    fd=open(p,O_RDWR); assert(fd>=0 &&
       pwrite(fd,rec,sizeof(rec),header_size(18))==(ssize_t)sizeof(rec));
    assert(!fdatasync(fd)); close(fd);
    errno=0; assert(!rdl_open(p,18,9,0) && errno==EILSEQ);
    { RdlIdentity stage=identity(18,9);
      errno=0; assert(!rdl_create_staged_resume(p,&stage) && errno==EILSEQ); }
    puts("PASS durable log record, recovery, lock and injected I/O boundaries");
    return 0;
}
"""
        with tempfile.TemporaryDirectory(prefix="raft-durable-log-", dir=os.environ.get("TEST_TMPDIR")) as td:
            tmp = Path(td)
            cfile, binary = tmp / "case.c", tmp / "case"
            cfile.write_text(program)
            build = subprocess.run([cc, "-std=c11", "-Wall", "-Wextra", "-Werror", "-O0",
                                    "-I", str(ROOT / "include"), str(cfile),
                                    str(ROOT / "src/raft_durable_log.c"),
                                    "-Wl,--wrap=pwrite64", "-Wl,--wrap=fdatasync",
                                    "-Wl,--wrap=fsync", "-Wl,--wrap=renameat",
                                    "-o", str(binary)],
                                   text=True, capture_output=True, timeout=60)
            self.assertEqual(build.returncode, 0, build.stdout + build.stderr)
            result = subprocess.run([str(binary), str(tmp)], text=True, capture_output=True, timeout=60)
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            self.assertIn("PASS durable log", result.stdout)
            print(result.stdout, end="")


if __name__ == "__main__":
    unittest.main(verbosity=2)
