#!/usr/bin/env python3
"""Exercise real reservation/flock/files; no first-history authority claim."""
from pathlib import Path
import os
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
base = Path(os.environ.get("RDL_RESERVATION_TEST_DIR") or
            tempfile.mkdtemp(prefix="rdl-reservation-"))
base.mkdir(exist_ok=True)
source = r'''
#define _GNU_SOURCE
#include "raft_durable_log.h"
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <stdio.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/wait.h>
#include <unistd.h>
static int fail_fdatasync,fail_dirsync;
int __real_fdatasync(int);
int __wrap_fdatasync(int fd) {
    if (fail_fdatasync) { fail_fdatasync = 0; errno = EIO; return -1; }
    return __real_fdatasync(fd);
}
int __real_fsync(int);
int __wrap_fsync(int fd) {
    struct stat st;
    if (fail_dirsync && !fstat(fd,&st) && S_ISDIR(st.st_mode)) {
        fail_dirsync=0; errno=EIO; return -1;
    }
    return __real_fsync(fd);
}
static void held_probe(const char *path, RdlIdentity *id, RdlInitReservation *r) {
    pid_t p=fork(); int status;
    assert(p>=0);
    if (!p) {
        int busy=0; RdlInitReservation *other;
        rdl_release_initial(r); /* parent still owns its inherited open description */
        other=rdl_reserve_initial(path,id,1,&busy);
        _exit(other==NULL && busy && (errno==EWOULDBLOCK || errno==EAGAIN) ? 0 : 9);
    }
    assert(waitpid(p,&status,0)==p && WIFEXITED(status) && WEXITSTATUS(status)==0);
}
int main(int argc,char **argv) {
    char path[1024], crash[1024], failed[1024], control[1024],
         killed[1024], manifest_fail[1024], dir_fail[1024],
         historical[1024], historical_lock[1024];
    RdlIdentity id={.group=42,.generation=7,.node_id=3,.local_incarnation=5}, wrong;
    RdlInitReservation *r; RaftDurableLog *log; struct stat st; uint64_t index;
    int busy,fd; unsigned char partial[3]={0x53,0x52,0x4c};
    assert(argc==2); id.cluster_uuid[0]=9;
    assert(snprintf(path,sizeof(path),"%s/normal",argv[1])<(int)sizeof(path));
    assert(snprintf(crash,sizeof(crash),"%s/interrupted",argv[1])<(int)sizeof(crash));
    assert(snprintf(failed,sizeof(failed),"%s/fail",argv[1])<(int)sizeof(failed));
    assert(snprintf(control,sizeof(control),"%s/control",argv[1])<(int)sizeof(control));
    assert(snprintf(killed,sizeof(killed),"%s/killed",argv[1])<(int)sizeof(killed));
    assert(snprintf(manifest_fail,sizeof(manifest_fail),"%s/manifest-fail",argv[1])<(int)sizeof(manifest_fail));
    assert(snprintf(dir_fail,sizeof(dir_fail),"%s/dir-fail",argv[1])<(int)sizeof(dir_fail));
    assert(snprintf(historical,sizeof(historical),"%s/historical",argv[1])<(int)sizeof(historical));
    assert(snprintf(historical_lock,sizeof(historical_lock),"%s/.raft-group-%016llx.lock",argv[1],48ULL)<(int)sizeof(historical_lock));
    r=rdl_reserve_initial(path,&id,0,&busy); assert(r && !busy);
    assert(!stat(path,&st) && st.st_size==0); held_probe(path,&id,r);
    log=rdl_finish_initial(r); assert(log); assert(!rdl_append(log,1,1,"x",1));
    assert(!rdl_commit(log,1)); rdl_close(log);
    log=rdl_open(path,&id,1); assert(log); assert(!rdl_last_index(log,&index) && index==1); rdl_close(log);
    assert(!rdl_reserve_initial(path,&id,0,&busy) && errno==EEXIST && !busy);
    assert(!rdl_reserve_initial(path,&id,1,&busy) && errno==EEXIST && !busy);
    id.group=43;
    r=rdl_reserve_initial(crash,&id,0,&busy); assert(r);
    fd=open(crash,O_WRONLY); assert(fd>=0 && write(fd,partial,sizeof(partial))==sizeof(partial)); close(fd);
    rdl_release_initial(r); /* same durable shape as interrupted short header */
    assert(!rdl_reserve_initial(crash,&id,0,&busy) && errno==EEXIST);
    wrong=id;wrong.cluster_uuid[0]++;
    assert(!rdl_reserve_initial(crash,&wrong,1,&busy) && errno==EILSEQ);
    r=rdl_reserve_initial(crash,&id,1,&busy); assert(r);
    log=rdl_finish_initial(r); assert(log); rdl_close(log);
    id.group=44;
    r=rdl_reserve_initial(failed,&id,0,&busy); assert(r);
    fail_fdatasync=1; assert(!rdl_finish_initial(r) && errno==EIO);
    assert(!rdl_finish_initial(r) && errno==EINVAL); rdl_release_initial(r);
    /* A fully written header may survive a failed sync. Existing STAGING
     * recovery revalidates it and synchronizes file and directory. */
    log=rdl_create_staged_resume(failed,&id); assert(log); rdl_close(log);
    id.group=45;
    {
        int pipefd[2],status; char byte; pid_t child;
        assert(!pipe(pipefd)); child=fork(); assert(child>=0);
        if (!child) {
            RdlInitReservation *held; int b=0;
            close(pipefd[0]); held=rdl_reserve_initial(killed,&id,0,&b);
            if (!held || write(pipefd[1],"x",1)!=1) _exit(3);
            for (;;) pause();
        }
        close(pipefd[1]); assert(read(pipefd[0],&byte,1)==1); close(pipefd[0]);
        assert(!kill(child,SIGKILL));
        assert(waitpid(child,&status,0)==child && WIFSIGNALED(status));
        assert(!stat(killed,&st) && st.st_size==0);
        assert(!rdl_reserve_initial(killed,&id,0,&busy) && errno==EEXIST);
        r=rdl_reserve_initial(killed,&id,1,&busy); assert(r);
        log=rdl_finish_initial(r); assert(log); rdl_close(log);
    }
    id.group=46;
    fail_fdatasync=1;
    assert(!rdl_reserve_initial(manifest_fail,&id,0,&busy) && errno==EIO);
    assert(!rdl_reserve_initial(manifest_fail,&id,0,&busy) && errno==EEXIST);
    r=rdl_reserve_initial(manifest_fail,&id,1,&busy); assert(r);
    log=rdl_finish_initial(r); assert(log); rdl_close(log);
    id.group=47;
    fail_dirsync=1;
    assert(!rdl_reserve_initial(dir_fail,&id,0,&busy) && errno==EIO);
    assert(!rdl_reserve_initial(dir_fail,&id,0,&busy) && errno==EEXIST);
    r=rdl_reserve_initial(dir_fail,&id,1,&busy); assert(r);
    log=rdl_finish_initial(r); assert(log); rdl_close(log);
    id.group=48;
    fd=open(historical,O_CREAT|O_EXCL|O_WRONLY,0600);
    assert(fd>=0 && write(fd,"old",3)==3 && !close(fd));
    assert(!rdl_reserve_initial(historical,&id,0,&busy) && errno==EEXIST);
    assert(!stat(historical,&st) && st.st_size==3);
    assert(lstat(historical_lock,&st)<0 && errno==ENOENT);
    id.group=0; id.node_id=0; id.local_incarnation=0;
    assert(!rdl_reserve_initial(control,&id,1,&busy) && errno==EINVAL);
    r=rdl_reserve_initial(control,&id,0,&busy); assert(r && !busy);
    assert(!stat(control,&st) && st.st_size==0);
    log=rdl_finish_initial(r); assert(log); rdl_close(log);
    assert(!rdl_reserve_initial(control,&id,0,&busy) && errno==EEXIST);
    puts("PASS: initial reservation, exact identity, lock contention, SIGKILL, staged recovery and file/directory sync errors; no first-history authority or power-loss claim");
    return 0;
}
'''
(base / "case.c").write_text(source)
subprocess.run(["cc", "-std=c11", "-Wall", "-Wextra", "-Werror",
                "-I" + str(root / "include"), str(base / "case.c"),
                str(root / "src/raft_durable_log.c"), "-Wl,--wrap=fdatasync", "-Wl,--wrap=fsync",
                "-o", str(base / "case")], check=True)
subprocess.run([str(base / "case"), str(base)], check=True)
print("fixture:", base)
