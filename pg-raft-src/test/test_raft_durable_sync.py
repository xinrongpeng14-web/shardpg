#!/usr/bin/env python3
"""OS-backed hardstate sync primitives; no live PostgreSQL or power-loss claim."""
from pathlib import Path
import subprocess
import tempfile

source = (Path(__file__).resolve().parents[1] / "src/raft_consensus.c").read_text()
start = source.index("static int\nraft_durable_sync_fd(")
end = source.index("\n#define RAFT_FOLLOWER", start)
code = source[start:end]
harness = r'''
#include <assert.h>
#include <stdbool.h>
#include <errno.h>
#include <fcntl.h>
#include <stdint.h>
#include <sys/stat.h>
#include <unistd.h>
typedef int64_t TimestampTz;
static bool enableFsync=true,ConfigReloadPending=false;
static TimestampTz PgReloadTime=1;
static char *DataDir;
static int fail_sync, reload_on_sync, interrupted, calls;
int __real_fsync(int);
int __wrap_fsync(int fd) {
  calls++;
  if(interrupted) {interrupted=0;errno=EINTR;return -1;}
  if(fail_sync) {errno=EIO;return -1;}
  int rc=__real_fsync(fd);
  if(reload_on_sync) PgReloadTime++;
  return rc;
}
''' + code + r'''
int main(int argc,char **argv) {
  int fd;
  assert(argc==3);DataDir=argv[1];fd=open(argv[2],O_CREAT|O_RDWR|O_TRUNC,0600);assert(fd>=0);
  assert(write(fd,"x",1)==1);
  enableFsync=false;calls=0;assert(raft_durable_sync_fd(fd)<0 && errno==EPERM && calls==0);
  assert(raft_durable_sync_datadir()<0 && errno==EPERM && calls==0);enableFsync=true;
  ConfigReloadPending=true;assert(raft_durable_sync_fd(fd)<0 && errno==EAGAIN);ConfigReloadPending=false;
  fail_sync=1;assert(raft_durable_sync_fd(fd)<0 && errno==EIO);
  assert(raft_durable_sync_datadir()<0 && errno==EIO);fail_sync=0;
  interrupted=1;calls=0;assert(!raft_durable_sync_fd(fd) && calls==2);
  reload_on_sync=1;assert(raft_durable_sync_fd(fd)<0 && errno==EAGAIN);
  assert(raft_durable_sync_datadir()<0 && errno==EAGAIN);reload_on_sync=0;
  assert(!raft_durable_sync_fd(fd) && !raft_durable_sync_datadir());assert(!close(fd));
  return 0;
}
'''
with tempfile.TemporaryDirectory(prefix="raft-durable-sync-") as tmp:
    p = Path(tmp)
    (p / "test.c").write_text(harness)
    subprocess.run(["cc", "-D_GNU_SOURCE", "-std=c11", "-Wall", "-Wextra", "-Werror",
                    str(p / "test.c"), "-Wl,--wrap=fsync", "-o", str(p / "test")], check=True)
    subprocess.run([str(p / "test"), str(p), str(p / "durable")], check=True)
print("OS file/directory sync, fsync=off, reload, EINTR and EIO passed; no live PG or power-loss test")
