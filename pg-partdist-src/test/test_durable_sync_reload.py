"""Check both sides of the kernel sync and preserve genuine I/O errors."""
from pathlib import Path
import re
import subprocess
import tempfile

src = (Path(__file__).resolve().parents[1] / "src/shard_durable_io.c").read_text()
functions = "\n".join(re.search(r"(?:int|bool)\n" + name + r"\(.*?\n\}", src, re.S).group()
                      for name in ("ShardDurableReloadPending", "ShardDurableSyncFd"))
harness = r"""
#include <assert.h>
#include <stdbool.h>
#include <errno.h>
static bool enableFsync = true, ConfigReloadPending, durable_xact_used;
static long PgReloadTime, durable_reload_epoch;
static int mode, calls;
#define IsTransactionState() true
#define ereport(severity,args) ((void)0)
static int test_sync(int fd) {
    ++calls;
    assert(fd==11);
    if (mode==1) ConfigReloadPending=true;
    if (mode==2) ++PgReloadTime;
    if (mode==3) enableFsync=false;
    if (mode==4) {ConfigReloadPending=true;errno=EIO;return -1;}
    return 0;
}
#define fsync test_sync
"""
cases = r"""
int main(void) {
    for (mode=0;mode<=4;mode++) {
        enableFsync=true;ConfigReloadPending=false;durable_xact_used=false;calls=0;
        int rc=ShardDurableSyncFd(11);
        assert(calls==1);
        if (mode==0) assert(rc==0);
        if (mode==1 || mode==2) assert(rc==-1 && errno==EAGAIN);
        if (mode==3) assert(rc==-1 && errno==EPERM);
        if (mode==4) assert(rc==-1 && errno==EIO);
    }
    calls=0;ConfigReloadPending=true;enableFsync=true;
    assert(ShardDurableSyncFd(11)==-1 && errno==EAGAIN && !calls);
    enableFsync=false;
    assert(ShardDurableSyncFd(11)==-1 && errno==EPERM && !calls);
    return 0;
}
"""
with tempfile.TemporaryDirectory() as tmp:
    path = Path(tmp) / "sync.c"
    path.write_text(harness + functions + cases)
    subprocess.run(["cc", "-std=c11", "-Wall", "-Werror", str(path), "-o", tmp + "/sync"], check=True)
    subprocess.run([tmp + "/sync"], check=True)
print("PASS durable sync refuses reload, preserves disabled fsync and actual I/O errors")
