"""Exercise the abort helper's production claim observer and pre-append deadline."""
import re
import subprocess
import tempfile
from pathlib import Path

source = (Path(__file__).resolve().parents[1] / "src/wal/partwal_sync.c").read_text()
observer = source[source.index("enum { ABORT_PROOF_INITIAL"):source.index("typedef bool (*AbortEpochFn)")]
wait = re.search(
    r"        while \(\(status = GetBackgroundWorkerPid\(handle, &pid\)\) != BGWH_STOPPED &&\n"
    r"               status != BGWH_POSTMASTER_DIED\)\n        \{.*?\n        \}",
    source, re.S,
)
assert wait
fixture = r"""
#include <assert.h>
#include <stdatomic.h>
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>

typedef unsigned Oid, uint32;
typedef int64_t TimestampTz;
typedef int pid_t;
typedef struct {
    struct { Oid shard; } origin;
    atomic_uint proof_stage;
} AbortCaptureRequest;
enum { BGWH_RUNNING, BGWH_STOPPED, BGWH_POSTMASTER_DIED };

#define pg_atomic_read_u32 atomic_load
#define pg_atomic_write_u32 atomic_store
#define TimestampDifferenceExceeds(a,b,ms) ((b)-(a) >= (ms))
"""
scenario = r"""
static TimestampTz clock_ms;
static int scenario_id;
static AbortCaptureRequest request;

static int GetBackgroundWorkerPid(void *handle, pid_t *pid)
{
    assert(handle == &request);
    *pid = 123;
    if (scenario_id == 0) return BGWH_POSTMASTER_DIED;
    if (scenario_id == 1) return clock_ms == 50 ? BGWH_STOPPED : BGWH_RUNNING;
    if (scenario_id == 3 || scenario_id == 4)
    {
        if (clock_ms == 1600)
            atomic_store(&request.proof_stage, ABORT_PROOF_SOURCE_WAL);
        if (clock_ms == 2000)
        {
            PartWALAbortCaptureClaimed(43);
            assert(atomic_load(&request.proof_stage) == ABORT_PROOF_SOURCE_WAL);
        }
        if (clock_ms >= 2500)
            PartWALAbortCaptureClaimed(42);
        if (scenario_id == 4 && clock_ms == 4000)
            return BGWH_STOPPED;
    }
    return BGWH_RUNNING;
}

static TimestampTz GetCurrentTimestamp(void) { return clock_ms; }
static void pg_usleep(unsigned usec) { assert(usec == 10000); clock_ms += 10; }

static TimestampTz run(int sample)
{
    void *handle = &request;
    AbortCaptureRequest *req = &request;
    TimestampTz start = 0, last_advanced = 0;
    uint32 last_stage = ABORT_PROOF_INITIAL;
    int status;
    pid_t pid;

    scenario_id = sample;
    request.origin.shard = 42;
    abort_proving = &request;
    atomic_init(&request.proof_stage, ABORT_PROOF_INITIAL);
    clock_ms = 0;
    if (sample == 5)
    {
        /* The parent was descheduled until the absolute deadline. */
        clock_ms = ABORT_CAPTURE_MAX_MS;
        atomic_store(&request.proof_stage, ABORT_PROOF_WRITER);
    }
"""
checks = r"""
    return clock_ms;
}
int main(void)
{
    assert(run(0) == 0);
    assert(run(1) == 50);
    assert(run(2) == ABORT_CAPTURE_STALL_MS);
    assert(run(3) == 2500 + ABORT_CAPTURE_STALL_MS);
    assert(run(4) == 4000);
    assert(run(5) == ABORT_CAPTURE_MAX_MS);
    return 0;
}
"""
with tempfile.TemporaryDirectory() as tmp:
    directory = Path(tmp)
    path = directory / "abort_capture_deadline.c"
    binary = directory / "abort_capture_deadline"
    path.write_text(fixture + observer + scenario + wait.group() + checks)
    subprocess.run(["cc", "-std=c11", "-Wall", "-Wextra", "-Werror", path, "-o", binary], check=True)
    subprocess.run([binary], check=True)
print("PASS abort capture deadline, original relation claim, single renewal, shutdown and hard deadline")
