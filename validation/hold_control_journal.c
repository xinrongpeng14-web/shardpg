/* Test-only contention injection. Install solely in marked node51 PGDATA. */
#include "postgres.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/lwlock.h"
#include "utils/builtins.h"
#include <fcntl.h>
#include <unistd.h>

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(test_hold_control_journal);
Datum test_hold_control_journal(PG_FUNCTION_ARGS);

Datum
test_hold_control_journal(PG_FUNCTION_ARGS)
{
    int duration = PG_GETARG_INT32(0), i, fd;
    char *path = text_to_cstring(PG_GETARG_TEXT_PP(1));
    LWLock *lock;
    bool marker_written;

    if (!superuser() || strcmp(DataDir, "/work/scale-e2e-v8/node51") ||
        strncmp(path, "/work/scale-e2e-v8/evidence/shutdown-contended-",
                strlen("/work/scale-e2e-v8/evidence/shutdown-contended-")) ||
        duration < 100 || duration > 10000)
        elog(ERROR, "test holder is restricted to disposable node51");
    fd = open(path, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (fd < 0)
        elog(ERROR, "cannot create test marker: %m");
    lock = &GetNamedLWLockTranche("pg_raft_durable_log")[0].lock;
    LWLockAcquire(lock, LW_EXCLUSIVE);
    marker_written = write(fd, "held\n", 5) == 5;
    close(fd);
    /* Keep the lock until the intended boundary even when a signal arrives.
     * Never inspect or mutate PostgreSQL's lock representation. */
    for (i = 0; i < duration / 10; i++)
        pg_usleep(10000L);
    LWLockRelease(lock);
    CHECK_FOR_INTERRUPTS();
    if (!marker_written)
        elog(ERROR, "could not publish contention marker");
    PG_RETURN_BOOL(true);
}
