#include "postgres.h"

#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
#include <sys/stat.h>

#include "miscadmin.h"
#include "access/xact.h"
#include "postmaster/interrupt.h"
#include "utils/timestamp.h"
#include "shard_durable_io.h"

static bool durable_xact_used;
static TimestampTz durable_reload_epoch;

bool
ShardDurableReloadPending(void)
{
    return ConfigReloadPending || (durable_xact_used && PgReloadTime != durable_reload_epoch);
}

static void
shard_durable_xact(XactEvent event, void *arg)
{
    if ((event == XACT_EVENT_PRE_COMMIT || event == XACT_EVENT_PRE_PREPARE) &&
        durable_xact_used &&
        (!enableFsync || ShardDurableReloadPending()))
        ereport(ERROR, (errcode(enableFsync ? ERRCODE_LOCK_NOT_AVAILABLE : ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("durable shard transaction crossed a configuration reload or disabled fsync"),
                        errhint("Retry after configuration settles with fsync enabled; preserve the original request.")));
    if (event == XACT_EVENT_ABORT || event == XACT_EVENT_COMMIT ||
        event == XACT_EVENT_PREPARE || event == XACT_EVENT_PARALLEL_ABORT ||
        event == XACT_EVENT_PARALLEL_COMMIT)
        durable_xact_used = false;
}

void
ShardDurableIoInit(void)
{
    RegisterXactCallback(shard_durable_xact, NULL);
}

void
ShardDurablePinTransaction(void)
{
    if (!IsTransactionState() || !enableFsync || ShardDurableReloadPending())
        ereport(ERROR, (errcode(IsTransactionState() && enableFsync ? ERRCODE_LOCK_NOT_AVAILABLE : ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("durable shard transaction requires fsync and a stable configuration"),
                        errhint("Enable fsync, let configuration reload finish, and retry the same request.")));
    if (!durable_xact_used)
    {
        durable_reload_epoch = PgReloadTime;
        durable_xact_used = true;
    }
}

int
ShardDurableSyncFd(int fd)
{
    int rc;
    if (!enableFsync)
    {
        ereport(WARNING, (errmsg("durable shard I/O cannot proceed while fsync is off")));
        errno = EPERM;
        return -1;
    }
    if (IsTransactionState())
    {
        if (ShardDurableReloadPending())
        {
            ereport(WARNING, (errmsg("durable shard I/O crossed a configuration reload")));
            errno = EAGAIN;
            return -1;
        }
        if (!durable_xact_used)
        {
            durable_reload_epoch = PgReloadTime;
            durable_xact_used = true;
        }
    }
    /* Do not use pg_fsync here: it deliberately returns success without a
     * syscall when fsync is off. A later config change cannot undo this OS
     * sync, and off at either boundary still makes the operation fail. */
    do { rc = fsync(fd); } while (rc < 0 && errno == EINTR);
    if (rc == 0 && (!enableFsync || (durable_xact_used && ShardDurableReloadPending())))
    {
        ereport(WARNING, (errmsg("fsync was disabled or configuration reloaded during durable shard I/O")));
        errno = enableFsync ? EAGAIN : EPERM;
        return -1;
    }
    return rc;
}

int
ShardDurableRenameSameDirectory(const char *source, const char *target)
{
    const char *slash_source = strrchr(source, '/');
    const char *slash_target = strrchr(target, '/');
    char parent[MAXPGPATH];
    size_t n;
    int fd, rc, saved;

    if (slash_source == NULL || slash_target == NULL ||
        (slash_source - source) != (slash_target - target) ||
        memcmp(source, target, slash_source - source) != 0)
    { errno = EINVAL; return -1; }
    n = slash_source - source;
    if (n == 0 || n >= sizeof(parent))
    { errno = ENAMETOOLONG; return -1; }
    memcpy(parent, source, n);
    parent[n] = '\0';
    fd = open(source, O_RDWR | O_CLOEXEC);
    if (fd < 0) return -1;
    rc = ShardDurableSyncFd(fd); saved = errno;
    if (close(fd) != 0 && rc == 0) return -1;
    if (rc != 0) { errno = saved; return -1; }
    fd = open(target, O_RDWR | O_CLOEXEC);
    if (fd >= 0)
    {
        rc = ShardDurableSyncFd(fd); saved = errno;
        if (close(fd) != 0 && rc == 0) return -1;
        if (rc != 0) { errno = saved; return -1; }
    }
    else if (errno != ENOENT)
        return -1;
    if (rename(source, target) != 0)
        return -1;
    return ShardDurableSyncDirectory(parent);
}

int
ShardDurableSyncDirectory(const char *path)
{
    int fd, rc, saved;
    fd = open(path, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (fd < 0)
        return -1;
    rc = ShardDurableSyncFd(fd);
    saved = errno;
    if (close(fd) != 0 && rc == 0)
        return -1;
    errno = saved;
    return rc;
}
