/*
 * Test-only, opt-in fault injection for a single Raft hardstate pathname.
 *
 * Build a shared object inside a disposable test environment:
 *   cc -shared -fPIC -Wall -Wextra -o /tmp/hardstate_fault.so \
 *      hardstate_fault_inject.c -ldl
 *
 * A process must be launched with LD_PRELOAD pointing to that object AND all
 * of the following environment variables.  No fault is injected unless the
 * trigger file exists.  Use different absolute paths for each value:
 *   SHARDPG_TEST_ISOLATED=1
 *   SHARDPG_FAULT_TARGET=/absolute/test/PGDATA/pg_raft_hardstate[.GROUP]
 *   SHARDPG_FAULT_TRIGGER=/absolute/test/fault.trigger
 *   SHARDPG_FAULT_HIT=/absolute/test/fault.hit
 *   SHARDPG_FAULT_MODE=open_write|open_read|write|short_write|pwrite|fsync|dirty_fsync|dir_fsync|dir_fsync_existing|rename|close|read|hold_rename
 *   rdl_exit_before_sync / rdl_exit_after_sync require TRIGGER to contain
 *   precisely 32 lowercase hex digits of the original request. Only a
 *   complete positional write of a matching RLE1 descriptor arms the exit.
 *   The trigger is consumed once. Recovery or unrelated journal traffic
 *   cannot fire it a second time.
 *   SHARDPG_FAULT_RELEASE=/absolute/test/fault.release  (hold_rename only)
 *   SHARDPG_FAULT_PID_FILE=/absolute/test/request.pid  (optional PID filter)
 *   rotation_before_sync, rotation_before_rename and rotation_after_rename
 *   hold the selected backend while publishing its RDL checkpoint.
 *   rotation_fsync fails the replacement file's sync. rotation_dirsync
 *   fails its first parent-directory sync after rename.
 *   baseline_proof_rename holds publication of a single baseline_proof
 *   file. Set SHARDPG_TEST_BASELINE_STATE to 1 (OPEN), 2 (END_SEEN), or
 *   3 (COMPLETE). The synced temporary proof must match that state.
 *
 * Ordinary modes match TARGET and TARGET.tmp.<pid>. The rotation modes
 * also recognize .rdl-rotate-* in that directory; use the PID filter to
 * select the activation backend for the temporary-file sync. The hit file
 * records the operation and PID: tests must require that evidence.
 * This is not a power-loss simulator and
 * does not simulate kernel/block-device failures.
 * Do not preload this library into an existing or production cluster.
 */
#define _GNU_SOURCE
#include <dlfcn.h>
#include <errno.h>
#include <fcntl.h>
#include <stdarg.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/syscall.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

static _Thread_local bool renamed_target;
static _Thread_local bool rotated_target;
/* dirty_fsync skips recovery-time resync and fails the sync following an
 * actual write to the chosen journal. Test-only, one target per process. */
static _Thread_local int dirty_target_fd = -1;

static bool
fault_enabled(const char *mode)
{
    const char *isolated = getenv("SHARDPG_TEST_ISOLATED");
    const char *target = getenv("SHARDPG_FAULT_TARGET");
    const char *trigger = getenv("SHARDPG_FAULT_TRIGGER");
    const char *hit = getenv("SHARDPG_FAULT_HIT");
    const char *chosen = getenv("SHARDPG_FAULT_MODE");
    const char *pid_file = getenv("SHARDPG_FAULT_PID_FILE");
    struct stat st;

    if (!isolated || strcmp(isolated, "1") || !target || target[0] != '/' ||
        !trigger || trigger[0] != '/' || !hit || hit[0] != '/' || !chosen ||
        strcmp(chosen, mode) || strcmp(target, trigger) == 0 ||
        strcmp(target, hit) == 0 || strcmp(trigger, hit) == 0)
        return false;
    if (pid_file)
    {
        char buf[32], *end;
        int fd;
        ssize_t n;
        long wanted;

        if (pid_file[0] != '/')
            return false;
        fd = syscall(SYS_openat, AT_FDCWD, pid_file, O_RDONLY | O_NOFOLLOW, 0);
        if (fd < 0)
            return false;
        n = syscall(SYS_read, fd, buf, sizeof(buf) - 1);
        (void) syscall(SYS_close, fd);
        if (n <= 0 || n >= (ssize_t) sizeof(buf) - 1)
            return false;
        buf[n] = '\0';
        wanted = strtol(buf, &end, 10);
        if (wanted <= 0 || (*end != '\0' && strcmp(end, "\n") != 0) ||
            wanted != (long) getpid())
            return false;
    }
    return syscall(SYS_newfstatat, AT_FDCWD, trigger, &st, 0) == 0 &&
           S_ISREG(st.st_mode);
}

static bool
target_path(const char *path)
{
    const char *target = getenv("SHARDPG_FAULT_TARGET");
    size_t n;

    if (!path || !target)
        return false;
    n = strlen(target);
    return strcmp(path, target) == 0 ||
           (strncmp(path, target, n) == 0 &&
            strncmp(path + n, ".tmp.", 5) == 0 && path[n + 5] != '\0');
}

static bool
target_fd(int fd)
{
    char link[64];
    char path[4096];
    ssize_t n;

    snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
    n = readlink(link, path, sizeof(path) - 1);
    if (n < 0)
        return false;
    path[n] = '\0';
    return target_path(path);
}

/* RLI uses dirfd-relative openat/renameat. Resolve only for matching the
 * opt-in test target; the actual syscall retains its original arguments. */
static bool
absolute_at(int dirfd, const char *path, char *out, size_t size)
{
    char base[4096], link[64];
    ssize_t n;
    int written;
    if (!path) return false;
    if (path[0] == '/')
        written = snprintf(out, size, "%s", path);
    else
    {
        if (dirfd == AT_FDCWD)
        {
            if (!getcwd(base, sizeof(base))) return false;
        }
        else
        {
            snprintf(link, sizeof(link), "/proc/self/fd/%d", dirfd);
            n = readlink(link, base, sizeof(base) - 1);
            if (n < 0) return false;
            base[n] = '\0';
        }
        written = snprintf(out, size, "%s/%s", base, path);
    }
    return written >= 0 && (size_t) written < size;
}

static bool
target_parent_fd(int fd)
{
    const char *target = getenv("SHARDPG_FAULT_TARGET");
    const char *slash;
    char link[64], path[4096];
    size_t parent_len;
    ssize_t n;

    if (!target || !(slash = strrchr(target, '/')))
        return false;
    parent_len = slash == target ? 1 : (size_t) (slash - target);
    snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
    n = readlink(link, path, sizeof(path) - 1);
    if (n < 0)
        return false;
    path[n] = '\0';
    return strlen(path) == parent_len && strncmp(path, target, parent_len) == 0;
}

static void
record_hit(const char *mode)
{
    const char *hit = getenv("SHARDPG_FAULT_HIT");
    char msg[128];
    int fd;
    int n;

    /* Raw syscalls avoid recursively intercepting our own bookkeeping. */
    fd = (int) syscall(SYS_openat, AT_FDCWD, hit,
                       O_WRONLY | O_CREAT | O_APPEND | O_CLOEXEC, 0600);
    if (fd < 0)
        return;
    n = snprintf(msg, sizeof(msg), "%s pid=%ld\n", mode, (long) getpid());
    if (n > 0 && (size_t) n < sizeof(msg))
        (void) syscall(SYS_write, fd, msg, (size_t) n);
    (void) syscall(SYS_close, fd);
}

/* First writer claims HIT and waits before rename. Any second writer that
 * reaches rename before RELEASE is recorded as concurrent_before_release.
 * Tests must check both the marker and final durable state. A bounded timeout
 * prevents an abandoned test from hanging a database backend indefinitely. */
static int
hold_fault(const char *point)
{
    const char *hit = getenv("SHARDPG_FAULT_HIT");
    const char *release = getenv("SHARDPG_FAULT_RELEASE");
    const char *trigger = getenv("SHARDPG_FAULT_TRIGGER");
    const char *target = getenv("SHARDPG_FAULT_TARGET");
    struct timespec delay = {0, 10000000L};
    struct stat st;
    char msg[128];
    int fd, n, i;

    if (!release || release[0] != '/' || strcmp(release, hit) == 0 ||
        strcmp(release, trigger) == 0 || strcmp(release, target) == 0)
    {
        errno = EINVAL;
        return -1;
    }
    fd = (int) syscall(SYS_openat, AT_FDCWD, hit,
                       O_WRONLY | O_CREAT | O_EXCL | O_CLOEXEC, 0600);
    if (fd < 0)
    {
        if (errno != EEXIST)
            return -1;
        if (syscall(SYS_newfstatat, AT_FDCWD, release, &st, 0) == 0)
            record_hit("after_release");
        else
            record_hit("concurrent_before_release");
        return 0;
    }
    n = snprintf(msg, sizeof(msg), "%s pid=%ld\n", point, (long) getpid());
    if (n > 0 && (size_t) n < sizeof(msg))
        (void) syscall(SYS_write, fd, msg, (size_t) n);
    (void) syscall(SYS_close, fd);
    for (i = 0; i < 3000; i++)
    {
        if (syscall(SYS_newfstatat, AT_FDCWD, release, &st, 0) == 0 ||
            syscall(SYS_newfstatat, AT_FDCWD, trigger, &st, 0) != 0)
            return 0;
        (void) nanosleep(&delay, NULL);
    }
    record_hit("hold_timeout");
    errno = ETIMEDOUT;
    return -1;
}

static bool
fail_open(const char *path, int flags)
{
    const char *mode = (flags & O_ACCMODE) == O_RDONLY ? "open_read" : "open_write";
    if (!fault_enabled(mode) || !target_path(path))
        return false;
    record_hit(mode);
    errno = EIO;
    return true;
}

static bool
open_has_mode(int flags)
{
    if (flags & O_CREAT)
        return true;
#ifdef O_TMPFILE
    if ((flags & O_TMPFILE) == O_TMPFILE)
        return true;
#endif
    return false;
}

static int
track_direct_creation(const char *path, int flags, int result)
{
    /* seen markers are exclusively created directly, not renamed. Track
     * their subsequent parent-directory fsync in this exact process. */
    if (result >= 0 && (flags & (O_CREAT | O_EXCL)) == (O_CREAT | O_EXCL) &&
        target_path(path) && fault_enabled("dir_fsync"))
        renamed_target = true;
    if (result >= 0 && (flags & O_ACCMODE) == O_RDONLY && !(flags & O_CREAT) &&
        target_path(path) && fault_enabled("dir_fsync_existing"))
        renamed_target = true;
    return result;
}

int
openat(int dirfd, const char *path, int flags, ...)
{
    char absolute[4096];
    bool resolved;
    mode_t mode = 0;
    va_list ap;
    int result;
    if (open_has_mode(flags))
    {
        va_start(ap, flags);
        mode = (mode_t) va_arg(ap, int);
        va_end(ap);
    }
    resolved = absolute_at(dirfd, path, absolute, sizeof(absolute));
    if (resolved && fail_open(absolute, flags)) return -1;
    result = (int) syscall(SYS_openat, dirfd, path, flags, mode);
    return resolved ? track_direct_creation(absolute, flags, result) : result;
}

int
open(const char *path, int flags, ...)
{
    static int (*real_open)(const char *, int, ...) = NULL;
    mode_t mode = 0;
    va_list ap;

    if (open_has_mode(flags))
    {
        va_start(ap, flags);
        mode = (mode_t) va_arg(ap, int);
        va_end(ap);
    }
    if (fail_open(path, flags))
        return -1;
    if (!real_open)
        real_open = dlsym(RTLD_NEXT, "open");
    if (!real_open)
    {
        errno = ENOSYS;
        return -1;
    }
    return track_direct_creation(path, flags,
        open_has_mode(flags) ? real_open(path, flags, mode) : real_open(path, flags));
}

int
open64(const char *path, int flags, ...)
{
    static int (*real_open64)(const char *, int, ...) = NULL;
    mode_t mode = 0;
    va_list ap;

    if (open_has_mode(flags))
    {
        va_start(ap, flags);
        mode = (mode_t) va_arg(ap, int);
        va_end(ap);
    }
    if (fail_open(path, flags))
        return -1;
    if (!real_open64)
        real_open64 = dlsym(RTLD_NEXT, "open64");
    if (!real_open64)
    {
        errno = ENOSYS;
        return -1;
    }
    return track_direct_creation(path, flags,
        open_has_mode(flags) ? real_open64(path, flags, mode) : real_open64(path, flags));
}

ssize_t
write(int fd, const void *buf, size_t count)
{
    if (target_fd(fd) && fault_enabled("dirty_fsync"))
        dirty_target_fd = fd;
    if (target_fd(fd) && fault_enabled("write"))
    {
        record_hit("write");
        errno = ENOSPC;
        return -1;
    }
    if (count > 1 && target_fd(fd) && fault_enabled("short_write"))
    {
        record_hit("short_write");
        return syscall(SYS_write, fd, buf, count / 2);
    }
    return syscall(SYS_write, fd, buf, count);
}

ssize_t
read(int fd, void *buf, size_t count)
{
    if (target_fd(fd) && fault_enabled("read"))
    {
        record_hit("read");
        errno = EIO;
        return -1;
    }
    return syscall(SYS_read, fd, buf, count);
}

/* RDL uses positional writes. Without these hooks dirty_fsync would never
 * fire on a real append, even though ordinary hardstate writes were covered. */
static _Thread_local int exit_fd = -1;

static bool
matches_descriptor(const void *buf, size_t count)
{
    char token[33];
    const char *trigger = getenv("SHARDPG_FAULT_TRIGGER");
    int fd;
    ssize_t bytes;

    /* Follower append events put the little-endian physical LSN before
     * the descriptor. Select that event shape explicitly so a later local
     * leader append cannot satisfy a follower crash test after re-election. */
    if (getenv("SHARDPG_FAULT_FOLLOWER_APPEND"))
    {
        if (count < 8)
            return false;
        buf = (const char *) buf + 8;
        count -= 8;
    }
    if (count < 32 || memcmp(buf, "RLE1", 4) != 0 ||
        !(fault_enabled("rdl_exit_before_sync") || fault_enabled("rdl_exit_after_sync")))
        return false;
    if (getenv("SHARDPG_FAULT_DTX_PREPARE_ONLY"))
    {
        static const char type[] = "\"rmid\":1,\"info\":1,\"flags\":8,";
        if (count < 25 || memcmp((const char *) buf + 16, "OP_PARWAL", 9) != 0 ||
            memmem(buf, count, type, sizeof(type) - 1) == NULL)
            return false;
    }
    fd = syscall(SYS_openat, AT_FDCWD, trigger, O_RDONLY | O_NOFOLLOW | O_CLOEXEC, 0);
    if (fd < 0)
        return false;
    bytes = syscall(SYS_read, fd, token, sizeof(token));
    (void) syscall(SYS_close, fd);
    if (bytes != 32)
        return false;
    token[32] = 0;
    return strspn(token, "0123456789abcdef") == 32 &&
           memmem(buf, count, token, 32) != NULL;
}

static void
exit_at_descriptor(const char *mode)
{
    if (fault_enabled(mode) &&
        syscall(SYS_unlinkat, AT_FDCWD, getenv("SHARDPG_FAULT_TRIGGER"), 0) == 0)
    {
        record_hit(mode);
        _exit(86);
    }
}

static ssize_t
write_at(int fd, const void *buf, size_t count, off64_t offset)
{
    bool matched = false;
    ssize_t bytes;
    if (target_fd(fd))
    {
        if (fault_enabled("pwrite"))
        {
            record_hit("pwrite");
            errno = ENOSPC;
            return -1;
        }
        if (fault_enabled("dirty_fsync"))
            dirty_target_fd = fd;
        matched = matches_descriptor(buf, count);
    }
    bytes = syscall(SYS_pwrite64, fd, buf, count, offset);
    if (matched && bytes >= 0 && (size_t) bytes == count)
        exit_fd = fd;
    return bytes;
}

ssize_t
pwrite(int fd, const void *buf, size_t count, off_t offset)
{
    return write_at(fd, buf, count, offset);
}

ssize_t
pwrite64(int fd, const void *buf, size_t count, off64_t offset)
{
    return write_at(fd, buf, count, offset);
}

static int
sync_file(int fd, long operation)
{
    if (rotated_target && fault_enabled("rotation_dirsync") && target_parent_fd(fd))
    {
        rotated_target = false;
        record_hit("rotation_dirsync");
        errno = EIO;
        return -1;
    }
    if (fault_enabled("rotation_before_sync") || fault_enabled("rotation_fsync"))
    {
        char link[64], path[4096];
        const char *target = getenv("SHARDPG_FAULT_TARGET");
        const char *leaf = strrchr(target, '/');
        ssize_t n;
        snprintf(link, sizeof(link), "/proc/self/fd/%d", fd);
        n = readlink(link, path, sizeof(path) - 1);
        if (n > 0)
        {
            path[n] = '\0';
            if (leaf && !strncmp(path, target, leaf - target + 1) &&
                !strncmp(path + (leaf - target + 1), ".rdl-rotate-", 12))
            {
                if (fault_enabled("rotation_fsync"))
                {
                    record_hit("rotation_fsync");
                    errno = EIO;
                    return -1;
                }
                if (hold_fault("rotation_before_sync") < 0)
                    return -1;
            }
        }
    }
    if (fd == dirty_target_fd && target_fd(fd) && fault_enabled("dirty_fsync"))
    {
        dirty_target_fd = -1;
        record_hit("dirty_fsync");
        errno = EIO;
        return -1;
    }
    if (renamed_target && target_parent_fd(fd) &&
        (fault_enabled("dir_fsync") || fault_enabled("dir_fsync_existing")))
    {
        renamed_target = false;
        record_hit(fault_enabled("dir_fsync_existing") ? "dir_fsync_existing" : "dir_fsync");
        errno = EIO;
        return -1;
    }
    if (target_fd(fd) && fault_enabled("fsync"))
    {
        record_hit("fsync");
        errno = EIO;
        return -1;
    }
    if (fd == exit_fd && target_fd(fd))
    {
        int rc;
        exit_fd = -1;
        exit_at_descriptor("rdl_exit_before_sync");
        rc = (int) syscall(operation, fd);
        if (rc == 0)
            exit_at_descriptor("rdl_exit_after_sync");
        return rc;
    }
    return (int) syscall(operation, fd);
}

int
fsync(int fd)
{
    return sync_file(fd, SYS_fsync);
}

int
fdatasync(int fd)
{
    return sync_file(fd, SYS_fdatasync);
}

int
rename(const char *oldpath, const char *newpath)
{
    int rc;
    /* Match one transition on the physical learner's proof, after the temp
     * file is synced and before it replaces the previous proof. */
    if (target_path(newpath) && fault_enabled("baseline_proof_rename"))
    {
        const char *stage = getenv("SHARDPG_TEST_BASELINE_STATE");
        uint32_t header[4];
        int fd = syscall(SYS_openat, AT_FDCWD, oldpath, O_RDONLY | O_NOFOLLOW | O_CLOEXEC, 0);
        if (fd >= 0)
        {
            ssize_t bytes = syscall(SYS_read, fd, header, sizeof(header));
            (void) syscall(SYS_close, fd);
            if (stage && strlen(stage) == 1 && stage[0] >= '1' && stage[0] <= '3' &&
                bytes == (ssize_t)sizeof(header) && header[0] == UINT32_C(0x424c5052) &&
                header[1] == 1 && header[3] == (uint32_t)(stage[0] - '0') &&
                hold_fault("baseline_proof_rename") < 0)
                return -1;
        }
    }
    if ((target_path(oldpath) || target_path(newpath)) && fault_enabled("hold_rename") &&
        hold_fault("hold_rename") != 0)
        return -1;
    if ((target_path(oldpath) || target_path(newpath)) && fault_enabled("rename"))
    {
        record_hit("rename");
        errno = EIO;
        return -1;
    }
    rc = (int) syscall(SYS_renameat, AT_FDCWD, oldpath, AT_FDCWD, newpath);
    if (rc == 0 && target_path(oldpath) && target_path(newpath) && fault_enabled("dir_fsync"))
        renamed_target = true;
    return rc;
}

int
renameat(int olddirfd, const char *oldpath, int newdirfd, const char *newpath)
{
    char oldabs[4096], newabs[4096];
    bool oldmatch = absolute_at(olddirfd, oldpath, oldabs, sizeof(oldabs)) && target_path(oldabs);
    bool newmatch = absolute_at(newdirfd, newpath, newabs, sizeof(newabs)) && target_path(newabs);
    int rc;
    bool rotation = newmatch && olddirfd == newdirfd &&
        strncmp(oldpath, ".rdl-rotate-", 12) == 0 && target_parent_fd(olddirfd);
    if (rotation && fault_enabled("rotation_before_rename") && hold_fault("rotation_before_rename") != 0)
        return -1;
    if ((oldmatch || newmatch) && fault_enabled("hold_rename") && hold_fault("hold_rename") != 0)
        return -1;
    if ((oldmatch || newmatch) && fault_enabled("rename"))
    {
        record_hit("rename"); errno = EIO; return -1;
    }
    rc = (int) syscall(SYS_renameat, olddirfd, oldpath, newdirfd, newpath);
    if (rc == 0 && rotation)
    {
        if (fault_enabled("rotation_dirsync"))
            rotated_target = true;
        if (fault_enabled("rotation_after_rename") && hold_fault("rotation_after_rename") != 0)
            return -1;
    }
    if (rc == 0 && oldmatch && newmatch && fault_enabled("dir_fsync"))
        renamed_target = true;
    return rc;
}

int
close(int fd)
{
    if (fd == exit_fd) exit_fd = -1;
    bool fail = target_fd(fd) && fault_enabled("close");
    int rc;

    if (fail)
        record_hit("close");
    rc = (int) syscall(SYS_close, fd);
    if (fail && rc == 0)
    {
        errno = EIO;
        return -1;
    }
    return rc;
}
