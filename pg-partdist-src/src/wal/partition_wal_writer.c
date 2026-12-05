/*
 * partition_wal_writer.c
 * Buffered writer for pg_parwal/<partition_id>/ segment files (parwal-2.0).
 *
 * Each record written to a segment file consists of:
 *   PartWALRecord header (fixed size)
 *   followed by data_len bytes of raw XLogRecord content
 *
 * The checkpoint file at pg_parwal/<partition_id>/checkpoint tracks:
 *   - relfilenode of the partition (for crash recovery without DB access)
 *   - last_wal_lsn: the last orig_lsn written
 *   - last_part_lsn: the last partition_lsn written
 *
 * Segment files use the same naming convention as PostgreSQL's native pg_wal
 * (XLogFileName with timeline=1), keyed on the orig_lsn of the record.
 */
#include "postgres.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <signal.h>
#include <sys/stat.h>
#include <unistd.h>
#ifdef __linux__
#include <linux/fs.h>
#endif

#include "partition_wal_writer.h"
#include "partition_wal.h"
#include "partwal_conflict.h"
#include "partwal_pristine.h"
#include "partwal_sync.h"
#include "shard_durable_io.h"
#include "shard_writer_lease.h"

#include "access/xlog.h"
#include "access/xact.h"
#include "access/xlog_internal.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "storage/fd.h"
#include "utils/memutils.h"

void
PartWALPrepareCaptureContext(Oid partition_id)
{
    typedef void (*PrepareCaptureFn)(Oid);
    void **rv = find_rendezvous_variable("partdist_partwal_prepare_capture_v2");
    if (!OidIsValid(partition_id) || !IsTransactionState())
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("ParWAL capture requires a shard identity and an active transaction")));
    ShardDurablePinTransaction();
    if (*rv == NULL)
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("ParWAL durable capture preparation is unavailable"),
                 errhint("Preload and enable pg_raft, recover the node/group identity, then retry; no unproven local append is allowed.")));
    ((PrepareCaptureFn)*rv)(partition_id);
}

/* ================================================================== */
/* P7-N41 group commit：批内延迟 fsync                                  */
/* ================================================================== */

/*
 * follower 收一批 AppendEntries（pg_raft_append_entries_batch）时，每条记录各走一次
 * partwal_follower_append：原来每条都"写字节 + fsync 段文件 + 写 checkpoint + fsync"。
 * 批内打开延迟模式后：
 *   · 字节照写（进 OS 缓存），段文件 fsync 与 checkpoint 落盘推迟；
 *   · 本 backend 内"checkpoint 现在是多少"由这张表回答（ReadPartWALCheckpoint 先查它），
 *     下一条记录的写入器据此播种，编号照样连续；
 *   · PartWALDeferSyncEnd：每个分区把碰过的段文件各 fsync 一次，再把 checkpoint 持久化。
 * 盘上的 checkpoint 只在字节 fsync 之后才前移 —— 崩在批中间，盘上状态与"这批没收到"一致
 * （尾部多出的未 ack 字节与原逐条路径崩在 write 与 fsync 之间是同一种情形）。
 * 只在 backend 本地；事务结束（提交或中止）一律清空，见 PartWALDeferSyncReset。
 */
#define PARTWAL_DEFER_MAX_PARTS 16
#define PARTWAL_DEFER_MAX_SEGS  8

typedef struct PartWALDeferEnt
{
    Oid             partition_id;
    RelFileNumber   relfilenode;
    XLogRecPtr      last_wal_lsn;
    uint64          last_part_lsn;
    int             nsegs;
    XLogSegNo       segs[PARTWAL_DEFER_MAX_SEGS];
} PartWALDeferEnt;

bool PartWALDeferSync = false;
static PartWALDeferEnt defer_ents[PARTWAL_DEFER_MAX_PARTS];
static int  n_defer_ents = 0;
static uint64 checkpoint_tmp_seq = 0;
#ifdef SHARDPG_FAULT_TESTING
int shardpg_test_partwal_checkpoint_fault = 0;
int shardpg_test_partwal_after_capture = 0;
bool shardpg_test_partwal_segment_switch_sync_fail = false;
bool shardpg_test_partwal_zero_write = false;
#endif

static ssize_t
partwal_segment_write(int fd, const void *buffer, size_t size)
{
#ifdef SHARDPG_FAULT_TESTING
    if (shardpg_test_partwal_zero_write)
        return 0;
#endif
    return write(fd, buffer, size);
}

static PartWALDeferEnt *
defer_find(Oid partition_id)
{
    int i;

    for (i = 0; i < n_defer_ents; i++)
        if (defer_ents[i].partition_id == partition_id)
            return &defer_ents[i];
    return NULL;
}

/* 记下一次被推迟的 fsync；表满 / 段太多返回 false（调用方当场 fsync） */
static bool
defer_note(PartitionWALWriter *w)
{
    PartWALDeferEnt *e = defer_find(w->partition_id);
    int              i;

    if (e == NULL)
    {
        if (n_defer_ents >= PARTWAL_DEFER_MAX_PARTS)
            return false;
        e = &defer_ents[n_defer_ents++];
        memset(e, 0, sizeof(*e));
        e->partition_id = w->partition_id;
    }
    for (i = 0; i < e->nsegs; i++)
        if (e->segs[i] == w->current_segno)
            break;
    if (i == e->nsegs)
    {
        if (e->nsegs >= PARTWAL_DEFER_MAX_SEGS)
            return false;
        e->segs[e->nsegs++] = w->current_segno;
    }
    e->relfilenode = w->relfilenode;
    e->last_wal_lsn = w->last_wal_lsn;
    e->last_part_lsn = w->last_partition_lsn;
    return true;
}

static void
defer_sync_ent(PartWALDeferEnt *e)
{
    int i;

    PartWALConflictEnsureAppendAllowed(e->partition_id);

    for (i = 0; i < e->nsegs; i++)
    {
        char   *rel = GetPartitionWALPath(e->partition_id, e->segs[i]);
        char    abspath[MAXPGPATH];
        int     fd;

        snprintf(abspath, MAXPGPATH, "%s/%s", DataDir, rel);
        pfree(rel);
        fd = open(abspath, O_WRONLY, 0);
        if (fd < 0)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_partdist: 批量落盘：打不开段文件 \"%s\": %m", abspath)));
        if (ShardDurableSyncFd(fd) != 0)
        {
            close(fd);
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_partdist: 批量落盘：fsync \"%s\" 失败: %m", abspath)));
        }
        if (close(fd) != 0)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_partdist: 批量落盘：close \"%s\" 失败: %m", abspath)));
    }
    WritePartWALCheckpoint(e->partition_id, e->relfilenode,
                           e->last_wal_lsn, e->last_part_lsn);
}

void
PartWALDeferSyncBegin(void)
{
    if (PartWALDeferSync || n_defer_ents != 0)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("previous deferred partition WAL synchronization is unresolved"),
                        errhint("Resume or reconcile the original request before starting another batch.")));
    PartWALDeferSync = true;
}

/* 返回 fsync 过的分区数；任何 fsync 失败 ERROR */
int
PartWALDeferSyncEnd(void)
{
    int i;
    int n = n_defer_ents;

    PartWALDeferSync = false;
    for (i = 0; i < n_defer_ents; i++)
        defer_sync_ent(&defer_ents[i]);
    n_defer_ents = 0;
    return n;
}

/* 某分区要被别的路径（截断）直接改盘上状态之前，先把它的推迟部分落实 */
void
PartWALDeferSyncPartition(Oid partition_id)
{
    PartWALDeferEnt *e;

    if (n_defer_ents == 0 || (e = defer_find(partition_id)) == NULL)
        return;
    defer_sync_ent(e);
    *e = defer_ents[--n_defer_ents];
}

/* 事务结束（提交 / 中止）：丢弃延迟状态（未 ack，盘上 checkpoint 未前移，无害） */
void
PartWALDeferSyncReset(void)
{
    PartWALDeferSync = false;
    n_defer_ents = 0;
}

/* ================================================================== */
/* Checkpoint file I/O                                                  */
/* ================================================================== */

static void
write_checkpoint_internal(Oid partition_id,
                          RelFileNumber relfilenode,
                          XLogRecPtr last_wal_lsn,
                          uint64 last_part_lsn,
                          bool pristine)
{
    char                  dirpath[MAXPGPATH];
    char                  path[MAXPGPATH];
    char                  tmp[MAXPGPATH];
    int                   fd;
    PartWALCheckpointFile chk;
    const char           *ptr;
    size_t                remaining;
    int                   tmp_tries;
    PartWALCheckpointFile  previous;
    bool                  exists;

    if (!PartWALCtl || !PartWALCtl->lock ||
        !LWLockHeldByMeInMode(PartWALCtl->lock, LW_EXCLUSIVE))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("checkpoint write requires the exclusive ParWAL lock"),
                        errhint("Retry through the authorized log or recovery operation.")));
    if (pristine)
    {
        typedef bool (*PristineHeld)(Oid, RelFileNumber);
        void **slot = find_rendezvous_variable("partdist_pristine_scope_held_v1");
        if (!IsTransactionState() || !PartWALCtl || !PartWALCtl->lock ||
            !LWLockHeldByMeInMode(PartWALCtl->lock, LW_EXCLUSIVE) ||
            *slot == NULL || !((PristineHeld) *slot)(partition_id, relfilenode) ||
            last_wal_lsn != InvalidXLogRecPtr || last_part_lsn != 0)
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("pristine checkpoint creation lacks its exact authenticated scope")));
    }
    exists = ReadPartWALCheckpointDurable(partition_id, &previous);
    if (pristine ? exists : !exists)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg(pristine ? "pristine checkpoint already exists for partition %u" :
                               "checkpoint disappeared for partition %u", partition_id),
                        errhint("Preserve the directory and resume the original authenticated recovery request.")));

    snprintf(dirpath, MAXPGPATH, "%s/%s/%u",
             DataDir, PARTITION_WAL_DIR, partition_id);
    snprintf(path, MAXPGPATH, "%s/%s", dirpath, PARTWAL_CHECKPOINT_FILENAME);

    chk.magic          = PARTWAL_CHECKPOINT_MAGIC;
    chk.relfilenode    = relfilenode;
    chk.last_wal_lsn   = last_wal_lsn;
    chk.last_part_lsn  = last_part_lsn;

    /* Never reuse a former backend's staging file after PID reuse. */
    fd = -1;
    for (tmp_tries = 0; tmp_tries < 1024; tmp_tries++)
    {
        int pathlen = snprintf(tmp, sizeof(tmp), "%s.tmp.%d.%llu", path,
                               MyProcPid,
                               (unsigned long long) ++checkpoint_tmp_seq);

        if (pathlen < 0 || pathlen >= (int) sizeof(tmp))
            ereport(ERROR, (errmsg("pg_partdist: checkpoint temp path is too long")));
        fd = open(tmp, O_WRONLY | O_CREAT | O_EXCL, 0600);
        if (fd >= 0)
            break;
        if (errno != EEXIST)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_partdist: could not open checkpoint temp file "
                            "\"%s\": %m", tmp)));
        CHECK_FOR_INTERRUPTS();
    }
    if (fd < 0)
        ereport(ERROR,
                (errmsg("pg_partdist: too many stale checkpoint temp files for partition %u",
                        partition_id),
                 errhint("Inspect the partition's pg_parwal directory and remove only verified abandoned .tmp files during maintenance.")));

    ptr = (const char *) &chk;
    remaining = sizeof(chk);
#ifdef SHARDPG_FAULT_TESTING
    if (shardpg_test_partwal_checkpoint_fault == 1)
    {
        (void) close(fd);
        (void) unlink(tmp);
        ereport(ERROR,
                (errmsg("pg_partdist: simulated checkpoint write failure before acknowledgement")));
    }
#endif
    while (remaining > 0)
    {
        ssize_t nb;

        do {
            nb = write(fd, ptr, remaining);
        } while (nb < 0 && errno == EINTR);
        if (nb <= 0)
        {
            int save_errno = nb == 0 ? ENOSPC : errno;

            (void) close(fd);
            errno = save_errno;
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_partdist: could not write checkpoint \"%s\": %m",
                            tmp)));
        }
        ptr += nb;
        remaining -= (size_t) nb;
    }

#ifdef SHARDPG_FAULT_TESTING
    if (shardpg_test_partwal_checkpoint_fault == 2)
    {
        (void) close(fd);
        (void) unlink(tmp);
        ereport(ERROR,
                (errmsg("pg_partdist: simulated checkpoint file sync failure before acknowledgement")));
    }
#endif
    if (ShardDurableSyncFd(fd) != 0)
    {
        int save_errno = errno;

        (void) close(fd);
        errno = save_errno;
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("pg_partdist: fsync failed for checkpoint \"%s\": %m",
                        tmp)));
    }

    if (close(fd) != 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("pg_partdist: close failed for checkpoint \"%s\": %m",
                        tmp)));

    /* The file is already fsynced. A same-directory rename atomically
     * replaces the checkpoint; the subsequent checked directory fsync makes
     * both the replacement and new segment directory entries durable. */
    /* Atomic no-replace avoids the crash window of link/unlink leaving a
     * two-link checkpoint that cannot pass the strict recovery check. */
    if (pristine)
    {
#ifdef __linux__
        if (renameat2(AT_FDCWD, tmp, AT_FDCWD, path, RENAME_NOREPLACE) != 0)
            ereport(ERROR, (errcode_for_file_access(),
                            errmsg("could not create pristine checkpoint \"%s\": %m", path)));
#else
        errno = ENOTSUP;
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("atomic no-replace checkpoint creation is unsupported: %m")));
#endif
    }
    else if (rename(tmp, path) != 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("pg_partdist: could not rename checkpoint "
                        "\"%s\" to \"%s\": %m", tmp, path)));
#ifdef SHARDPG_FAULT_TESTING
    if (shardpg_test_partwal_checkpoint_fault == 4)
    {
        /* Disposable process-crash test: no power-loss claim. */
        (void) kill(MyProcPid, SIGKILL);
        elog(ERROR, "could not terminate checkpoint fault-test backend");
    }
    if (shardpg_test_partwal_checkpoint_fault == 3)
        ereport(ERROR,
                (errmsg("pg_partdist: simulated checkpoint directory sync failure before acknowledgement")));
#endif
    if (ShardDurableSyncDirectory(dirpath) != 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("pg_partdist: could not fsync checkpoint directory \"%s\": %m",
                        dirpath)));
}

void
WritePartWALCheckpoint(Oid partition_id, RelFileNumber relfilenode,
                       XLogRecPtr last_wal_lsn, uint64 last_part_lsn)
{
    write_checkpoint_internal(partition_id, relfilenode, last_wal_lsn,
                              last_part_lsn, false);
}

void
WritePartWALCheckpointPristine(Oid partition_id, RelFileNumber relfilenode)
{
    write_checkpoint_internal(partition_id, relfilenode, InvalidXLogRecPtr, 0, true);
}

bool
ReadPartWALCheckpointOnDisk(Oid partition_id, PartWALCheckpointFile *out)
{
    char    path[MAXPGPATH];
    struct stat st;
    int     fd;
    size_t  done = 0;

    if (!OidIsValid(partition_id) || out == NULL)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("invalid partition WAL checkpoint request")));

    snprintf(path, MAXPGPATH, "%s/%s/%u/%s",
             DataDir, PARTITION_WAL_DIR, partition_id,
             PARTWAL_CHECKPOINT_FILENAME);

    fd = open(path, O_RDONLY | O_NOFOLLOW, 0);
    if (fd < 0)
    {
        if (errno == ENOENT)
            return false;
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("could not open partition WAL checkpoint \"%s\": %m", path),
                        errhint("Preserve the original files and correct the storage or permission error.")));
    }

    if (fstat(fd, &st) != 0)
    {
        int save_errno = errno;
        (void) close(fd);
        errno = save_errno;
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("could not inspect partition WAL checkpoint \"%s\": %m", path)));
    }
    if (!S_ISREG(st.st_mode) || st.st_size != (off_t) sizeof(*out))
    {
        (void) close(fd);
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("partition WAL checkpoint \"%s\" has an invalid type or size", path),
                        errhint("Preserve the original files and reconcile this shard against its durable Raft history.")));
    }
    while (done < sizeof(*out))
    {
        ssize_t nb = read(fd, (char *) out + done, sizeof(*out) - done);
        if (nb < 0 && errno == EINTR)
            continue;
        if (nb <= 0)
        {
            int save_errno = nb == 0 ? EIO : errno;
            (void) close(fd);
            errno = save_errno;
            ereport(ERROR, (errcode_for_file_access(),
                            errmsg("could not read complete partition WAL checkpoint \"%s\": %m", path)));
        }
        done += (size_t) nb;
    }
    if (close(fd) != 0)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("could not close partition WAL checkpoint \"%s\": %m", path)));
    if (out->magic != PARTWAL_CHECKPOINT_MAGIC)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("partition WAL checkpoint \"%s\" has invalid magic", path),
                        errhint("Preserve the original files and reconcile this shard against its durable Raft history.")));
    return true;
}

bool
ReadPartWALCheckpointDurable(Oid partition_id, PartWALCheckpointFile *out)
{
    char dirpath[MAXPGPATH];
    int dfd = -1, fd = -1, saved_errno;
    const char *stage = "open directory";
    struct stat st, named;
    size_t done = 0;

    if (!OidIsValid(partition_id) || out == NULL)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("invalid partition WAL checkpoint request")));
    snprintf(dirpath, sizeof(dirpath), "%s/%s/%u", DataDir,
             PARTITION_WAL_DIR, partition_id);
    dfd = open(dirpath, O_RDONLY | O_DIRECTORY | O_NOFOLLOW);
    if (dfd < 0)
        goto failed;
    stage = "open checkpoint";
    fd = openat(dfd, PARTWAL_CHECKPOINT_FILENAME, O_RDONLY | O_NOFOLLOW);
    if (fd < 0)
    {
        if (errno == ENOENT)
        {
            (void) close(dfd);
            return false;
        }
        goto failed;
    }
    stage = "inspect checkpoint";
    if (fstat(fd, &st) != 0)
        goto failed;
    if (!S_ISREG(st.st_mode) || st.st_nlink != 1 || st.st_size != sizeof(*out))
    {
        errno = EINVAL;
        goto failed;
    }
    stage = "read checkpoint";
    while (done < sizeof(*out))
    {
        ssize_t n = read(fd, (char *) out + done, sizeof(*out) - done);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
        {
            if (n == 0)
                errno = EIO;
            goto failed;
        }
        done += n;
    }
    if (out->magic != PARTWAL_CHECKPOINT_MAGIC)
    {
        errno = EINVAL;
        stage = "validate checkpoint magic";
        goto failed;
    }
    stage = "sync checkpoint";
    if (ShardDurableSyncFd(fd) != 0)
        goto failed;
    stage = "sync checkpoint directory";
    if (ShardDurableSyncFd(dfd) != 0)
        goto failed;
    stage = "recheck checkpoint name";
    if (fstatat(dfd, PARTWAL_CHECKPOINT_FILENAME, &named, AT_SYMLINK_NOFOLLOW) != 0)
        goto failed;
    if (!S_ISREG(named.st_mode) || named.st_nlink != 1 ||
        named.st_dev != st.st_dev || named.st_ino != st.st_ino ||
        named.st_size != st.st_size)
    {
        errno = ESTALE;
        goto failed;
    }
    if (close(fd) != 0)
    {
        fd = -1;
        stage = "close checkpoint";
        goto failed;
    }
    fd = -1;
    if (close(dfd) != 0)
    {
        dfd = -1;
        stage = "close checkpoint directory";
        goto failed;
    }
    return true;

failed:
    saved_errno = errno;
    if (fd >= 0)
        (void) close(fd);
    if (dfd >= 0)
        (void) close(dfd);
    errno = saved_errno;
    /* A reload crossing a successful kernel sync still forbids this ACK.
     * Retry the exact original evidence without quarantining intact storage. */
    ereport(ERROR, (saved_errno == EAGAIN && enableFsync && ShardDurableReloadPending() ?
                    errcode(ERRCODE_LOCK_NOT_AVAILABLE) : errcode_for_file_access(),
                    errmsg("could not %s for partition %u: %m", stage, partition_id),
                    errhint("Preserve the original files; verify identity and reconcile against durable Raft history.")));
    return false;
}

bool
ReadPartWALCheckpoint(Oid partition_id, PartWALCheckpointFile *out)
{
    int i;

    /* Deferred entries are transaction-local state, not durable evidence. */
    for (i = 0; i < n_defer_ents; i++)
        if (defer_ents[i].partition_id == partition_id)
        {
            out->magic = PARTWAL_CHECKPOINT_MAGIC;
            out->relfilenode = defer_ents[i].relfilenode;
            out->last_wal_lsn = defer_ents[i].last_wal_lsn;
            out->last_part_lsn = defer_ents[i].last_part_lsn;
            return true;
        }
    return ReadPartWALCheckpointOnDisk(partition_id, out);
}


/* ================================================================== */
/* Segment file helpers                                                 */
/* ================================================================== */

static void verify_writer_segment_extents(Oid partition_id);

/*
 * OpenWriterSegment — open (or create) the segment file for segno.
 * Closes any previously open fd first. A torn tail must be reconciled by
 * the authorized recovery path before opening a writer; this does not repair it.
 */
static void
OpenWriterSegment(PartitionWALWriter *writer, XLogSegNo segno)
{
    char *rel;
    char  relpath[MAXPGPATH];
    char  abspath[MAXPGPATH];
    struct stat opened, named;
    int   fd;

    if (writer->fd >= 0)
    {
        /* The final checkpoint can cover records in both the old and new
         * segment. Sync the old segment before closing it in every mode;
         * syncing only the current segment would acknowledge old bytes that
         * had never reached durable storage. */
#ifdef SHARDPG_FAULT_TESTING
        if (shardpg_test_partwal_segment_switch_sync_fail)
            ereport(ERROR,
                    (errmsg("pg_partdist: simulated old-segment sync failure before checkpoint")));
#endif
        if (ShardDurableSyncFd(writer->fd) != 0)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_partdist: fsync failed for partition %u WAL: %m",
                            writer->partition_id)));
        if (close(writer->fd) != 0)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_partdist: close failed for partition %u WAL: %m",
                            writer->partition_id)));
        writer->fd = -1;
    }

    rel = GetPartitionWALPath(writer->partition_id, segno);
    strlcpy(relpath, rel, MAXPGPATH);
    pfree(rel);

    snprintf(abspath, MAXPGPATH, "%s/%s", DataDir, relpath);

    /* A cached writer may return to a segment that appeared since it was
     * created. Recheck extents before opening it; authority still needs an
     * independent transaction-scoped writer fence. */
    verify_writer_segment_extents(writer->partition_id);
    /* O_APPEND selects the file offset; it does not serialize log writers. */
    fd = open(abspath, O_WRONLY | O_CREAT | O_APPEND | O_NOFOLLOW, 0600);
    if (fd < 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("pg_partdist: could not open partition WAL segment "
                        "\"%s\": %m", abspath)));
    if (fstat(fd, &opened) != 0 || lstat(abspath, &named) != 0 ||
        !S_ISREG(opened.st_mode) || !S_ISREG(named.st_mode) ||
        opened.st_nlink != 1 || named.st_nlink != 1 ||
        opened.st_dev != named.st_dev || opened.st_ino != named.st_ino)
    {
        (void) close(fd);
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("partition WAL segment \"%s\" has an invalid or changed identity", abspath),
                        errhint("Preserve the files and reconcile the original shard history.")));
    }

    /*
     * In parwal-2.0 records are variable-length (header + data_len bytes).
     * We cannot truncate to a fixed-size boundary like the old code did.
     * The file is opened at its current end (O_APPEND does this). Writer
     * creation checks physical extents, but still requires an independent
     * Raft authority and concurrency fence for safe use.
     */

    writer->fd            = fd;
    writer->current_segno = segno;
    writer->enospc_stalled = false;
}

/* Detect a removed/replaced segment before a cached writer uses its fd.
 * This is not a substitute for a writer lease or RDL/epoch validation. */
static void
check_writer_segment_identity(const PartitionWALWriter *writer)
{
    char *relative;
    char path[MAXPGPATH];
    struct stat opened, named;
    int n;

    if (writer->fd < 0)
        return;
    if (writer->current_segno == 0)
        ereport(ERROR, (errmsg("partition WAL writer has no segment identity")));
    relative = GetPartitionWALPath(writer->partition_id, writer->current_segno);
    n = snprintf(path, sizeof(path), "%s/%s", DataDir, relative);
    pfree(relative);
    if (n < 0 || n >= (int) sizeof(path))
        ereport(ERROR, (errmsg("partition WAL segment path is too long")));
    if (fstat(writer->fd, &opened) != 0 || lstat(path, &named) != 0 ||
        !S_ISREG(opened.st_mode) || !S_ISREG(named.st_mode) ||
        opened.st_nlink != 1 || named.st_nlink != 1 ||
        opened.st_dev != named.st_dev || opened.st_ino != named.st_ino)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("cached partition WAL writer's segment \"%s\" was removed or replaced", path),
                        errhint("Stop using the cached writer and reconcile the original Raft history.")));
}

/* ================================================================== */
/* Public API                                                           */
/* ================================================================== */

/* This is only a physical extent check. It does not establish the record
 * bytes against RDL, grant a recovery scope, or fence other writer caches. */
static void
verify_writer_segment_extents(Oid partition_id)
{
    PartWALSegName *segments;
    int count = 0, i;

    segments = PartWALListSegmentsStrict(partition_id, &count);
    for (i = 0; i < count; ++i)
    {
        char path[MAXPGPATH];
        struct stat opened, after, named;
        off_t at = 0;
        uint64 prior_plsn = 0;
        int fd, pathlen;

        pathlen = snprintf(path, sizeof(path), "%s/%s/%u/%s", DataDir,
                           PARTITION_WAL_DIR, partition_id, segments[i]);
        if (pathlen < 0 || pathlen >= (int) sizeof(path))
            ereport(ERROR, (errmsg("partition WAL segment path is too long")));
        fd = OpenTransientFile(path, O_RDONLY | O_NOFOLLOW | PG_BINARY);
        if (fd < 0)
            ereport(ERROR, (errcode_for_file_access(),
                            errmsg("could not open partition WAL segment \"%s\": %m", path)));
        if (fstat(fd, &opened) != 0 || !S_ISREG(opened.st_mode) || opened.st_nlink != 1 ||
            opened.st_size < 0)
        {
            (void) CloseTransientFile(fd);
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("partition WAL segment \"%s\" has an invalid file identity", path)));
        }
        while (at < opened.st_size)
        {
            PartWALRecord record;
            size_t got = 0;

            if (opened.st_size - at < (off_t) sizeof(record))
            {
                (void) CloseTransientFile(fd);
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                                errmsg("partition WAL segment \"%s\" has a partial record header at %lld", path, (long long) at),
                                errhint("Preserve the segment and resume exact Raft log reconciliation.")));
            }
            while (got < sizeof(record))
            {
                ssize_t n = pread(fd, (char *) &record + got,
                                  sizeof(record) - got, at + (off_t) got);
                if (n < 0 && errno == EINTR)
                    continue;
                if (n <= 0)
                {
                    int saved = n == 0 ? EIO : errno;
                    (void) CloseTransientFile(fd);
                    errno = saved;
                    ereport(ERROR, (errcode_for_file_access(),
                                    errmsg("could not read partition WAL segment \"%s\": %m", path)));
                }
                got += (size_t) n;
            }
            if (record.magic != PARTWAL_MAGIC || record.partition_id != partition_id ||
                record.version < PARTWAL_RECORD_VERSION_2 ||
                record.version > PARTWAL_RECORD_VERSION_3 ||
                record.partition_lsn == 0 || record.partition_lsn <= prior_plsn ||
                (uint64) record.data_len > (uint64) (opened.st_size - at - sizeof(record)))
            {
                (void) CloseTransientFile(fd);
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                                errmsg("partition WAL segment \"%s\" has an invalid or partial record at %lld", path, (long long) at),
                                errhint("Preserve the segment and reconcile the exact Raft log before retrying.")));
            }
            prior_plsn = record.partition_lsn;
            at += (off_t) sizeof(record) + (off_t) record.data_len;
        }
        if (fstat(fd, &after) != 0 || lstat(path, &named) != 0 ||
            !S_ISREG(named.st_mode) || named.st_nlink != 1 ||
            after.st_dev != opened.st_dev || after.st_ino != opened.st_ino ||
            after.st_size != opened.st_size || named.st_dev != opened.st_dev ||
            named.st_ino != opened.st_ino || named.st_size != opened.st_size)
        {
            (void) CloseTransientFile(fd);
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("partition WAL segment \"%s\" changed during inventory", path),
                            errhint("Retry the same request after concurrent storage operations finish.")));
        }
        if (CloseTransientFile(fd) != 0)
            ereport(ERROR, (errcode_for_file_access(),
                            errmsg("could not close partition WAL segment \"%s\": %m", path)));
    }
    if (segments)
        pfree(segments);
}

/*
 * GetLastWrittenPartitionLSN — report the checkpoint position.  A missing
 * checkpoint cannot establish an empty history or authorize reuse of PLSNs.
 */
uint64
GetLastWrittenPartitionLSN(Oid partition_id)
{
    PartWALCheckpointFile chk;

    if (ReadPartWALCheckpoint(partition_id, &chk))
        return chk.last_part_lsn;
    ereport(ERROR,
            (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
             errmsg("partition %u has no verified ParWAL checkpoint", partition_id),
             errhint("Preserve the directory and resume its authenticated initial-baseline or durable-history recovery request.")));
    return 0;
}

/*
 * CreatePartitionWALWriter — allocate a writer; reads checkpoint for state.
 */
PartitionWALWriter *
CreatePartitionWALWriter(Oid partition_id, RelFileNumber relfilenode)
{
    PartitionWALWriter    *volatile w = NULL;
    ShardWriterLease      *lease;
    PartWALCheckpointFile  chk;

    lease = ShardWriterLeaseAcquire(partition_id, relfilenode);
    PG_TRY();
    {
    PartWALConflictEnsureAppendAllowed(partition_id);
    /* Missing directories and missing historical checkpoints are not proof
     * of a new shard. Only the exact authenticated pristine scope may create
     * a zero checkpoint, and it requires its documented locks. */
    if (!ReadPartWALCheckpointDurable(partition_id, &chk))
    {
        PartWALInitializePristineCheckpoint(partition_id);
        if (!ReadPartWALCheckpointDurable(partition_id, &chk))
            elog(ERROR, "pristine ParWAL checkpoint disappeared after initialization");
    }
    verify_writer_segment_extents(partition_id);
    w = (PartitionWALWriter *) MemoryContextAllocZero(TopMemoryContext,
                                                       sizeof(PartitionWALWriter));
    w->partition_id    = partition_id;
    w->relfilenode     = relfilenode;
    w->fd              = -1;
    w->current_segno   = 0;
    w->buf_used        = 0;
    w->enospc_stalled  = false;
    w->last_stall_time = 0;

    if (ReadPartWALCheckpoint(partition_id, &chk))
    {
        w->last_partition_lsn = chk.last_part_lsn;
        w->last_wal_lsn       = chk.last_wal_lsn;
        /* Trust checkpoint relfilenode for crash recovery */
        if (!RelFileNumberIsValid(relfilenode) && RelFileNumberIsValid(chk.relfilenode))
            w->relfilenode = chk.relfilenode;
    }
    else
        elog(ERROR, "partition %u checkpoint disappeared while opening its writer", partition_id);
    if (w->last_partition_lsn != ShardWriterLeaseVerifiedPlsn(lease))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("partition %u checkpoint does not match its verified writer scope", partition_id),
                        errhint("Reconcile the original durable Raft and ParWAL history before retrying.")));
    w->lease = lease;
    ShardWriterLeaseBind(lease, (void *) w);
    }
    PG_CATCH();
    {
        if (w) pfree((void *) w);
        if (!ShardWriterLeaseRelease(lease))
            elog(WARNING, "could not release unused writer lease after initialization failure");
        PG_RE_THROW();
    }
    PG_END_TRY();
    return (PartitionWALWriter *) w;
}

/*
 * FlushPartitionWALWriter — write all buffered bytes to the current segment.
 * If with_fsync, also fsync and update the checkpoint file.
 */
static void
flush_partition_wal_writer_locked(PartitionWALWriter *writer, bool with_fsync)
{
    ssize_t written;
    int     remaining;
    char   *ptr;

    if (writer->fd < 0)
        return;

    check_writer_segment_identity(writer);
    PartWALConflictEnsureAppendAllowed(writer->partition_id);

    /*
     * 注意：这里**不能**在 buf_used == 0 时提前返回。超过缓冲区大小的记录走
     * AppendPartWALRecord 的直写分支，写完就 return，buf_used 仍是 0；若此处
     * 提前返回，那条记录既不会 fsync 也不会更新 checkpoint —— 陈旧的
     * checkpoint 会让下一个写入器重新发放同一个 partition_lsn。
     * remaining == 0 时下面的 while 循环自然不执行，fsync/checkpoint 照常进行。
     */
    ptr       = writer->buffer;
    remaining = writer->buf_used;

    while (remaining > 0)
    {
        ssize_t this_written;

        do {
            this_written = partwal_segment_write(writer->fd, ptr, remaining);
        } while (this_written < 0 && errno == EINTR);

        if (this_written <= 0)
        {
            if (this_written == 0)
                errno = EIO;
            if (errno == ENOSPC)
            {
                close(writer->fd);
                writer->fd = -1;
                ereport(ERROR,
                        (errcode(ERRCODE_DISK_FULL),
                         errmsg("pg_partdist: disk full writing partition WAL "
                                "for partition %u", writer->partition_id)));
            }
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_partdist: could not write partition WAL: %m")));
        }

        written    = this_written;
        ptr       += written;
        remaining -= (int) written;
    }

    /* P7-N41：批内延迟 —— 记账后由 PartWALDeferSyncEnd 统一 fsync + 落 checkpoint */
    if (with_fsync && PartWALDeferSync && defer_note(writer))
        with_fsync = false;

    if (with_fsync)
    {
        /*
         * fsync 失败必须是 ERROR 而非 WARNING：数据面 Raft 的 follower 依赖
         * "落盘成功才 ack" 来保证「多数派提交 == 多数派已持久化」。若这里只
         * 告警，一次 EIO 仍会产生 ack，多数派提交就不再蕴含持久化。
         */
        if (ShardDurableSyncFd(writer->fd) != 0)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_partdist: fsync failed for partition %u WAL: %m",
                            writer->partition_id)));

        /* Update checkpoint after a durable flush */
        WritePartWALCheckpoint(writer->partition_id,
                               writer->relfilenode,
                               writer->last_wal_lsn,
                               writer->last_partition_lsn);
    }

    writer->buf_used = 0;
}

void
FlushPartitionWALWriter(PartitionWALWriter *writer, bool with_fsync)
{
    volatile bool acquired = false;
    volatile bool success = false;

    if (writer == NULL)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("invalid partition WAL writer")));
    if (!ShardWriterLeaseHeld(writer->lease))
    {
        ShardWriterLeasePoison(writer->lease);
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("partition WAL writer has no current verified lease"),
                        errhint("Resume the original durable writer recovery request.")));
    }
    ShardWriterLeaseTouch(writer->lease);
    if (writer->fd < 0)
    {
        if (writer->buf_used != 0)
        {
            ShardWriterLeasePoison(writer->lease);
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("partition WAL writer has buffered bytes but no open segment"),
                            errhint("Preserve the buffer and recover the original append request.")));
        }
        return;
    }
    if (!PartWALCtl || !PartWALCtl->lock)
        ereport(ERROR, (errmsg("partition WAL serialization lock is unavailable")));
    if (!LWLockHeldByMeInMode(PartWALCtl->lock, LW_EXCLUSIVE))
    {
        if (LWLockHeldByMe(PartWALCtl->lock) ||
            !LWLockConditionalAcquire(PartWALCtl->lock, LW_EXCLUSIVE))
            ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                            errmsg("partition WAL serialization lock is busy"),
                            errhint("Retry the original request after the current writer completes.")));
        acquired = true;
    }
    PG_TRY();
    {
        flush_partition_wal_writer_locked(writer, with_fsync);
        success = true;
    }
    PG_FINALLY();
    {
        if (!success)
            ShardWriterLeasePoison(writer->lease);
        if (acquired)
            LWLockRelease(PartWALCtl->lock);
    }
    PG_END_TRY();
}

/*
 * AppendPartWALRecord — buffer one PartWALRecord (header + raw_data bytes).
 *
 * Switches segment file when orig_lsn crosses a WAL segment boundary.
 * Flushes buffer automatically when it is full.
 * Increments last_partition_lsn (it starts from wherever the writer was
 * initialised, so new records get consecutive partition_lsn values).
 */
void
AppendPartWALRecord(PartitionWALWriter *writer,
                    XLogRecPtr orig_lsn,
                    uint8 rmid,
                    uint8 info,
                    const char *raw_data,
                    uint32 data_len,
                    GlobalTransactionId gxid,
                    uint8 flags)
{
    /* expected == 0：本地自增分配（leader / demux 侧的原有语义）。 */
    (void) AppendPartWALRecordAt(writer, 0, orig_lsn, rmid, info,
                                 raw_data, data_len, gxid, flags);
}

/*
 * AppendPartWALRecordAt — 按**指定的** partition_lsn 落一条记录。
 *
 * expected == 0        : 本地自增分配（leader 侧原语义）。
 * expected == last + 1 : 正常追加，记录被打上 expected 这个编号。
 * expected <= last     : 该编号已经落过盘 —— 幂等 no-op，返回 false。
 *                        （leader 因 next_index 回退而重传时会走到这里；若不
 *                        去重就会写入第二份物理副本，redo 下即双重回放。）
 * expected >  last + 1 : 出现空洞，直接 ERROR。物理回放要求流完整有序无 gap，
 *                        宁可不 ack 让 leader 回退补齐，也不能留下空洞。
 *
 * 返回值 = 本次是否真的写入了字节。
 */
static bool
append_partwal_record_at_impl(PartitionWALWriter *writer,
                      uint64 expected_partition_lsn,
                      XLogRecPtr orig_lsn,
                      uint8 rmid,
                      uint8 info,
                      const char *raw_data,
                      uint32 data_len,
                      GlobalTransactionId gxid,
                      uint8 flags)
{
    XLogSegNo     new_segno;
    PartWALRecord rec;
    uint64        assigned_plsn;
    uint32        total_size;

    /* Validate before durable capture, cursor changes, or physical writes. */
    if (writer == NULL || writer->buf_used < 0 ||
        writer->buf_used > PARWAL_WRITER_BUFFER_SIZE ||
        (data_len != 0 && raw_data == NULL) ||
        (uint64) data_len + sizeof(PartWALRecord) > INT_MAX)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("invalid partition WAL writer record or buffer size")));
    if (writer->last_partition_lsn == PG_UINT64_MAX && expected_partition_lsn == 0)
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                        errmsg("partition WAL position is exhausted")));

    PartWALConflictEnsureAppendAllowed(writer->partition_id);

    if (expected_partition_lsn == 0)
        assigned_plsn = writer->last_partition_lsn + 1;
    else if (expected_partition_lsn == writer->last_partition_lsn + 1)
        assigned_plsn = expected_partition_lsn;
    else if (expected_partition_lsn <= writer->last_partition_lsn)
        return false;           /* 重传去重 */
    else
        ereport(ERROR,
                (errmsg("pg_partdist: 分区 %u 的 partition_lsn 出现空洞："
                        "期望 %llu，本地只到 %llu",
                        writer->partition_id,
                        (unsigned long long) expected_partition_lsn,
                        (unsigned long long) writer->last_partition_lsn)));

    /* Local capture must outlive the SQL transaction BEFORE any physical
     * record bytes or writer cursor can advance. Explicit-position follower
     * and recovery writes already have their independently durable descriptor.
     * The callback must not use SPI or wait for a group transition lock: most
     * callers own PartWALCtl->lock. ABI uses only PostgreSQL scalar types. */
    if (expected_partition_lsn == 0)
    {
        typedef void (*CaptureFn)(Oid, uint64, uint64, uint8, uint8,
                                  uint8, uint64, const char *, uint32);
        void **rv = find_rendezvous_variable("partdist_partwal_capture_v1");

        if (*rv == NULL)
            ereport(ERROR,
                    (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                     errmsg("ParWAL durable capture hook is unavailable for partition %u", writer->partition_id),
                     errhint("Preload and enable pg_raft and recover this data group before retrying; no record has been appended.")));
        {
            ((CaptureFn)*rv)(writer->partition_id, assigned_plsn, orig_lsn,
                             rmid, info, flags, gxid, raw_data, data_len);
#ifdef SHARDPG_FAULT_TESTING
            if (shardpg_test_partwal_after_capture == 1)
            {
                errno = ENOSPC;
                ereport(ERROR, (errcode_for_file_access(),
                                errmsg("disposable fault: after durable capture before physical append: %m")));
            }
            if (shardpg_test_partwal_after_capture == 2)
            {
                elog(LOG, "disposable fault: SIGKILL after durable capture, partition %u PLSN %llu",
                     writer->partition_id, (unsigned long long)assigned_plsn);
                (void)kill(getpid(), SIGKILL);
                _exit(1);
            }
#endif
        }
    }

    /*
     * 段文件号：DATA 记录按 orig_lsn 映射；**非 WAL 记录（DTX / 标记，
     * orig_lsn 恒为 0）必须跟随当前段**，绝不能另开一个段号。
     *
     * 为什么：段文件按文件名排序即是回放顺序（verify_partition_wal 与物理回放
     * 都这么读），而 partition_lsn 的连续性是逐段累加判定的。原先无条件把
     * orig_lsn==0 映射到段 1，于是一条 plsn=7 的 DTX_PREPARE 会被写进
     * 000000010000000000000001，而它所标记的 plsn=1..6 的 DATA 在
     * 000000010000000000000007 —— 按文件名读出来就是 7,8,1,2,3,4,5,6，
     * "标记排在它标记的数据前面"，verify 直接判损坏。
     * （2026-08-04：2PC 接线让 DTX 记录第一次和 DATA 落进同一个分区流，
     * 这条潜伏缺陷才现形；raft_14/16 的 follower 断言抓到。）
     *
     * 取当前段的三级依据：写入器正开着的段 → checkpoint 里最后一条 DATA 的
     * orig_lsn 所在段 → 都没有（该分区只写过 DTX 记录）才回落到 1。
     */
    if (orig_lsn == InvalidXLogRecPtr)
    {
        if (writer->current_segno != 0)
            new_segno = writer->current_segno;
        else if (writer->last_wal_lsn != InvalidXLogRecPtr)
            XLByteToSeg(writer->last_wal_lsn, new_segno, wal_segment_size);
        else
            new_segno = 1;
    }
    else
        XLByteToSeg(orig_lsn, new_segno, wal_segment_size);

    if (new_segno == 0)
        new_segno = 1;

    /* Flush and switch segment file when boundary crossed */
    if (writer->current_segno != 0 && new_segno != writer->current_segno)
    {
        FlushPartitionWALWriter(writer, false);
        OpenWriterSegment(writer, new_segno);
    }
    else if (writer->fd < 0)
    {
        OpenWriterSegment(writer, new_segno);
    }
    check_writer_segment_identity(writer);

    total_size = (uint32) sizeof(PartWALRecord) + data_len;

    /* Flush buffer if it would overflow */
    if (total_size > (uint32) (PARWAL_WRITER_BUFFER_SIZE - writer->buf_used))
        FlushPartitionWALWriter(writer, false);

    /* If total_size itself exceeds the buffer, write directly */
    if (total_size > PARWAL_WRITER_BUFFER_SIZE)
    {
        ssize_t   nb;
        ssize_t   remaining;
        char     *ptr;

        /* Build and write header directly */
        rec.magic         = PARTWAL_MAGIC;
        rec.partition_id  = writer->partition_id;
        rec.orig_lsn      = orig_lsn;
        rec.partition_lsn = assigned_plsn;
        writer->last_partition_lsn = assigned_plsn;
        rec.rmid          = rmid;
        rec.info          = info;
        rec.version       = PARTWAL_RECORD_VERSION_3;
        rec.flags         = flags;
        rec.data_len      = data_len;
        rec.gxid          = gxid;

        ptr       = (char *) &rec;
        remaining = sizeof(PartWALRecord);
        while (remaining > 0)
        {
            do { nb = partwal_segment_write(writer->fd, ptr, remaining); }
            while (nb < 0 && errno == EINTR);
            if (nb <= 0)
            {
                if (nb == 0)
                    errno = EIO;
                ereport(ERROR,
                        (errcode_for_file_access(),
                         errmsg("pg_partdist: write error for partition %u: %m",
                                writer->partition_id)));
            }
            ptr += nb;
            remaining -= nb;
        }

        if (data_len > 0 && raw_data != NULL)
        {
            ptr       = (char *) raw_data;
            remaining = (ssize_t) data_len;
            while (remaining > 0)
            {
                do { nb = partwal_segment_write(writer->fd, ptr, remaining); }
                while (nb < 0 && errno == EINTR);
                if (nb <= 0)
                {
                    if (nb == 0)
                        errno = EIO;
                    ereport(ERROR,
                            (errcode_for_file_access(),
                             errmsg("pg_partdist: write error (data) for "
                                    "partition %u: %m",
                                    writer->partition_id)));
                }
                ptr += nb;
                remaining -= nb;
            }
        }

        /*
         * 非 WAL 记录（orig_lsn==0）**不得**清掉 last_wal_lsn ——
         * 它是"当前段号"的持久化依据（见上面的段选择注释），被 0 覆盖后
         * checkpoint 也跟着变 0，下一个写入器就找不回当前段了。
         */
        if (orig_lsn != InvalidXLogRecPtr)
            writer->last_wal_lsn = orig_lsn;
        return true;
    }

    /* Build header */
    rec.magic         = PARTWAL_MAGIC;
    rec.partition_id  = writer->partition_id;
    rec.orig_lsn      = orig_lsn;
    rec.partition_lsn = assigned_plsn;
    writer->last_partition_lsn = assigned_plsn;
    rec.rmid          = rmid;
    rec.info          = info;
    rec.version       = PARTWAL_RECORD_VERSION_3;
    rec.flags         = flags;
    rec.data_len      = data_len;
    rec.gxid          = gxid;

    /* Copy header into buffer */
    memcpy(writer->buffer + writer->buf_used, &rec, sizeof(PartWALRecord));
    writer->buf_used += sizeof(PartWALRecord);

    /* Copy data into buffer */
    if (data_len > 0 && raw_data != NULL)
    {
        memcpy(writer->buffer + writer->buf_used, raw_data, data_len);
        writer->buf_used += (int) data_len;
    }

    if (orig_lsn != InvalidXLogRecPtr)
        writer->last_wal_lsn = orig_lsn;
    return true;
}

bool
AppendPartWALRecordAt(PartitionWALWriter *writer, uint64 expected_partition_lsn,
                      XLogRecPtr orig_lsn, uint8 rmid, uint8 info,
                      const char *raw_data, uint32 data_len,
                      GlobalTransactionId gxid, uint8 flags)
{
    volatile bool success = false;
    bool result = false;

    if (!writer || !ShardWriterLeaseHeld(writer->lease))
    {
        if (writer) ShardWriterLeasePoison(writer->lease);
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("partition WAL append has no current verified writer lease"),
                        errhint("Resume the original durable writer recovery request.")));
    }
    ShardWriterLeaseTouch(writer->lease);
    PG_TRY();
    {
        result = append_partwal_record_at_impl(writer, expected_partition_lsn,
                                               orig_lsn, rmid, info, raw_data,
                                               data_len, gxid, flags);
        success = true;
    }
    PG_FINALLY();
    {
        if (!success) ShardWriterLeasePoison(writer->lease);
    }
    PG_END_TRY();
    return result;
}

/*
 * DestroyPartitionWALWriter — flush, fsync (with checkpoint), close, pfree.
 */
static PartitionWALWriter *abandoned_writers;

void
AbandonPartitionWALWriter(PartitionWALWriter *writer)
{
    if (!writer || !writer->lease) return;
    if (writer->fd >= 0) { close(writer->fd); writer->fd = -1; }
    ShardWriterLeaseForget(writer->lease);
    writer->lease = NULL;
    writer->buf_used = 0;
    writer->abandoned_next = abandoned_writers; abandoned_writers = writer;
}

void
ReleaseAbandonedPartitionWALWriters(void)
{
    while (abandoned_writers)
    {
        PartitionWALWriter *next = abandoned_writers->abandoned_next;
        pfree(abandoned_writers); abandoned_writers = next;
    }
}

void
DestroyPartitionWALWriter(PartitionWALWriter *writer)
{
    volatile bool acquired = false;
    volatile bool synced = false;
    if (writer == NULL)
        return;
    if (!writer->lease)
    {
        PartitionWALWriter **p;
        for (p = &abandoned_writers; *p && *p != writer; p = &(*p)->abandoned_next) {}
        if (*p) *p = writer->abandoned_next;
        pfree(writer); return;
    }

    FlushPartitionWALWriter(writer, true);  /* final flush with fsync + checkpoint */

    /* A deferred flush cannot release its lifetime lease while its physical
     * bytes/checkpoint are still unsynchronized. */
    if (defer_find(writer->partition_id) != NULL)
    {
        if (!PartWALCtl || !PartWALCtl->lock)
            ereport(ERROR, (errmsg("partition WAL serialization lock is unavailable")));
        if (!LWLockHeldByMeInMode(PartWALCtl->lock, LW_EXCLUSIVE))
        {
            if (LWLockHeldByMe(PartWALCtl->lock) ||
                !LWLockConditionalAcquire(PartWALCtl->lock, LW_EXCLUSIVE))
                ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                                errmsg("partition WAL synchronization is busy"),
                                errhint("Retry the original writer close after the current operation completes.")));
            acquired = true;
        }
        PG_TRY();
        {
            PartWALDeferSyncPartition(writer->partition_id);
            synced = true;
        }
        PG_FINALLY();
        {
            if (!synced) ShardWriterLeasePoison(writer->lease);
            if (acquired) LWLockRelease(PartWALCtl->lock);
        }
        PG_END_TRY();
    }

    if (writer->fd >= 0)
    {
        if (close(writer->fd) != 0)
        {
            writer->fd = -1;
            ShardWriterLeasePoison(writer->lease);
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_partdist: close failed for partition %u WAL: %m",
                            writer->partition_id)));
        }
        writer->fd = -1;
    }
    if (!ShardWriterLeaseRelease(writer->lease))
        ereport(ERROR, (errmsg("partition WAL writer lease could not be released")));
    writer->lease = NULL;
    pfree(writer);
}

bool
RecoverPartitionWALWriter(PartitionWALWriter *writer)
{
    uint64 plsn;
    XLogRecPtr wal;

    if (!writer || !PartWALCtl || !PartWALCtl->lock ||
        LWLockHeldByMe(PartWALCtl->lock) ||
        !ShardWriterLeaseRecover(writer->lease, &plsn, &wal))
        return false;
    if (writer->fd >= 0)
    {
        if (close(writer->fd) != 0)
        {
            writer->fd = -1;
            ShardWriterLeasePoison(writer->lease);
            ereport(ERROR, (errcode_for_file_access(),
                            errmsg("could not close reconciled partition WAL writer: %m")));
        }
        writer->fd = -1;
    }
    /* The authority has already reconciled and synced the exact original
     * ingress records before it permits this backend to discard the buffer. */
    writer->buf_used = 0;
    writer->current_segno = 0;
    writer->last_partition_lsn = plsn;
    writer->last_wal_lsn = wal;
    return true;
}

PartitionWALWriter *
FindPartitionWALWriterForRecovery(Oid partition_id, RelFileNumber relfilenode,
                                  const pg_uuid_t *request)
{
    return (PartitionWALWriter *) ShardWriterLeaseFindWriter(partition_id,
                                                             relfilenode, request);
}

#ifdef SHARDPG_FAULT_TESTING
/* Disposable-container-only probe of the real same-writer segment switch.
 * The source never installs a SQL binding for this symbol. */
PG_FUNCTION_INFO_V1(pg_partdist_test_partwal_segment_switch);
Datum
pg_partdist_test_partwal_segment_switch(PG_FUNCTION_ARGS)
{
    Oid partition_id = PG_GETARG_OID(0);
    PartitionWALWriter *writer;
    uint64 last;

    InitPartitionWALDirectory(partition_id);
    writer = CreatePartitionWALWriter(partition_id, (RelFileNumber) partition_id);
    AppendPartWALRecord(writer, (XLogRecPtr) wal_segment_size + 1,
                        255, 9, "a", 1, 8001, PARTWAL_FLAG_CTRL);
    AppendPartWALRecord(writer, (XLogRecPtr) wal_segment_size * 2 + 1,
                        255, 9, "b", 1, 8002, PARTWAL_FLAG_CTRL);
    last = writer->last_partition_lsn;
    DestroyPartitionWALWriter(writer);
    PG_RETURN_INT64((int64) last);
}
#endif

/* ================================================================== */
/* Truncation (数据面 Raft 日志截断的对应动作)                          */
/* ================================================================== */

/*
 * TruncatePartWALTo — 丢弃 partition_lsn > keep_upto_plsn 的所有记录。
 *
 * 为什么必须有这个函数：Raft 截断掉一条未提交条目后，已经 ack 过该条目的
 * follower 上那份字节仍留在 pg_parwal 里，占着一个 partition_lsn。切主之后
 * 新 leader 会把**不同的**记录写到同一个编号上，此时 AppendPartWALRecordAt
 * 的幂等去重（expected <= last 即跳过）反而会保留旧字节 —— 物理回放就会
 * 重放错误的内容。所以日志截断必须同步截断 parwal。
 *
 * 做法：逐段逐记录剔除 partition_lsn > keep_upto_plsn 的记录（整段删 / 截尾 / 重写），
 * 并回退 checkpoint。**不按段名顺序推断 plsn 顺序**，见函数体内 P7-N1 之二的说明。
 *
 * 返回是否真的截断了内容。
 */
bool
TruncatePartWALTo(Oid partition_id, RelFileNumber relfilenode,
                  uint64 keep_upto_plsn)
{
    /*
     * ★ P7-N1 之二（2026-09-18）：**不许按段文件名顺序推断 plsn 顺序**。
     *
     * 原实现把段文件按名字排序，找到"名字序里第一条 plsn > keep 的记录"，截断该段、
     * 并把**名字排在后面的段整个删掉**。前提是"段名升序即 plsn 升序"——段名取自记录的
     * orig_lsn 所在 pg_wal 段，而一个分区流里的记录可能来自**不同节点的 WAL 坐标系**：
     * 被降级的原始主，自己当主时写的记录按**本机** LSN 落段，降级后收的新主记录按
     * **新主** LSN 落段，两套坐标互不相干。实测（N25 回归，2026-09-18）：A 自己的旧记录和
     * 一条孤儿（它降级后仍尝试发冻结账目、写下又被拒）在 …36 段，新主 B 发来的已提交
     * 记录 141–147 在 …47 段；替换孤儿要截到 147 ⇒ 名字序里先在 …36 碰到孤儿 148 ⇒
     * 截 …36、把 …47 整个删掉 ⇒ 已提交的 141–147 灰飞烟灭 ⇒ `流内空洞：期望 142，
     * 下一条已存在的是 148`。空洞让该副本永远追不上（P7-N32 的起点）。
     *
     * 现在逐段、逐记录判：
     *   · 段内没有 > keep 的记录 ⇒ 不动；
     *   · 段内全是 > keep ⇒ 删；
     *   · 段内 > keep 的记录都在尾部 ⇒ 截到第一条 > keep 处；
     *   · 段内 > keep 之后还夹着 ≤ keep 的记录 ⇒ 只保留 ≤ keep 的记录**重写**该段。
     * checkpoint 回退用的 last_kept_lsn 取**全体段里 plsn ≤ keep 的最大那条**的 orig_lsn，
     * 同样不依赖段名顺序。残尾（magic 不对）照旧视为该段结束，不另做处理。
     */
    char           dirpath[MAXPGPATH];
    PartWALSegName *segfiles;
    int            nfiles = 0;
    int            i;
    bool           truncated = false;
    uint64         best_kept_plsn = 0;
    XLogRecPtr     last_kept_lsn = InvalidXLogRecPtr;

    /* P7-N41：截断要按盘上状态算，先把本分区批内推迟的 fsync / checkpoint 落实 */
    PartWALDeferSyncPartition(partition_id);

    snprintf(dirpath, MAXPGPATH, "%s/%s/%u",
             DataDir, PARTITION_WAL_DIR, partition_id);

    /* 2026-10-12：全部段、升序（原来最多 256 段且不排序，第 257 段起的记录截不到） */
    segfiles = PartWALListSegments(partition_id, &nfiles);
    if (nfiles == 0)
        return false;

    for (i = 0; i < nfiles; i++)
    {
        char          filepath[MAXPGPATH];
        int           fd;
        PartWALRecord rec;
        ssize_t       nb;
        off_t         off = 0;
        off_t         first_bad = -1;   /* 段内第一条 > keep 的偏移 */
        bool          mixed = false;     /* 其后还有 ≤ keep 的记录 */
        bool          any_kept = false;

        snprintf(filepath, MAXPGPATH, "%s/%s", dirpath, segfiles[i]);
        fd = OpenTransientFile(filepath, O_RDONLY | PG_BINARY);
        if (fd < 0)
            continue;

        while ((nb = read(fd, &rec, sizeof(PartWALRecord)))
               == (ssize_t) sizeof(PartWALRecord))
        {
            if (rec.magic != PARTWAL_MAGIC)
                break;                  /* 残尾：本段到此为止 */

            if (rec.partition_lsn > keep_upto_plsn)
            {
                if (first_bad < 0)
                    first_bad = off;
            }
            else
            {
                any_kept = true;
                if (first_bad >= 0)
                    mixed = true;
                if (rec.partition_lsn >= best_kept_plsn &&
                    rec.orig_lsn != InvalidXLogRecPtr)
                {
                    best_kept_plsn = rec.partition_lsn;
                    last_kept_lsn = rec.orig_lsn;
                }
            }
            off += (off_t) (sizeof(PartWALRecord) + rec.data_len);
            if (lseek(fd, off, SEEK_SET) != off)
                break;
        }
        CloseTransientFile(fd);

        if (first_bad < 0)
            continue;                   /* 本段没有要丢的 */

        if (!any_kept)
        {
            /* 全段都 > keep：整段删 */
            if (unlink(filepath) == 0)
                truncated = true;
            else if (errno != ENOENT)
                ereport(WARNING,
                        (errcode_for_file_access(),
                         errmsg("pg_partdist: 无法删除段文件 \"%s\": %m", filepath)));
        }
        else if (!mixed)
        {
            /* > keep 的都在尾部：截到第一条处 */
            fd = OpenTransientFile(filepath, O_RDWR | PG_BINARY);
            if (fd >= 0)
            {
                if (ftruncate(fd, first_bad) != 0)
                    ereport(WARNING,
                            (errcode_for_file_access(),
                             errmsg("pg_partdist: 无法截断 \"%s\" 到 %lld: %m",
                                    filepath, (long long) first_bad)));
                else
                {
                    if (ShardDurableSyncFd(fd) != 0)
                        ereport(WARNING,
                                (errcode_for_file_access(),
                                 errmsg("pg_partdist: 截断后 fsync 失败 \"%s\": %m",
                                        filepath)));
                    truncated = true;
                }
                CloseTransientFile(fd);
            }
        }
        else
        {
            /* > keep 之后还夹着 ≤ keep：只保留 ≤ keep 的记录重写本段 */
            char    tmppath[MAXPGPATH];
            int     in_fd;
            int     out_fd;
            bool    ok = true;

            snprintf(tmppath, MAXPGPATH, "%s.trunc.tmp", filepath);
            in_fd = OpenTransientFile(filepath, O_RDONLY | PG_BINARY);
            out_fd = OpenTransientFile(tmppath, O_WRONLY | O_CREAT | O_TRUNC | PG_BINARY);
            if (in_fd < 0 || out_fd < 0)
                ok = false;
            while (ok && (nb = read(in_fd, &rec, sizeof(PartWALRecord)))
                   == (ssize_t) sizeof(PartWALRecord))
            {
                char   *buf = NULL;

                if (rec.magic != PARTWAL_MAGIC)
                    break;
                if (rec.data_len > 0)
                {
                    buf = palloc(rec.data_len);
                    if (read(in_fd, buf, rec.data_len) != (ssize_t) rec.data_len)
                    {
                        pfree(buf);
                        ok = false;
                        break;
                    }
                }
                if (rec.partition_lsn <= keep_upto_plsn)
                {
                    if (write(out_fd, &rec, sizeof(rec)) != (ssize_t) sizeof(rec) ||
                        (rec.data_len > 0 &&
                         write(out_fd, buf, rec.data_len) != (ssize_t) rec.data_len))
                        ok = false;
                }
                if (buf != NULL)
                    pfree(buf);
            }
            if (ok && ShardDurableSyncFd(out_fd) != 0)
                ok = false;
            if (in_fd >= 0)
                CloseTransientFile(in_fd);
            if (out_fd >= 0)
                CloseTransientFile(out_fd);
            if (ok && ShardDurableRenameSameDirectory(tmppath, filepath) == 0)
                truncated = true;
            else
            {
                (void) unlink(tmppath);
                ereport(WARNING,
                        (errmsg("pg_partdist: 重写段文件 \"%s\"（剔除 plsn > %llu）失败",
                                filepath, (unsigned long long) keep_upto_plsn)));
            }
        }
    }

    if (truncated)
        WritePartWALCheckpoint(partition_id, relfilenode,
                               last_kept_lsn, keep_upto_plsn);

    return truncated;
}
