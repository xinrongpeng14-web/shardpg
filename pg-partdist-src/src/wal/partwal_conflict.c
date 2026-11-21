/* Durable intent and physical suffix handling for Raft conflict replacement.
 * All exported mutators are called while holding PartWALCtl->lock. The intent
 * remains pending across errors, SQL rollback, PREPARE and process restart;
 * it is not a SQL row and cannot be rolled back with the caller's transaction.
 */
#include "postgres.h"

#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "miscadmin.h"
#include "catalog/pg_operator_d.h"
#include "catalog/pg_type_d.h"
#include "port/pg_crc32c.h"
#include "storage/fd.h"
#include "storage/lock.h"
#include "storage/proc.h"
#include "storage/lwlock.h"
#include "utils/tuplesort.h"

#include "partwal_conflict.h"
#include "shard_storage_guard.h"
#include "partition_wal.h"
#include "partition_wal_header.h"
#include "partition_wal_writer.h"
#include "partwal_pristine.h"
#include "shard_replay.h"

#define CONFLICT_MAGIC UINT32_C(0x50435449) /* PCTI */
#define CONFLICT_VERSION UINT32_C(1)
#define CONFLICT_FILE "conflict_truncate.intent"
#define REPLAY_ATTEMPT_MAGIC UINT32_C(0x52504c49) /* RPLI */
#define REPLAY_ATTEMPT_VERSION UINT32_C(1)
#define COPY_CHUNK 65536

static int recovery_depth = 0;
static uint64 intent_tmp_seq = 0;
#ifdef SHARDPG_FAULT_TESTING
int shardpg_test_partwal_conflict_fault = 0;
#endif

typedef struct SegmentScan
{
    bool has_keep;
    bool has_drop;
    uint64 max_keep;
    uint64 max_any;
    XLogRecPtr max_keep_orig_lsn;
    uint64 max_orig_plsn;
} SegmentScan;

typedef struct ReplayAttemptMarker
{
    uint32 magic;
    uint32 version;
    Oid partition_id;
    uint32 reserved;
    uint64 start_plsn;
    uint64 target_plsn;
    uint32 checksum;
} ReplayAttemptMarker;

static bool read_replay_marker(Oid partition_id, ReplayAttemptMarker *out);
static void clear_replay_marker(Oid partition_id);

static void
conflict_storage_enter(Oid shard)
{
    if (!ShardStorageTryWriteLock(shard))
        ereport(ERROR,
                (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                 errmsg("shard %u storage is reserved by an in-flight creation", shard),
                 errhint("Release any Raft transition and retry the same request.")));
}

static int
conflict_strict_fsync(int fd)
{
    if (!enableFsync) { errno = EPERM; return -1; }
    if (pg_fsync(fd) != 0 || fsync(fd) != 0) return -1;
    if (!enableFsync) { errno = EPERM; return -1; }
    return 0;
}

static int
conflict_strict_fsync_dir(const char *path)
{
    int fd, rc, saved;
    if (!enableFsync) { errno = EPERM; return -1; }
    fd = open(path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) return -1;
    rc = fsync(fd);
    saved = errno;
    if (close(fd) != 0 && rc == 0) { rc = -1; saved = errno; }
    if (rc == 0 && !enableFsync) { rc = -1; saved = EPERM; }
    errno = saved;
    return rc;
}

/* The replay worker has no database connection (MyDatabaseId is InvalidOid).
 * ParWAL itself is keyed by the cluster-wide partition OID, so use a shared
 * lock namespace independent of the SQL backend's database.  field3 and
 * field4 distinguish this internal lock from normal user advisory keys.
 * Session ownership works in both the background worker and SQL backend;
 * unlike transaction ownership it survives a caught ERROR, so each caller
 * releases it explicitly in PG_FINALLY. */
static void
replay_locktag(Oid partition_id, LOCKTAG *tag)
{
    SET_LOCKTAG_ADVISORY(*tag, InvalidOid, partition_id,
                         UINT32_C(0x5057524c), 3); /* PWRL */
}

void
PartWALConflictReplayLock(Oid partition_id, bool exclusive)
{
    LOCKTAG tag;
    LOCKMODE mode = exclusive ? ExclusiveLock : ShareLock;
    bool held_before;

    if (!OidIsValid(partition_id))
        ereport(ERROR, (errmsg("partwal conflict: invalid partition lock identity")));

    replay_locktag(partition_id, &tag);
    held_before = LockHeldByMe(&tag, mode);
    PG_TRY();
    {
        (void) LockAcquire(&tag, mode, true, false);
    }
    PG_CATCH();
    {
        /* A timeout can fire after heavyweight lock grant but before the
         * caller enters its FINALLY. Never strand a session-scoped lock. */
        LockErrorCleanup();
        if (!held_before && LockHeldByMe(&tag, mode))
            (void) LockRelease(&tag, mode, true);
        PG_RE_THROW();
    }
    PG_END_TRY();
}

void
PartWALConflictReplayUnlock(Oid partition_id, bool exclusive)
{
    LOCKTAG tag;

    replay_locktag(partition_id, &tag);
    if (!LockRelease(&tag, exclusive ? ExclusiveLock : ShareLock, true))
        elog(ERROR, "partwal conflict: missing replay lock for partition %u",
             partition_id);
}

bool
PartWALConflictReplayTryShared(Oid partition_id)
{
    LOCKTAG tag;
    volatile LockAcquireResult result = LOCKACQUIRE_NOT_AVAIL;

    if (!OidIsValid(partition_id))
        ereport(ERROR, (errmsg("partwal conflict: invalid partition lock identity")));
    replay_locktag(partition_id, &tag);
    HOLD_INTERRUPTS();
    PG_TRY();
    {
        result = LockAcquire(&tag, ShareLock, true, true);
    }
    PG_FINALLY();
    {
        RESUME_INTERRUPTS();
    }
    PG_END_TRY();
    return result != LOCKACQUIRE_NOT_AVAIL;
}

bool
PartWALConflictReplayTryExclusive(Oid partition_id)
{
    LOCKTAG tag;
    volatile LockAcquireResult result = LOCKACQUIRE_NOT_AVAIL;

    if (!OidIsValid(partition_id))
        ereport(ERROR, (errmsg("partwal conflict: invalid partition lock identity")));
    replay_locktag(partition_id, &tag);
    HOLD_INTERRUPTS();
    PG_TRY();
    {
        result = LockAcquire(&tag, ExclusiveLock, true, true);
    }
    PG_FINALLY();
    {
        RESUME_INTERRUPTS();
    }
    PG_END_TRY();
    return result != LOCKACQUIRE_NOT_AVAIL;
}

/* Must be called with the exclusive per-partition lock and before any
 * physical suffix mutation.  The replay worker may have applied heap pages
 * ahead of its durable checkpoint before a caught ERROR, hence check both
 * the durable checkpoint and the live slot.  Missing is allowed for a new
 * learner; an existing but unreadable/corrupt checkpoint is not. */
static void
conflict_check_apply_boundary_unlocked(Oid partition_id, uint64 keep_plsn)
{
    ShardApplyCheckpoint checkpoint;
    ReplayAttemptMarker replay;
    char path[MAXPGPATH];
    int i;

    if (read_replay_marker(partition_id, &replay))
    {
        /* A crash may have happened after the final durable checkpoint but
         * before marker unlink.  Only that exact checkpoint boundary permits
         * clearing the conservative in-flight fence. */
        if (ReadApplyCheckpoint(partition_id, &checkpoint, NULL) &&
            checkpoint.durable_part_lsn >= replay.target_plsn)
            clear_replay_marker(partition_id);
        else
            ereport(ERROR,
                    (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                     errmsg("partwal conflict: partition %u has an unresolved durable replay attempt through %llu",
                            partition_id,
                            (unsigned long long) replay.target_plsn),
                     errhint("Complete a normal physical replay and durable apply checkpoint before truncating this partition.")));
    }

    if (ReplayCtl != NULL)
    {
        LWLockAcquire(ReplayCtl->lock, LW_SHARED);
        PG_TRY();
        {
            for (i = 0; i < REPLAY_MAX_SHARDS; i++)
            {
                const ReplayShardSlot *slot = &ReplayCtl->slots[i];

                if (slot->shard_oid == partition_id && slot->applied > keep_plsn)
                    ereport(ERROR,
                            (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                             errmsg("partwal conflict: partition %u has applied through %llu beyond retained prefix %llu",
                                    partition_id,
                                    (unsigned long long) slot->applied,
                                    (unsigned long long) keep_plsn)));
            }
        }
        PG_FINALLY();
        {
            LWLockRelease(ReplayCtl->lock);
        }
        PG_END_TRY();
    }

    snprintf(path, sizeof(path), "%s/%s/%u/%s", DataDir,
             PARTITION_WAL_DIR, partition_id, APPLY_CHECKPOINT_FILENAME);
    if (ReadApplyCheckpoint(partition_id, &checkpoint, NULL))
    {
        if (checkpoint.durable_part_lsn > keep_plsn)
            ereport(ERROR,
                    (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                     errmsg("partwal conflict: partition %u durable apply checkpoint %llu exceeds retained prefix %llu",
                            partition_id,
                            (unsigned long long) checkpoint.durable_part_lsn,
                            (unsigned long long) keep_plsn)));
    }
    else if (access(path, F_OK) == 0)
        ereport(ERROR,
                (errcode(ERRCODE_DATA_CORRUPTED),
                 errmsg("partwal conflict: partition %u has an invalid apply checkpoint",
                        partition_id)));
    else if (errno != ENOENT)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("partwal conflict: cannot inspect apply checkpoint \"%s\": %m",
                        path)));
}

void
PartWALConflictCheckApplyBoundary(Oid partition_id, uint64 keep_plsn)
{
    volatile bool released = false;
    conflict_storage_enter(partition_id);
    PG_TRY(); { conflict_check_apply_boundary_unlocked(partition_id, keep_plsn); }
    PG_FINALLY(); { released = ShardStorageReleaseWriteLock(partition_id); }
    PG_END_TRY();
    if (!released) elog(ERROR, "shard storage write lock was lost");
}

static void
conflict_paths(Oid partition_id, char *dir, char *path)
{
    snprintf(dir, MAXPGPATH, "%s/%s/%u", DataDir, PARTITION_WAL_DIR,
             partition_id);
    snprintf(path, MAXPGPATH, "%s/%s", dir, CONFLICT_FILE);
}

static void
replay_attempt_paths(Oid partition_id, char *dir, char *path)
{
    snprintf(dir, MAXPGPATH, "%s/%s/%u", DataDir, PARTITION_WAL_DIR,
             partition_id);
    snprintf(path, MAXPGPATH, "%s/%s", dir,
             PARTWAL_REPLAY_INFLIGHT_FILENAME);
}

static uint32
intent_checksum(const PartWALConflictIntent *intent)
{
    pg_crc32c crc;

    INIT_CRC32C(crc);
    COMP_CRC32C(crc, intent, offsetof(PartWALConflictIntent, checksum));
    FIN_CRC32C(crc);
    return (uint32) crc;
}

static void
read_exact_at(int fd, void *buf, size_t len, off_t offset, const char *path)
{
    char *out = (char *) buf;
    size_t done = 0;

    while (done < len)
    {
        ssize_t n = pg_pread(fd, out + done, len - done, offset + done);

        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("partwal conflict: cannot read complete file \"%s\": %m", path)));
        done += n;
    }
}

static void
write_exact(int fd, const void *buf, size_t len, const char *path)
{
    const char *in = (const char *) buf;
    size_t done = 0;

    while (done < len)
    {
        ssize_t n = write(fd, in + done, len - done);

        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("partwal conflict: cannot write \"%s\": %m", path)));
        done += n;
    }
}

static uint32
replay_marker_checksum(const ReplayAttemptMarker *marker)
{
    pg_crc32c crc;

    INIT_CRC32C(crc);
    COMP_CRC32C(crc, marker, offsetof(ReplayAttemptMarker, checksum));
    FIN_CRC32C(crc);
    return (uint32) crc;
}

static bool
read_replay_marker(Oid partition_id, ReplayAttemptMarker *out)
{
    char dir[MAXPGPATH], path[MAXPGPATH];
    ReplayAttemptMarker marker;
    struct stat st;
    volatile int fd;
    int flags = O_RDONLY | PG_BINARY;

    replay_attempt_paths(partition_id, dir, path);
#ifdef O_NOFOLLOW
    flags |= O_NOFOLLOW;
#endif
    fd = OpenTransientFile(path, flags);
    if (fd < 0)
    {
        if (errno == ENOENT)
            return false;
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("partwal conflict: cannot open replay attempt \"%s\": %m",
                        path)));
    }
    PG_TRY();
    {
        if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) ||
            st.st_size != sizeof(marker))
            ereport(ERROR,
                    (errcode(ERRCODE_DATA_CORRUPTED),
                     errmsg("partwal conflict: invalid replay attempt file for partition %u",
                            partition_id)));
        read_exact_at(fd, &marker, sizeof(marker), 0, path);
    }
    PG_FINALLY();
    {
        CloseTransientFile(fd);
    }
    PG_END_TRY();
    if (marker.magic != REPLAY_ATTEMPT_MAGIC ||
        marker.version != REPLAY_ATTEMPT_VERSION ||
        marker.partition_id != partition_id ||
        marker.start_plsn >= marker.target_plsn ||
        marker.checksum != replay_marker_checksum(&marker))
        ereport(ERROR,
                (errcode(ERRCODE_DATA_CORRUPTED),
                 errmsg("partwal conflict: replay attempt identity/checksum invalid for partition %u",
                        partition_id)));
    *out = marker;
    return true;
}

static void
write_replay_marker(const ReplayAttemptMarker *source)
{
    ReplayAttemptMarker marker = *source;
    char dir[MAXPGPATH], path[MAXPGPATH], tmp[MAXPGPATH];
    volatile int fd = -1;
    int attempt;

    replay_attempt_paths(marker.partition_id, dir, path);
    marker.magic = REPLAY_ATTEMPT_MAGIC;
    marker.version = REPLAY_ATTEMPT_VERSION;
    marker.checksum = replay_marker_checksum(&marker);
    for (attempt = 0; attempt < 1024; attempt++)
    {
        int n = snprintf(tmp, sizeof(tmp), "%s.tmp.%d.%llu", path, MyProcPid,
                         (unsigned long long) ++intent_tmp_seq);

        if (n < 0 || n >= sizeof(tmp))
            ereport(ERROR, (errmsg("partwal conflict: replay temp path too long")));
        fd = OpenTransientFile(tmp, O_CREAT | O_EXCL | O_WRONLY | PG_BINARY);
        if (fd >= 0)
            break;
        if (errno != EEXIST)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("partwal conflict: cannot create replay temp \"%s\": %m",
                            tmp)));
    }
    if (fd < 0)
        ereport(ERROR, (errmsg("partwal conflict: too many replay temp files")));
    PG_TRY();
    {
        write_exact(fd, &marker, sizeof(marker), tmp);
        if (conflict_strict_fsync(fd) != 0)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("partwal conflict: replay attempt fsync failed: %m")));
    }
    PG_FINALLY();
    {
        CloseTransientFile(fd);
    }
    PG_END_TRY();
    if (durable_rename(tmp, path, ERROR) != 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("partwal conflict: replay attempt rename failed: %m")));
}

static void
clear_replay_marker(Oid partition_id)
{
    char dir[MAXPGPATH], path[MAXPGPATH];

    replay_attempt_paths(partition_id, dir, path);
    if (unlink(path) != 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("partwal conflict: cannot clear replay attempt \"%s\": %m",
                        path)));
    if (conflict_strict_fsync_dir(dir) != 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("partwal conflict: replay directory fsync failed: %m")));
}

static void
replay_attempt_begin_unlocked(Oid partition_id, uint64 applied_plsn,
                          uint64 target_plsn)
{
    ReplayAttemptMarker marker;
    ReplayAttemptMarker previous;
    PartWALCheckpointFile checkpoint;

    if (target_plsn <= applied_plsn)
        ereport(ERROR, (errmsg("partwal conflict: invalid replay attempt boundary")));
    PartWALRequireExistingDirectory(partition_id);
    if (!ReadPartWALCheckpointDurable(partition_id, &checkpoint))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("partwal replay: historical checkpoint is missing for partition %u", partition_id),
                        errhint("Preserve the original replica and restore its exact history before retrying.")));
    memset(&marker, 0, sizeof(marker));
    marker.partition_id = partition_id;
    marker.start_plsn = applied_plsn;
    marker.target_plsn = target_plsn;
    if (read_replay_marker(partition_id, &previous))
    {
        if (previous.start_plsn < marker.start_plsn)
            marker.start_plsn = previous.start_plsn;
        if (previous.target_plsn > marker.target_plsn)
            marker.target_plsn = previous.target_plsn;
    }
    write_replay_marker(&marker);
}

void
PartWALReplayAttemptBegin(Oid partition_id, uint64 applied_plsn, uint64 target_plsn)
{
    volatile bool released = false;
    conflict_storage_enter(partition_id);
    PG_TRY(); { replay_attempt_begin_unlocked(partition_id, applied_plsn, target_plsn); }
    PG_FINALLY(); { released = ShardStorageReleaseWriteLock(partition_id); }
    PG_END_TRY();
    if (!released) elog(ERROR, "shard storage write lock was lost");
}

static void
replay_attempt_complete_unlocked(Oid partition_id, uint64 applied_plsn)
{
    ReplayAttemptMarker marker;
    ShardApplyCheckpoint checkpoint;

    if (!read_replay_marker(partition_id, &marker))
        ereport(ERROR,
                (errcode(ERRCODE_DATA_CORRUPTED),
                 errmsg("partwal conflict: replay attempt marker disappeared for partition %u",
                        partition_id)));
    if (!ReadApplyCheckpoint(partition_id, &checkpoint, NULL) ||
        checkpoint.durable_part_lsn < applied_plsn)
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("partwal conflict: replay checkpoint is behind applied cursor for partition %u",
                        partition_id)));
    if (checkpoint.durable_part_lsn >= marker.target_plsn)
        clear_replay_marker(partition_id);
}

void
PartWALReplayAttemptComplete(Oid partition_id, uint64 applied_plsn)
{
    volatile bool released = false;
    conflict_storage_enter(partition_id);
    PG_TRY(); { replay_attempt_complete_unlocked(partition_id, applied_plsn); }
    PG_FINALLY(); { released = ShardStorageReleaseWriteLock(partition_id); }
    PG_END_TRY();
    if (!released) elog(ERROR, "shard storage write lock was lost");
}

/* An external sort bounds backend memory even for a large physical stream.
 * Segment filenames follow original WAL locations rather than partition
 * LSN, so a sequential file walk cannot prove uniqueness or absence of
 * holes.  This scans every physical record; the caller must hold the
 * per-partition replay lock and PartWALCtl lock to keep segment names stable.
 * RDL snapshot/compaction coverage for a prefix beginning after PLSN 1 is
 * not yet supported, and therefore this verifier deliberately rejects it. */
PartWALPrefixInventory
PartWALConflictVerifyPrefix(Oid partition_id, uint64 keep_plsn)
{
    PartWALPrefixInventory inventory = {0, 0};
    PartWALSegName *segments;
    Tuplesortstate *sort;
    char dir[MAXPGPATH], intent_path[MAXPGPATH];
    int nsegments;
    int i;
    uint64 expected = 1;

    if (!OidIsValid(partition_id) || keep_plsn > PG_INT64_MAX)
        ereport(ERROR, (errmsg("partwal conflict: invalid prefix inventory boundary")));
    conflict_paths(partition_id, dir, intent_path);
    segments = PartWALListSegmentsStrict(partition_id, &nsegments);
    sort = tuplesort_begin_datum(INT8OID, Int8LessOperator, InvalidOid,
                                 false, work_mem, NULL, TUPLESORT_NONE);
    PG_TRY();
    {
        for (i = 0; i < nsegments; i++)
        {
            char path[MAXPGPATH];
            struct stat st, named;
            off_t off = 0;
            volatile int fd = -1;
            int flags = O_RDONLY | PG_BINARY;

            snprintf(path, sizeof(path), "%s/%s", dir, segments[i]);
#ifdef O_NOFOLLOW
            flags |= O_NOFOLLOW;
#endif
            fd = OpenTransientFile(path, flags);
            if (fd < 0)
                ereport(ERROR,
                        (errcode_for_file_access(),
                         errmsg("partwal conflict: cannot inspect physical segment \"%s\": %m",
                                path)));
            PG_TRY();
            {
                if (fstat(fd, &st) != 0 || lstat(path, &named) != 0 ||
                    !S_ISREG(st.st_mode) || !S_ISREG(named.st_mode) ||
                    st.st_nlink != 1 || named.st_nlink != 1 ||
                    st.st_dev != named.st_dev || st.st_ino != named.st_ino)
                    ereport(ERROR,
                            (errcode(ERRCODE_DATA_CORRUPTED),
                             errmsg("partwal conflict: invalid physical segment \"%s\"",
                                    path)));
                while (off < st.st_size)
                {
                    PartWALRecord rec;
                    uint64 size;

                    if (st.st_size - off < sizeof(rec))
                        ereport(ERROR,
                                (errcode(ERRCODE_DATA_CORRUPTED),
                                 errmsg("partwal conflict: short physical segment header in \"%s\"",
                                        path)));
                    read_exact_at(fd, &rec, sizeof(rec), off, path);
                    size = (uint64) sizeof(rec) + rec.data_len;
                    if (rec.magic != PARTWAL_MAGIC ||
                        rec.partition_id != partition_id ||
                        rec.partition_lsn == 0 ||
                        rec.partition_lsn > PG_INT64_MAX ||
                        rec.version < PARTWAL_RECORD_VERSION_1 ||
                        rec.version > PARTWAL_RECORD_VERSION_3 ||
                        size > (uint64) (st.st_size - off))
                        ereport(ERROR,
                                (errcode(ERRCODE_DATA_CORRUPTED),
                                 errmsg("partwal conflict: invalid physical record at offset %lld in \"%s\"",
                                        (long long) off, path)));
                    if (rec.partition_lsn > inventory.physical_max_plsn)
                        inventory.physical_max_plsn = rec.partition_lsn;
                    if (rec.partition_lsn <= keep_plsn)
                        tuplesort_putdatum(sort,
                                           Int64GetDatum((int64) rec.partition_lsn),
                                           false);
                    off += (off_t) size;
                    CHECK_FOR_INTERRUPTS();
                }
            }
            PG_FINALLY();
            {
                if (fd >= 0)
                    CloseTransientFile(fd);
            }
            PG_END_TRY();
        }
        tuplesort_performsort(sort);
        for (;;)
        {
            Datum datum;
            bool isnull;
            uint64 plsn;

            if (!tuplesort_getdatum(sort, true, false, &datum, &isnull, NULL))
                break;
            if (isnull)
                ereport(ERROR, (errmsg("partwal conflict: null physical PLSN")));
            plsn = (uint64) DatumGetInt64(datum);
            if (plsn != expected)
                ereport(ERROR,
                        (errcode(ERRCODE_DATA_CORRUPTED),
                         errmsg("partwal conflict: physical prefix expected PLSN %llu, found %llu",
                                (unsigned long long) expected,
                                (unsigned long long) plsn),
                         errhint("A duplicate, hole, or orphan physical record cannot be used as a Raft prefix.")));
            inventory.prefix_count++;
            expected++;
        }
        if (inventory.prefix_count != keep_plsn)
            ereport(ERROR,
                    (errcode(ERRCODE_DATA_CORRUPTED),
                     errmsg("partwal conflict: physical prefix contains %llu records, expected %llu",
                            (unsigned long long) inventory.prefix_count,
                            (unsigned long long) keep_plsn)));
    }
    PG_FINALLY();
    {
        tuplesort_end(sort);
        if (segments != NULL)
            pfree(segments);
    }
    PG_END_TRY();
    return inventory;
}

bool
PartWALConflictRead(Oid partition_id, PartWALConflictIntent *out)
{
    char dir[MAXPGPATH], path[MAXPGPATH];
    struct stat st;
    PartWALConflictIntent intent;
    volatile int fd;
    int flags = O_RDONLY | PG_BINARY;

    conflict_paths(partition_id, dir, path);
#ifdef O_NOFOLLOW
    flags |= O_NOFOLLOW;
#endif
    fd = OpenTransientFile(path, flags);
    if (fd < 0)
    {
        if (errno == ENOENT)
            return false;
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("partwal conflict: cannot open intent \"%s\": %m", path)));
    }
    PG_TRY();
    {
        if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) ||
            st.st_size != sizeof(intent))
            ereport(ERROR,
                    (errcode(ERRCODE_DATA_CORRUPTED),
                     errmsg("partwal conflict: invalid intent size or type for partition %u",
                            partition_id)));
        read_exact_at(fd, &intent, sizeof(intent), 0, path);
    }
    PG_FINALLY();
    {
        CloseTransientFile(fd);
    }
    PG_END_TRY();
    if (intent.magic != CONFLICT_MAGIC || intent.version != CONFLICT_VERSION ||
        intent.partition_id != partition_id ||
        (intent.state != PARTWAL_CONFLICT_PENDING &&
         intent.state != PARTWAL_CONFLICT_RESOLVED) ||
        intent.group_id == 0 || intent.conflict_index == 0 ||
        intent.old_term == 0 || intent.replacement_term == 0 ||
        intent.replacement_term == intent.old_term ||
        intent.checksum != intent_checksum(&intent))
        ereport(ERROR,
                (errcode(ERRCODE_DATA_CORRUPTED),
                 errmsg("partwal conflict: intent identity/checksum is invalid for partition %u",
                        partition_id),
                 errhint("Do not delete the intent; reconcile local RDL and ParWAL before recovery.")));
    if (out != NULL)
        *out = intent;
    return true;
}

/* A visible rename is not durable evidence until both inode and directory
 * have been synchronized. The caller holds the conflict lock throughout. */
bool
PartWALConflictReadDurable(Oid partition_id, PartWALConflictIntent *out)
{
    char dir[MAXPGPATH], path[MAXPGPATH];
    struct stat opened_dir, named_dir, opened_file, named_file;
    volatile int dirfd = -1, fd = -1;
    bool present = false;

    if (!enableFsync)
        ereport(ERROR, (errmsg("partwal conflict: durable intent requires fsync=on")));
    conflict_paths(partition_id, dir, path);
    PG_TRY();
    {
        dirfd = open(dir, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
        if (dirfd < 0 || fstat(dirfd, &opened_dir) != 0 ||
            !S_ISDIR(opened_dir.st_mode))
            ereport(ERROR, (errcode_for_file_access(),
                            errmsg("partwal conflict: cannot open intent directory \"%s\": %m", dir)));
        fd = openat(dirfd, CONFLICT_FILE, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
        if (fd < 0 && errno != ENOENT)
            ereport(ERROR, (errcode_for_file_access(),
                            errmsg("partwal conflict: cannot open intent \"%s\": %m", path)));
        if (fd >= 0)
        {
            if (fstat(fd, &opened_file) != 0 || !S_ISREG(opened_file.st_mode) ||
                fstatat(dirfd, CONFLICT_FILE, &named_file, AT_SYMLINK_NOFOLLOW) != 0 ||
                opened_file.st_dev != named_file.st_dev || opened_file.st_ino != named_file.st_ino)
                ereport(ERROR, (errmsg("partwal conflict: intent file identity changed")));
            present = PartWALConflictRead(partition_id, out);
            if (!present || conflict_strict_fsync(fd) != 0)
                ereport(ERROR, (errcode_for_file_access(),
                                errmsg("partwal conflict: intent file sync failed or identity changed: %m")));
        }
        if (fsync(dirfd) != 0)
            ereport(ERROR, (errcode_for_file_access(),
                            errmsg("partwal conflict: intent directory sync failed: %m")));
        if (!enableFsync)
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("partwal conflict: fsync was disabled during intent validation")));
        if (lstat(dir, &named_dir) != 0 || !S_ISDIR(named_dir.st_mode) ||
            named_dir.st_dev != opened_dir.st_dev || named_dir.st_ino != opened_dir.st_ino)
            ereport(ERROR, (errmsg("partwal conflict: intent directory identity changed")));
        if (present)
        {
            if (fstatat(dirfd, CONFLICT_FILE, &named_file, AT_SYMLINK_NOFOLLOW) != 0 ||
                opened_file.st_dev != named_file.st_dev || opened_file.st_ino != named_file.st_ino)
                ereport(ERROR, (errmsg("partwal conflict: intent file identity changed after sync")));
        }
        else if (fstatat(dirfd, CONFLICT_FILE, &named_file, AT_SYMLINK_NOFOLLOW) == 0 ||
                 errno != ENOENT)
            ereport(ERROR, (errmsg("partwal conflict: intent absence changed during sync")));
    }
    PG_FINALLY();
    {
        if (fd >= 0) (void) close(fd);
        if (dirfd >= 0) (void) close(dirfd);
    }
    PG_END_TRY();
    return present;
}

static void
write_intent(const PartWALConflictIntent *input)
{
    PartWALConflictIntent intent = *input;
    char dir[MAXPGPATH], path[MAXPGPATH], tmp[MAXPGPATH];
    volatile int fd = -1;
    int attempt;

    conflict_paths(intent.partition_id, dir, path);
    intent.magic = CONFLICT_MAGIC;
    intent.version = CONFLICT_VERSION;
    intent.checksum = intent_checksum(&intent);
    for (attempt = 0; attempt < 1024; attempt++)
    {
        int n = snprintf(tmp, sizeof(tmp), "%s.tmp.%d.%llu", path, MyProcPid,
                         (unsigned long long) ++intent_tmp_seq);

        if (n < 0 || n >= sizeof(tmp))
            ereport(ERROR, (errmsg("partwal conflict: intent temp path too long")));
        fd = open(tmp, O_CREAT | O_EXCL | O_WRONLY | PG_BINARY, 0600);
        if (fd >= 0)
            break;
        if (errno != EEXIST)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("partwal conflict: cannot create intent temp \"%s\": %m", tmp)));
    }
    if (fd < 0)
        ereport(ERROR, (errmsg("partwal conflict: too many stale intent temp files")));
    PG_TRY();
    {
        int rc;

        write_exact(fd, &intent, sizeof(intent), tmp);
        if (conflict_strict_fsync(fd) != 0)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("partwal conflict: intent file fsync failed: %m")));
        rc = close(fd);
        fd = -1;
        if (rc != 0)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("partwal conflict: intent close failed: %m")));
    }
    PG_FINALLY();
    {
        if (fd >= 0)
            (void) close(fd);
    }
    PG_END_TRY();
    if (rename(tmp, path) != 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("partwal conflict: intent rename failed: %m")));
    if (conflict_strict_fsync_dir(dir) != 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("partwal conflict: intent directory fsync failed: %m")));
}

void
PartWALConflictEnsureAppendAllowed(Oid partition_id)
{
    PartWALConflictIntent intent;

    if (recovery_depth > 0)
        return;
    if (PartWALConflictRead(partition_id, &intent) &&
        intent.state == PARTWAL_CONFLICT_PENDING)
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("partwal conflict: partition %u has a pending durable truncation intent",
                        partition_id),
                 errhint("Reconcile the authoritative Raft durable log and exact ParWAL bytes, then resolve the intent.")));
}

void
PartWALConflictRecoveryBegin(void)
{
    recovery_depth++;
}

void
PartWALConflictRecoveryEnd(void)
{
    if (recovery_depth <= 0)
        elog(ERROR, "partwal conflict: unmatched recovery scope");
    recovery_depth--;
}

static SegmentScan
scan_segment(const char *path, Oid partition_id, uint64 keep_plsn, int copy_fd,
             const char *copy_path)
{
    SegmentScan scan;
    struct stat st, named;
    off_t off = 0;
    volatile int fd;
    int flags = O_RDONLY | PG_BINARY;

    memset(&scan, 0, sizeof(scan));
#ifdef O_NOFOLLOW
    flags |= O_NOFOLLOW;
#endif
    fd = open(path, flags, 0);
    if (fd < 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("partwal conflict: cannot open segment \"%s\": %m", path)));
    PG_TRY();
    {
    if (fstat(fd, &st) != 0 || lstat(path, &named) != 0 ||
        !S_ISREG(st.st_mode) || !S_ISREG(named.st_mode) ||
        st.st_nlink != 1 || named.st_nlink != 1 ||
        st.st_dev != named.st_dev || st.st_ino != named.st_ino)
        ereport(ERROR,
                (errcode(ERRCODE_DATA_CORRUPTED),
                 errmsg("partwal conflict: invalid segment type \"%s\"", path)));
    while (off < st.st_size)
    {
        PartWALRecord rec;
        uint64 size;

        if (st.st_size - off < sizeof(rec))
            ereport(ERROR,
                    (errcode(ERRCODE_DATA_CORRUPTED),
                     errmsg("partwal conflict: short segment header in \"%s\"", path)));
        read_exact_at(fd, &rec, sizeof(rec), off, path);
        size = (uint64) sizeof(rec) + rec.data_len;
        if (rec.magic != PARTWAL_MAGIC || rec.partition_id != partition_id ||
            rec.partition_lsn == 0 ||
            rec.version < PARTWAL_RECORD_VERSION_1 ||
            rec.version > PARTWAL_RECORD_VERSION_3 ||
            size > (uint64) (st.st_size - off))
            ereport(ERROR,
                    (errcode(ERRCODE_DATA_CORRUPTED),
                     errmsg("partwal conflict: corrupt record at %lld in \"%s\"",
                            (long long) off, path)));
        if (rec.partition_lsn > scan.max_any)
            scan.max_any = rec.partition_lsn;
        if (rec.partition_lsn <= keep_plsn)
        {
            scan.has_keep = true;
            if (rec.partition_lsn > scan.max_keep)
                scan.max_keep = rec.partition_lsn;
            if (rec.orig_lsn != InvalidXLogRecPtr &&
                rec.partition_lsn >= scan.max_orig_plsn)
            {
                scan.max_orig_plsn = rec.partition_lsn;
                scan.max_keep_orig_lsn = rec.orig_lsn;
            }
            if (copy_fd >= 0)
            {
                char buffer[COPY_CHUNK];
                uint64 copied = 0;

                while (copied < size)
                {
                    size_t amount = (size_t) Min((uint64) sizeof(buffer),
                                                 size - copied);

                    read_exact_at(fd, buffer, amount, off + copied, path);
                    write_exact(copy_fd, buffer, amount, copy_path);
                    copied += amount;
                }
            }
        }
        else
            scan.has_drop = true;
        off += (off_t) size;
        CHECK_FOR_INTERRUPTS();
    }
    /* The checkpoint is allowed to name these bytes only after this sync. */
    if (conflict_strict_fsync(fd) != 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("partwal conflict: segment fsync failed for \"%s\": %m", path)));
    }
    PG_FINALLY();
    {
        (void) close(fd);
    }
    PG_END_TRY();
    return scan;
}

static SegmentScan
scan_all_segments(Oid partition_id, uint64 keep_plsn)
{
    SegmentScan all;
    char dir[MAXPGPATH], path[MAXPGPATH];
    PartWALSegName *segments;
    int nsegments;
    int i;

    memset(&all, 0, sizeof(all));
    conflict_paths(partition_id, dir, path);
    segments = PartWALListSegmentsStrict(partition_id, &nsegments);
    for (i = 0; i < nsegments; i++)
    {
        SegmentScan one;
        char segment_path[MAXPGPATH];

        snprintf(segment_path, sizeof(segment_path), "%s/%s", dir, segments[i]);
        one = scan_segment(segment_path, partition_id, keep_plsn, -1, NULL);
        all.has_keep |= one.has_keep;
        all.has_drop |= one.has_drop;
        if (one.max_keep > all.max_keep)
            all.max_keep = one.max_keep;
        if (one.max_any > all.max_any)
            all.max_any = one.max_any;
        if (one.max_orig_plsn >= all.max_orig_plsn &&
            one.max_keep_orig_lsn != InvalidXLogRecPtr)
        {
            all.max_orig_plsn = one.max_orig_plsn;
            all.max_keep_orig_lsn = one.max_keep_orig_lsn;
        }
    }
    if (segments != NULL)
        pfree(segments);
    if (conflict_strict_fsync_dir(dir) != 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("partwal conflict: segment directory fsync failed: %m")));
    return all;
}

static void
trim_physical_suffix(Oid partition_id, uint64 keep_plsn)
{
    char dir[MAXPGPATH], path[MAXPGPATH];
    PartWALSegName *segments;
    int nsegments;
    int i;

    conflict_paths(partition_id, dir, path);
    segments = PartWALListSegmentsStrict(partition_id, &nsegments);
    for (i = 0; i < nsegments; i++)
    {
        SegmentScan one;
        char segment_path[MAXPGPATH];

        snprintf(segment_path, sizeof(segment_path), "%s/%s", dir, segments[i]);
        one = scan_segment(segment_path, partition_id, keep_plsn, -1, NULL);
        if (!one.has_drop)
            continue;
        if (!one.has_keep)
        {
            if (unlink(segment_path) != 0)
                ereport(ERROR,
                        (errcode_for_file_access(),
                         errmsg("partwal conflict: cannot remove suffix segment \"%s\": %m",
                                segment_path)));
        }
        else
        {
            char temp[MAXPGPATH];
            volatile int out_fd = -1;
            int attempt;

            for (attempt = 0; attempt < 1024; attempt++)
            {
                int n = snprintf(temp, sizeof(temp), "%s.conflict.tmp.%d.%llu",
                                 segment_path, MyProcPid,
                                 (unsigned long long) ++intent_tmp_seq);

                if (n < 0 || n >= sizeof(temp))
                    ereport(ERROR, (errmsg("partwal conflict: segment temp path too long")));
                out_fd = open(temp, O_CREAT | O_EXCL | O_WRONLY | PG_BINARY, 0600);
                if (out_fd >= 0)
                    break;
                if (errno != EEXIST)
                    ereport(ERROR,
                            (errcode_for_file_access(),
                             errmsg("partwal conflict: cannot create segment temp \"%s\": %m",
                                    temp)));
            }
            if (out_fd < 0)
                ereport(ERROR,
                        (errmsg("partwal conflict: too many stale segment temp files")));
            PG_TRY();
            {
                int rc;

                (void) scan_segment(segment_path, partition_id, keep_plsn,
                                    out_fd, temp);
                if (conflict_strict_fsync(out_fd) != 0)
                    ereport(ERROR,
                            (errcode_for_file_access(),
                             errmsg("partwal conflict: segment temp fsync failed: %m")));
                rc = close(out_fd);
                out_fd = -1;
                if (rc != 0)
                    ereport(ERROR,
                            (errcode_for_file_access(),
                             errmsg("partwal conflict: segment temp close failed: %m")));
            }
            PG_FINALLY();
            {
                if (out_fd >= 0)
                    (void) close(out_fd);
            }
            PG_END_TRY();
            if (rename(temp, segment_path) != 0)
                ereport(ERROR,
                        (errcode_for_file_access(),
                         errmsg("partwal conflict: segment replacement rename failed: %m")));
        }
        /* A crash after any individual mutation leaves the durable intent;
         * repeat stage can finish from whichever complete segment names won. */
        if (conflict_strict_fsync_dir(dir) != 0)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("partwal conflict: segment directory fsync failed: %m")));
#ifdef SHARDPG_FAULT_TESTING
        if (shardpg_test_partwal_conflict_fault == 3)
            ereport(ERROR,
                    (errmsg("partwal conflict: simulated failure after first physical suffix mutation")));
#endif
    }
    if (segments != NULL)
        pfree(segments);
}

static bool
same_request(const PartWALConflictIntent *a, const PartWALConflictIntent *b)
{
    return a->partition_id == b->partition_id &&
           a->group_id == b->group_id &&
           a->conflict_index == b->conflict_index &&
           a->keep_plsn == b->keep_plsn &&
           a->old_term == b->old_term &&
           a->replacement_term == b->replacement_term;
}

static void
conflict_stage_unlocked(Oid partition_id, uint64 group_id,
                     uint64 conflict_index, uint64 keep_plsn,
                     uint64 old_term, uint64 replacement_term,
                     PartWALConflictIntent *out)
{
    PartWALConflictIntent intent;
    PartWALConflictIntent previous;
    PartWALCheckpointFile chk;
    SegmentScan scan;
    bool existed;

    if (!OidIsValid(partition_id) || group_id == 0 || conflict_index == 0 ||
        old_term == 0 || replacement_term == 0 || replacement_term == old_term)
        ereport(ERROR, (errmsg("partwal conflict: invalid stage identity")));
    memset(&intent, 0, sizeof(intent));
    intent.partition_id = partition_id;
    intent.group_id = group_id;
    intent.conflict_index = conflict_index;
    intent.keep_plsn = keep_plsn;
    intent.old_term = old_term;
    intent.replacement_term = replacement_term;
    intent.state = PARTWAL_CONFLICT_PENDING;

    PartWALRequireExistingDirectory(partition_id);
    if (!ReadPartWALCheckpointDurable(partition_id, &chk))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("partwal conflict: historical checkpoint is missing for partition %u", partition_id),
                        errhint("Preserve the original history and recover the exact replica before retrying.")));
    PartWALDeferSyncPartition(partition_id);
    if (!ReadPartWALCheckpointDurable(partition_id, &chk))
        elog(ERROR, "partwal checkpoint disappeared during conflict synchronization");
    /* A max cursor alone can hide an extra/duplicate physical record below
     * keep. Replay would still read it even though RDL has no descriptor.
     * Until compacted prefix proof exists, require the complete 1..keep
     * physical sequence before making the truncation intent durable. */
    (void) PartWALConflictVerifyPrefix(partition_id, keep_plsn);
    existed = PartWALConflictRead(partition_id, &previous);
    if (existed && !same_request(&intent, &previous) &&
        previous.state == PARTWAL_CONFLICT_PENDING)
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("partwal conflict: another truncation is pending for partition %u",
                        partition_id)));
    if (existed && same_request(&intent, &previous) &&
        previous.state == PARTWAL_CONFLICT_RESOLVED &&
        previous.resolution == PARTWAL_CONFLICT_COMMIT_NEW)
    {
        *out = previous;
        return;
    }
    /* A prior restore_old reconciled the original RDL suffix. The same
     * leader conflict can arrive again, and must establish a new pending
     * intent and trim that old physical suffix again. */
    if (!existed || previous.state == PARTWAL_CONFLICT_RESOLVED)
        write_intent(&intent);
#ifdef SHARDPG_FAULT_TESTING
    if (shardpg_test_partwal_conflict_fault == 1)
        ereport(ERROR,
                (errmsg("partwal conflict: simulated failure after durable intent")));
#endif

    /* Every retained segment byte and its directory entry must be durable
     * before the checkpoint is lowered to advertise the retained prefix. */
    scan = scan_all_segments(partition_id, keep_plsn);
    if (scan.max_keep != keep_plsn)
        ereport(ERROR,
                (errcode(ERRCODE_DATA_CORRUPTED),
                 errmsg("partwal conflict: retained physical prefix stops at %llu, expected %llu",
                        (unsigned long long) scan.max_keep,
                        (unsigned long long) keep_plsn)));
    if (!ReadPartWALCheckpointDurable(partition_id, &chk))
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("partwal conflict: historical checkpoint is missing for partition %u",
                        partition_id),
                 errhint("Preserve the original history and recover the exact replica before retrying.")));
    WritePartWALCheckpoint(partition_id,
                           chk.relfilenode,
                           scan.max_keep_orig_lsn, keep_plsn);
#ifdef SHARDPG_FAULT_TESTING
    if (shardpg_test_partwal_conflict_fault == 2)
        ereport(ERROR,
                (errmsg("partwal conflict: simulated failure after durable cutoff checkpoint")));
#endif
    trim_physical_suffix(partition_id, keep_plsn);
    scan = scan_all_segments(partition_id, keep_plsn);
    if (scan.max_any != keep_plsn || scan.has_drop)
        ereport(ERROR,
                (errcode(ERRCODE_DATA_CORRUPTED),
                 errmsg("partwal conflict: physical suffix did not truncate to %llu",
                        (unsigned long long) keep_plsn)));
#ifdef SHARDPG_FAULT_TESTING
    if (shardpg_test_partwal_conflict_fault == 4)
        ereport(ERROR,
                (errmsg("partwal conflict: simulated failure after durable physical suffix trim")));
#endif
    if (!PartWALConflictRead(partition_id, out))
        ereport(ERROR, (errmsg("partwal conflict: durable intent disappeared")));
}

void
PartWALConflictStage(Oid partition_id, uint64 group_id, uint64 conflict_index,
                     uint64 keep_plsn, uint64 old_term, uint64 replacement_term,
                     PartWALConflictIntent *out)
{
    volatile bool released = false;
    conflict_storage_enter(partition_id);
    PG_TRY();
    { conflict_stage_unlocked(partition_id, group_id, conflict_index, keep_plsn,
                              old_term, replacement_term, out); }
    PG_FINALLY(); { released = ShardStorageReleaseWriteLock(partition_id); }
    PG_END_TRY();
    if (!released) elog(ERROR, "shard storage write lock was lost");
}

static void
conflict_resolve_unlocked(Oid partition_id, uint64 group_id,
                       uint64 conflict_index,
                       uint64 old_term, uint64 replacement_term,
                       uint32 resolution, uint64 expected_final_plsn,
                       PartWALConflictIntent *out)
{
    PartWALConflictIntent expected;
    PartWALConflictIntent current;
    PartWALCheckpointFile chk;
    SegmentScan scan;

    if (resolution != PARTWAL_CONFLICT_RESTORE_OLD &&
        resolution != PARTWAL_CONFLICT_COMMIT_NEW)
        ereport(ERROR, (errmsg("partwal conflict: invalid resolution")));
    memset(&expected, 0, sizeof(expected));
    expected.partition_id = partition_id;
    expected.group_id = group_id;
    expected.conflict_index = conflict_index;
    expected.old_term = old_term;
    expected.replacement_term = replacement_term;
    if (!PartWALConflictRead(partition_id, &current))
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("partwal conflict: no durable intent for partition %u",
                        partition_id)));
    expected.keep_plsn = current.keep_plsn;
    if (!same_request(&current, &expected))
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("partwal conflict: no matching durable intent for partition %u",
                        partition_id)));
    if (current.state == PARTWAL_CONFLICT_RESOLVED)
    {
        if (current.resolution != resolution ||
            current.final_plsn != expected_final_plsn)
            ereport(ERROR,
                    (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                     errmsg("partwal conflict: completed resolution parameters differ")));
        *out = current;
        return;
    }
    if (expected_final_plsn < current.keep_plsn ||
        (resolution == PARTWAL_CONFLICT_RESTORE_OLD &&
         expected_final_plsn == current.keep_plsn))
        ereport(ERROR, (errmsg("partwal conflict: invalid final ParWAL position")));
    if (!ReadPartWALCheckpoint(partition_id, &chk) ||
        chk.last_part_lsn != expected_final_plsn)
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("partwal conflict: durable checkpoint does not match authoritative RDL position %llu",
                        (unsigned long long) expected_final_plsn)));
    (void) PartWALConflictVerifyPrefix(partition_id, expected_final_plsn);
    scan = scan_all_segments(partition_id, expected_final_plsn);
    if (scan.max_any != expected_final_plsn || scan.has_drop)
        ereport(ERROR,
                (errcode(ERRCODE_DATA_CORRUPTED),
                 errmsg("partwal conflict: physical suffix differs from expected final position")));
    /* The caller must first compare EVERY authoritative RDL record's exact
     * bytes using partwal_verify_and_sync_record; a matching cursor alone is
     * insufficient proof. The intent is merely the local mutation fence. */
    current.state = PARTWAL_CONFLICT_RESOLVED;
    current.resolution = resolution;
    current.final_plsn = expected_final_plsn;
    write_intent(&current);
    if (!PartWALConflictRead(partition_id, out))
        ereport(ERROR, (errmsg("partwal conflict: resolved intent disappeared")));
}

void
PartWALConflictResolve(Oid partition_id, uint64 group_id, uint64 conflict_index,
                       uint64 old_term, uint64 replacement_term, uint32 resolution,
                       uint64 expected_final_plsn, PartWALConflictIntent *out)
{
    volatile bool released = false;
    conflict_storage_enter(partition_id);
    PG_TRY();
    { conflict_resolve_unlocked(partition_id, group_id, conflict_index, old_term,
                                replacement_term, resolution, expected_final_plsn, out); }
    PG_FINALLY(); { released = ShardStorageReleaseWriteLock(partition_id); }
    PG_END_TRY();
    if (!released) elog(ERROR, "shard storage write lock was lost");
}
