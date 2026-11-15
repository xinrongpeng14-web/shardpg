/*
 * replay_checkpoint.c
 *
 * apply checkpoint 单文件原子读写（FRD §8.4）。
 * pg_parwal/<shard>/apply_checkpoint，与 leader 侧 demux checkpoint 分开。
 * tmp + fsync + rename + 目录 fsync；头部 CRC32C（crc 字段置 0 计算）。
 */
#include "postgres.h"

#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "shard_replay.h"
#include "partition_wal.h"
#include "shard_storage_guard.h"

#include "miscadmin.h"
#include "storage/fd.h"

/* A concurrent configuration reload must not turn a proof-bearing sync
 * into PostgreSQL's fsync=off no-op. Force an OS sync as well. */
static int
ApplyCheckpointStrictFsync(int fd)
{
    if (!enableFsync) { errno = EPERM; return -1; }
    if (pg_fsync(fd) != 0 || fsync(fd) != 0) return -1;
    if (!enableFsync) { errno = EPERM; return -1; }
    return 0;
}

static void
ApplyCheckpointPath(Oid shard_oid, char *path, char *tmp)
{
    snprintf(path, MAXPGPATH, "%s/%s/%u/%s",
             DataDir, PARTITION_WAL_DIR, shard_oid,
             APPLY_CHECKPOINT_FILENAME);
    if (tmp != NULL)
        snprintf(tmp, MAXPGPATH, "%s.tmp", path);
}

/*
 * CRC 覆盖「头（crc 字段置 0）+ 全部 xid_map 条目」。
 *
 * nxidmap == 0 时结果与旧的"只算头"逐字节相同 —— R1 时代写下的 checkpoint
 * 因此继续通过校验，升级到 R2 不会把已有 follower 打回从头重放。
 */
static uint32
ApplyCheckpointCrc(const ShardApplyCheckpoint *chk, const XidMapEntry *ents)
{
    ShardApplyCheckpoint copy = *chk;
    pg_crc32c            crc;

    copy.crc = 0;
    INIT_CRC32C(crc);
    COMP_CRC32C(crc, (const char *) &copy, sizeof(copy));
    if (chk->nxidmap > 0 && ents != NULL)
        COMP_CRC32C(crc, (const char *) ents,
                    (size_t) chk->nxidmap * sizeof(XidMapEntry));
    FIN_CRC32C(crc);
    return (uint32) crc;
}

/* A readable rename is not yet a durable checkpoint.  This also completes
 * the rename of an older writer which did not check directory-sync errors.
 * Pages, transaction outcomes and allocator certificates must already have
 * been synced by ShardReplayDoCheckpoint before the file is published. */
static void
ApplyCheckpointSyncDirectory(Oid shard_oid)
{
    char dirpath[MAXPGPATH];
    int fd, save_errno;

    snprintf(dirpath, sizeof(dirpath), "%s/%s/%u",
             DataDir, PARTITION_WAL_DIR, shard_oid);
    fd = OpenTransientFile(dirpath, O_RDONLY | O_DIRECTORY | PG_BINARY);
    if (fd < 0)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("cannot open replay checkpoint directory \"%s\": %m", dirpath)));
    if (ApplyCheckpointStrictFsync(fd) != 0)
    {
        save_errno = errno;
        CloseTransientFile(fd);
        errno = save_errno;
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("cannot sync replay checkpoint directory \"%s\": %m", dirpath)));
    }
    if (CloseTransientFile(fd) != 0)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("cannot close replay checkpoint directory \"%s\": %m", dirpath)));
}

static bool
ApplyCheckpointReadAll(int fd, void *buffer, size_t length)
{
    char *pos = buffer;
    while (length > 0)
    {
        ssize_t n = read(fd, pos, length);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            return false;
        pos += n;
        length -= n;
    }
    return true;
}

bool
ReadApplyCheckpoint(Oid shard_oid, ShardApplyCheckpoint *out,
                    XidMapEntry **entries)
{
    char         path[MAXPGPATH];
    int          fd;
    struct stat st;
    XidMapEntry *ents = NULL;
    size_t       entbytes;

    if (entries != NULL)
        *entries = NULL;

    ApplyCheckpointPath(shard_oid, path, NULL);

    fd = OpenTransientFile(path, O_RDONLY | O_NOFOLLOW | PG_BINARY);
    if (fd < 0)
    {
        if (errno == ENOENT)
            return false;
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("cannot open replay checkpoint \"%s\": %m", path)));
    }
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_nlink > 1 ||
        !ApplyCheckpointReadAll(fd, out, sizeof(*out)) ||
        out->magic != APPLY_CHECKPOINT_MAGIC ||
        out->version != APPLY_CHECKPOINT_VERSION ||
        out->shard_oid != shard_oid ||
        out->nxidmap > SHARD_XIDMAP_MAX_ENTRIES)
    {
        CloseTransientFile(fd);
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("invalid replay checkpoint header \"%s\"", path),
                        errhint("Preserve the checkpoint and replica history; do not reset its cursor to zero.")));
    }
    entbytes = (size_t) out->nxidmap * sizeof(XidMapEntry);
    if (entbytes > 0)
    {
        ents = (XidMapEntry *) palloc(entbytes);
        if (!ApplyCheckpointReadAll(fd, ents, entbytes))
        {
            CloseTransientFile(fd);
            pfree(ents);
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("truncated replay checkpoint xid map \"%s\"", path)));
        }
    }
    if (st.st_size != (off_t)(sizeof(*out) + entbytes) ||
        out->crc != ApplyCheckpointCrc(out, ents))
    {
        CloseTransientFile(fd);
        if (ents != NULL)
            pfree(ents);
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("replay checkpoint length or CRC mismatch \"%s\"", path)));
    }
    if (ApplyCheckpointStrictFsync(fd) != 0)
    {
        int save_errno = errno;
        CloseTransientFile(fd);
        if (ents != NULL)
            pfree(ents);
        errno = save_errno;
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("cannot sync replay checkpoint \"%s\": %m", path)));
    }
    if (CloseTransientFile(fd) != 0)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("cannot close replay checkpoint \"%s\": %m", path)));
    ApplyCheckpointSyncDirectory(shard_oid);

    if (entries != NULL)
        *entries = ents;
    else if (ents != NULL)
        pfree(ents);

    return true;
}

static void
WriteApplyCheckpointUnlocked(const ShardApplyCheckpoint *chk, const XidMapEntry *entries)
{
    char                 path[MAXPGPATH];
    char                 tmp[MAXPGPATH];
    int                  fd;
    ssize_t              nb;
    ShardApplyCheckpoint copy = *chk;

    if (chk->magic != APPLY_CHECKPOINT_MAGIC ||
        chk->version != APPLY_CHECKPOINT_VERSION || !OidIsValid(chk->shard_oid) ||
        chk->nxidmap > SHARD_XIDMAP_MAX_ENTRIES ||
        (chk->nxidmap > 0 && entries == NULL))
        ereport(ERROR,
                (errmsg("shard replay: shard %u 声明了 %u 条 xid_map 快照却没有"
                        "给出内容", chk->shard_oid, chk->nxidmap)));

    copy.crc = ApplyCheckpointCrc(chk, entries);

    ApplyCheckpointPath(chk->shard_oid, path, tmp);

    fd = OpenTransientFile(tmp, O_WRONLY | O_CREAT | O_TRUNC | O_NOFOLLOW | PG_BINARY);
    if (fd < 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("shard replay: 无法创建 apply_checkpoint 临时文件 "
                        "\"%s\": %m", tmp)));

    do {
        nb = write(fd, &copy, sizeof(copy));
    } while (nb < 0 && errno == EINTR);

    if (nb != (ssize_t) sizeof(copy))
    {
        CloseTransientFile(fd);
        (void) unlink(tmp);
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("shard replay: apply_checkpoint 短写 \"%s\"", tmp)));
    }

    /* xid_map 快照紧随头部；与头同在一个 tmp 文件里，rename 才是原子的 */
    if (chk->nxidmap > 0)
    {
        size_t      remaining = (size_t) chk->nxidmap * sizeof(XidMapEntry);
        const char *ptr = (const char *) entries;

        while (remaining > 0)
        {
            do {
                nb = write(fd, ptr, remaining);
            } while (nb < 0 && errno == EINTR);

            if (nb <= 0)
            {
                CloseTransientFile(fd);
                (void) unlink(tmp);
                ereport(ERROR,
                        (errcode_for_file_access(),
                         errmsg("shard replay: apply_checkpoint 的 xid_map "
                                "快照写入失败 \"%s\": %m", tmp)));
            }
            ptr += nb;
            remaining -= (size_t) nb;
        }
    }

    if (ApplyCheckpointStrictFsync(fd) != 0)
    {
        CloseTransientFile(fd);
        (void) unlink(tmp);
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("shard replay: apply_checkpoint fsync 失败 \"%s\": %m",
                        tmp)));
    }
    if (CloseTransientFile(fd) != 0)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("cannot close replay checkpoint temporary file \"%s\": %m", tmp)));

    if (rename(tmp, path) != 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("shard replay: 无法就位 apply_checkpoint \"%s\": %m",
                        path)));

    ApplyCheckpointSyncDirectory(chk->shard_oid);
}

void
WriteApplyCheckpoint(const ShardApplyCheckpoint *chk, const XidMapEntry *entries)
{
    volatile bool released = false;
    if (chk == NULL || !OidIsValid(chk->shard_oid))
        ereport(ERROR, (errmsg("invalid replay checkpoint identity")));
    if (!ShardStorageTryWriteLock(chk->shard_oid))
        ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                        errmsg("shard %u storage is reserved by an in-flight creation", chk->shard_oid)));
    PG_TRY(); { WriteApplyCheckpointUnlocked(chk, entries); }
    PG_FINALLY(); { released = ShardStorageReleaseWriteLock(chk->shard_oid); }
    PG_END_TRY();
    if (!released) elog(ERROR, "shard storage write lock was lost");
}
