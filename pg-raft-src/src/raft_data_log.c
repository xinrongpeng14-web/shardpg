/*
 * raft_data_log.c — Native C append-only segment engine for data-group Raft logs.
 *
 * Replaces SQL partdist.raft_log + autonomous shardpg_raft_store connections
 * for all data groups (group_id > 0), while group 0 (control plane) retains
 * atomic SQL transactions with metadata/snapshots.
 *
 * Records live in $PGDATA/pg_raftlog/raftlog_<segno> (64 MB segments) with
 * per-record CRC32C framing, crash-safe torn-tail truncation on startup, and
 * full support for append, commit watermark advance, conflict/uncommitted
 * truncation, group drop, and out-of-ring catchup reads.
 */
#include "postgres.h"

#include "pg_raft.h"
#include "raft_data_log.h"

#include "miscadmin.h"
#include "port/pg_crc32c.h"
#include "storage/fd.h"
#include "storage/ipc.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "utils/memutils.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <unistd.h>

#define RAFT_DLOG_MAGIC                 UINT32_C(0x52444C31) /* 'RDL1' */
#define RAFT_DLOG_SEG_MAX_BYTES         UINT64CONST(64 * 1024 * 1024)

#define RAFT_DLOG_REC_APPEND            1
#define RAFT_DLOG_REC_COMMIT            2
#define RAFT_DLOG_REC_TRUNC             3
#define RAFT_DLOG_REC_DROP              4

#define RAFT_DLOG_FLAG_COMMITTED        0x0001
#define RAFT_DLOG_FLAG_UNCOMMITTED_ONLY 0x0002

#define RAFT_DLOG_FAIL_RING             16

typedef struct RaftDataLogRecHdr
{
    uint32      magic;
    uint32      crc;
    uint16      rec_type;
    uint16      flags;
    uint16      op_len;
    uint16      payload_len;
    int64       group_id;
    int64       log_index;
    int64       term;
} RaftDataLogRecHdr;

typedef struct RaftDataLogFailWave
{
    uint64      from_seq;   /* exclusive */
    uint64      upto_seq;   /* inclusive */
    int         err;
} RaftDataLogFailWave;

typedef struct RaftDataLogShmem
{
    uint32              cur_segno;
    uint32              synced_segno;
    uint64              cur_offset;
    uint64              synced_offset;
    uint64              write_seq;
    uint64              synced_seq;
    uint32              fail_pos;
    RaftDataLogFailWave fail_ring[RAFT_DLOG_FAIL_RING];
    bool                startup_scanned;
    bool                dir_ready;
    bool                seg_synced_in_dir;
    bool                has_any_records;
} RaftDataLogShmem;

static RaftDataLogShmem *DataLogShmem = NULL;
static LWLock *DataLogWriteLock = NULL;
static LWLock *DataLogSyncLock = NULL;

static int      my_dlog_fd = -1;
static uint32   my_dlog_segno = 0;
static bool     my_dlog_exit_registered = false;
static bool     dlog_defer_sync = false;
static uint64   dlog_defer_max_seq = 0;

static void
dlog_dir_path(char *buf, size_t len)
{
    snprintf(buf, len, "%s/pg_raftlog", DataDir);
}

static void
dlog_seg_path(uint32 segno, char *buf, size_t len)
{
    snprintf(buf, len, "%s/pg_raftlog/raftlog_%08u", DataDir, segno);
}

static void
dlog_exit_close(int code, Datum arg)
{
    (void) code;
    (void) arg;
    if (my_dlog_fd >= 0)
    {
        close(my_dlog_fd);
        my_dlog_fd = -1;
        my_dlog_segno = 0;
    }
}

static uint32
dlog_compute_crc(const RaftDataLogRecHdr *hdr, const char *body, size_t body_len)
{
    pg_crc32c   crc;

    INIT_CRC32C(crc);
    COMP_CRC32C(crc, ((const char *) hdr) + offsetof(RaftDataLogRecHdr, rec_type),
                sizeof(RaftDataLogRecHdr) - offsetof(RaftDataLogRecHdr, rec_type));
    if (body_len > 0)
        COMP_CRC32C(crc, body, body_len);
    FIN_CRC32C(crc);
    return (uint32) crc;
}

#define RAFT_DLOG_READ_BUF_SIZE         (1024 * 1024)

static ssize_t
pread_full(int fd, void *buf, size_t count, off_t offset)
{
    char       *p = (char *) buf;
    size_t      done = 0;

    while (done < count)
    {
        ssize_t r = pread(fd, p + done, count - done, offset + (off_t) done);

        if (r < 0)
        {
            if (errno == EINTR)
                continue;
            return -1;
        }
        if (r == 0)
            break;
        done += (size_t) r;
    }
    return (ssize_t) done;
}

typedef struct DlogSegReader
{
    int         fd;
    uint64      limit_off;
    uint64      buf_start;
    size_t      buf_len;
    char       *buf;
} DlogSegReader;

static bool
dlog_reader_bytes(DlogSegReader *sr, uint64 off, void *dst, size_t len)
{
    if (len == 0)
        return true;
    if (off + len > sr->limit_off)
        return false;
    if (sr->buf_len == 0 || off < sr->buf_start ||
        off + len > sr->buf_start + sr->buf_len)
    {
        size_t want = (size_t) Min((uint64) RAFT_DLOG_READ_BUF_SIZE,
                                   sr->limit_off - off);
        ssize_t got;

        if (want < len)
            return false;
        got = pread_full(sr->fd, sr->buf, want, (off_t) off);
        if (got < (ssize_t) len)
            return false;
        sr->buf_start = off;
        sr->buf_len = (size_t) got;
    }
    memcpy(dst, sr->buf + (size_t) (off - sr->buf_start), len);
    return true;
}

static bool
pwrite_full(int fd, const void *buf, size_t count, off_t offset)
{
    const char *p = (const char *) buf;
    size_t      done = 0;

    while (done < count)
    {
        ssize_t w = pwrite(fd, p + done, count - done, offset + (off_t) done);

        if (w < 0)
        {
            if (errno == EINTR)
                continue;
            return false;
        }
        if (w == 0)
        {
            errno = ENOSPC;
            return false;
        }
        done += (size_t) w;
    }
    return true;
}

/* Caller holds DataLogLock exclusively. */
static void
dlog_scan_startup_locked(void)
{
    char            dirpath[MAXPGPATH];
    DIR            *dir;
    struct dirent  *de;
    uint32          max_seg = 0;
    uint32          s;

    if (DataLogShmem->startup_scanned)
        return;

    dlog_dir_path(dirpath, sizeof(dirpath));
    dir = opendir(dirpath);
    if (dir == NULL)
    {
        if (errno != ENOENT)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_raft: could not open \"%s\": %m", dirpath)));
        DataLogShmem->cur_segno = 1;
        DataLogShmem->synced_segno = 1;
        DataLogShmem->cur_offset = 0;
        DataLogShmem->synced_offset = 0;
        DataLogShmem->dir_ready = false;
        DataLogShmem->seg_synced_in_dir = false;
        DataLogShmem->has_any_records = false;
        DataLogShmem->startup_scanned = true;
        return;
    }

    while ((de = readdir(dir)) != NULL)
    {
        unsigned int segno = 0;

        if (sscanf(de->d_name, "raftlog_%08u", &segno) == 1 && segno > max_seg)
            max_seg = (uint32) segno;
    }
    closedir(dir);

    DataLogShmem->dir_ready = true;
    if (max_seg == 0)
    {
        DataLogShmem->cur_segno = 1;
        DataLogShmem->synced_segno = 1;
        DataLogShmem->cur_offset = 0;
        DataLogShmem->synced_offset = 0;
        DataLogShmem->seg_synced_in_dir = false;
        DataLogShmem->has_any_records = false;
        DataLogShmem->startup_scanned = true;
        return;
    }

    /* Validate all segments using 1 MB buffered reads; truncate any crash-torn tail record. */
    {
        char *rbuf = (char *) palloc(RAFT_DLOG_READ_BUF_SIZE);

        for (s = 1; s <= max_seg; s++)
        {
            char          segpath[MAXPGPATH];
            int           fd;
            struct stat   st;
            uint64        off = 0;
            uint64        fsize;
            DlogSegReader sr;
            char          body[RAFT_DLOG_OP_LEN + RAFT_DLOG_PAYLOAD_MAX];

            dlog_seg_path(s, segpath, sizeof(segpath));
            fd = BasicOpenFile(segpath, O_RDWR | PG_BINARY);
            if (fd < 0)
            {
                if (errno == ENOENT)
                    continue;
                pfree(rbuf);
                ereport(ERROR,
                        (errcode_for_file_access(),
                         errmsg("pg_raft: could not open \"%s\": %m", segpath)));
            }
            if (fstat(fd, &st) != 0)
            {
                int save_errno = errno;
                close(fd);
                pfree(rbuf);
                errno = save_errno;
                ereport(ERROR,
                        (errcode_for_file_access(),
                         errmsg("pg_raft: could not stat \"%s\": %m", segpath)));
            }
            fsize = (uint64) st.st_size;
            if (s + 1 < max_seg)
            {
                /*
                 * R14: Earlier segments (s < max_seg - 1) were already closed
                 * before subsequent segments were created; skip reading 64 MB
                 * per historical segment on cold startup so OS page cache is
                 * preserved for hot table/index pages.
                 */
                close(fd);
                if (fsize > 0)
                    DataLogShmem->has_any_records = true;
                continue;
            }
            sr.fd = fd;
            sr.limit_off = fsize;
            sr.buf_start = 0;
            sr.buf_len = 0;
            sr.buf = rbuf;

            while (off < fsize)
            {
                RaftDataLogRecHdr hdr;
                size_t            blen;

                if (!dlog_reader_bytes(&sr, off, &hdr, sizeof(hdr)) ||
                    hdr.magic != RAFT_DLOG_MAGIC ||
                    hdr.op_len >= RAFT_DLOG_OP_LEN ||
                    hdr.payload_len >= RAFT_DLOG_PAYLOAD_MAX)
                    break;
                blen = (size_t) hdr.op_len + (size_t) hdr.payload_len;
                if (off + sizeof(hdr) + blen > fsize)
                    break;
                if (blen > 0 && !dlog_reader_bytes(&sr, off + sizeof(hdr), body, blen))
                    break;
                if (dlog_compute_crc(&hdr, body, blen) != hdr.crc)
                    break;
                off += sizeof(hdr) + blen;
            }
            if (off < fsize)
            {
                elog(LOG, "pg_raft: truncating torn tail in \"%s\" from %llu to %llu",
                     segpath, (unsigned long long) fsize, (unsigned long long) off);
                if (ftruncate(fd, (off_t) off) == 0)
                    (void) pg_fdatasync(fd);
            }
            close(fd);

            if (off > 0)
                DataLogShmem->has_any_records = true;
            if (s == max_seg)
            {
                DataLogShmem->cur_segno = max_seg;
                DataLogShmem->synced_segno = max_seg;
                DataLogShmem->cur_offset = off;
                DataLogShmem->synced_offset = off;
                DataLogShmem->seg_synced_in_dir = true;
            }
        }
        pfree(rbuf);
    }
    DataLogShmem->startup_scanned = true;
}

/* Caller holds DataLogLock exclusively. */
static int
dlog_open_current_locked(void)
{
    char    dirpath[MAXPGPATH];
    char    segpath[MAXPGPATH];

    if (!my_dlog_exit_registered)
    {
        before_shmem_exit(dlog_exit_close, (Datum) 0);
        my_dlog_exit_registered = true;
    }

    if (!DataLogShmem->dir_ready)
    {
        dlog_dir_path(dirpath, sizeof(dirpath));
        if (MakePGDirectory(dirpath) != 0 && errno != EEXIST)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_raft: could not create \"%s\": %m", dirpath)));
        fsync_fname(DataDir, true);
        DataLogShmem->dir_ready = true;
    }

    if (my_dlog_fd >= 0 && my_dlog_segno != DataLogShmem->cur_segno)
    {
        close(my_dlog_fd);
        my_dlog_fd = -1;
        my_dlog_segno = 0;
    }

    if (my_dlog_fd < 0)
    {
        dlog_seg_path(DataLogShmem->cur_segno, segpath, sizeof(segpath));
        my_dlog_fd = BasicOpenFile(segpath, O_RDWR | O_CREAT | PG_BINARY);
        if (my_dlog_fd < 0)
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_raft: could not open \"%s\": %m", segpath)));
        my_dlog_segno = DataLogShmem->cur_segno;
    }

    if (!DataLogShmem->seg_synced_in_dir)
    {
        dlog_dir_path(dirpath, sizeof(dirpath));
        fsync_fname(dirpath, true);
        DataLogShmem->seg_synced_in_dir = true;
    }

    return my_dlog_fd;
}

/* Caller holds DataLogSyncLock exclusively. */
static int
dlog_open_seg_for_sync(uint32 segno)
{
    char segpath[MAXPGPATH];

    if (!my_dlog_exit_registered)
    {
        before_shmem_exit(dlog_exit_close, (Datum) 0);
        my_dlog_exit_registered = true;
    }

    if (my_dlog_fd >= 0 && my_dlog_segno == segno)
        return my_dlog_fd;

    if (my_dlog_fd >= 0)
    {
        close(my_dlog_fd);
        my_dlog_fd = -1;
        my_dlog_segno = 0;
    }

    dlog_seg_path(segno, segpath, sizeof(segpath));
    my_dlog_fd = BasicOpenFile(segpath, O_RDWR | PG_BINARY);
    if (my_dlog_fd < 0)
        ereport(ERROR,
                (errcode_for_file_access(),
                 errmsg("pg_raft: could not open \"%s\" for group sync: %m", segpath)));
    my_dlog_segno = segno;
    return my_dlog_fd;
}

/* Caller holds DataLogSyncLock. Returns errno if req_seq belonged to a failed wave. */
static int
dlog_find_fail_err_locked(uint64 req_seq)
{
    uint32 n = Min(DataLogShmem->fail_pos, (uint32) RAFT_DLOG_FAIL_RING);
    uint32 i;

    for (i = 0; i < n; i++)
    {
        const RaftDataLogFailWave *w = &DataLogShmem->fail_ring[i];

        if (w->err != 0 && req_seq > w->from_seq && req_seq <= w->upto_seq)
            return w->err;
    }
    return 0;
}

/*
 * Leader-Follower Group-Commit fdatasync for raft_data_log:
 * Every caller blocks until a real pg_fdatasync covering req_seq completes.
 * Concurrent callers queued behind an active sync wave coalesce into one
 * syscall; if a sync wave fails (e.g. EIO), EVERY waiter in that wave receives
 * ERROR with the exact errno.
 */
static void
dlog_wait_or_sync(uint64 req_seq)
{
    if (req_seq == 0 || DataLogShmem == NULL ||
        DataLogWriteLock == NULL || DataLogSyncLock == NULL)
        return;

    LWLockAcquire(DataLogSyncLock, LW_EXCLUSIVE);
    PG_TRY();
    {
        int prev_err = dlog_find_fail_err_locked(req_seq);

        if (prev_err != 0)
        {
            errno = prev_err;
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_raft: group-commit fdatasync on raft_data_log failed: %m")));
        }

        if (DataLogShmem->synced_seq < req_seq)
        {
            uint64 prev_synced_seq;
            uint32 prev_synced_segno;
            uint64 prev_synced_off;
            uint64 target_seq;
            uint32 target_segno;
            uint64 target_off;
            uint32 s;

            LWLockAcquire(DataLogWriteLock, LW_EXCLUSIVE);
            prev_synced_seq = DataLogShmem->synced_seq;
            prev_synced_segno = DataLogShmem->synced_segno;
            prev_synced_off = DataLogShmem->synced_offset;
            target_seq = DataLogShmem->write_seq;
            target_segno = DataLogShmem->cur_segno;
            target_off = DataLogShmem->cur_offset;
            LWLockRelease(DataLogWriteLock);

            if (prev_synced_segno == 0)
                prev_synced_segno = 1;

            if (target_seq > prev_synced_seq)
            {
                for (s = prev_synced_segno; s <= target_segno; s++)
                {
                    int fd = dlog_open_seg_for_sync(s);

                    if (pg_fdatasync(fd) != 0)
                    {
                        int                 save_errno = errno;
                        RaftDataLogFailWave *fw =
                            &DataLogShmem->fail_ring[DataLogShmem->fail_pos % RAFT_DLOG_FAIL_RING];

                        fw->from_seq = prev_synced_seq;
                        fw->upto_seq = target_seq;
                        fw->err = (save_errno != 0) ? save_errno : EIO;
                        DataLogShmem->fail_pos++;
                        DataLogShmem->synced_seq = target_seq;

                        /* Truncate uncommitted tail if no newer writer appended past this wave. */
                        LWLockAcquire(DataLogWriteLock, LW_EXCLUSIVE);
                        if (s == prev_synced_segno &&
                            target_segno == prev_synced_segno &&
                            DataLogShmem->cur_segno == target_segno &&
                            DataLogShmem->cur_offset == target_off)
                        {
                            if (ftruncate(fd, (off_t) prev_synced_off) != 0) {}
                            DataLogShmem->cur_offset = prev_synced_off;
                        }
                        LWLockRelease(DataLogWriteLock);

                        errno = fw->err;
                        ereport(ERROR,
                                (errcode_for_file_access(),
                                 errmsg("pg_raft: fdatasync on raft_data_log failed: %m")));
                    }

                    if (s < target_segno)
                    {
                        DataLogShmem->synced_segno = s + 1;
                        DataLogShmem->synced_offset = 0;
                    }
                }

                DataLogShmem->synced_segno = target_segno;
                DataLogShmem->synced_offset = target_off;
                DataLogShmem->synced_seq = target_seq;
            }
        }
    }
    PG_CATCH();
    {
        HOLD_INTERRUPTS();
        LWLockRelease(DataLogSyncLock);
        PG_RE_THROW();
    }
    PG_END_TRY();
    LWLockRelease(DataLogSyncLock);
}

static void
dlog_write_bytes(const char *buf, size_t len, bool do_sync)
{
    uint64 my_seq = 0;

    if (DataLogShmem == NULL || DataLogWriteLock == NULL || len == 0)
        return;

    LWLockAcquire(DataLogWriteLock, LW_EXCLUSIVE);
    PG_TRY();
    {
        int     fd;
        uint64  old_off;

        dlog_scan_startup_locked();

        if (DataLogShmem->cur_offset > 0 &&
            DataLogShmem->cur_offset + len > RAFT_DLOG_SEG_MAX_BYTES)
        {
            DataLogShmem->cur_segno++;
            DataLogShmem->cur_offset = 0;
            DataLogShmem->seg_synced_in_dir = false;
        }

        fd = dlog_open_current_locked();
        old_off = DataLogShmem->cur_offset;

        if (!pwrite_full(fd, buf, len, (off_t) old_off))
        {
            int save_errno = errno;
            if (ftruncate(fd, (off_t) old_off) != 0) {}
            errno = save_errno;
            ereport(ERROR,
                    (errcode_for_file_access(),
                     errmsg("pg_raft: write to raft_data_log failed: %m")));
        }

        DataLogShmem->cur_offset = old_off + len;
        DataLogShmem->has_any_records = true;
        my_seq = ++DataLogShmem->write_seq;
    }
    PG_CATCH();
    {
        HOLD_INTERRUPTS();
        LWLockRelease(DataLogWriteLock);
        PG_RE_THROW();
    }
    PG_END_TRY();
    LWLockRelease(DataLogWriteLock);

    if (dlog_defer_sync)
    {
        if (my_seq > dlog_defer_max_seq)
            dlog_defer_max_seq = my_seq;
    }
    else if (do_sync)
    {
        dlog_wait_or_sync(my_seq);
    }
}

Size
raft_data_log_shmem_size(void)
{
    return MAXALIGN(sizeof(RaftDataLogShmem));
}

void
raft_data_log_shmem_request(void)
{
    RequestNamedLWLockTranche("pg_raft_data_log", 2);
}

void
raft_data_log_shmem_init(void)
{
    bool        found;
    LWLockPadded *tranche = GetNamedLWLockTranche("pg_raft_data_log");

    DataLogWriteLock = &tranche[0].lock;
    DataLogSyncLock = &tranche[1].lock;
    DataLogShmem = (RaftDataLogShmem *)
        ShmemInitStruct("pg_raft_data_log_shmem",
                        raft_data_log_shmem_size(), &found);
    if (!found)
    {
        memset(DataLogShmem, 0, sizeof(RaftDataLogShmem));
        DataLogShmem->cur_segno = 1;
        DataLogShmem->synced_segno = 1;
    }
}

void
raft_data_log_append_batch(int64 group_id, int n, const int64 *indices,
                           int64 term, const char *op_type,
                           const char *const *payloads,
                           bool committed, bool do_sync)
{
    char        stackbuf[8192];
    char       *buf = stackbuf;
    size_t      total = 0;
    size_t      op_len;
    size_t      off = 0;
    int         k;

    if (group_id <= 0 || n <= 0)
        return;

    op_len = strlen(op_type);
    if (op_len >= RAFT_DLOG_OP_LEN)
        op_len = RAFT_DLOG_OP_LEN - 1;

    for (k = 0; k < n; k++)
    {
        size_t plen = strlen(payloads[k]);
        if (plen >= RAFT_DLOG_PAYLOAD_MAX)
            plen = RAFT_DLOG_PAYLOAD_MAX - 1;
        total += sizeof(RaftDataLogRecHdr) + op_len + plen;
    }

    if (total > sizeof(stackbuf))
        buf = (char *) palloc(total);

    for (k = 0; k < n; k++)
    {
        RaftDataLogRecHdr hdr;
        size_t            plen = strlen(payloads[k]);
        char             *body_dst;

        if (plen >= RAFT_DLOG_PAYLOAD_MAX)
            plen = RAFT_DLOG_PAYLOAD_MAX - 1;

        memset(&hdr, 0, sizeof(hdr));
        hdr.magic = RAFT_DLOG_MAGIC;
        hdr.rec_type = RAFT_DLOG_REC_APPEND;
        hdr.flags = committed ? RAFT_DLOG_FLAG_COMMITTED : 0;
        hdr.op_len = (uint16) op_len;
        hdr.payload_len = (uint16) plen;
        hdr.group_id = group_id;
        hdr.log_index = indices[k];
        hdr.term = term;

        body_dst = buf + off + sizeof(RaftDataLogRecHdr);
        if (op_len > 0)
            memcpy(body_dst, op_type, op_len);
        if (plen > 0)
            memcpy(body_dst + op_len, payloads[k], plen);

        hdr.crc = dlog_compute_crc(&hdr, body_dst, op_len + plen);
        memcpy(buf + off, &hdr, sizeof(hdr));
        off += sizeof(hdr) + op_len + plen;
    }

    PG_TRY();
    {
        dlog_write_bytes(buf, total, do_sync);
    }
    PG_FINALLY();
    {
        if (buf != stackbuf)
            pfree(buf);
    }
    PG_END_TRY();
}

void
raft_data_log_mark_committed(int64 group_id, int64 upto_index, bool do_sync)
{
    RaftDataLogRecHdr hdr;

    if (group_id <= 0 || upto_index <= 0)
        return;

    memset(&hdr, 0, sizeof(hdr));
    hdr.magic = RAFT_DLOG_MAGIC;
    hdr.rec_type = RAFT_DLOG_REC_COMMIT;
    hdr.flags = RAFT_DLOG_FLAG_COMMITTED;
    hdr.group_id = group_id;
    hdr.log_index = upto_index;
    hdr.crc = dlog_compute_crc(&hdr, NULL, 0);

    dlog_write_bytes((const char *) &hdr, sizeof(hdr), do_sync);
}

void
raft_data_log_truncate_after(int64 group_id, int64 keep_upto, bool uncommitted_only)
{
    RaftDataLogRecHdr hdr;

    if (group_id <= 0 || keep_upto < 0)
        return;

    memset(&hdr, 0, sizeof(hdr));
    hdr.magic = RAFT_DLOG_MAGIC;
    hdr.rec_type = RAFT_DLOG_REC_TRUNC;
    hdr.flags = uncommitted_only ? RAFT_DLOG_FLAG_UNCOMMITTED_ONLY : 0;
    hdr.group_id = group_id;
    hdr.log_index = keep_upto;
    hdr.crc = dlog_compute_crc(&hdr, NULL, 0);

    dlog_write_bytes((const char *) &hdr, sizeof(hdr), true);
}

void
raft_data_log_drop_group(int64 group_id)
{
    RaftDataLogRecHdr hdr;

    if (group_id <= 0)
        return;

    memset(&hdr, 0, sizeof(hdr));
    hdr.magic = RAFT_DLOG_MAGIC;
    hdr.rec_type = RAFT_DLOG_REC_DROP;
    hdr.group_id = group_id;
    hdr.crc = dlog_compute_crc(&hdr, NULL, 0);

    dlog_write_bytes((const char *) &hdr, sizeof(hdr), true);
}

void
raft_data_log_defer_sync_begin(void)
{
    dlog_defer_sync = true;
    dlog_defer_max_seq = 0;
}

void
raft_data_log_defer_sync_abort(void)
{
    dlog_defer_sync = false;
    dlog_defer_max_seq = 0;
}

void
raft_data_log_defer_sync_end(void)
{
    uint64 need_seq = dlog_defer_max_seq;

    dlog_defer_sync = false;
    dlog_defer_max_seq = 0;
    if (need_seq > 0)
        dlog_wait_or_sync(need_seq);
}

static bool
dlog_snapshot_bounds(uint32 *max_seg_out, uint64 *last_off_out)
{
    bool has_any = false;

    if (DataLogShmem == NULL || DataLogWriteLock == NULL)
        return false;

    LWLockAcquire(DataLogWriteLock, LW_EXCLUSIVE);
    PG_TRY();
    {
        dlog_scan_startup_locked();
        has_any = DataLogShmem->has_any_records;
        *max_seg_out = DataLogShmem->cur_segno;
        *last_off_out = DataLogShmem->cur_offset;
    }
    PG_CATCH();
    {
        HOLD_INTERRUPTS();
        LWLockRelease(DataLogWriteLock);
        PG_RE_THROW();
    }
    PG_END_TRY();
    LWLockRelease(DataLogWriteLock);
    return has_any;
}

bool
raft_data_log_get_entry(int64 group_id, int64 index, RaftDataLogEntry *out)
{
    uint32      max_seg = 0;
    uint64      last_off = 0;
    uint32      s;
    bool        found = false;
    char        body[RAFT_DLOG_OP_LEN + RAFT_DLOG_PAYLOAD_MAX];

    if (group_id <= 0 || index <= 0)
        return false;
    if (!dlog_snapshot_bounds(&max_seg, &last_off))
        return false;

    {
        char *rbuf = (char *) palloc(RAFT_DLOG_READ_BUF_SIZE);

        for (s = 1; s <= max_seg; s++)
        {
            char          segpath[MAXPGPATH];
            int           fd;
            struct stat   st;
            uint64        limit_off;
            uint64        off = 0;
            DlogSegReader sr;

            dlog_seg_path(s, segpath, sizeof(segpath));
            fd = BasicOpenFile(segpath, O_RDONLY | PG_BINARY);
            if (fd < 0)
                continue;
            if (fstat(fd, &st) != 0)
            {
                close(fd);
                continue;
            }
            limit_off = (s == max_seg) ? Min((uint64) st.st_size, last_off) : (uint64) st.st_size;
            sr.fd = fd;
            sr.limit_off = limit_off;
            sr.buf_start = 0;
            sr.buf_len = 0;
            sr.buf = rbuf;

            while (off + sizeof(RaftDataLogRecHdr) <= limit_off)
            {
                RaftDataLogRecHdr hdr;
                size_t            blen;

                if (!dlog_reader_bytes(&sr, off, &hdr, sizeof(hdr)) ||
                    hdr.magic != RAFT_DLOG_MAGIC)
                    break;
                blen = (size_t) hdr.op_len + (size_t) hdr.payload_len;
                if (off + sizeof(hdr) + blen > limit_off)
                    break;

                if (hdr.group_id == group_id)
                {
                    if (hdr.rec_type == RAFT_DLOG_REC_APPEND && hdr.log_index == index)
                    {
                        if (blen > 0 &&
                            !dlog_reader_bytes(&sr, off + sizeof(hdr), body, blen))
                            break;
                        if (dlog_compute_crc(&hdr, body, blen) != hdr.crc)
                            break;
                        out->index = index;
                        out->term = hdr.term;
                        out->committed = found ? (out->committed || ((hdr.flags & RAFT_DLOG_FLAG_COMMITTED) != 0))
                                               : ((hdr.flags & RAFT_DLOG_FLAG_COMMITTED) != 0);
                        memcpy(out->op_type, body, hdr.op_len);
                        out->op_type[hdr.op_len] = '\0';
                        memcpy(out->payload, body + hdr.op_len, hdr.payload_len);
                        out->payload[hdr.payload_len] = '\0';
                        found = true;
                    }
                    else if (hdr.rec_type == RAFT_DLOG_REC_COMMIT && found && hdr.log_index >= index)
                    {
                        out->committed = true;
                    }
                    else if (hdr.rec_type == RAFT_DLOG_REC_TRUNC && found && hdr.log_index < index)
                    {
                        bool uncomm_only = (hdr.flags & RAFT_DLOG_FLAG_UNCOMMITTED_ONLY) != 0;
                        if (!uncomm_only || !out->committed)
                            found = false;
                    }
                    else if (hdr.rec_type == RAFT_DLOG_REC_DROP)
                    {
                        found = false;
                    }
                }
                off += sizeof(hdr) + blen;
            }
            close(fd);
        }
        pfree(rbuf);
    }
    return found;
}

bool
raft_data_log_load_range(int64 group_id, int64 from_idx, int64 to_idx,
                         RaftDataLogEntry **entries_out,
                         int *nentries_out)
{
    uint32            max_seg = 0;
    uint64            last_off = 0;
    uint32            s;
    int               cap;
    int               n = 0;
    RaftDataLogEntry *items;
    char              body[RAFT_DLOG_OP_LEN + RAFT_DLOG_PAYLOAD_MAX];
    int               i;

    *entries_out = NULL;
    *nentries_out = 0;

    if (group_id <= 0 || from_idx <= 0 || to_idx < from_idx)
        return false;
    if (!dlog_snapshot_bounds(&max_seg, &last_off))
        return false;

    cap = (int) Min((int64) 1024, (to_idx - from_idx + 1));
    if (cap < 16)
        cap = 16;
    items = (RaftDataLogEntry *) palloc(sizeof(RaftDataLogEntry) * cap);

    {
        char *rbuf = (char *) palloc(RAFT_DLOG_READ_BUF_SIZE);

        for (s = 1; s <= max_seg; s++)
        {
            char          segpath[MAXPGPATH];
            int           fd;
            struct stat   st;
            uint64        limit_off;
            uint64        off = 0;
            DlogSegReader sr;

            dlog_seg_path(s, segpath, sizeof(segpath));
            fd = BasicOpenFile(segpath, O_RDONLY | PG_BINARY);
            if (fd < 0)
                continue;
            if (fstat(fd, &st) != 0)
            {
                close(fd);
                continue;
            }
            limit_off = (s == max_seg) ? Min((uint64) st.st_size, last_off) : (uint64) st.st_size;
            sr.fd = fd;
            sr.limit_off = limit_off;
            sr.buf_start = 0;
            sr.buf_len = 0;
            sr.buf = rbuf;

            while (off + sizeof(RaftDataLogRecHdr) <= limit_off)
            {
                RaftDataLogRecHdr hdr;
                size_t            blen;

                if (!dlog_reader_bytes(&sr, off, &hdr, sizeof(hdr)) ||
                    hdr.magic != RAFT_DLOG_MAGIC)
                    break;
                blen = (size_t) hdr.op_len + (size_t) hdr.payload_len;
                if (off + sizeof(hdr) + blen > limit_off)
                    break;

                if (hdr.group_id == group_id)
                {
                    if (hdr.rec_type == RAFT_DLOG_REC_APPEND &&
                        hdr.log_index >= from_idx && hdr.log_index <= to_idx)
                    {
                        bool comm = (hdr.flags & RAFT_DLOG_FLAG_COMMITTED) != 0;
                        int  pos = -1;

                        if (blen > 0 &&
                            !dlog_reader_bytes(&sr, off + sizeof(hdr), body, blen))
                            break;
                        if (dlog_compute_crc(&hdr, body, blen) != hdr.crc)
                            break;

                    if (n == 0 || hdr.log_index > items[n - 1].index)
                    {
                        if (n == cap)
                        {
                            cap *= 2;
                            items = (RaftDataLogEntry *) repalloc(items, sizeof(RaftDataLogEntry) * cap);
                        }
                        pos = n++;
                    }
                    else
                    {
                        int k;
                        for (k = n - 1; k >= 0; k--)
                        {
                            if (items[k].index == hdr.log_index)
                            {
                                pos = k;
                                comm = comm || (items[k].term == hdr.term && items[k].committed);
                                break;
                            }
                            if (items[k].index < hdr.log_index)
                            {
                                if (n == cap)
                                {
                                    cap *= 2;
                                    items = (RaftDataLogEntry *) repalloc(items, sizeof(RaftDataLogEntry) * cap);
                                }
                                memmove(&items[k + 2], &items[k + 1], sizeof(RaftDataLogEntry) * (n - (k + 1)));
                                pos = k + 1;
                                n++;
                                break;
                            }
                        }
                        if (pos < 0)
                        {
                            if (n == cap)
                            {
                                cap *= 2;
                                items = (RaftDataLogEntry *) repalloc(items, sizeof(RaftDataLogEntry) * cap);
                            }
                            memmove(&items[1], &items[0], sizeof(RaftDataLogEntry) * n);
                            pos = 0;
                            n++;
                        }
                    }

                    items[pos].index = hdr.log_index;
                    items[pos].term = hdr.term;
                    items[pos].committed = comm;
                    memcpy(items[pos].op_type, body, hdr.op_len);
                    items[pos].op_type[hdr.op_len] = '\0';
                    memcpy(items[pos].payload, body + hdr.op_len, hdr.payload_len);
                    items[pos].payload[hdr.payload_len] = '\0';
                }
                else if (hdr.rec_type == RAFT_DLOG_REC_COMMIT && n > 0 && hdr.log_index >= items[0].index)
                {
                    for (i = n - 1; i >= 0; i--)
                    {
                        if (items[i].index <= hdr.log_index)
                        {
                            if (items[i].committed)
                                break;
                            items[i].committed = true;
                        }
                    }
                }
                else if (hdr.rec_type == RAFT_DLOG_REC_TRUNC && n > 0)
                {
                    bool uncomm_only = (hdr.flags & RAFT_DLOG_FLAG_UNCOMMITTED_ONLY) != 0;
                    int  dst = 0;

                    for (i = 0; i < n; i++)
                    {
                        if (items[i].index > hdr.log_index &&
                            (!uncomm_only || !items[i].committed))
                            continue;
                        if (dst != i)
                            items[dst] = items[i];
                        dst++;
                    }
                    n = dst;
                }
                else if (hdr.rec_type == RAFT_DLOG_REC_DROP)
                {
                    n = 0;
                }
            }
                off += sizeof(hdr) + blen;
            }
            close(fd);
        }
        pfree(rbuf);
    }

    if (n == 0)
    {
        pfree(items);
        return false;
    }

    *entries_out = items;
    *nentries_out = n;
    return true;
}

typedef struct DlogGroupCacheSlot
{
    int64             group_id;
    int               cap;
    int               n;
    RaftDataLogEntry *items;
    int64             dlog_max_commit;
    int64             base_cap;
    int64             trunc_all_after;
    bool              was_dropped;
} DlogGroupCacheSlot;

static MemoryContext      dlog_group_cache_cxt = NULL;
static uint32             dlog_cache_max_seg = 0;
static uint64             dlog_cache_last_off = 0;
static bool               dlog_cache_valid = false;
static int                dlog_cache_nslots = 0;
static int                dlog_cache_cap = 0;
static DlogGroupCacheSlot *dlog_cache_slots = NULL;

static void
dlog_group_cache_reset(void)
{
    if (dlog_group_cache_cxt != NULL)
        MemoryContextReset(dlog_group_cache_cxt);
    dlog_cache_valid = false;
    dlog_cache_max_seg = 0;
    dlog_cache_last_off = 0;
    dlog_cache_nslots = 0;
    dlog_cache_cap = 0;
    dlog_cache_slots = NULL;
}

static DlogGroupCacheSlot *
dlog_group_cache_find_or_add(int64 group_id, bool create)
{
    int i;

    for (i = 0; i < dlog_cache_nslots; i++)
    {
        if (dlog_cache_slots[i].group_id == group_id)
            return &dlog_cache_slots[i];
    }
    if (!create)
        return NULL;

    if (dlog_cache_nslots == dlog_cache_cap)
    {
        int new_cap = (dlog_cache_cap == 0) ? 64 : (dlog_cache_cap * 2);
        if (dlog_cache_slots == NULL)
            dlog_cache_slots = (DlogGroupCacheSlot *) palloc(sizeof(DlogGroupCacheSlot) * new_cap);
        else
            dlog_cache_slots = (DlogGroupCacheSlot *) repalloc(dlog_cache_slots, sizeof(DlogGroupCacheSlot) * new_cap);
        dlog_cache_cap = new_cap;
    }

    {
        DlogGroupCacheSlot *gs = &dlog_cache_slots[dlog_cache_nslots++];
        gs->group_id = group_id;
        gs->cap = 256;
        gs->n = 0;
        gs->items = (RaftDataLogEntry *) palloc(sizeof(RaftDataLogEntry) * gs->cap);
        gs->dlog_max_commit = 0;
        gs->base_cap = PG_INT64_MAX;
        gs->trunc_all_after = -1;
        gs->was_dropped = false;
        return gs;
    }
}

static void
dlog_group_cache_build(uint32 max_seg, uint64 last_off)
{
    MemoryContext oldcxt;
    char         *rbuf;
    uint32        s;

    if (dlog_cache_valid &&
        dlog_cache_max_seg == max_seg &&
        dlog_cache_last_off == last_off)
        return;

    if (dlog_group_cache_cxt == NULL)
        dlog_group_cache_cxt = AllocSetContextCreate(TopMemoryContext,
                                                     "RaftDataLogStartupCache",
                                                     ALLOCSET_DEFAULT_SIZES);
    dlog_group_cache_reset();

    oldcxt = MemoryContextSwitchTo(dlog_group_cache_cxt);
    rbuf = (char *) palloc(RAFT_DLOG_READ_BUF_SIZE);

    for (s = 1; s <= max_seg; s++)
    {
        char          segpath[MAXPGPATH];
        int           fd;
        struct stat   st;
        uint64        limit_off;
        uint64        off = 0;
        DlogSegReader sr;
        char          body[RAFT_DLOG_OP_LEN + RAFT_DLOG_PAYLOAD_MAX];

        dlog_seg_path(s, segpath, sizeof(segpath));
        fd = BasicOpenFile(segpath, O_RDONLY | PG_BINARY);
        if (fd < 0)
            continue;
        if (fstat(fd, &st) != 0)
        {
            close(fd);
            continue;
        }
        limit_off = (s == max_seg) ? Min((uint64) st.st_size, last_off) : (uint64) st.st_size;
        sr.fd = fd;
        sr.limit_off = limit_off;
        sr.buf_start = 0;
        sr.buf_len = 0;
        sr.buf = rbuf;

        while (off + sizeof(RaftDataLogRecHdr) <= limit_off)
        {
            RaftDataLogRecHdr   hdr;
            size_t              blen;
            DlogGroupCacheSlot *gs;
            int                 i;

            if (!dlog_reader_bytes(&sr, off, &hdr, sizeof(hdr)) ||
                hdr.magic != RAFT_DLOG_MAGIC)
                break;
            blen = (size_t) hdr.op_len + (size_t) hdr.payload_len;
            if (off + sizeof(hdr) + blen > limit_off)
                break;
            if (hdr.group_id <= 0)
            {
                off += sizeof(hdr) + blen;
                continue;
            }

            gs = dlog_group_cache_find_or_add(hdr.group_id, true);
            if (hdr.rec_type == RAFT_DLOG_REC_APPEND)
            {
                bool comm = (hdr.flags & RAFT_DLOG_FLAG_COMMITTED) != 0;
                int  pos = -1;

                if (blen > 0 && !dlog_reader_bytes(&sr, off + sizeof(hdr), body, blen))
                    break;
                if (dlog_compute_crc(&hdr, body, blen) != hdr.crc)
                    break;

                if (comm && hdr.log_index > gs->dlog_max_commit)
                    gs->dlog_max_commit = hdr.log_index;

                if (gs->n == 0 || hdr.log_index > gs->items[gs->n - 1].index)
                {
                    if (gs->n == gs->cap)
                    {
                        if (gs->cap >= 2048 && gs->items[512].index <= gs->dlog_max_commit)
                        {
                            memmove(gs->items, gs->items + 512, sizeof(RaftDataLogEntry) * (gs->n - 512));
                            gs->n -= 512;
                        }
                        else
                        {
                            gs->cap *= 2;
                            gs->items = (RaftDataLogEntry *) repalloc(gs->items, sizeof(RaftDataLogEntry) * gs->cap);
                        }
                    }
                    pos = gs->n++;
                }
                else
                {
                    int k;
                    for (k = gs->n - 1; k >= 0; k--)
                    {
                        if (gs->items[k].index == hdr.log_index)
                        {
                            pos = k;
                            comm = comm || (gs->items[k].term == hdr.term && gs->items[k].committed);
                            break;
                        }
                        if (gs->items[k].index < hdr.log_index)
                        {
                            if (gs->n == gs->cap)
                            {
                                gs->cap *= 2;
                                gs->items = (RaftDataLogEntry *) repalloc(gs->items, sizeof(RaftDataLogEntry) * gs->cap);
                            }
                            memmove(&gs->items[k + 2], &gs->items[k + 1], sizeof(RaftDataLogEntry) * (gs->n - (k + 1)));
                            pos = k + 1;
                            gs->n++;
                            break;
                        }
                    }
                    if (pos < 0)
                    {
                        if (gs->n == gs->cap)
                        {
                            gs->cap *= 2;
                            gs->items = (RaftDataLogEntry *) repalloc(gs->items, sizeof(RaftDataLogEntry) * gs->cap);
                        }
                        memmove(&gs->items[1], &gs->items[0], sizeof(RaftDataLogEntry) * gs->n);
                        pos = 0;
                        gs->n++;
                    }
                }

                gs->items[pos].index = hdr.log_index;
                gs->items[pos].term = hdr.term;
                gs->items[pos].committed = comm || (hdr.log_index <= gs->dlog_max_commit);
                memcpy(gs->items[pos].op_type, body, hdr.op_len);
                gs->items[pos].op_type[hdr.op_len] = '\0';
                memcpy(gs->items[pos].payload, body + hdr.op_len, hdr.payload_len);
                gs->items[pos].payload[hdr.payload_len] = '\0';
            }
            else if (hdr.rec_type == RAFT_DLOG_REC_COMMIT)
            {
                if (hdr.log_index > gs->dlog_max_commit)
                    gs->dlog_max_commit = hdr.log_index;
                for (i = gs->n - 1; i >= 0; i--)
                {
                    if (gs->items[i].index <= hdr.log_index)
                    {
                        if (gs->items[i].committed)
                            break;
                        gs->items[i].committed = true;
                    }
                }
            }
            else if (hdr.rec_type == RAFT_DLOG_REC_TRUNC)
            {
                bool uncomm_only = (hdr.flags & RAFT_DLOG_FLAG_UNCOMMITTED_ONLY) != 0;
                int  dst = 0;

                for (i = 0; i < gs->n; i++)
                {
                    if (gs->items[i].index > hdr.log_index &&
                        (!uncomm_only || !gs->items[i].committed))
                        continue;
                    if (dst != i)
                        gs->items[dst] = gs->items[i];
                    dst++;
                }
                gs->n = dst;
                if (!uncomm_only)
                {
                    if (gs->trunc_all_after < 0 || hdr.log_index < gs->trunc_all_after)
                        gs->trunc_all_after = hdr.log_index;
                    if (gs->dlog_max_commit > hdr.log_index)
                        gs->dlog_max_commit = hdr.log_index;
                    if (gs->base_cap > hdr.log_index)
                        gs->base_cap = hdr.log_index;
                }
            }
            else if (hdr.rec_type == RAFT_DLOG_REC_DROP)
            {
                gs->n = 0;
                gs->dlog_max_commit = 0;
                gs->base_cap = 0;
                gs->trunc_all_after = -1;
                gs->was_dropped = true;
            }

            off += sizeof(hdr) + blen;
        }
        close(fd);
    }

    pfree(rbuf);
    MemoryContextSwitchTo(oldcxt);
    dlog_cache_max_seg = max_seg;
    dlog_cache_last_off = last_off;
    dlog_cache_valid = true;
}

bool
raft_data_log_load_group(int64 group_id, int64 base_commit_idx,
                         RaftDataLogEntry **entries_out,
                         int *nentries_out,
                         int64 *max_commit_out,
                         int64 *trunc_all_after_out,
                         bool *was_dropped_out,
                         int64 *hole_trunc_from_out)
{
    uint32              max_seg = 0;
    uint64              last_off = 0;
    DlogGroupCacheSlot *gs;
    RaftDataLogEntry   *items;
    int                 n;
    int64               max_commit;
    int64               hole_from = 0;
    int                 i;

    *entries_out = NULL;
    *nentries_out = 0;
    *max_commit_out = base_commit_idx;
    *trunc_all_after_out = -1;
    *was_dropped_out = false;
    *hole_trunc_from_out = 0;

    if (group_id <= 0 || !dlog_snapshot_bounds(&max_seg, &last_off))
        return false;

    dlog_group_cache_build(max_seg, last_off);
    gs = dlog_group_cache_find_or_add(group_id, false);
    if (gs == NULL)
        return false;

    max_commit = gs->was_dropped ? gs->dlog_max_commit
                                 : Max(Min(base_commit_idx, gs->base_cap), gs->dlog_max_commit);
    n = gs->n;
    items = (RaftDataLogEntry *) palloc(sizeof(RaftDataLogEntry) * Max(n, 1));
    if (n > 0)
        memcpy(items, gs->items, sizeof(RaftDataLogEntry) * n);

    /* Enforce P0.4: drop any uncommitted entries past an uncommitted hole. */
    {
        int64 expected = max_commit + 1;
        int   keep_n = n;

        for (i = 0; i < n; i++)
        {
            if (items[i].index <= max_commit)
            {
                items[i].committed = true;
                continue;
            }
            if (items[i].index != expected)
            {
                hole_from = expected;
                keep_n = i;
                break;
            }
            expected++;
        }
        n = keep_n;
    }

    /* Keep only the latest 1024 entries to bound caller work */
    if (n > 1024)
    {
        memmove(items, items + (n - 1024), sizeof(RaftDataLogEntry) * 1024);
        n = 1024;
    }

    *entries_out = items;
    *nentries_out = n;
    *max_commit_out = max_commit;
    *trunc_all_after_out = gs->trunc_all_after;
    *was_dropped_out = gs->was_dropped;
    *hole_trunc_from_out = hole_from;
    return true;
}
