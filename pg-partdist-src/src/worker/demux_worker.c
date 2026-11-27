/*
 * demux_worker.c
 * pg_partdist Demux background worker — parwal-2.0.
 *
 * Architecture change from 1.x:
 *   • No longer reads RM_EXPERIMENTAL_ID records from pg_wal.
 *   • Instead reads (partition_id, relfilenode, start_lsn, end_lsn)
 *     entries from the shmem ring buffer filled by hooks.
 *   • For each entry: opens an XLogReader, scans pg_wal from start_lsn
 *     to end_lsn, filters records whose relfilenode matches the target,
 *     and writes PartWALRecord (header + raw data) to pg_parwal files.
 *   • On startup: performs crash recovery by reading per-partition
 *     checkpoint files (which store relfilenode + last_wal_lsn +
 *     last_part_lsn) and rescanning WAL from last_wal_lsn forward.
 *
 * Filtering WAL records by relfilenode:
 *   For each XLogRecord, iterate block references.  If any block
 *   reference has rlocator.relNumber == target relfilenode, the record
 *   is written.  Also write records for RM_XACT_ID (transaction
 *   commit/abort records do not have block refs but are included for
 *   completeness in the range scan).
 *
 * Note: bgw_flags = BGWORKER_SHMEM_ACCESS only (no DB connection).
 * We therefore cannot use RelationOpen() in the demux.  The relfilenode
 * is stored in the queue entry (captured by the hook) and also in the
 * checkpoint file (for crash recovery).
 */
#include "postgres.h"

#include <dirent.h>
#include <errno.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>

#include "demux_worker.h"
#include "partition_wal.h"
#include "partition_wal_header.h"
#include "partition_wal_writer.h"
#include "partwal_sync.h"
#include "shard_fileset.h"
#include "shard_durable_io.h"
#include "shard_managed_database.h"
#include "shard_storage_guard.h"
#include "shard_empty_recovery.h"
#include "shard_native_storage.h"

#include "access/xlog.h"
#include "access/xact.h"
#include "access/xlog_internal.h"
#include "funcapi.h"
#include "executor/spi.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "storage/ipc.h"
#include "storage/fd.h"
#include "storage/latch.h"
#include "storage/lwlock.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "utils/builtins.h"
#include "utils/guc.h"
#include "utils/memutils.h"
#include "utils/pg_lsn.h"
#include "utils/timestamp.h"
#include "utils/snapmgr.h"
#include "utils/uuid.h"
#include "utils/tuplestore.h"
#include "utils/wait_event.h"

/* ================================================================== */
/* Shared memory                                                        */
/* ================================================================== */

DemuxSharedState *DemuxState = NULL;

Size
DemuxShmemSize(void)
{
    return sizeof(DemuxSharedState);
}

void
RequestDemuxShmem(void)
{
    RequestAddinShmemSpace(DemuxShmemSize());
    RequestNamedLWLockTranche(DEMUX_LOCK_TRANCHE, 1);
}

void
DemuxShmemInit(void)
{
    bool found;

    DemuxState = (DemuxSharedState *)
        ShmemInitStruct(DEMUX_SHMEM_NAME, sizeof(DemuxSharedState), &found);

    if (!found)
    {
        DemuxState->lock                = &GetNamedLWLockTranche(DEMUX_LOCK_TRANCHE)[0].lock;
        DemuxState->last_processed_lsn  = InvalidXLogRecPtr;
        DemuxState->last_committed_lsn  = InvalidXLogRecPtr;
        DemuxState->worker_active       = false;
        DemuxState->recovery_complete   = false;
        DemuxState->node_recovery_ready = false;
        DemuxState->demux_latch         = NULL;
        DemuxState->reseal_latch        = NULL;
        DemuxState->reseal_requested    = false;
        pg_atomic_init_u32(&DemuxState->drop_notice_gen, 0);   /* T7.8 */
        pg_atomic_init_u32(&DemuxState->drop_notice_swept, 0);
        DemuxState->latency_head        = 0;
        DemuxState->latency_count       = 0;
        memset(DemuxState->latency_buf, 0, sizeof(DemuxState->latency_buf));
    }
}

/* ================================================================== */
/* Background worker registration                                       */
/* ================================================================== */

void
RegisterDemuxWorker(void)
{
    BackgroundWorker worker;

    memset(&worker, 0, sizeof(worker));
    strlcpy(worker.bgw_name, "pg_partdist demux worker", BGW_MAXLEN);
    strlcpy(worker.bgw_type, "pg_partdist demux", BGW_MAXLEN);

    worker.bgw_flags        = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
    worker.bgw_start_time   = BgWorkerStart_RecoveryFinished;
    /* A failed identity/recovery check preserves evidence and retries; the
     * verified worker subsequently waits for replica activation requests. */
    worker.bgw_restart_time = 5;

    strlcpy(worker.bgw_library_name,  "pg_partdist",    BGW_MAXLEN);
    strlcpy(worker.bgw_function_name, "DemuxWorkerMain", BGW_MAXLEN);

    worker.bgw_main_arg   = Int32GetDatum(0);
    worker.bgw_notify_pid = 0;

    RegisterBackgroundWorker(&worker);
}

/* ================================================================== */
/* Progress file helpers (kept for demux_progress() compatibility)      */
/* ================================================================== */

typedef struct DemuxProgressFile
{
    uint32      magic;
    uint32      version;
    XLogRecPtr  lsn;
} DemuxProgressFile;

static bool
SaveDemuxProgress(XLogRecPtr lsn)
{
    char              root[MAXPGPATH];
    char              path[MAXPGPATH];
    char              tmp[MAXPGPATH];
    int               fd, saved;
    DemuxProgressFile pf;
    struct stat       status;
    ssize_t           nb;

    memset(&pf, 0, sizeof(pf));
    pf.magic   = DEMUX_PROGRESS_MAGIC;
    pf.version = 1;
    pf.lsn     = lsn;

    snprintf(path, MAXPGPATH, "%s/%s", DataDir, DEMUX_PROGRESS_FILE);
    snprintf(tmp,  MAXPGPATH, "%s.tmp", path);

    /* A native-proven never-used node has no per-shard initializer to create
     * this directory. Persist the root before publishing any progress file.
     * EEXIST does not establish its type or make a previous mkdir durable. */
    snprintf(root, MAXPGPATH, "%s/%s", DataDir, PARTITION_WAL_DIR);
    if (MakePGDirectory(root) != 0 && errno != EEXIST)
        return false;
    if (lstat(root, &status) != 0)
        return false;
    if (!S_ISDIR(status.st_mode))
    {
        errno = EINVAL;
        return false;
    }
    if (ShardDurableSyncDirectory(root) != 0 || ShardDurableSyncDirectory(DataDir) != 0)
        return false;

    /* Reuse only the fixed private progress scratch file. Never truncate a
     * link or another kind of entry left at that name. Progress is a hint,
     * not authority to reconstruct a replica or admit this node. */
    fd = open(tmp, O_WRONLY | O_CREAT | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (fd < 0)
        return false;
    if (fstat(fd, &status) != 0)
        goto failed;
    if (!S_ISREG(status.st_mode) || status.st_nlink != 1 || status.st_size > sizeof(pf))
    {
        errno = EINVAL;
        goto failed;
    }
    if (ftruncate(fd, 0) != 0)
        goto failed;

    do {
        nb = write(fd, &pf, sizeof(pf));
    } while (nb < 0 && errno == EINTR);

    if (nb != (ssize_t) sizeof(pf))
    {
        if (nb >= 0) errno = EIO;
        goto failed;
    }
    if (ShardDurableSyncFd(fd) != 0)
        goto failed;
    if (close(fd) != 0)
        return false;
    return ShardDurableRenameSameDirectory(tmp, path) == 0;

failed:
    saved = errno;
    close(fd);
    errno = saved;
    return false;
}

/*
 * WAL reader callbacks and ScanWALRangeForPartition have been moved to
 * partwal_sync.c where they serve both the synchronous backend write path
 * and this crash-recovery scan.
 */

/* ================================================================== */
/* Writer cache                                                         */
/* ================================================================== */

static PartitionWALWriter *active_writers[DEMUX_MAX_PARTITIONS];
static Oid                 writer_pids[DEMUX_MAX_PARTITIONS];
static int                 num_writers = 0;

static PartitionWALWriter *
GetOrCreateWriter(Oid partition_id, RelFileNumber relfilenode)
{
    int i;

    for (i = 0; i < num_writers; i++)
        if (writer_pids[i] == partition_id)
        {
            /* Update relfilenode if it changed */
            if (RelFileNumberIsValid(relfilenode) &&
                !RelFileNumberIsValid(active_writers[i]->relfilenode))
                active_writers[i]->relfilenode = relfilenode;
            return active_writers[i];
        }

    if (num_writers >= DEMUX_MAX_PARTITIONS)
    {
        ereport(WARNING,
                (errmsg("pg_partdist demux: writer cache full (%d partitions), "
                        "skipping partition %u",
                        DEMUX_MAX_PARTITIONS, partition_id)));
        return NULL;
    }

    active_writers[num_writers] = CreatePartitionWALWriter(partition_id,
                                                            relfilenode);
    writer_pids[num_writers]    = partition_id;
    num_writers++;
    return active_writers[num_writers - 1];
}

static bool
FlushAllWritersWithSync(void)
{
    int i;
    volatile bool success = true;

    for (i = 0; i < num_writers; i++)
    {
        PG_TRY();
        {
            FlushPartitionWALWriter(active_writers[i], true);
        }
        PG_CATCH();
        {
            FlushErrorState();
            success = false;
            active_writers[i]->enospc_stalled = true;
            active_writers[i]->last_stall_time = GetCurrentTimestamp();
        }
        PG_END_TRY();
    }
    return success;
}

static void
DestroyAllWriters(void)
{
    int i;

    for (i = 0; i < num_writers; i++)
        DestroyPartitionWALWriter(active_writers[i]);
    num_writers = 0;
}

/* ================================================================== */
/* Latency recording                                                    */
/* ================================================================== */

/*
 * WAL reader callbacks and ScanWALRangeForPartition have moved to
 * partwal_sync.c (declared in partwal_sync.h).  DemuxCrashRecovery below
 * calls ScanWALRangeForPartition from there.
 */

/* ================================================================== */
/* Crash recovery on startup                                            */
/* ================================================================== */

/*
 * DemuxCrashRecovery — on startup, scan pg_parwal/ for partition directories
 * that have checkpoint files.  For each, if last_wal_lsn < current flush LSN,
 * rescan WAL from last_wal_lsn forward to recover any missing records.
 */
/* The control provider returns a committed binding; an OID found in a
 * fileset alone is never authority to select a database. */
static int
DemuxRecoveryBinding(ShardManagedDatabaseProofV1 *proof)
{
    /* -1 unknown/untrusted, 0 proven never enabled, 1 exact enabled binding. */
    typedef int (*BindingProvider)(ShardManagedDatabaseProofV1 *);
    void **slot = find_rendezvous_variable("partdist_verified_recovery_database_v1");
    pg_uuid_t zero = {{0}};
    int state;

    memset(proof, 0, sizeof(*proof));
    if (*slot == NULL)
        return -1;
    state = ((BindingProvider)*slot)(proof);
    if (state == 0)
        return 0; /* provider must prove immutable never-enabled history */
    if (state != 1)
        return -1;
    return (OidIsValid(proof->database_oid) && proof->node_id > 0 &&
        proof->node_id < PG_UINT16_MAX &&
        proof->system_identifier == GetSystemIdentifier() &&
        proof->control_index > 0 && proof->control_term > 0 &&
        memcmp(&proof->request, &zero, sizeof(zero)) != 0 &&
        memcmp(&proof->cluster, &zero, sizeof(zero)) != 0 &&
        memcmp(&proof->database, &zero, sizeof(zero)) != 0 &&
        memcmp(&proof->node_incarnation, &zero, sizeof(zero)) != 0) ? 1 : -1;
}

static bool
DemuxDatabaseRowMatches(const ShardManagedDatabaseProofV1 *p)
{
    char *r = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&p->request)));
    char *c = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&p->cluster)));
    char *d = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&p->database)));
    char *n = DatumGetCString(DirectFunctionCall1(uuid_out, UUIDPGetDatum(&p->node_incarnation)));
    char *sql = psprintf("SELECT EXISTS (SELECT 1 FROM partdist.managed_database_identity "
        "WHERE singleton AND database_uuid='%s'::uuid AND cluster_uuid='%s'::uuid "
        "AND database_oid=%u::oid AND database_name=current_database() AND node_id=%u "
        "AND system_identifier=%llu::numeric AND node_incarnation='%s'::uuid "
        "AND bind_request='%s'::uuid AND control_index=%llu AND control_term=%llu)",
        d, c, p->database_oid, p->node_id, (unsigned long long)p->system_identifier,
        n, r, (unsigned long long)p->control_index, (unsigned long long)p->control_term);
    bool isnull, result;
    Datum value;

    if (MyDatabaseId != p->database_oid || SPI_connect() != SPI_OK_CONNECT)
        return false;
    if (SPI_execute(sql, true, 1) != SPI_OK_SELECT || SPI_processed != 1)
        elog(ERROR, "managed database identity query failed");
    value = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
    result = !isnull && DatumGetBool(value);
    if (SPI_finish() != SPI_OK_FINISH)
        elog(ERROR, "managed database identity query cleanup failed");
    return result;
}

static bool
DemuxFilesetsTrusted(Oid database_oid)
{
    typedef bool (*FilesetProvider)(Oid, Oid, const void *, size_t);
    void **slot = find_rendezvous_variable("partdist_verified_recovery_fileset_v1");
    char root[MAXPGPATH];
    DIR *dir;
    struct dirent *entry;
    bool valid = true;

    if (*slot == NULL)
        return false;
    snprintf(root, sizeof(root), "%s/%s", DataDir, PARTITION_WAL_DIR);
    dir = opendir(root);
    if (dir == NULL)
        return errno == ENOENT;
    while ((entry = readdir(dir)) != NULL)
    {
        char *end;
        unsigned long value;
        ShardFileSet fs;
        int i;

        if (entry->d_name[0] == '.') continue;
        errno = 0;
        value = strtoul(entry->d_name, &end, 10);
        if (*end != '\0' || value == 0) continue;
        {
            char canonical[32];
            snprintf(canonical, sizeof(canonical), "%lu", value);
            if (strcmp(canonical, entry->d_name) != 0) { valid = false; break; }
        }
        if (errno != 0 || value > PG_UINT32_MAX ||
            !LoadShardFileSet((Oid)value, &fs)) { valid = false; break; }
        for (i = 0; i < fs.nrels; i++)
            if (fs.rels[i].loc.dbOid != database_oid ||
                !OidIsValid(fs.rels[i].loc.spcOid) ||
                !RelFileNumberIsValid(fs.rels[i].loc.relNumber))
            { valid = false; break; }
        if (!valid || !ShardStorageTryTransactionWriteLock((Oid)value) ||
            !((FilesetProvider)*slot)(database_oid, (Oid)value, &fs, sizeof(fs)))
        { valid = false; break; }
    }
    if (closedir(dir) != 0)
        valid = false;
    return valid;
}

static bool
DemuxCrashRecovery(Oid database_oid)
{
    char           parwal_root[MAXPGPATH];
    DIR           *dir;
    struct dirent *de;
    TimeLineID     tli = 1;
    XLogRecPtr     flush_lsn;
    volatile bool success = true;

    /*
     * 先从持久化 fileset 文件重建 shmem 反向映射（索引/TOAST 成员），
     * 随后的 WAL 扫描过滤(RecordTouchesPartition)与运行时捕获才同判据。
     */
    if (!DemuxFilesetsTrusted(database_oid))
    {
        ereport(WARNING, (errmsg("pg_partdist demux: fileset identity or recovery authorization is unavailable"),
                          errhint("Preserve all files; verify the single managed database and each original shard history.")));
        return false;
    }
    LoadAllShardFileSets();

    flush_lsn = GetFlushRecPtr(&tli);
    if (flush_lsn == InvalidXLogRecPtr)
        return false;

    snprintf(parwal_root, MAXPGPATH, "%s/%s", DataDir, PARTITION_WAL_DIR);

    dir = opendir(parwal_root);
    if (dir == NULL)
        return errno == ENOENT;

    while ((de = readdir(dir)) != NULL)
    {
        Oid                   partition_id;
        char                 *endptr;
        PartWALCheckpointFile chk;
        PartitionWALWriter   *w;

        /* Only process numeric directory names (partition OIDs) */
        if (de->d_name[0] == '.')
            continue;

        partition_id = (Oid) strtoul(de->d_name, &endptr, 10);
        if (*endptr != '\0' || partition_id == 0)
            continue;

        /* Read checkpoint for this partition */
        if (!ReadPartWALCheckpoint(partition_id, &chk))
        {
            success = false;
            ereport(WARNING, (errmsg("ParWAL recovery for shard %u has no readable checkpoint", partition_id)));
            continue;
        }

        if (!RelFileNumberIsValid(chk.relfilenode))
        {
            success = false;
            continue;
        }

        /*
         * Register this partition in the shmem hash so the WAL insert hook
         * can identify future WAL records for it.  Done even if no recovery
         * scan is needed (partition is up to date).
         *
         * 注意主堆 rfn 之外的成员（索引/TOAST）由启动时的
         * LoadAllShardFileSets() 从持久化 fileset 文件补齐注册。
         */
        {
            ShardFileSet fs;
            /* The old checkpoint contains only a file number. It cannot
             * establish a database/tablespace mapping; the retained fileset
             * supplies the complete, persisted physical locators. */
            if (!LoadShardFileSet(partition_id, &fs))
            {
                success = false;
                ereport(WARNING, (errmsg("ParWAL recovery for shard %u requires its retained fileset; checkpoint alone has no database identity", partition_id)));
                continue;
            }
        }

        /* If already up to date, skip WAL scan */
        if (chk.last_wal_lsn != InvalidXLogRecPtr &&
            chk.last_wal_lsn >= flush_lsn)
            continue;

        ereport(LOG,
                (errmsg("pg_partdist demux: crash recovery for partition %u "
                        "from LSN %X/%08X (relfilenode=%u)",
                        partition_id,
                        LSN_FORMAT_ARGS(chk.last_wal_lsn),
                        chk.relfilenode)));

        w = GetOrCreateWriter(partition_id, chk.relfilenode);
        if (w == NULL)
        {
            success = false;
            continue;
        }

        PG_TRY();
        {
            XLogRecPtr scan_start = chk.last_wal_lsn;

            /*
             * Do NOT use 'continue' here — jumping out of a PG_TRY block
             * without executing PG_END_TRY corrupts PG_exception_stack and
             * can cause subsequent ereport(ERROR) to siglongjmp to a stale
             * handler, producing "double free" heap corruption.
             */
            if (scan_start != InvalidXLogRecPtr)
            {
                /* A retained checkpoint is the required start, even across
                 * several segments. A missing prefix is a recovery error,
                 * never permission to scan only the newest segment. */
                if (ScanWALRangeForPartition(w, scan_start, flush_lsn) != flush_lsn)
                    ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                                    errmsg("native WAL recovery did not reach its required end for partition %u", partition_id)));
            }
            else
                success = false;
        }
        PG_CATCH();
        {
            PG_RE_THROW();
        }
        PG_END_TRY();
    }

    closedir(dir);

    return success;
}

/* Only after native history proved zero historical replicas. A numeric
 * directory or registration is still an inconsistency, never swept away.
 * Unknown root entries are preserved and diagnosed instead of ignored. */
static bool
DemuxEmptyInventory(void)
{
    char root[MAXPGPATH];
    DIR *directory;
    struct dirent *entry;
    struct stat opened, named;
    Oid any;
    bool empty = true;
    if (PartWALSyncListPartitions(&any,1) > 0) return false;
    snprintf(root,sizeof(root),"%s/%s",DataDir,PARTITION_WAL_DIR);
    directory = opendir(root);
    if (!directory) return errno == ENOENT;
    if (fstat(dirfd(directory),&opened) || lstat(root,&named) ||
        !S_ISDIR(named.st_mode) || opened.st_dev != named.st_dev || opened.st_ino != named.st_ino)
        empty = false;
    while (empty && (entry = readdir(directory)) != NULL)
    {
        if (!strcmp(entry->d_name,".") || !strcmp(entry->d_name,"..")) continue;
        if (!strcmp(entry->d_name,".demux_progress") ||
            !strcmp(entry->d_name,".demux_progress.tmp"))
        {
            struct stat progress;
            if (fstatat(dirfd(directory),entry->d_name,&progress,AT_SYMLINK_NOFOLLOW) == 0 &&
                S_ISREG(progress.st_mode) && progress.st_nlink == 1 &&
                (progress.st_size == sizeof(DemuxProgressFile) ||
                 (!strcmp(entry->d_name,".demux_progress.tmp") &&
                  progress.st_size < sizeof(DemuxProgressFile)))) continue;
        }
        ereport(WARNING,(errmsg("never-used node has unexpected ParWAL entry %s",entry->d_name),
                         errhint("Preserve it and resolve its original identity; empty-node recovery cannot adopt existing shard files.")));
        empty = false;
    }
    if (empty && (lstat(root,&named) || !S_ISDIR(named.st_mode) ||
        opened.st_dev != named.st_dev || opened.st_ino != named.st_ino)) empty = false;
    if (closedir(directory)) empty = false;
    return empty;
}

/* ================================================================== */
/* Signal handling                                                      */
/* ================================================================== */

static volatile sig_atomic_t got_sigterm = false;

static void
DemuxSigterm(SIGNAL_ARGS)
{
    got_sigterm = true;
    SetLatch(MyLatch);
}

/* ================================================================== */
/* Main entry point                                                     */
/* ================================================================== */

/* True only inside this worker after its own completed startup recovery. */
static bool live_reseal;

bool
DemuxLiveReseal(void)
{
    return live_reseal;
}

static void
DemuxReleaseResealLatch(int code, Datum arg)
{
    LWLockAcquire(DemuxState->lock, LW_EXCLUSIVE);
    if (DemuxState->reseal_latch == MyLatch)
        DemuxState->reseal_latch = NULL;
    LWLockRelease(DemuxState->lock);
}

void
DemuxRequestWalSeal(void)
{
    if (!DemuxState) return;
    LWLockAcquire(DemuxState->lock, LW_EXCLUSIVE);
    DemuxState->reseal_requested = true;
    if (DemuxState->reseal_latch)
        SetLatch(DemuxState->reseal_latch);
    LWLockRelease(DemuxState->lock);
}

static bool
DemuxRecoverBoundNode(ShardManagedDatabaseProofV1 binding)
{
    TimeLineID tli = 1;
    XLogRecPtr flush_lsn;
    volatile bool recovery_ok = false;
    void **empty_slot = find_rendezvous_variable("partdist_native_empty_recovery_v1");
    const ShardEmptyRecoveryV1 *empty = empty_slot ? *empty_slot : NULL;
    volatile bool empty_scoped = false;
    void **clean_slot = find_rendezvous_variable("partdist_native_clean_recovery_v1");
    const ShardNativeCleanRecoveryV1 *clean = clean_slot ? *clean_slot : NULL;
    volatile bool clean_scoped = false;
    volatile bool native_recovery_attempted = false;

    /* Mark active and publish latch */
    if (DemuxState != NULL)
    {
        LWLockAcquire(DemuxState->lock, LW_EXCLUSIVE);
        DemuxState->worker_active = true;
        DemuxState->demux_latch   = MyLatch;
        LWLockRelease(DemuxState->lock);
    }

    /*
     * Native recovery: rescan WAL for any partition whose checkpoint
     * shows missing records, and populate the shmem relfilenode hash so the
     * WAL insert hook can identify future writes for all known partitions.
     *
     * Between recovery passes normal operation uses the
     * synchronous FlushPendingPartWAL() path in each backend.
     */
    PG_TRY();
    {
        StartTransactionCommand();
        PushActiveSnapshot(GetTransactionSnapshot());
        if (!DemuxDatabaseRowMatches(&binding))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("pg_partdist demux: managed database identity conflicts with its committed binding")));
        if (empty && empty->version == 1 && empty->bytes == sizeof(*empty) &&
            empty->begin && empty->held && empty->finish && empty->end)
        {
            int decision = empty->begin(&binding);
            empty_scoped = decision == 1;
            if (decision < 0)
                ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                               errmsg("native node recovery identity or fresh control authority is unavailable")));
        }
        if (!empty_scoped && clean && clean->version == 1 && clean->bytes == sizeof(*clean) &&
            clean->begin && clean->held && clean->finish && clean->end)
        {
            native_recovery_attempted = true;
            clean_scoped = clean->begin(&binding) == 1;
        }
        /* Native used-node recovery validates the complete identity-bound
         * inventory itself. In particular, never feed a foreign orig_lsn
         * checkpoint to the legacy scan of this node's unrelated PG WAL. */
        recovery_ok = empty_scoped ? DemuxEmptyInventory() :
                      native_recovery_attempted ? clean_scoped : DemuxCrashRecovery(binding.database_oid);
        if (!FlushAllWritersWithSync())
            recovery_ok = false;
        if (recovery_ok)
            DestroyAllWriters();
        PopActiveSnapshot();
        if (recovery_ok)
            CommitTransactionCommand();
        else
            AbortCurrentTransaction();
    }
    PG_CATCH();
    {
        EmitErrorReport();
        FlushErrorState();
        AbortCurrentTransaction();
        recovery_ok = false;
    }
    PG_END_TRY();

    flush_lsn = GetFlushRecPtr(&tli);
    if (live_reseal && !clean_scoped) recovery_ok = false;
    if (recovery_ok && !SaveDemuxProgress(flush_lsn))
    {
        recovery_ok = false;
        ereport(WARNING, (errmsg("pg_partdist: could not persist demux recovery progress: %m")));
    }

    if (empty_scoped || clean_scoped)
    {
        PG_TRY();
        {
            if (recovery_ok)
            {
                StartTransactionCommand();
                PushActiveSnapshot(GetTransactionSnapshot());
                recovery_ok = DemuxDatabaseRowMatches(&binding) &&
                    (empty_scoped ? DemuxEmptyInventory() && empty->finish(&binding,flush_lsn) :
                                    clean->finish(&binding,flush_lsn));
                PopActiveSnapshot();
                if (recovery_ok) CommitTransactionCommand(); else AbortCurrentTransaction();
                if (recovery_ok) recovery_ok = empty_scoped ? empty->held(&binding) : clean->held(&binding);
            }
            if (recovery_ok && DemuxState)
            {
                LWLockAcquire(DemuxState->lock,LW_EXCLUSIVE);
                DemuxState->node_recovery_ready = true;
                LWLockRelease(DemuxState->lock);
            }
        }
        PG_CATCH();
        {
            EmitErrorReport(); FlushErrorState(); AbortCurrentTransaction(); recovery_ok = false;
        }
        PG_END_TRY();
        if (empty_scoped) empty->end();
        if (clean_scoped) clean->end();
    }

    /* Advance last_processed_lsn to current WAL position */
    if (DemuxState != NULL)
    {
        LWLockAcquire(DemuxState->lock, LW_EXCLUSIVE);
        if (recovery_ok && (DemuxState->last_processed_lsn == InvalidXLogRecPtr ||
            DemuxState->last_processed_lsn < flush_lsn)
           )
            DemuxState->last_processed_lsn = flush_lsn;
        if (recovery_ok && (DemuxState->last_committed_lsn == InvalidXLogRecPtr ||
            DemuxState->last_committed_lsn < flush_lsn)
           )
            DemuxState->last_committed_lsn = flush_lsn;
        DemuxState->worker_active      = false;
        if (!live_reseal)
            DemuxState->recovery_complete = recovery_ok;
        DemuxState->demux_latch        = NULL;
        LWLockRelease(DemuxState->lock);
    }

    if (recovery_ok)
        ereport(LOG, (errmsg("pg_partdist: crash recovery complete, synchronous write path now active")));
    else
        ereport(WARNING, (errmsg("pg_partdist: crash recovery is incomplete; progress was not advanced"),
                          errhint("Preserve the original files and resolve the reported shard recovery error before retrying.")));

    if (!recovery_ok && native_recovery_attempted)
    {
        void **slot = find_rendezvous_variable("partdist_resume_demoted_original_v1");
        if (slot && *slot)
        {
            PG_TRY();
            {
                StartTransactionCommand();
                PushActiveSnapshot(GetTransactionSnapshot());
                ((void (*)(void))*slot)();
                PopActiveSnapshot();
                CommitTransactionCommand();
            }
            PG_CATCH();
            {
                EmitErrorReport();
                FlushErrorState();
                AbortCurrentTransaction();
            }
            PG_END_TRY();
        }
    }
    return recovery_ok;
}

PGDLLEXPORT void
DemuxWorkerMain(Datum arg)
{
    ShardManagedDatabaseProofV1 binding;
    int binding_state;
    bool retry_reseal = false;

    /* Install signal handlers */
    pqsignal(SIGTERM, DemuxSigterm);
    pqsignal(SIGHUP, SignalHandlerForConfigReload);
    BackgroundWorkerUnblockSignals();

    /* A prepared control node can be bound after startup. Stay asleep while
     * native history proves never-enabled instead of unregistering the only
     * recovery worker and requiring an operator restart after DB_BIND. No
     * database is connected and no managed write is admitted in this state. */
    while ((binding_state = DemuxRecoveryBinding(&binding)) == 0)
    {
        if (DemuxState != NULL)
        {
            LWLockAcquire(DemuxState->lock, LW_EXCLUSIVE);
            DemuxState->worker_active = false;
            DemuxState->recovery_complete = true;
            DemuxState->demux_latch = NULL;
            LWLockRelease(DemuxState->lock);
        }
        ResetLatch(MyLatch);
        if (got_sigterm) proc_exit(0);
        (void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                         5000L, PG_WAIT_EXTENSION);
        if (got_sigterm) proc_exit(0);
        CHECK_FOR_INTERRUPTS();
        if (ConfigReloadPending)
        {
            ConfigReloadPending = false;
            ProcessConfigFile(PGC_SIGHUP);
        }
    }
    if (DemuxState != NULL)
    {
        LWLockAcquire(DemuxState->lock, LW_EXCLUSIVE);
        DemuxState->recovery_complete = false;
        LWLockRelease(DemuxState->lock);
    }
    if (binding_state != 1)
    {
        ereport(WARNING, (errmsg("pg_partdist demux: verified managed database binding is unavailable"),
                          errhint("Restore the original committed DB_BIND and matching node history; do not infer a database from filesets.")));
        proc_exit(1);
    }
    /* A removed database fails in InitPostgres before any ParWAL mutation. */
    BackgroundWorkerInitializeConnectionByOid(binding.database_oid, InvalidOid, 0);

    if (!DemuxRecoverBoundNode(binding))
        proc_exit(1);
    /* Legacy recovery has no native seal to renew. */
    if (!DemuxState || !DemuxState->node_recovery_ready)
        proc_exit(0);
    before_shmem_exit(DemuxReleaseResealLatch, (Datum) 0);
    for (;;)
    {
        bool requested;
        ResetLatch(MyLatch);
        CHECK_FOR_INTERRUPTS();
        if (got_sigterm) proc_exit(0);
        if (ConfigReloadPending)
        {
            ConfigReloadPending = false;
            ProcessConfigFile(PGC_SIGHUP);
        }
        LWLockAcquire(DemuxState->lock, LW_EXCLUSIVE);
        DemuxState->reseal_latch = MyLatch;
        requested = DemuxState->reseal_requested;
        DemuxState->reseal_requested = false;
        LWLockRelease(DemuxState->lock);
        if (requested || retry_reseal)
        {
            MemoryContext pass = AllocSetContextCreate(TopMemoryContext, "activation WAL recovery",
                                                       ALLOCSET_DEFAULT_SIZES);
            MemoryContext old = MemoryContextSwitchTo(pass);
            live_reseal = true;
            retry_reseal = !DemuxRecoverBoundNode(binding);
            live_reseal = false;
            MemoryContextSwitchTo(old);
            MemoryContextDelete(pass);
            /* The exclusive proof closes the write gate before draining
             * holders. A failed final quorum barrier must retry even if the
             * activation client goes away while the gate is closed. */
            if (retry_reseal)
                (void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                                 5000L, PG_WAIT_EXTENSION);
        }
        else
            (void) WaitLatch(MyLatch, WL_LATCH_SET | WL_EXIT_ON_PM_DEATH, 0, PG_WAIT_EXTENSION);
    }
}

/* ================================================================== */
/* SQL-callable functions                                               */
/* ================================================================== */

/*
 * count_parwal_records(partition_id OID) → BIGINT
 *
 * Counts valid PartWALRecord records in pg_parwal/<partition_id>/.
 * Reads the fixed-size header and skips the variable-length data payload.
 */
PG_FUNCTION_INFO_V1(pg_partdist_count_parwal_records);
Datum
pg_partdist_count_parwal_records(PG_FUNCTION_ARGS)
{
    Oid           partition_id = PG_GETARG_OID(0);
    char          dirpath[MAXPGPATH];
    int64         total   = 0;
    bool          stopped = false;
    PartWALSegName *segfiles;
    int           nfiles  = 0;
    int           i;

    snprintf(dirpath, MAXPGPATH, "%s/%s/%u",
             DataDir, PARTITION_WAL_DIR, partition_id);

    /* 2026-10-12：全部段、升序（原来最多 256 段，之后的段被漏掉） */
    segfiles = PartWALListSegments(partition_id, &nfiles);

    for (i = 0; i < nfiles && !stopped; i++)
    {
        char          filepath[MAXPGPATH];
        int           fd;
        PartWALRecord rec;
        ssize_t       nb;

        snprintf(filepath, MAXPGPATH, "%s/%s", dirpath, segfiles[i]);
        fd = open(filepath, O_RDONLY, 0);
        if (fd < 0)
            continue;

        while ((nb = read(fd, &rec, sizeof(PartWALRecord)))
               == (ssize_t) sizeof(PartWALRecord))
        {
            if (rec.magic        != PARTWAL_MAGIC ||
                rec.partition_id != partition_id)
            {
                stopped = true;
                break;
            }
            total++;

            /* Skip variable-length payload */
            if (rec.data_len > 0)
            {
                if (lseek(fd, (off_t) rec.data_len, SEEK_CUR) < 0)
                {
                    stopped = true;
                    break;
                }
            }
        }

        close(fd);
    }

    PG_RETURN_INT64(total);
}

/*
 * demux_is_ready() → BOOLEAN
 * Returns true once startup recovery has enabled the synchronous write path.
 */
PG_FUNCTION_INFO_V1(pg_partdist_demux_is_ready);
Datum
pg_partdist_demux_is_ready(PG_FUNCTION_ARGS)
{
    bool ready = false;

    if (DemuxState != NULL)
    {
        LWLockAcquire(DemuxState->lock, LW_SHARED);
        ready = DemuxState->recovery_complete;
        LWLockRelease(DemuxState->lock);
    }
    PG_RETURN_BOOL(ready);
}

PG_FUNCTION_INFO_V1(pg_partdist_node_recovery_ready);
Datum
pg_partdist_node_recovery_ready(PG_FUNCTION_ARGS)
{
    bool ready = false;
    if (DemuxState)
    {
        LWLockAcquire(DemuxState->lock,LW_SHARED);
        ready = DemuxState->node_recovery_ready && DemuxState->recovery_complete;
        LWLockRelease(DemuxState->lock);
    }
    PG_RETURN_BOOL(ready);
}

/*
 * demux_progress() → TABLE(node_name TEXT, last_processed_lsn PG_LSN)
 */
PG_FUNCTION_INFO_V1(pg_partdist_demux_progress);
Datum
pg_partdist_demux_progress(PG_FUNCTION_ARGS)
{
    TupleDesc  tupdesc;
    Datum      values[2];
    bool       nulls[2] = {false, false};
    HeapTuple  tuple;
    XLogRecPtr lsn = InvalidXLogRecPtr;

    if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("function returning record called in context "
                        "that cannot accept type record")));
    tupdesc = BlessTupleDesc(tupdesc);

    if (DemuxState != NULL)
    {
        LWLockAcquire(DemuxState->lock, LW_SHARED);
        lsn = DemuxState->last_committed_lsn;
        LWLockRelease(DemuxState->lock);
    }

    values[0] = CStringGetTextDatum("local");
    if (lsn == InvalidXLogRecPtr)
    {
        nulls[1]  = true;
        values[1] = (Datum) 0;
    }
    else
        values[1] = LSNGetDatum(lsn);

    tuple = heap_form_tuple(tupdesc, values, nulls);
    PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}

/*
 * demux_latency_stats() → TABLE(p50_ms FLOAT, p99_ms FLOAT, avg_ms FLOAT)
 */
PG_FUNCTION_INFO_V1(pg_partdist_demux_latency_stats);
Datum
pg_partdist_demux_latency_stats(PG_FUNCTION_ARGS)
{
    TupleDesc  tupdesc;
    Datum      values[3];
    bool       nulls[3] = {false, false, false};
    HeapTuple  tuple;
    int64      samples[DEMUX_LATENCY_SAMPLES];
    int64      count = 0;
    int64      n, i, j;
    double     sum = 0;
    int64      tmp;

    if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("function returning record called in context "
                        "that cannot accept type record")));
    tupdesc = BlessTupleDesc(tupdesc);

    if (DemuxState != NULL)
    {
        LWLockAcquire(DemuxState->lock, LW_SHARED);
        count = (DemuxState->latency_count < DEMUX_LATENCY_SAMPLES)
                ? DemuxState->latency_count
                : DEMUX_LATENCY_SAMPLES;
        memcpy(samples, DemuxState->latency_buf, count * sizeof(int64));
        LWLockRelease(DemuxState->lock);
    }

    if (count == 0)
    {
        nulls[0] = nulls[1] = nulls[2] = true;
        values[0] = values[1] = values[2] = (Datum) 0;
        tuple = heap_form_tuple(tupdesc, values, nulls);
        PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
    }

    n = count;
    for (i = 1; i < n; i++)
    {
        tmp = samples[i];
        j   = i - 1;
        while (j >= 0 && samples[j] > tmp)
        {
            samples[j + 1] = samples[j];
            j--;
        }
        samples[j + 1] = tmp;
    }

    for (i = 0; i < n; i++)
        sum += (double) samples[i];

    values[0] = Float8GetDatum(samples[n / 2]                / 1000.0);
    values[1] = Float8GetDatum(samples[(int)(n * 99 / 100)]  / 1000.0);
    values[2] = Float8GetDatum(sum / n                       / 1000.0);

    tuple = heap_form_tuple(tupdesc, values, nulls);
    PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}

/*
 * read_all_headers(partition_id OID)
 *   → TABLE(partition_lsn BIGINT, orig_node_lsn PG_LSN)
 */
PG_FUNCTION_INFO_V1(pg_partdist_read_all_headers);
Datum
pg_partdist_read_all_headers(PG_FUNCTION_ARGS)
{
    Oid             partition_id = PG_GETARG_OID(0);
    ReturnSetInfo  *rsinfo        = (ReturnSetInfo *) fcinfo->resultinfo;
    TupleDesc       tupdesc;
    Tuplestorestate *tupstore;
    MemoryContext   old_cxt;
    char            dirpath[MAXPGPATH];
    PartWALSegName *segfiles;
    int             nfiles = 0;
    int             i;

    if (rsinfo == NULL || !IsA(rsinfo, ReturnSetInfo))
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("set-valued function called in context that "
                        "cannot accept a set")));
    if (!(rsinfo->allowedModes & SFRM_Materialize))
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("materialize mode required")));
    if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
        ereport(ERROR,
                (errcode(ERRCODE_DATATYPE_MISMATCH),
                 errmsg("return type must be a row type")));

    old_cxt  = MemoryContextSwitchTo(rsinfo->econtext->ecxt_per_query_memory);
    tupstore = tuplestore_begin_heap(true, false, work_mem);
    rsinfo->returnMode = SFRM_Materialize;
    rsinfo->setResult  = tupstore;
    rsinfo->setDesc    = BlessTupleDesc(tupdesc);
    MemoryContextSwitchTo(old_cxt);

    snprintf(dirpath, MAXPGPATH, "%s/%s/%u",
             DataDir, PARTITION_WAL_DIR, partition_id);

    /* 2026-10-12：全部段、升序（原来最多 256 段，之后的段被漏掉） */
    segfiles = PartWALListSegments(partition_id, &nfiles);
    if (segfiles == NULL)
        PG_RETURN_NULL();

    for (i = 0; i < nfiles; i++)
    {
        char          filepath[MAXPGPATH];
        int           fd;
        PartWALRecord rec;
        ssize_t       nbytes;

        snprintf(filepath, MAXPGPATH, "%s/%s", dirpath, segfiles[i]);
        fd = open(filepath, O_RDONLY);
        if (fd < 0)
            continue;

        while ((nbytes = read(fd, &rec, sizeof(PartWALRecord)))
               == (ssize_t) sizeof(PartWALRecord))
        {
            Datum values[2];
            bool  nulls[2] = {false, false};

            if (rec.magic != PARTWAL_MAGIC || rec.partition_id != partition_id)
            {
                /* Skip variable-length payload before stopping */
                if (rec.data_len > 0)
                    (void) lseek(fd, (off_t) rec.data_len, SEEK_CUR);
                continue;
            }

            values[0] = Int64GetDatum((int64) rec.partition_lsn);
            values[1] = LSNGetDatum(rec.orig_lsn);

            tuplestore_putvalues(tupstore, rsinfo->setDesc, values, nulls);

            /* Skip variable-length payload */
            if (rec.data_len > 0)
            {
                if (lseek(fd, (off_t) rec.data_len, SEEK_CUR) < 0)
                    break;
            }
        }
        close(fd);
    }

    PG_RETURN_NULL();
}

/*
 * demux_flush() → void
 *
 * In parwal-2.0.1 (synchronous write path), PartWAL records are written
 * directly by each backend at ExecutorFinish time.  There is no background
 * worker queue to drain, so this function returns immediately.
 *
 * last_processed_lsn is updated by FlushPendingPartWAL after each write,
 * so callers that check demux_progress() will see consistent values.
 */
PG_FUNCTION_INFO_V1(pg_partdist_demux_flush);
Datum
pg_partdist_demux_flush(PG_FUNCTION_ARGS)
{
    PG_RETURN_VOID();
}
