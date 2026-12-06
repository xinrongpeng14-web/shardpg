/*
 * dtx_pending.c — T4.5：未决 2PC 登记表 + 持久日志 + 决议收敛（清扫/读者问询）
 *
 * 设计脉络见 dtx_pending.h 头注释与 TX_TSO_MVCC_DESING.md §3.3/§4.2。
 * 拉取收敛架构：不依赖决议方推送（广播允许丢失的极限情形 = 从未推送），
 * 一切判决从协调组 leader 的 partdist.dtx_decision 只读问询而来。
 */
#include "postgres.h"

#include "dtx_pending.h"
#include "shard_clog.h"
#include "shard_twophase.h"
#include "shard_visibility.h"
#include "shard_xid.h"
#include "global_mvcc.h"
#include "gxid.h"					/* T7.1：从 gxid 还原本地 xid */
#include "partwal_sync.h"			/* T7.1：判决标记补发 */
#include "partition_wal_header.h"	/* T7.1：XLOG_XACT_* / MARKER 载荷 */

#include "access/htup_details.h"
#include "access/transam.h"
#include "commands/dbcommands.h"
#include "executor/spi.h"
#include "funcapi.h"
#include "libpq-fe.h"
#include "miscadmin.h"
#include "postmaster/interrupt.h"
#include "postmaster/postmaster.h"	/* PostPortNumber */
#include "storage/fd.h"
#include "storage/latch.h"
#include "utils/wait_event.h"
#include "utils/timestamp.h"
#include "port/pg_crc32c.h"
#include "storage/lwlock.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "utils/builtins.h"
#include "nodes/makefuncs.h"
#include "parser/parse_func.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"
#include "utils/resowner.h"
#include "utils/snapmgr.h"
#include "catalog/pg_type.h"
#include "utils/guc.h"			/* P7-N12：GetConfigOption 读 pg_raft.node_id */
#include "access/xact.h"
#include "access/xlog.h"

#include <fcntl.h>
#include <unistd.h>

/* ---- shmem ---- */

/*
 * P7-N86：最近学到的判决环。登记注销之后，本节点仍可能在登记里的分片上读到
 * PREPARED 槽（实测：灌数批次与快照隔离那一步，清扫"收敛 1 笔"之后十几秒内，
 * 快照读与就地闭合仍在同一 (分片, xid) 上看到 PREPARED）。此时本机已经没有登记，
 * 读者只能走就地 in-doubt 闭合 —— 它要从头扫整条分区流，数据一多就超过自连
 * 5 s 的语句超时（N83），读因此卡到下一次重启。判决对一个 gxid 是不可变的，
 * 学到过就记下来，读者撞上这种槽时直接按它补落本地分片 clog。
 */
#define DTX_RECENT_MAX	1024

typedef struct DtxRecentEnt
{
	int64		gxid;
	int32		verdict;		/* 1 = COMMIT, 2 = ABORT */
	int64		cts;
} DtxRecentEnt;

typedef struct DtxPendingCtl
{
	slock_t		mutex;
	int			nused;
	/* Protected by PendingJournalLock, not the spinlock. An uncertain append
	 * must be re-read and synced before another writer can use this cache. */
	bool        journal_dirty;
	bool        journal_known;
	uint64      journal_count;
	pg_crc32c   journal_crc;  /* running CRC, before FIN_CRC32C */
	DtxPendingEntry e[DTX_PENDING_MAX];
    int request_entry;
    int request_pair;
    TimestampTz next_terminal_request;
	int			recent_next;
	DtxRecentEnt recent[DTX_RECENT_MAX];
} DtxPendingCtl;

static DtxPendingCtl *PendingCtl = NULL;
static LWLock *PendingJournalLock = NULL;
#ifdef SHARDPG_FAULT_TESTING
int shardpg_test_dtx_delivery_fault = 0;
#endif

/* ---- 持久日志 ---- */

#define DTX_JRNL_MAGIC	0x44545850	/* 'DTXP' */
#define DTX_JRNL_OPEN	1
#define DTX_JRNL_CLOSE	2
#define DTX_JRNL_CLOSE_PAIRS 3

typedef struct DtxJrnlRec
{
	uint32		magic;
	uint32		kind;
	DtxPendingEntry ent;		/* Legacy CLOSE only used gxid; new CLOSE_PAIRS binds identity and pairs. */
} DtxJrnlRec;

static void
dtx_jrnl_path(char *path, size_t len)
{
	snprintf(path, len, "%s/pg_shard_clog/dtx_pending.jrnl", DataDir);
}

static void
dtx_jrnl_ensure_dir(void)
{
	char		path[MAXPGPATH];

	snprintf(path, MAXPGPATH, "%s/pg_shard_clog", DataDir);
	if (MakePGDirectory(path) == 0)
		fsync_fname(DataDir, true);
	else if (errno != EEXIST)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("pg_partdist: 无法创建目录 \"%s\": %m", path)));
}

/* The witness covers the acknowledged prefix, including records from a
 * pre-checksum installation. A crash may leave independently checksummed
 * records after that prefix, but it cannot shorten or replace the prefix. */
#define DTX_JRNL_CHECKED ((uint32) 1 << 31)

typedef struct DtxJournalWitness
{
	uint64 count;
	pg_crc32c prefix_crc;
	pg_crc32c checksum;
} DtxJournalWitness;

static pg_crc32c
journal_checksum(const void *bytes, Size size)
{
	pg_crc32c crc;
	INIT_CRC32C(crc);
	COMP_CRC32C(crc, bytes, size);
	FIN_CRC32C(crc);
	return crc;
}

static void
journal_publish_witness(uint64 count, pg_crc32c running)
{
	char path[MAXPGPATH], tmp[MAXPGPATH];
	DtxJournalWitness w = {0};
	FILE *fp;

	snprintf(path, sizeof(path), "%s/pg_shard_clog/dtx_pending.witness", DataDir);
	snprintf(tmp, sizeof(tmp), "%s/pg_shard_clog/dtx_pending.witness.tmp", DataDir);
	w.count = count;
	w.prefix_crc = running;
	FIN_CRC32C(w.prefix_crc);
	w.checksum = journal_checksum(&w, offsetof(DtxJournalWitness, checksum));
	fp = AllocateFile(tmp, PG_BINARY_W);
	if (!fp)
		ereport(ERROR, (errcode_for_file_access(), errmsg("cannot create pending journal witness: %m")));
	if (fwrite(&w, sizeof(w), 1, fp) != 1 || fflush(fp) || pg_fsync(fileno(fp)))
	{
		FreeFile(fp);
		ereport(ERROR, (errcode_for_file_access(), errmsg("cannot sync pending journal witness: %m")));
	}
	if (FreeFile(fp) != 0)
		ereport(ERROR, (errcode_for_file_access(), errmsg("cannot close pending journal witness: %m")));
	durable_rename(tmp, path, ERROR);
	PendingCtl->journal_count = count;
	PendingCtl->journal_crc = running;
}

static bool
journal_read_witness(DtxJournalWitness *w)
{
	char path[MAXPGPATH];
	FILE *fp;
	bool valid;

	snprintf(path, sizeof(path), "%s/pg_shard_clog/dtx_pending.witness", DataDir);
	fp = AllocateFile(path, PG_BINARY_R);
	if (!fp)
	{
		if (errno == ENOENT) return false;
		ereport(ERROR, (errcode_for_file_access(), errmsg("cannot open pending journal witness: %m")));
	}
	valid = fread(w, sizeof(*w), 1, fp) == 1 && fgetc(fp) == EOF && !ferror(fp);
	if (FreeFile(fp) || !valid ||
		w->checksum != journal_checksum(w, offsetof(DtxJournalWitness, checksum)))
		ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid pending journal witness")));
	return true;
}

/* 追加一条日志记录；do_fsync=true 时落盘后才返回（OPEN 的持久化点） */
static void
dtx_jrnl_append(uint32 kind, const DtxPendingEntry *ent, bool do_fsync)
{
	char		path[MAXPGPATH];
	int			fd;
	DtxJrnlRec	rec;

	dtx_jrnl_ensure_dir();
	dtx_jrnl_path(path, sizeof(path));

	memset(&rec, 0, sizeof(rec));
	rec.kind = kind | DTX_JRNL_CHECKED;
	rec.ent = *ent;
	rec.magic = journal_checksum(&rec.kind, sizeof(rec) - offsetof(DtxJrnlRec, kind));

	fd = BasicOpenFile(path, O_WRONLY | O_APPEND | PG_BINARY);
	if (fd < 0)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("pg_partdist: 打不开未决 2PC 日志 \"%s\": %m", path)));
	if (lseek(fd, 0, SEEK_END) != (off_t) (PendingCtl->journal_count * sizeof(rec)))
	{
		close(fd);
		ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("pending journal length changed before append")));
	}
	if (write(fd, &rec, sizeof(rec)) != sizeof(rec))
	{
		int			save_errno = errno;

		close(fd);
		errno = save_errno ? save_errno : ENOSPC;
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("pg_partdist: 未决 2PC 日志写入失败: %m")));
	}
	if (do_fsync && pg_fsync(fd) != 0)
	{
		int			save_errno = errno;

		close(fd);
		errno = save_errno;
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("pg_partdist: 未决 2PC 日志 fsync 失败: %m")));
	}
	if (close(fd) != 0)
		ereport(ERROR, (errcode_for_file_access(),
						errmsg("pg_partdist: pending journal close failed: %m")));
	{
		pg_crc32c crc = PendingCtl->journal_crc;
		COMP_CRC32C(crc, &rec, sizeof(rec));
		journal_publish_witness(PendingCtl->journal_count + 1, crc);
	}
}

/* ---- shmem 内部操作（调用方持 mutex） ---- */

static DtxPendingEntry *
pending_find_in(DtxPendingEntry *entries, int64 gxid)
{
	int			i;

	for (i = 0; i < DTX_PENDING_MAX; i++)
		if (entries[i].gxid == gxid)
			return &entries[i];
	return NULL;
}

static DtxPendingEntry *
pending_find_locked(int64 gxid)
{
	return pending_find_in(PendingCtl->e, gxid);
}

/* Pure reducer results; callers raise only after releasing the spinlock. */
#define PENDING_INS_OK			0
#define PENDING_INS_FULL		1	/* 登记表满，整条没登上 */
#define PENDING_INS_PAIRS_FULL	2	/* 合并后分片数超上限，超出的没登上 */
#define PENDING_INS_IDENTITY 3
#define PENDING_INS_INVALID 4

static bool
pending_identity_equal(const DtxPendingEntry *a, const DtxPendingEntry *b)
{
	return a->gxid == b->gxid && a->coord_gsid == b->coord_gsid &&
		a->dtxid == b->dtxid && a->start_ts == b->start_ts;
}

/* Validate before indexing pairs. Old journal bytes are never trusted as an
 * array bound, including during postmaster recovery. */
static bool
pending_entry_valid(const DtxPendingEntry *ent)
{
	int i, j;
	if (ent->gxid == 0 || ent->nxids <= 0 || ent->nxids > DTX_PENDING_MAX_PAIRS)
		return false;
	for (i = 0; i < ent->nxids; i++)
	{
		if (ent->pairs[2*i] == 0 || ent->pairs[2*i+1] < FirstNormalTransactionId)
			return false;
		for (j = 0; j < i; j++)
			if (ent->pairs[2*i] == ent->pairs[2*j] && ent->pairs[2*i+1] == ent->pairs[2*j+1])
				return false;
	}
	return true;
}

static int
pending_insert_into(DtxPendingEntry *entries, int *nused, const DtxPendingEntry *ent)
{
	DtxPendingEntry *slot = pending_find_in(entries, ent->gxid);
	DtxPendingEntry merged;
	int			i,
				j;
	if (!pending_entry_valid(ent)) return PENDING_INS_INVALID;

	if (slot != NULL)
	{
		if (!pending_identity_equal(slot, ent)) return PENDING_INS_IDENTITY;
		merged = *slot;
		/*
		 * ★ P7-N82（2026-10-13）：同一 gxid 在本节点**多次** PREPARE —— Citus 一笔事务
		 * 在同一台 worker 上可以开多条连接（每条连接各自 PREPARE 一个本地事务、带着
		 * 各自写过的分片）。原来这里整条覆盖，后到的登记把先到那条连接的分片清单
		 * 冲掉：判决只落到后者的分片上，前者的分片 clog 永远停在 PREPARED、本机又
		 * 查不到登记，快照读一直报"判决暂时无法确定"（演示二第 4 步红包实测：
		 * w4 上 citus_…_27_6 与 _27_12 两条连接，P096 那份被冲掉，读卡死半小时）。
		 * 改为并集：(shard, sxid) 去重追加。日志重放走同一函数，多条 OPEN 同样并起来。
		 */
		for (i = 0; i < ent->nxids; i++)
		{
			bool		have = false;

			for (j = 0; j < merged.nxids; j++)
				if (merged.pairs[2 * j] == ent->pairs[2 * i] &&
					merged.pairs[2 * j + 1] == ent->pairs[2 * i + 1])
				{
					have = true;
					break;
				}
			if (have)
				continue;
			if (merged.nxids >= DTX_PENDING_MAX_PAIRS)
				return PENDING_INS_PAIRS_FULL;
			merged.pairs[2 * merged.nxids] = ent->pairs[2 * i];
			merged.pairs[2 * merged.nxids + 1] = ent->pairs[2 * i + 1];
			merged.nxids++;
		}
		*slot = merged;
		return PENDING_INS_OK;
	}

	slot = pending_find_in(entries, 0);
	if (slot == NULL)
		return PENDING_INS_FULL;	/* 满了：不覆盖别人（覆盖 = 那笔事务永失收敛通道） */
	(*nused)++;
	*slot = *ent;
	return PENDING_INS_OK;
}

static void
pending_insert_check(int rc, int64 gxid)
{
	/* Refuse before appending OPEN, without partially merging another branch. */
	if (rc == PENDING_INS_FULL)
		elog(ERROR,
			 "pg_partdist: 未决 2PC 登记表已满（%d），gxid=" INT64_FORMAT
			 " cannot register another prepared transaction", DTX_PENDING_MAX, gxid);
	else if (rc == PENDING_INS_PAIRS_FULL)
		elog(ERROR,
			 "pg_partdist: 未决 2PC 登记 gxid=" INT64_FORMAT " 合并后分片数超出上限 %d，"
			 " registration refused without changing existing branches", gxid, DTX_PENDING_MAX_PAIRS);
	else if (rc == PENDING_INS_IDENTITY)
		elog(ERROR, "pg_partdist: pending transaction identity conflicts for gxid=" INT64_FORMAT, gxid);
	else if (rc != PENDING_INS_OK)
		elog(ERROR, "pg_partdist: invalid pending transaction registration for gxid=" INT64_FORMAT, gxid);
}

static void
pending_remove_from(DtxPendingEntry *entries, int *nused, int64 gxid)
{
	DtxPendingEntry *slot = pending_find_in(entries, gxid);

	if (slot != NULL)
	{
		memset(slot, 0, sizeof(*slot));
		(*nused)--;
	}
}

/* A worker can have several native prepared branches with the same gxid.
 * Completing a snapshot removes only its exact pairs. A concurrently added
 * branch survives both live execution and replay of the CLOSE_PAIRS record. */
static int
pending_remove_pairs_from(DtxPendingEntry *entries, int *nused, const DtxPendingEntry *ent)
{
	DtxPendingEntry *slot = pending_find_in(entries, ent->gxid);
	int i, j, kept = 0;
	if (!pending_entry_valid(ent)) return PENDING_INS_INVALID;
	if (!slot) return PENDING_INS_OK;
	if (!pending_identity_equal(slot, ent)) return PENDING_INS_IDENTITY;
	for (i = 0; i < slot->nxids; i++)
	{
		for (j = 0; j < ent->nxids; j++)
			if (slot->pairs[2*i] == ent->pairs[2*j] && slot->pairs[2*i+1] == ent->pairs[2*j+1]) break;
		if (j == ent->nxids)
		{
			slot->pairs[2*kept] = slot->pairs[2*i];
			slot->pairs[2*kept+1] = slot->pairs[2*i+1];
			kept++;
		}
	}
	memset(slot->pairs + 2*kept, 0, (2*DTX_PENDING_MAX_PAIRS - 2*kept)*sizeof(uint32));
	slot->nxids = kept;
	if (kept == 0) pending_remove_from(entries, nused, ent->gxid);
	return PENDING_INS_OK;
}

/* Startup, or recovery of a complete append whose fsync/close reply failed.
 * Never compact an unreadable, partial or semantically inconsistent journal.
 * On first upgrade, bind the structurally validated legacy prefix once. */

static void
dtx_jrnl_load(void)
{
	char		path[MAXPGPATH];
	char        dir[MAXPGPATH];
	FILE	   *fp;
	DtxJrnlRec	rec;
	DtxPendingEntry *entries;
	int			nopen = 0;
	uint64      nrec = 0;
	Size        got;
	bool        malformed = false;
	DtxJournalWitness witness = {0};
	bool witnessed = journal_read_witness(&witness);
	pg_crc32c running;

	INIT_CRC32C(running);

	dtx_jrnl_path(path, sizeof(path));
	fp = AllocateFile(path, PG_BINARY_R);
	if (fp == NULL)
	{
		if (errno == ENOENT && !witnessed && !PendingCtl->journal_known)
		{
			int fd;
			dtx_jrnl_ensure_dir();
			fd = BasicOpenFile(path, O_CREAT | O_EXCL | O_WRONLY | PG_BINARY);
			if (fd < 0 || close(fd) < 0)
				ereport(ERROR, (errcode_for_file_access(), errmsg("cannot initialize pending journal: %m")));
			fp = AllocateFile(path, PG_BINARY_R);
		}
		if (!fp)
			ereport(ERROR, (errcode_for_file_access(),
							errmsg("pg_partdist: pending journal cannot be recovered \"%s\": %m", path)));
	}
	entries = palloc0(sizeof(PendingCtl->e));

	while ((got = fread(&rec, 1, sizeof(rec), fp)) != 0)
	{
		int rc = PENDING_INS_OK;
		nrec++;
		COMP_CRC32C(running, &rec, got);
		if (witnessed && nrec == witness.count)
		{
			pg_crc32c final = running;
			FIN_CRC32C(final);
			if (final != witness.prefix_crc) { malformed = true; break; }
		}
		if (got != sizeof(rec)) { malformed = true; break; }
		if (rec.kind & DTX_JRNL_CHECKED)
		{
			if (!witnessed || rec.magic != journal_checksum(&rec.kind, sizeof(rec) - offsetof(DtxJrnlRec, kind)))
			{ malformed = true; break; }
			rec.kind &= ~DTX_JRNL_CHECKED;
		}
		else if (rec.magic != DTX_JRNL_MAGIC || (witnessed && nrec > witness.count))
		{ malformed = true; break; }
		if (rec.kind == DTX_JRNL_OPEN)
			rc = pending_insert_into(entries, &nopen, &rec.ent);
		else if (rec.kind == DTX_JRNL_CLOSE && rec.ent.gxid != 0)
			pending_remove_from(entries, &nopen, rec.ent.gxid);
		else if (rec.kind == DTX_JRNL_CLOSE_PAIRS)
			rc = pending_remove_pairs_from(entries, &nopen, &rec.ent);
		else
			rc = PENDING_INS_INVALID;
		if (rc != PENDING_INS_OK) { malformed = true; break; }
	}
	if (ferror(fp) || (witnessed && nrec < witness.count)) malformed = true;
	if (FreeFile(fp) != 0) malformed = true;
	if (malformed)
	{
		pfree(entries);
		ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
			 errmsg("pg_partdist: pending journal has unreadable or inconsistent history near record " UINT64_FORMAT, nrec),
			 errdetail("File: %s. No partial replay or compaction was published.", path),
			 errhint("Preserve the journal and native prepared/decision evidence; do not delete or truncate the file.")));
	}
	/* A prior writer may have received an uncertain sync error. Certify the
	 * re-read file and directory before publishing its recovered registration. */
	fsync_fname(path, false);
	snprintf(dir, sizeof(dir), "%s/pg_shard_clog", DataDir);
	fsync_fname(dir, true);
	journal_publish_witness(nrec, running);
	SpinLockAcquire(&PendingCtl->mutex);
	memcpy(PendingCtl->e, entries, sizeof(PendingCtl->e));
	PendingCtl->nused = nopen;
	SpinLockRelease(&PendingCtl->mutex);
	pfree(entries);
	PendingCtl->journal_known = true;
	PendingCtl->journal_dirty = false;
	if (nopen > 0)
		elog(LOG, "pg_partdist: 未决 2PC 日志重放：%d 条待收敛（共 " UINT64_FORMAT " 条记录）",
			 nopen, nrec);
}

/* ---- 对外：shmem 编排 ---- */

void
RequestDtxPendingShmem(void)
{
	RequestAddinShmemSpace(MAXALIGN(sizeof(DtxPendingCtl)));
	RequestNamedLWLockTranche("pg_partdist_pending_journal", 1);
}

void
DtxPendingShmemInit(void)
{
	bool		found;

	PendingCtl = ShmemInitStruct("pg_partdist_dtx_pending",
								 sizeof(DtxPendingCtl), &found);
	PendingJournalLock = &GetNamedLWLockTranche("pg_partdist_pending_journal")[0].lock;
	if (!found)
	{
		memset(PendingCtl, 0, sizeof(DtxPendingCtl));
		SpinLockInit(&PendingCtl->mutex);
		dtx_jrnl_load();
	}
}

/* ---- 对外：登记 / 注销 / 查询 ---- */

void
DtxPendingRegister(int64 gxid, int64 coord_gsid, int64 dtxid,
				   int64 start_ts, int nxids, const uint32 *pairs)
{
	DtxPendingEntry ent;
	DtxPendingEntry *prospective;
	int			rc;
	int         nused;
	bool        same;

	if (gxid == 0 || nxids <= 0 || PendingCtl == NULL)
		return;
	if (nxids > DTX_PENDING_MAX_PAIRS)
		ereport(ERROR,
				(errmsg("pg_partdist: 单事务分片数 %d 超出未决登记上限 %d",
						nxids, DTX_PENDING_MAX_PAIRS)));

	memset(&ent, 0, sizeof(ent));
	ent.gxid = gxid;
	ent.coord_gsid = coord_gsid;
	ent.dtxid = dtxid;
	ent.start_ts = start_ts;
	ent.nxids = nxids;
	memcpy(ent.pairs, pairs, (Size) nxids * 2 * sizeof(uint32));

	/* OPEN, CLOSE_PAIRS and recovery share one interprocess writer lock.
	 * Do not hold the spinlock while allocating or performing file I/O. */
	prospective = palloc(sizeof(PendingCtl->e));
	LWLockAcquire(PendingJournalLock, LW_EXCLUSIVE);
	PG_TRY();
	{
		if (PendingCtl->journal_dirty) dtx_jrnl_load();
		SpinLockAcquire(&PendingCtl->mutex);
		memcpy(prospective, PendingCtl->e, sizeof(PendingCtl->e));
		nused = PendingCtl->nused;
		SpinLockRelease(&PendingCtl->mutex);
		rc = pending_insert_into(prospective, &nused, &ent);
		pending_insert_check(rc, gxid);
		SpinLockAcquire(&PendingCtl->mutex);
		same = memcmp(PendingCtl->e, prospective, sizeof(PendingCtl->e)) == 0;
		SpinLockRelease(&PendingCtl->mutex);
		if (!same)
		{
			PendingCtl->journal_dirty = true;
			dtx_jrnl_append(DTX_JRNL_OPEN, &ent, true);
			SpinLockAcquire(&PendingCtl->mutex);
			memcpy(PendingCtl->e, prospective, sizeof(PendingCtl->e));
			PendingCtl->nused = nused;
			SpinLockRelease(&PendingCtl->mutex);
			PendingCtl->journal_known = true;
			PendingCtl->journal_dirty = false;
		}
	}
	PG_FINALLY(); { LWLockRelease(PendingJournalLock); pfree(prospective); } PG_END_TRY();
}

/* 崩溃恢复的 2PC 段重放路径：日志里通常已有，缺了才补（幂等） */
void
DtxPendingReRegister(int64 gxid, int64 coord_gsid, int64 dtxid,
					 int64 start_ts, int nxids, const uint32 *pairs)
{
	/* The original pre-check raced CLOSE and ignored coordinator identity.
	 * Register now validates and deduplicates under the journal writer lock. */
	DtxPendingRegister(gxid, coord_gsid, dtxid, start_ts, nxids, pairs);
}

void
DtxPendingFinalizePairs(const DtxPendingEntry *completed)
{
	DtxPendingEntry *prospective;
	int nused, rc;
	bool same;
	if (PendingCtl == NULL || completed == NULL) return;
	prospective = palloc(sizeof(PendingCtl->e));
	LWLockAcquire(PendingJournalLock, LW_EXCLUSIVE);
	PG_TRY();
	{
		if (PendingCtl->journal_dirty) dtx_jrnl_load();
		SpinLockAcquire(&PendingCtl->mutex);
		memcpy(prospective, PendingCtl->e, sizeof(PendingCtl->e));
		nused = PendingCtl->nused;
		SpinLockRelease(&PendingCtl->mutex);
		rc = pending_remove_pairs_from(prospective, &nused, completed);
		pending_insert_check(rc, completed->gxid);
		SpinLockAcquire(&PendingCtl->mutex);
		same = memcmp(PendingCtl->e, prospective, sizeof(PendingCtl->e)) == 0;
		SpinLockRelease(&PendingCtl->mutex);
		if (!same)
		{
			/* Preserve the pin until this exact subset's CLOSE is durable. */
			PendingCtl->journal_dirty = true;
			dtx_jrnl_append(DTX_JRNL_CLOSE_PAIRS, completed, true);
			SpinLockAcquire(&PendingCtl->mutex);
			memcpy(PendingCtl->e, prospective, sizeof(PendingCtl->e));
			PendingCtl->nused = nused;
			SpinLockRelease(&PendingCtl->mutex);
			PendingCtl->journal_dirty = false;
		}
	}
	PG_FINALLY(); { LWLockRelease(PendingJournalLock); pfree(prospective); } PG_END_TRY();
}

bool
DtxPendingLookup(int64 gxid, DtxPendingEntry *out)
{
	DtxPendingEntry *slot;
	bool		found = false;

	if (gxid == 0 || PendingCtl == NULL)
		return false;
	SpinLockAcquire(&PendingCtl->mutex);
	slot = pending_find_locked(gxid);
	if (slot != NULL)
	{
		*out = *slot;
		found = true;
	}
	SpinLockRelease(&PendingCtl->mutex);
	return found;
}

/* R-P4-5：pg_raft 回执门经 rendezvous 调用——该 dtxid 是否仍有未决登记 */
bool
DtxPendingContainsDtxid(int64 dtxid)
{
	bool		found = false;
	int			i;

	if (dtxid == 0 || PendingCtl == NULL)
		return false;
	SpinLockAcquire(&PendingCtl->mutex);
	for (i = 0; i < DTX_PENDING_MAX; i++)
		if (PendingCtl->e[i].gxid != 0 && PendingCtl->e[i].dtxid == dtxid)
		{
			found = true;
			break;
		}
	SpinLockRelease(&PendingCtl->mutex);
	return found;
}

int
DtxPendingCount(void)
{
	int			n;

	if (PendingCtl == NULL)
		return 0;
	SpinLockAcquire(&PendingCtl->mutex);
	n = PendingCtl->nused;
	SpinLockRelease(&PendingCtl->mutex);
	return n;
}

/* ---- 决议问询核心（SPI 解析协调组 leader 地址 + libpq 只读 peek） ---- */

/*
 * 返回 0=无从判定 1=COMMIT 2=ABORT。任何失败都按 0 返回（调用方保持未决），
 * 绝不 ERROR —— 这条路径服务读者与清扫，抛错会把只读语句炸掉。
 */
static int
dtx_inquire_core_ex(int64 coord_gsid, int64 dtxid, int64 *cts_out, bool *answered, TimestampTz receipt_deadline);

static int
dtx_inquire_core(int64 coord_gsid, int64 dtxid, int64 *cts_out)
{
	bool		answered;

	return dtx_inquire_core_ex(coord_gsid, dtxid, cts_out, &answered, 0);
}

/*
 * ★ P7-N52（之三，2026-10-04）：answered = 有没有哪个候选给出了**权威**答复。
 * dtx_peek 在协调组 leader 上（排空 apply 之后）查无决议时现在返回一行 verdict=0
 * —— 那是"确实还没决议"；所有候选都只给 0 行（连不上 / 非 leader 且转问也问不到）
 * 则是"不知道"。返回值仍是 0/1/2（清扫等旧调用方语义不变）。
 */
static int
dtx_inquire_core_ex(int64 coord_gsid, int64 dtxid, int64 *cts_out, bool *answered, TimestampTz receipt_deadline)
{
	char		sql[2048];
#define DTX_INQ_MAX_CAND 32
	char		hosts[DTX_INQ_MAX_CAND][128];
	char       *identities[DTX_INQ_MAX_CAND];
	int			ports[DTX_INQ_MAX_CAND];
	int			ncand = 0;
	int			ci;
	char       *database = get_database_name(MyDatabaseId);
	int			verdict = 0;
	bool		spi_ok = false;

	*cts_out = 0;
	*answered = false;

	if (dtxid == 0 || !database)
		return 0;

	/*
	 * 1) 协调组与其 leader 地址。**权威 = 本地 partdist.dtx_participant.
	 * coord_gsid**（§4.2 分支②：master 严格先下发再决议，NULL/无行 ⇒ 决议
	 * 必然未做 ⇒ 按无从判定返回）。登记表里 join 携带的 gsid 只作兜底
	 * （dtx_participant 行被 GC 的窗口）。
	 */
	if (SPI_connect() != SPI_OK_CONNECT)
		return 0;

	/*
	 * ★ P7-N68（2026-10-05）：本机有这笔事务的参与登记、协调组号却为空 ⇒ **权威的
	 * "还没决议"**。master 严格"先把协调组号下发到全部参与者、全部成功才取
	 * commit_ts 并决议"（任一下发失败 dtx_remote_scalar 即 ERROR、本事务中止）；决议的 commit_ts 必然晚于此刻
	 * 读者的快照，按不可见处理正确。原来这里因为一个候选都没有而算作"没问到"，读者
	 * 报可重试错误 —— master 在决议前就失败的孤儿 PREPARED（断电时很常见）要等 Citus
	 * 恢复回滚才消失，期间碰到同一行的读写全部失败（实测回归里转账连续 30 次失败）。
	 */
	if (coord_gsid <= 0)
	{
		snprintf(sql, sizeof(sql),
				 "SELECT bool_and(coord_gsid IS NULL) FROM partdist.dtx_participant "
				 " WHERE dtxid = %lld", (long long) dtxid);
		if (SPI_execute(sql, true, 0) == SPI_OK_SELECT && SPI_processed == 1)
		{
			bool		isnull;
			Datum		d = SPI_getbinval(SPI_tuptable->vals[0],
										  SPI_tuptable->tupdesc, 1, &isnull);

			if (!isnull && DatumGetBool(d))
			{
				SPI_finish();
				*answered = true;
				return 0;
			}
		}
	}

	/*
	 * ★ 2026-08-17（R-P4-14）：候选是**协调组全部成员**（primary +
	 * secondary_nodes），不再只认 partition_map.primary_node。
	 *
	 * 原因：本函数按 partition_map 的"登记主"寻址，而 dtx_peek 内部按 raft
	 * 的 state='leader' 门控 —— 两个"主"的概念不同步。协调组切主后，raft 侧
	 * 立刻有了新 leader，partition_map 却要走"自选举→上报→group0→回落"才更新；
	 * 窗口期内问询打到旧主：要么连不上（旧主正是被杀那个），要么连上了但它已
	 * 不是 leader ⇒ dtx_peek 返回 0 行 ⇒ 判决永远学不到。实测表现为 Q3
	 * "决议明明写了、60s + 主动 drain 都救不回来"。
	 *
	 * primary 仍排在最前（pri=0），命中率最高；失败才依次退到 secondary。
	 * 全部返 0 时语义不变（保持未决），不引入推定中止。
	 */
	snprintf(sql, sizeof(sql),
			 "SELECT g.gsid, n.hostname, n.port, jsonb_build_object("
             "'cluster_uuid',i.j->>'cluster_uuid','node_id',n.node_id,"
             "'system_identifier',i.j->>'system_identifier',"
             "'incarnation',i.j->>'incarnation')::text FROM ("
			 "  SELECT x.gsid FROM ("
			 "    SELECT 1 AS pri, dp.coord_gsid AS gsid "
			 "      FROM partdist.dtx_participant dp "
			 "     WHERE dp.dtxid = %lld AND dp.coord_gsid IS NOT NULL AND %s "
			 "    UNION ALL SELECT 2, %lld WHERE %lld > 0"
			 "  ) x ORDER BY x.pri LIMIT 1) g "
			 "  JOIN partdist.partition_map p ON p.partition_id = g.gsid "
			 "  JOIN LATERAL (SELECT 0 AS pri, p.primary_node AS nid "
			 "                UNION ALL "
			 "                SELECT 1, s.nid FROM unnest(p.secondary_nodes) AS s(nid)"
			 "               ) c ON true "
			 "  JOIN partdist.node_map n ON n.node_id = c.nid "
			 " CROSS JOIN LATERAL (SELECT partdist.pg_raft_registered_node_identity(n.node_id) j) i "
             " WHERE i.j->>'state'='active' AND i.j->>'hostname'=n.hostname "
             " AND (i.j->>'port')::integer=n.port "
             " ORDER BY c.pri, n.node_id LIMIT %d",
			 (long long) dtxid, receipt_deadline ? "false" : "true", (long long) coord_gsid, (long long) coord_gsid,
			 DTX_INQ_MAX_CAND);
	if (SPI_execute(sql, true, DTX_INQ_MAX_CAND) == SPI_OK_SELECT)
	{
		uint64		r;

		for (r = 0; r < SPI_processed && ncand < DTX_INQ_MAX_CAND; r++)
		{
			bool		isnull;
			Datum		gd = SPI_getbinval(SPI_tuptable->vals[r],
										   SPI_tuptable->tupdesc, 1, &isnull);
			char	   *h = SPI_getvalue(SPI_tuptable->vals[r],
										 SPI_tuptable->tupdesc, 2);
			Datum		pd;
			bool		pnull;

			if (isnull || h == NULL || strlen(h) >= sizeof(hosts[ncand]))
				continue;
			pd = SPI_getbinval(SPI_tuptable->vals[r],
							   SPI_tuptable->tupdesc, 3, &pnull);
			if (pnull || DatumGetInt32(pd) <= 0)
				continue;
			coord_gsid = DatumGetInt64(gd);
            {
                char *identity = SPI_getvalue(SPI_tuptable->vals[r],SPI_tuptable->tupdesc,4);
                if (identity == NULL) continue;
                identities[ncand] = SPI_palloc(strlen(identity)+1);
                strcpy(identities[ncand], identity);
            }
			strlcpy(hosts[ncand], h, sizeof(hosts[ncand]));
			ports[ncand] = DatumGetInt32(pd);
			ncand++;
			spi_ok = true;
		}
	}
	SPI_finish();
	if (!spi_ok || ncand <= 0 || coord_gsid <= 0)
		return 0;

	/*
	 * 2) 只读 peek，逐个候选试到学到判决为止（0 行 = 该节点无从应答：非
	 * leader、或组内也没这条决议）。连不上就换下一个 —— 被杀的旧主正是
	 * 最常见的第一候选。
	 */
	for (ci = 0; ci < ncand && verdict != 1 && verdict != 2; ci++)
	{
        char portstr[16];
        const char *keys[] = {"host","port","dbname","user","connect_timeout","options",NULL};
        const char *values[] = {hosts[ci],portstr,database,"postgres","2","-c statement_timeout=2000",NULL};
		PGconn	   *conn;
		PGresult   *res;

        if (receipt_deadline)
        {
            long remaining = TimestampDifferenceMilliseconds(GetCurrentTimestamp(), receipt_deadline);
            int64 receipt;
            int timeout;
            char *query;

            if (remaining <= 0) break;
            query = psprintf("SELECT COALESCE((SELECT CASE WHEN verdict=1 AND commit_ts>0 THEN commit_ts "
                             "WHEN verdict=2 AND commit_ts=0 THEN -1 ELSE 0 END "
                             "FROM partdist.dtx_peek_identity(%s::jsonb," INT64_FORMAT "," INT64_FORMAT ")),0)",
                             quote_literal_cstr(identities[ci]),coord_gsid,dtxid);
            /* Give every remaining member a turn while allowing a slow
             * committed-history read its normal statement budget. */
            timeout = Min(10000L, Max(1L,remaining / (ncand - ci)));
            receipt = DtxReadReceipt(hosts[ci],ports[ci],query,timeout);
            pfree(query);
            if (receipt > 0 || receipt == -1)
            {
                verdict = receipt > 0 ? 1 : 2;
                *cts_out = Max(receipt,0);
                *answered = true;
            }
            continue;
        }
        snprintf(portstr,sizeof(portstr),"%d",ports[ci]);
        conn = PQconnectdbParams(keys,values,0);
		if (PQstatus(conn) != CONNECTION_OK)
		{
			PQfinish(conn);
			continue;
		}
		snprintf(sql, sizeof(sql),
				 "SELECT verdict, commit_ts FROM partdist.dtx_peek_identity(%s::jsonb,%lld,%lld)",
                 quote_literal_cstr(identities[ci]), (long long) coord_gsid, (long long) dtxid);
		res = PQexec(conn, sql);
		if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1 &&
            PQnfields(res) == 2 && !PQgetisnull(res,0,0) && !PQgetisnull(res,0,1))
		{
			verdict = atoi(PQgetvalue(res, 0, 0));
			*cts_out = strtoll(PQgetvalue(res, 0, 1), NULL, 10);
            if ((verdict==1 && *cts_out>0) || (verdict==2 && *cts_out==0))
                *answered = true;
            else {verdict=0;*cts_out=0;}
		}
		PQclear(res);
		PQfinish(conn);
	}
    for(ci=0;ci<ncand;ci++) pfree(identities[ci]);
	if (verdict != 1 && verdict != 2)
		return 0;
	return verdict;
}

/* Recovery of an ambiguous client COMMIT must use exactly the first shard
 * that received the request. Only its verified terminal record can turn the
 * missing acknowledgement into a successful client response. */
int64
DtxWaitOriginalReceipt(int64 coord_gsid, int64 xid, TimestampTz deadline)
{
    long delay = 100;
    MemoryContext scratch;
    MemoryContext parent = CurrentMemoryContext;
    int64 result = 0;

    if (coord_gsid <= 0 || xid <= 0) return 0;
    scratch = AllocSetContextCreate(parent, "DTX original receipt", ALLOCSET_SMALL_SIZES);
    for (;;)
    {
        bool answered;
        int64 cts;
        int verdict;
        long remaining;

        CHECK_FOR_INTERRUPTS();
        if (GetCurrentTimestamp() >= deadline) break;
        MemoryContextSwitchTo(scratch);
        PushActiveSnapshot(GetTransactionSnapshot());
        verdict = dtx_inquire_core_ex(coord_gsid, xid, &cts, &answered, deadline);
        PopActiveSnapshot();
        MemoryContextSwitchTo(parent);
        MemoryContextReset(scratch);
        if (answered && (verdict == 1 || verdict == 2))
        {
            result = verdict == 1 ? cts : -1;
            break;
        }
        remaining = TimestampDifferenceMilliseconds(GetCurrentTimestamp(), deadline);
        if (remaining <= 0) break;
        (void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                         Min(remaining,delay), PG_WAIT_EXTENSION);
        ResetLatch(MyLatch);
        delay = Min(2 * delay, 1000L);
    }
    MemoryContextDelete(scratch);
    return result;
}

/* 学到判决：整笔（本节点全部 pairs）幂等落分片 clog + 注销 */
/*
 * dtx_replicate_verdict —— T7.1（R-P6-15）：把刚落进本地分片 clog 的判决
 * 补一条 MARKER 进分区流，让副本得到同一本账。
 *
 * ★ 为什么补在这里，而不是在 COMMIT PREPARED 那一步。
 *
 * 缺陷现场（R-P6-15，2026-09-06 多分片演示实测）：阶段 3 的终局标记由
 * `dtx_participant.c` 在 `COMMIT PREPARED` 的钩子里发，载荷走
 * `PartWALBuildMarkerPayload()` 组装 —— 而那个函数按 `ShardXidXactCount() > 0`
 * 决定带不带分片 xid 尾，`COMMIT PREPARED` 跑在**另一个没碰过分片表的事务**里，
 * 计数恒 0 ⇒ 24 字节旧格式 ⇒ 回放侧 `sxid` 非法、`ShardClogSetVerdict` 被跳过
 * （`shard_replay.c` 的 `TransactionIdIsNormal(sxid)` 分支）⇒ **副本的分片 clog
 * 对每笔跨分片事务永远停在 PREPARED**；等协调组的 DECISION 被 FORGET 回收、
 * `pg_dist_transaction` 也 GC 掉之后，`dtx_close_indoubt` 四级全落空 ⇒
 * 切主后那些**已经提交成功的行在新主上永久不可见**。
 *
 * 那为什么不是在 COMMIT PREPARED 处把分片 xid 补上就好？因为那里还缺**第二个
 * 权威值**：判决的 `commit_ts`。COMMIT PREPARED 的钩子跑在决议之后，但本节点
 * 未必已经收到决议广播；就地 `TsoMarkerCommitTs()` 取到的是一个**新号**，
 * 比决议的 commit_ts 晚。用它落副本的分片 clog，会让同一行在 leader 与
 * follower 上对同一快照可见性不同 —— 把"永久不可见"换成"偶发不一致"，
 * 不是修复。
 *
 * 判决落账这一刻则两个值都是权威的：分片 xid 来自未决登记的 pairs（PREPARE 时
 * 与 2PC 状态段一起 fsync，"prepared 存在 ⇒ 登记必在"），commit_ts 就是本函数
 * 正在往本地分片 clog 里写的那一个。**leader 写什么，副本就收到什么**，
 * 由构造保证一致。三条调用路径（广播接收 `dtx_apply_decision`、清扫工作者、
 * 恢复守护）都是普通 backend，可以安全地开 writer、取 PartWALCtl 锁、发提案。
 *
 * 失败返回 false：调用方保留未决登记，不发布本地终局，不发送完成回执。
 * 异步 commit 分发可以重试，但成功回执必须覆盖各分片自己的多数派。
 * 最典型的失败是**本节点已不是该分片的主**（切主后由恢复守护补判决，R-P4-9 的
 * 场景）——写栅栏会拒，这正是它该拒的：陈旧主不得再往流里写。
 */
static int replicate_fail_streak = 0;	/* 本 backend 连续复制失败次数（成功即清零） */

/* The pending gxid is a VACU logical transaction id. Its low bits are not
 * the original PostgreSQL xid. Resolve the physical writer from the committed
 * PREPARE chain and bind it to this exact pending branch and canonical CTS. */
static bool
dtx_pending_original_gxid(const DtxPendingEntry *ent, int pair,
                         int verdict, int64 cts, uint64 *origin)
{
    Oid types[7]={OIDOID,INT8OID,INT8OID,INT8OID,INT8OID,INT4OID,INT8OID};
    Datum args[7]={ObjectIdGetDatum(ent->pairs[2*pair]),
        Int64GetDatum(ent->pairs[2*pair+1]),Int64GetDatum(ent->start_ts),
        Int64GetDatum(ent->dtxid),Int64GetDatum(ent->coord_gsid),
        Int32GetDatum(verdict),Int64GetDatum(cts)};
    volatile bool found=false;
    *origin=0;
    if(SPI_connect()!=SPI_OK_CONNECT) return false;
    PG_TRY();
    {
        if(SPI_execute_with_args(
            "SELECT transport_gxid FROM partdist.prepared_branch_decision($1,$2,$3) "
            "WHERE dtxid=$4 AND coord_gsid=$5 AND verdict=$6 AND commit_ts=$7",
            7,types,args,NULL,false,1)==SPI_OK_SELECT && SPI_processed==1)
        {
            bool isnull;
            Datum v=SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull);
            if(!isnull) {*origin=(uint64)DatumGetInt64(v);found=(*origin!=0);}
        }
    }
    PG_FINALLY(); {SPI_finish();} PG_END_TRY();
    return found;
}

static bool
dtx_replicate_verdict(const DtxPendingEntry *ent, int verdict, int64 cts, uint64 *original_writer)
{
	char		   *payload = NULL;
	uint32			payload_len = 0;
	uint8			op;
	int				i;
	bool			appended = false;
	volatile bool	ok = true;
	int				touched_before;
	volatile int	prev_no_diverge = -1;
	MemoryContext oldcxt = CurrentMemoryContext;
	ResourceOwner oldowner = CurrentResourceOwner;

	if (ent->nxids != 1 || (verdict != 1 && verdict != 2) ||
        (verdict == 1 ? cts <= 0 : cts != 0))
		return false;

	op = (verdict == 1) ? XLOG_XACT_COMMIT : XLOG_XACT_ABORT;
	touched_before = PartWALTouchedCount();

	payload = PartWALBuildVerdictMarker(ent->start_ts,
											verdict == 1 ? cts : 0,
											&payload_len);
	BeginInternalSubTransaction(NULL);
	PG_TRY();
	{

		for (i = 0; i < ent->nxids; i++)
		{
			Oid				shard = (Oid) ent->pairs[2 * i];
			TransactionId	sxid = (TransactionId) ent->pairs[2 * i + 1];
            uint64 origin;
            ShardClogSlot slot;

			if (!OidIsValid(shard) || !TransactionIdIsNormal(sxid))
				ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("invalid pending branch identity")));
            if (!dtx_pending_original_gxid(ent,i,verdict,cts,&origin))
                ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                    errmsg("original prepared branch and canonical verdict are not yet verified")));
            if (!ShardClogReadSlot(shard,sxid,&slot) || slot.start_ts!=(uint64)ent->start_ts ||
                (slot.global_xid!=(uint64)ent->gxid && slot.global_xid!=origin))
                ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),
                    errmsg("pending branch clog identity differs from its committed PREPARE")));
            *original_writer=origin;

			PartWALAppendMarkerForOriginShardXid(shard, origin, op,
										   payload, payload_len, sxid);

			/*
			 * ★ 必须登记"触达"，否则下面的 flush 不会提议这条记录。
			 * `PartWALAppendMarkerForShardXid` 只把字节写进**本地段**并 fsync；
			 * 送进 Raft 是 `PartWALFlush` 干的，而它只遍历本事务触达过的分区
			 * （`partwal_my_touched`）。漏了这一步的现象很具体：leader 的段流
			 * 里有这条 32 字节判决标记，**副本的段流里没有**（实测 leader 7 条 /
			 * follower 6 条），副本的分片 clog 因此停在 PREPARED ——
			 * 与没修之前一模一样，但原因完全不同。
			 * `dtx_participant.c` 的阶段 3 也是这么配对写的。
			 */
			PartWALNoteMetadataPartition(shard);
			appended = true;
		}

		/*
		 * 尽力复制一轮。不 flush 的话标记只躺在本地段里，副本要等下一笔
		 * 写入才顺带收到 —— 而"下一笔写入"可能永远不来（尤其是切主前的
		 * 最后一笔事务，恰恰是最需要它的那笔）。
		 */
		if (appended)
		{
			/* P7-N97：只有判决标记的那几个分区，复制失败（如刚失去领导权）不打分叉标记 */
			prev_no_diverge = PartWALSetNoDivergeFrom(touched_before);
			PartWALFlush(InvalidXLogRecPtr, false);
			PartWALSetNoDivergeFrom(prev_no_diverge);
		}
		ReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldcxt);
		CurrentResourceOwner = oldowner;
		replicate_fail_streak = 0;
	}
	PG_CATCH();
	{
		ErrorData  *ed;

		PartWALSetNoDivergeFrom(prev_no_diverge);
		MemoryContextSwitchTo(oldcxt);
		ed = CopyErrorData();
		FlushErrorState();
		RollbackAndReleaseCurrentSubTransaction();
		MemoryContextSwitchTo(oldcxt);
		CurrentResourceOwner = oldowner;

		/*
		 * ★ P7-N51（2026-10-03）：撤回本次登进 touched 表的分区。不撤的话，调用方（常常是
		 * 一条只读查询的可见性挂钩在闭合 in-doubt）自己的提交点 flush 会再复制一遍它、
		 * 照样被写栅栏拒 ⇒ **只读 SELECT 报错**（演示二断电后实测：w1 丢了组 104517 的主，
		 * 之后对 wallet 的每一次查询都 ERROR）。标记字节留在本地流里当孤儿，清扫时重试。
		 */
		PartWALTouchedTruncate(touched_before);
        if (ed->sqlerrcode == ERRCODE_QUERY_CANCELED) ReThrowError(ed);

		/*
		 * ★ P7-N12（2026-09-17）：这里原先只告警、调用方照样注销未决登记。
		 * 后果不是"副本晚点拿到判决"，而是**永远拿不到**：注销 ⇒ 本节点回执
		 * ⇒ 协调组收齐回执 FORGET 决议；本节点丢主后接任的新主手里只有
		 * PREPARED，升主序列的 dtx_close_indoubt 四级全查不到 ⇒ 已提交的行
		 * 在新主上永久不可见（跨组转账验收：切主后账户总额 24000→23998→23999，
		 * 旧主日志正是 `判决标记未能复制给副本 … record 381 未达多数派`）。
		 * 现在返回 false，由调用方**保留登记**——回执门（R-P4-5）随之关着，
		 * 决议不会被遗忘，新主升主时问得到。
		 */
		/* 限流：登记保留后清扫每轮都会重试，失败时只有第 1、每第 50 次打 WARNING，其余 LOG */
		replicate_fail_streak++;
		ereport((replicate_fail_streak == 1 || replicate_fail_streak % 50 == 0) ? WARNING : LOG,
				(errmsg("pg_partdist: 判决标记未能复制给副本（gxid=%lld，连续第 %d 次）：%s",
						(long long) ent->gxid, replicate_fail_streak, ed->message),
				 errdetail("本地终局等待多数派复制；未决登记保留（挡住回执与决议 FORGET），"
						   "清扫时重试复制；本节点若已不是该分片的主，待已提交终局在本地持久回放并核验后再注销。"),
				 errhint("本节点若已不是该分片的主，这是写栅栏的正常拒绝。")));
		FreeErrorData(ed);
		ok = false;
	}
	PG_END_TRY();

	if (payload != NULL)
		pfree(payload);
	return ok;
}

/* The route can lag an election. Only the actual local consensus leader may
 * propose; every other role must adopt the independently committed terminal.
 * This is a dispatch choice, not a permission to close: the append fence or
 * exact replay proof still decides, including a leadership race after here. */
static bool
dtx_pending_branch_moved(Oid shard)
{
    Oid types[1] = {OIDOID};
    Datum args[1] = {ObjectIdGetDatum(shard)};
    volatile bool moved = true;

    if (!OidIsValid(shard) || SPI_connect() != SPI_OK_CONNECT) return true;
    PG_TRY();
    {
        if (SPI_execute_with_args(
                "SELECT EXISTS (SELECT FROM partdist.shard_identity si "
                "JOIN partdist.pg_raft_group_status() s ON s.group_id=si.global_shard_id "
                "WHERE si.local_oid=$1 AND s.state='leader')",
                1,types,args,NULL,false,1)==SPI_OK_SELECT && SPI_processed==1)
        {
            bool isnull;
            Datum value=SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull);
            moved=isnull || !DatumGetBool(value);
        }
    }
    PG_FINALLY(); { SPI_finish(); }
    PG_END_TRY();
    return moved;
}

typedef struct DtxPendingReplayScope
{
    const DtxPendingEntry *entry;
    int pair;
    int verdict;
    int64 cts;
} DtxPendingReplayScope;

static const DtxPendingReplayScope *pending_replay_scope;

/* Invoked by the pending-delivery verifier after comparing and syncing the
 * exact committed PREPARE and terminal ParWAL records. The original native
 * writer already owns the prepared heap changes and their PG WAL. It can
 * persist the matching verdict while its native PREPARE still prevents
 * physical role restoration. Other replicas must finish physical replay.
 * This updates no replay checkpoint and grants no service readiness. */
PG_FUNCTION_INFO_V1(partdist_pending_finish_native_terminal);
Datum
partdist_pending_finish_native_terminal(PG_FUNCTION_ARGS)
{
    const DtxPendingReplayScope *scope = pending_replay_scope;
    uint64 transport = (uint64) PG_GETARG_INT64(0);
    Oid shard;
    TransactionId sxid, native_xid;
    uint16 node;
    ShardClogSlot slot;
    bool committed;
    TimestampTz reload = PgReloadTime;

    if (!scope || !superuser() || !enableFsync || ConfigReloadPending)
        PG_RETURN_BOOL(false);
    shard = scope->entry->pairs[2 * scope->pair];
    sxid = scope->entry->pairs[2 * scope->pair + 1];
    native_xid = ShardCommitPreparedNativeXid(shard, sxid);
    node = PartDistLocalNodeId();
    if (!node || !TransactionIdIsNormal(native_xid) ||
        transport != MakeGlobalXid(node, native_xid) ||
        !ShardClogReadSlotRaw(shard, sxid, &slot) ||
        slot.start_ts != (uint64) scope->entry->start_ts || slot.parent_xid ||
        (slot.global_xid != (uint64) scope->entry->gxid && slot.global_xid != transport))
        PG_RETURN_BOOL(false);
    committed = scope->verdict == 1;
    if (!ShardXidDecisionWrite(shard, sxid, scope->entry->gxid, transport,
                               slot.start_ts, committed, scope->cts))
        PG_RETURN_BOOL(false);
    PG_RETURN_BOOL(ShardClogVerifyAndSyncVerdict(shard, sxid, scope->entry->gxid,
                   transport, slot.start_ts, committed, scope->cts) &&
                   enableFsync && !ConfigReloadPending && PgReloadTime == reload);
}

static bool
dtx_pending_branch_replayed(const DtxPendingEntry *ent, int pair, int verdict, int64 cts)
{
	char q[320];
	volatile bool proved = false;
    DtxPendingReplayScope scope = {ent, pair, verdict, cts};
    const DtxPendingReplayScope *previous = pending_replay_scope;
	if (SPI_connect() != SPI_OK_CONNECT) return false;
    pending_replay_scope = &scope;
	PG_TRY();
	{
		bool isnull;
		snprintf(q,sizeof(q),"SELECT partdist.pending_verdict_replayed(%u::oid,%lld::bigint,"
			"%u::bigint,%lld::bigint,%d,%lld::bigint,%lld::bigint,%lld::bigint)",ent->pairs[2*pair],
			(long long)ent->gxid,ent->pairs[2*pair+1],(long long)ent->start_ts,verdict,(long long)cts,
			(long long)ent->dtxid,(long long)ent->coord_gsid);
		if (SPI_execute(q,false,1)==SPI_OK_SELECT && SPI_processed==1)
		{
			Datum d=SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull);
			proved=!isnull && DatumGetBool(d);
		}
	}
	PG_FINALLY(); { pending_replay_scope = previous; SPI_finish(); } PG_END_TRY();
	return proved;
}

/*
 * 学到判决：整笔（本节点全部 pairs）幂等落分片 clog；复制给副本成功才注销登记。
 * 返回是否已注销（P7-N12：复制失败 ⇒ 登记保留，调用方按各自语境处置）。
 */
static void
dtx_recent_remember(int64 gxid, int verdict, int64 cts)
{
	int			i;

	if (gxid == 0 || PendingCtl == NULL || (verdict != 1 && verdict != 2))
		return;
	SpinLockAcquire(&PendingCtl->mutex);
	for (i = 0; i < DTX_RECENT_MAX; i++)
		if (PendingCtl->recent[i].gxid == gxid)
			break;
	if (i == DTX_RECENT_MAX)
	{
		i = PendingCtl->recent_next;
		PendingCtl->recent_next = (i + 1) % DTX_RECENT_MAX;
	}
	PendingCtl->recent[i].gxid = gxid;
	PendingCtl->recent[i].verdict = verdict;
	PendingCtl->recent[i].cts = (verdict == 1) ? cts : 0;
	SpinLockRelease(&PendingCtl->mutex);
}

int
DtxRecentVerdict(int64 gxid, int64 *cts_out)
{
	int			verdict = 0;
	int			i;

	*cts_out = 0;
	if (gxid == 0 || PendingCtl == NULL)
		return 0;
	SpinLockAcquire(&PendingCtl->mutex);
	for (i = 0; i < DTX_RECENT_MAX; i++)
		if (PendingCtl->recent[i].gxid == gxid)
		{
			verdict = PendingCtl->recent[i].verdict;
			*cts_out = PendingCtl->recent[i].cts;
			break;
		}
	SpinLockRelease(&PendingCtl->mutex);
	return verdict;
}

bool
DtxPendingReferences(Oid shard, TransactionId sxid)
{
    int i, j;
    bool found = false;
    if (!PendingCtl) return false;
    SpinLockAcquire(&PendingCtl->mutex);
    for (i = 0; i < DTX_PENDING_MAX && !found; i++)
        if (PendingCtl->e[i].gxid)
            for (j = 0; j < PendingCtl->e[i].nxids; j++)
                if (PendingCtl->e[i].pairs[2*j] == shard &&
                    PendingCtl->e[i].pairs[2*j+1] == sxid)
                { found = true; break; }
    SpinLockRelease(&PendingCtl->mutex);
    return found;
}

static bool
dtx_pending_apply_verdict(const DtxPendingEntry *ent, int verdict, int64 cts)
{
	int			i;
	int			nbad = 0;
    bool replayed[DTX_PENDING_MAX_PAIRS]={false};
    uint64 original_writer[DTX_PENDING_MAX_PAIRS]={0};
    if (!pending_entry_valid(ent) || (verdict!=1 && verdict!=2) ||
        (verdict==1 ? cts<=0 : cts!=0)) return false;

#ifdef SHARDPG_FAULT_TESTING
    /* Only the disposable fault build exposes this boundary. No synthetic
     * decision is accepted: the original coordinator decision and native
     * prepared state remain available for the ordinary recovery retry. */
    if (shardpg_test_dtx_delivery_fault == 1)
        return false;
    if (shardpg_test_dtx_delivery_fault == 2)
    {
        errno = ENOSPC;
        ereport(ERROR, (errcode_for_file_access(),
                       errmsg("disposable test: transaction verdict write failed: %m")));
    }
#endif

    /* A terminal clog slot is published only after the verdict reaches each
     * affected shard's own quorum. Failed delivery keeps the pending entry. */
    for (i = 0; i < ent->nxids; i++)
    {
        if (dtx_pending_branch_moved(ent->pairs[2*i]))
        {
            if (!dtx_pending_branch_replayed(ent,i,verdict,cts)) return false;
            replayed[i]=true;
        }
        else
        {
            DtxPendingEntry branch = *ent;
            branch.nxids = 1;
            memset(branch.pairs,0,sizeof(branch.pairs));
            branch.pairs[0] = ent->pairs[2*i];
            branch.pairs[1] = ent->pairs[2*i+1];
            if (!dtx_replicate_verdict(&branch,verdict,cts,&original_writer[i])) return false;
        }
    }

	for (i = 0; i < ent->nxids; i++)
        if (!replayed[i] && !ShardXidDecisionWrite(ent->pairs[2*i], ent->pairs[2*i+1],
                                   ent->gxid, original_writer[i], ent->start_ts,
                                   verdict == 1, verdict == 1 ? cts : 0))
            return false;

	/* P7-N86 诊断：落完立刻回读，槽位没变成终局就说出来 */
	for (i = 0; i < ent->nxids; i++)
		if (ShardClogReadStatus((Oid) ent->pairs[2 * i],
								(TransactionId) ent->pairs[2 * i + 1])
			!= (verdict == 1 ? TXN_COMMITTED : TXN_ABORTED))
			nbad++;
	if (nbad > 0)
	{
		elog(WARNING, "pg_partdist: gxid=%lld 判决落分片 clog 后回读，%d/%d 个槽位不是终局（P7-N86）",
			 (long long) ent->gxid, nbad, ent->nxids);
		return false;
	}

	dtx_recent_remember(ent->gxid, verdict, cts);
	DtxPendingFinalizePairs(ent);
	return true;
}

/* ---- 清扫（backend 语境） ---- */

/* Select one original pair across all sweeps on this postmaster. A normal
 * local leader, a missing native PREPARE or an unknown outcome needs no RPC.
 * No physical verification lock is held across the remote request. */
static void
dtx_request_moved_terminal(void)
{
    Oid types[] = {OIDOID, INT8OID, INT8OID, INT8OID, INT8OID, INT8OID};
    Datum args[lengthof(types)];
    TimestampTz now = GetCurrentTimestamp();
    Oid shard = InvalidOid;
    TransactionId sxid = InvalidTransactionId;
    int64 sts = 0, tx = 0, coord = 0;
    TransactionId native_xid;
    Oid fn;
    uint16 node;

    if (!superuser() || IsTransactionBlock() || IsSubTransaction() ||
        TransactionIdIsValid(GetTopTransactionIdIfAny()))
        return;
    SpinLockAcquire(&PendingCtl->mutex);
    if (PendingCtl->nused && now >= PendingCtl->next_terminal_request)
    {
        for (int i = 0; i < DTX_PENDING_MAX; i++)
        {
            DtxPendingEntry *ent = &PendingCtl->e[PendingCtl->request_entry];
            int pair = PendingCtl->request_pair;

            if (ent->gxid && pair < ent->nxids)
            {
                shard = ent->pairs[2 * pair];
                sxid = ent->pairs[2 * pair + 1];
                sts = ent->start_ts;
                coord = ent->coord_gsid;
                tx = ent->dtxid;
                PendingCtl->next_terminal_request = TimestampTzPlusMilliseconds(now, 15000);
            }
            if (OidIsValid(shard) && pair + 1 < ent->nxids)
                PendingCtl->request_pair++;
            else
            {
                PendingCtl->request_entry = (PendingCtl->request_entry + 1) % DTX_PENDING_MAX;
                PendingCtl->request_pair = 0;
            }
            if (OidIsValid(shard))
                break;
        }
    }
    SpinLockRelease(&PendingCtl->mutex);

    if (!OidIsValid(shard) || sts <= 0 || tx <= 0 || coord <= 0)
        return;
    native_xid = ShardCommitPreparedNativeXid(shard, sxid);
    if (!TransactionIdIsNormal(native_xid) || !dtx_pending_branch_moved(shard))
        return;
    node = PartDistLocalNodeId();
    if (!node)
        return;
    /* During an extension upgrade legacy databases still run their normal
     * local verification and delivery sweep until the receiver is installed. */
    fn = LookupFuncName(list_make2(makeString("partdist"),makeString("request_moved_branch_terminal")),
                        lengthof(types),types,true);
    if (!OidIsValid(fn))
        return;
    args[0] = ObjectIdGetDatum(shard);
    args[1] = Int64GetDatum((int64) sxid);
    args[2] = Int64GetDatum(sts);
    args[3] = Int64GetDatum(tx);
    args[4] = Int64GetDatum(coord);
    args[5] = Int64GetDatum((int64) MakeGlobalXid(node, native_xid));
    /* A lost/successful reply never completes local accounting. The
     * ordinary sweep below still needs the quorum-backed local terminal. */
    (void) OidFunctionCall6(fn,args[0],args[1],args[2],args[3],args[4],args[5]);
}

int
DtxPendingSweep(void)
{
    DtxPendingEntry snap[DTX_PENDING_MAX];
    int nsnap = 0, ndone = 0, i;
    if (PendingCtl == NULL) return 0;
    dtx_request_moved_terminal();
    SpinLockAcquire(&PendingCtl->mutex);
    for (i = 0; i < DTX_PENDING_MAX; i++)
        if (PendingCtl->e[i].gxid != 0) snap[nsnap++] = PendingCtl->e[i];
    SpinLockRelease(&PendingCtl->mutex);
    for (i = 0; i < nsnap; i++)
    {
        int64 cts = 0;
        int verdict = dtx_inquire_core(snap[i].coord_gsid,snap[i].dtxid,&cts);
        CHECK_FOR_INTERRUPTS();
        if ((verdict == 1 || verdict == 2) &&
            dtx_pending_apply_verdict(&snap[i],verdict,cts)) ndone++;
        /* Missing native PREPARE, a changed route or a missing relation is
         * not proof of branch completion. Retain the original registration
         * until canonical delivery or committed physical replay succeeds. */
    }
    return ndone;
}

/* ---- 读者 ③（可见性挂钩内；memo 保同快照一致 + 限流） ---- */

typedef struct DtxReaderMemo
{
	int64		gxid;
	int			verdict;		/* 1/2 = 已学到（不可变）；0 = 仅失败标记 */
	int64		cts;
	uint64		fail_epoch;		/* 本事务纪元内问过且未果 → 不再重试 */
	bool		noanswer;		/* 未果的原因是"没问到答案"（连接/超时/报错），不是"协调组答：未决" */
} DtxReaderMemo;

static HTAB *reader_memo = NULL;
static HTAB *orphan_memo = NULL;
static uint64 xact_epoch = 1;
static bool epoch_cb_registered = false;

static void
dtx_pending_xact_cb(XactEvent event, void *arg)
{
	if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT ||
        event == XACT_EVENT_PREPARE || event == XACT_EVENT_PARALLEL_COMMIT ||
        event == XACT_EVENT_PARALLEL_ABORT)
    {
		xact_epoch++;
        if (orphan_memo != NULL)
        {
            hash_destroy(orphan_memo);
            orphan_memo = NULL;
        }
    }
}

static DtxReaderMemo *
reader_memo_get(int64 gxid, bool create)
{
	if (reader_memo == NULL)
	{
		HASHCTL		ctl;

		memset(&ctl, 0, sizeof(ctl));
		ctl.keysize = sizeof(int64);
		ctl.entrysize = sizeof(DtxReaderMemo);
		ctl.hcxt = TopMemoryContext;
		reader_memo = hash_create("pg_partdist dtx reader memo", 64, &ctl,
								  HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	if (!epoch_cb_registered)
	{
		RegisterXactCallback(dtx_pending_xact_cb, NULL);
		epoch_cb_registered = true;
	}
	return (DtxReaderMemo *) hash_search(reader_memo, &gxid,
										 create ? HASH_ENTER : HASH_FIND, NULL);
}

/*
 * 读者自连（本节点、短超时）。可见性挂钩里不能起 SPI，只能另开一个干净 backend。
 */
static PGconn *
dtx_reader_selfconn(void)
{
	static PGconn *selfconn = NULL;

	if (selfconn == NULL || PQstatus(selfconn) != CONNECTION_OK)
	{
		char portstr[16];
        char *database = get_database_name(MyDatabaseId);
        const char *keys[] = {"host", "port", "dbname", "user",
                             "connect_timeout", "options", NULL};
        const char *values[] = {"127.0.0.1", portstr, database, "postgres", "2",
                               "-c statement_timeout=5000", NULL};

		if (selfconn != NULL)
		{
			PQfinish(selfconn);
			selfconn = NULL;
		}
        /* A custom unix_socket_directories setting must not break decision
         * recovery. Use the same loopback endpoint as VACU control RPCs and
         * parameterize the actual database name, including spaces/quotes. */
        if (database == NULL)
            return NULL;
        snprintf(portstr, sizeof(portstr), "%d", PostPortNumber);
		selfconn = PQconnectdbParams(keys, values, 0);
        pfree(database);
		if (selfconn != NULL && PQstatus(selfconn) != CONNECTION_OK)
		{
			PQfinish(selfconn);
			selfconn = NULL;
		}
	}
	return selfconn;
}

int
DtxReaderResolve(int64 gxid, int64 *cts_out)
{
	DtxReaderMemo *memo;
	DtxPendingEntry ent;
	char		sql[192];
	int			verdict = 0;
	int64		cts = 0;
	bool		noanswer = false;

	*cts_out = 0;
	if (gxid == 0)
		return 0;

	memo = reader_memo_get(gxid, false);
	if (memo != NULL && memo->verdict != 0)
	{
		*cts_out = memo->cts;
		return memo->verdict;
	}
	if (memo != NULL && memo->fail_epoch == xact_epoch)
		return memo->noanswer ? 4 : 0;	/* 本事务已问过未果——不重试（限流） */

	/*
	 * ②：登记缺失。在执行 PREPARE 的节点上这意味着"决议必然未做"；但切主后的
	 * **新主**上从来就没有这份登记（P7-N52），同样缺失却可能早已提交。
	 * 返回 3 交调用方区分：快照读据此走就地 in-doubt 闭合，不再一律当未提交。
	 */
	if (!DtxPendingLookup(gxid, &ent))
		return 3;

	/*
	 * 经自连问询（partdist.dtx_inquire 在干净 backend 里做 SPI 寻址 +
	 * 远程 peek）。读路径可能持着 buffer 锁，连接与语句都限短超时；
	 * 失败按未果处置并 memo 本事务不再重试。
	 */
	{
		PGconn	   *conn = dtx_reader_selfconn();
		PGresult   *res;

		noanswer = true;
		if (conn != NULL)
		{
			snprintf(sql, sizeof(sql),
					 "SELECT verdict, commit_ts FROM partdist.dtx_inquire(%lld, %lld)",
					 (long long) ent.coord_gsid, (long long) ent.dtxid);
			res = PQexec(conn, sql);
			if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0)
			{
				noanswer = PQgetisnull(res, 0, 0);
				verdict = noanswer ? 0 : atoi(PQgetvalue(res, 0, 0));
				cts = strtoll(PQgetvalue(res, 0, 1), NULL, 10);
			}
			PQclear(res);
		}
	}

	memo = reader_memo_get(gxid, true);
	if (verdict == 1 || verdict == 2)
	{
		/* Visibility executes with the caller's buffer content lock held.
		 * Rolling back a delivery subtransaction can release that lock.
		 * Memoize the canonical outcome for this read. The independent
		 * delivery worker still owns terminal replication and journal close. */
		memo->verdict = verdict;
		memo->cts = (verdict == 1) ? cts : 0;
		*cts_out = memo->cts;
		return verdict;
	}
	memo->verdict = 0;
	memo->fail_epoch = xact_epoch;
	memo->noanswer = noanswer;
	/*
	 * ★ P7-N52/N60：4 = 没问到答案（自连失败 / 语句超时 / 报错）。与 0（协调组答"未决"）
	 * 分开：客户端已确认提交的事务，在协调组那里一定已有判决 —— 问不到只是这一次没问到，
	 * 快照读据此报可重试错误，不能当未提交（实测：灌数提交返回后紧接着的读，问询
	 * dtx_inquire 超时，256 行读成 255 行）。
	 */
	return noanswer ? 4 : 0;
}

/* Resolve only this physical branch. Reachable nodes, an empty SQL result or
 * successful best-effort cleanup cannot prove that a decision does not exist.
 * prepared_branch_decision binds the exact PREPARE marker to committed RDL,
 * verifies its ParWAL bytes, then queries the canonical coordinator outcome.
 * This read path does not append a verdict, finish native PREPARE or change
 * clog/replay state. Normal decision delivery remains responsible for that.
 */
typedef struct DtxOrphanKey
{
    Oid shard;
    TransactionId sxid;
    int64 start_ts;
} DtxOrphanKey;

typedef struct DtxOrphanMemo
{
    DtxOrphanKey key;
    int verdict;
    int64 cts;
} DtxOrphanMemo;

int
DtxReaderResolveOrphan(Oid shard, TransactionId sxid, int64 start_ts,
                      int64 *cts_out)
{
    DtxOrphanKey key;
    DtxOrphanMemo *memo;
    bool found;
    PGconn *conn;
    PGresult *res;
    char sql[256];

    *cts_out = 0;
    if (!OidIsValid(shard) || !TransactionIdIsNormal(sxid) || start_ts <= 0)
        return 4;
    (void) reader_memo_get(0, false); /* register end-of-transaction cleanup */
    if (orphan_memo == NULL)
    {
        HASHCTL ctl;
        memset(&ctl, 0, sizeof(ctl));
        ctl.keysize = sizeof(DtxOrphanKey);
        ctl.entrysize = sizeof(DtxOrphanMemo);
        ctl.hcxt = TopMemoryContext;
        orphan_memo = hash_create("pg_partdist exact orphan decision", 16, &ctl,
                                  HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
    }
    memset(&key, 0, sizeof(key));
    key.shard = shard;
    key.sxid = sxid;
    key.start_ts = start_ts;
    memo = hash_search(orphan_memo, &key, HASH_ENTER, &found);
    if (found)
    {
        *cts_out = memo->cts;
        return memo->verdict;
    }
    memo->verdict = 4;
    memo->cts = 0;
    conn = dtx_reader_selfconn();
    if (conn == NULL)
        return 4;
    snprintf(sql, sizeof(sql),
             "SELECT verdict,commit_ts FROM partdist.prepared_branch_decision(%u::oid,%u::bigint,%lld::bigint)",
             (unsigned) shard, (unsigned) sxid, (long long) start_ts);
    res = PQexec(conn, sql);
    if (res != NULL && PQresultStatus(res) == PGRES_TUPLES_OK &&
        PQntuples(res) == 1 && PQnfields(res) == 2 &&
        !PQgetisnull(res, 0, 0) && !PQgetisnull(res, 0, 1) &&
        PQstatus(conn) == CONNECTION_OK && PQtransactionStatus(conn) == PQTRANS_IDLE)
    {
        const char *verdict = PQgetvalue(res, 0, 0);
        const char *value = PQgetvalue(res, 0, 1);
        char *end = NULL;
        long long timestamp;

        errno = 0;
        timestamp = strtoll(value, &end, 10);
        if (value[0] >= '0' && value[0] <= '9' && end != value &&
            *end == '\0' && errno == 0 &&
            ((!strcmp(verdict, "1") && timestamp > 0) ||
             (!strcmp(verdict, "2") && timestamp == 0)))
        {
            memo->verdict = verdict[0] - '0';
            memo->cts = (int64) timestamp;
        }
    }
    if (res != NULL)
        PQclear(res);
    *cts_out = memo->cts;
    return memo->verdict;
}

#ifdef SHARDPG_FAULT_TESTING
/* Disposable runtime tests use the exact reader path and its real libpq/SQL
 * proof. Not installed by extension SQL and absent from production builds. */
PG_FUNCTION_INFO_V1(pg_partdist_test_orphan_read);
Datum
pg_partdist_test_orphan_read(PG_FUNCTION_ARGS)
{
    Oid shard = PG_GETARG_OID(0);
    int64 sxid = PG_GETARG_INT64(1);
    int64 sts = PG_GETARG_INT64(2);
    int64 cts = 0;
    int verdict;
    char result[128];

    if (!superuser() || sxid < FirstNormalTransactionId || sxid > PG_UINT32_MAX)
        elog(ERROR, "disposable orphan reader test requires superuser and a valid original shard xid");
    verdict = DtxReaderResolveOrphan(shard, (TransactionId) sxid, sts, &cts);
    snprintf(result, sizeof(result), "{\"verdict\":%d,\"commit_ts\":%lld}",
             verdict, (long long) cts);
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(result)));
}
#endif

/* ---- T4.5②：决议主动广播（推送通道；拉取仍是兜底真相源） ---- */

/*
 * DtxBroadcastDecision — 决议多数派落盘后，把判决推给各参与节点。
 *
 * 语义（§3.3）：广播是**纯优化**——允许丢失、允许部分失败、绝不阻塞提交
 * 路径的正确性。收不到的分片由读者问询/清扫拉取收敛（那条路已实测 1s 级）。
 * 因此这里所有错误都吞掉：宁可少推一次，绝不让广播失败影响已提交事务。
 *
 * 收件人来自本节点的 partdist.dtx_participant（参与者自治登记的权威表）
 * →节点地址经 node_map 解析；对每个节点调一次 dtx_apply_decision，
 * 对端按 dtxid 找自己的未决登记、幂等落分片 clog（与清扫同一落账函数）。
 * 由 pg_raft 决议点经 rendezvous "partdist_dtx_broadcast_fn" 调用。
 */
void
DtxBroadcastDecision(int64 dtxid, int verdict, int64 commit_ts)
{
	char		sql[256];
	char		hosts[16][NAMEDATALEN];
	int			ports[16];
	int			nnodes = 0;
	int			i;

	if (dtxid == 0 || (verdict != 1 && verdict != 2))
		return;

	/*
	 * ★ SPI 必须在**任何**出口关闭：本函数跑在 dtx_write_decision 的提交
	 * 路径上，SPI 泄漏会让宿主事务收尾时报 "transaction left non-empty SPI
	 * stack"（实测目击）。SPI_execute 抛错时 SPI_finish 走不到——用
	 * PG_TRY/PG_FINALLY 兜住；广播失败本就允许（拉取通道兜底）。
	 */
	if (SPI_connect() != SPI_OK_CONNECT)
		return;
	PG_TRY();
	{
		snprintf(sql, sizeof(sql),
				 "SELECT DISTINCT n.hostname, n.port "
				 "  FROM partdist.dtx_participant dp "
				 "  JOIN partdist.shard_identity si "
				 "    ON si.global_shard_id = ANY (dp.gsids) "
				 "  JOIN partdist.partition_map pm "
				 "    ON pm.partition_id = si.global_shard_id "
				 "  JOIN partdist.node_map n ON n.node_id = pm.primary_node "
				 " WHERE dp.dtxid = %lld", (long long) dtxid);
		if (SPI_execute(sql, true, 0) == SPI_OK_SELECT)
		{
			int			np = (int) SPI_processed;

			for (i = 0; i < np && nnodes < 16; i++)
			{
				bool		isnull;
				char	   *h = SPI_getvalue(SPI_tuptable->vals[i],
											 SPI_tuptable->tupdesc, 1);
				Datum		pd = SPI_getbinval(SPI_tuptable->vals[i],
											   SPI_tuptable->tupdesc, 2,
											   &isnull);

				if (h == NULL || isnull)
					continue;
				strlcpy(hosts[nnodes], h, NAMEDATALEN);
				ports[nnodes] = DatumGetInt32(pd);
				nnodes++;
			}
		}
	}
	PG_FINALLY();
	{
		SPI_finish();
	}
	PG_END_TRY();

	for (i = 0; i < nnodes; i++)
	{
		char		conninfo[256];
		PGconn	   *conn;
		PGresult   *res;

		snprintf(conninfo, sizeof(conninfo),
				 "host=%s port=%d dbname=postgres user=postgres "
				 "connect_timeout=2 options='-c statement_timeout=2000'",
				 hosts[i], ports[i]);
		conn = PQconnectdb(conninfo);
		if (PQstatus(conn) != CONNECTION_OK)
		{
			PQfinish(conn);
			continue;			/* 推不到就算了，拉取通道兜底 */
		}
		snprintf(sql, sizeof(sql),
				 "SELECT partdist.dtx_apply_decision(%lld, %d, %lld)",
				 (long long) dtxid, verdict, (long long) commit_ts);
		res = PQexec(conn, sql);
		PQclear(res);
		PQfinish(conn);
	}
}

/*
 * R-P4-9：按 dtxid 把判决落进本节点分片 clog（供 pg_raft 恢复守护在
 * COMMIT/ROLLBACK PREPARED **之前**调用）。
 *
 * 为什么必须先落账再闭合：闭合之后原生 prepared 消失，2PC 段随之作废，
 * 未决登记失去载体——此时若判决还没写进 clog，那些行就永久不可见
 * （切主后阶段 3 标记的本地写被写栅栏拒，正是这条路的实测形态）。
 * 反过来"先落账、后闭合"：落账失败可整轮重来（登记还在），闭合失败也
 * 只是下一轮再闭合一次（落账幂等）。
 *
 * 返回落账笔数（0 = 本节点没参与 / 已收敛），-1 表示至少一份仍未送达。
 * 已完成的分片保持其持久终局；调用者必须保留原生 prepared 并重试余项。
 */
int
DtxApplyDecisionByDtxid(int64 dtxid, int verdict, int64 commit_ts)
{
	DtxPendingEntry snap[DTX_PENDING_MAX];
	int			nsnap = 0;
	int			ndone = 0;
	int			i;
	bool        complete = true;

	if (PendingCtl == NULL || dtxid <= 0 || (verdict != 1 && verdict != 2) ||
        (verdict == 1 && commit_ts <= 0))
		return -1;

	SpinLockAcquire(&PendingCtl->mutex);
	for (i = 0; i < DTX_PENDING_MAX; i++)
		if (PendingCtl->e[i].gxid != 0 && PendingCtl->e[i].dtxid == dtxid)
			snap[nsnap++] = PendingCtl->e[i];
	SpinLockRelease(&PendingCtl->mutex);

	for (i = 0; i < nsnap; i++)
	{
		if (dtx_pending_apply_verdict(&snap[i], verdict, commit_ts))
			ndone++;
		else
			complete = false;
	}
	return complete ? ndone : -1;
}

/*
 * 广播的接收端：按 dtxid 找本节点未决登记，幂等落账（与清扫同一函数）。
 * 找不到登记 = 本节点没参与 / 已收敛，返回 0；落账成功返回 1。
 */
PG_FUNCTION_INFO_V1(partdist_dtx_apply_decision);
Datum
partdist_dtx_apply_decision(PG_FUNCTION_ARGS)
{
	int64		dtxid = PG_GETARG_INT64(0);
	int32		verdict = PG_GETARG_INT32(1);
	int64		cts = PG_GETARG_INT64(2);
	int         applied;

	applied = DtxApplyDecisionByDtxid(dtxid, (int) verdict, cts);
    if (applied < 0)
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("transaction decision delivery is incomplete"),
                 errdetail("Transaction %lld still has an unconfirmed shard verdict.",
                           (long long) dtxid),
                 errhint("Preserve the prepared transaction and retry the same decision after restoring the shard quorum and durable storage.")));
	PG_RETURN_INT32(applied);
}

/* ---- 心跳工作者的自连触发（无 DB 语境，纯 libpq） ---- */

void
DtxPendingSelfTriggerSweep(void)
{
	char		conninfo[256];
	PGconn	   *conn;
	PGresult   *res;

	snprintf(conninfo, sizeof(conninfo),
			 "host=/tmp port=%d dbname=postgres user=postgres connect_timeout=2",
			 PostPortNumber);
	conn = PQconnectdb(conninfo);
	if (PQstatus(conn) != CONNECTION_OK)
	{
		PQfinish(conn);
		return;
	}
	res = PQexec(conn, "SELECT partdist.dtx_pending_sweep()");
	if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0 &&
		strcmp(PQgetvalue(res, 0, 0), "0") != 0)
		elog(LOG, "pg_partdist: 未决 2PC 清扫收敛 %s 笔", PQgetvalue(res, 0, 0));
	PQclear(res);
	PQfinish(conn);
}

/* ---- SQL 入口 ---- */

PG_FUNCTION_INFO_V1(partdist_dtx_pending_sweep);
Datum
partdist_dtx_pending_sweep(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT32(DtxPendingSweep());
}

PG_FUNCTION_INFO_V1(partdist_dtx_pending_count);
Datum
partdist_dtx_pending_count(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT32(DtxPendingCount());
}

PG_FUNCTION_INFO_V1(partdist_dtx_inquire);
Datum
partdist_dtx_inquire(PG_FUNCTION_ARGS)
{
	int64		coord_gsid = PG_GETARG_INT64(0);
	int64		dtxid = PG_GETARG_INT64(1);
	int64		cts = 0;
	bool		answered = false;
	int			verdict = dtx_inquire_core_ex(coord_gsid, dtxid, &cts, &answered, 0);
	TupleDesc	tupdesc;
	Datum		values[2];
	bool		nulls[2] = {false, false};

	/* P7-N52：没有任何权威答复 ⇒ verdict 为 NULL（读者据此报可重试错误，而不是当未提交） */
	if (verdict == 0 && !answered)
		nulls[0] = true;

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		elog(ERROR, "partdist_dtx_inquire: 需要复合返回类型");
	values[0] = Int32GetDatum(verdict);
	values[1] = Int64GetDatum(cts);
	PG_RETURN_DATUM(HeapTupleGetDatum(
					heap_form_tuple(BlessTupleDesc(tupdesc), values, nulls)));
}

/* 调试/验收辅助：登记表内容一览（每行 gxid|coord_gsid|dtxid|start_ts|nxids） */
PG_FUNCTION_INFO_V1(partdist_dtx_pending_dump);
Datum
partdist_dtx_pending_dump(PG_FUNCTION_ARGS)
{
	StringInfoData buf;
	int			i;

	initStringInfo(&buf);
	if (PendingCtl != NULL)
	{
		SpinLockAcquire(&PendingCtl->mutex);
		for (i = 0; i < DTX_PENDING_MAX; i++)
		{
			DtxPendingEntry *e = &PendingCtl->e[i];

			if (e->gxid == 0)
				continue;
			appendStringInfo(&buf, "%lld|%lld|%lld|%lld|%d\n",
							 (long long) e->gxid, (long long) e->coord_gsid,
							 (long long) e->dtxid, (long long) e->start_ts,
							 e->nxids);
		}
		SpinLockRelease(&PendingCtl->mutex);
	}
	PG_RETURN_TEXT_P(cstring_to_text(buf.data));
}
