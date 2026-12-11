/*
 * dtx_pending.c — T4.5：未决 2PC 登记表 + 持久日志 + 决议收敛（清扫/读者问询）
 *
 * 设计脉络见 dtx_pending.h 头注释与 TX_TSO_MVCC_DESING.md §3.3/§4.2。
 * 拉取收敛架构：不依赖决议方推送（广播允许丢失的极限情形 = 从未推送），
 * 一切判决从协调组 leader 的 partdist.dtx_decision 只读问询而来。
 */
#include "postgres.h"

#include "dtx_pending.h"
#include "dtx_rpc.h"
#include "commands/dbcommands.h"
#include "shard_clog.h"
#include "shard_twophase.h"
#include "shard_xid.h"
#include "gxid.h"					/* T7.1：从 gxid 还原本地 xid */
#include "partwal_sync.h"			/* T7.1：判决标记补发 */
#include "partition_wal_header.h"	/* T7.1：XLOG_XACT_* / MARKER 载荷 */

#include "access/htup_details.h"
#include "executor/spi.h"
#include "funcapi.h"
#include "libpq-fe.h"
#include "miscadmin.h"
#include "port/atomics.h"
#include "postmaster/postmaster.h"	/* PostPortNumber */
#include "storage/condition_variable.h"
#include "storage/fd.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/lock.h"
#include "storage/shmem.h"
#include "storage/lwlock.h"
#include "storage/spin.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/hsearch.h"
#include "utils/memutils.h"
#include "utils/guc.h"			/* P7-N12：GetConfigOption 读 pg_raft.node_id */
#include "utils/snapmgr.h"
#include "utils/wait_event.h"
#include "access/xact.h"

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
#define DTX_RECENT_MAX		1024
#define DTX_COORD_CV_BUCKETS	64
#define DTX_ROUTE_SHMEM_MAX		1024
#define DTX_COORD_SHMEM_MAX		256
#define DTX_COORD_MAX_BRANCHES	8
#define DTX_COORD_MAX_GSIDS		64
#define DTX_CTRL_WM_MAX			256

#define DTX_PHASE_NONE			0
#define DTX_PHASE_OPEN			1
#define DTX_PHASE_PREPARE		2
#define DTX_PHASE_COMMITTING	3
#define DTX_PHASE_ABORT			4

typedef struct DtxRecentEnt
{
	int64		gxid;
	int64		dtxid;
	int32		verdict;		/* 1 = COMMIT, 2 = ABORT */
	int64		cts;
} DtxRecentEnt;

typedef struct DtxRouteEntry
{
	int64		gxid;			/* 0 = empty */
	int64		coord_gsid;
	bool		rejected;
	TimestampTz	created_at;
} DtxRouteEntry;

typedef struct DtxCoordBranchEnt
{
	char		gid[NAMEDATALEN];
	char		hostname[NAMEDATALEN];
	int32		port;
	int64		native_fullxid;
	int8		vote;			/* -1 = NULL, 0 = false, 1 = true */
	int16		ngsids;
	int64		gsids[DTX_COORD_MAX_GSIDS];
} DtxCoordBranchEnt;

typedef struct DtxCoordSlot
{
	int64		dtxid;			/* 0 = empty */
	int64		coord_gsid;
	int16		phase;
	int16		nbranches;
	TimestampTz	created_at;
	DtxCoordBranchEnt branches[DTX_COORD_MAX_BRANCHES];
} DtxCoordSlot;

typedef struct DtxCtrlWatermark
{
	Oid			shard_oid;		/* InvalidOid = empty */
	int64		max_ctrl_plsn;
	int64		replayed_plsn;
	bool		initialized;
} DtxCtrlWatermark;

typedef struct DtxPendingCtl
{
	slock_t		mutex;
	ConditionVariable dispatch_cv;
	pg_atomic_uint32 dispatch_generation;
	ConditionVariable coord_cv[DTX_COORD_CV_BUCKETS];
	int			nused;
	DtxPendingEntry e[DTX_PENDING_MAX];
	int			recent_next;
	DtxRecentEnt recent[DTX_RECENT_MAX];
	int			route_next;
	DtxRouteEntry routes[DTX_ROUTE_SHMEM_MAX];
	DtxCoordSlot coords[DTX_COORD_SHMEM_MAX];
	DtxCtrlWatermark ctrl_wm[DTX_CTRL_WM_MAX];
} DtxPendingCtl;

static DtxPendingCtl *PendingCtl = NULL;
static LWLock *PendingJournalLock = NULL;
static LWLock *DtxCoordLock = NULL;

/* ---- 持久日志 ---- */

#define DTX_JRNL_MAGIC	0x44545850	/* 'DTXP' */
#define DTX_JRNL_OPEN	1
#define DTX_JRNL_CLOSE	2

typedef struct DtxJrnlRec
{
	uint32		magic;
	uint32		kind;
	DtxPendingEntry ent;		/* CLOSE 只有 gxid 有意义 */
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
	if (MakePGDirectory(path) != 0 && errno != EEXIST)
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("pg_partdist: 无法创建目录 \"%s\": %m", path)));
}

static int	my_jrnl_fd = -1;
static bool	my_jrnl_exit_registered = false;
static bool	my_jrnl_fsynced_once = false;

static void
dtx_jrnl_exit_close(int code, Datum arg)
{
	(void) code;
	(void) arg;
	if (my_jrnl_fd >= 0)
	{
		close(my_jrnl_fd);
		my_jrnl_fd = -1;
	}
}

/* 追加一条日志记录；do_fsync=true 时落盘后才返回（OPEN 的持久化点） */
static void
dtx_jrnl_append(uint32 kind, const DtxPendingEntry *ent, bool do_fsync)
{
	char		path[MAXPGPATH];
	DtxJrnlRec	rec;

	memset(&rec, 0, sizeof(rec));
	rec.magic = DTX_JRNL_MAGIC;
	rec.kind = kind;
	rec.ent = *ent;

	if (my_jrnl_fd < 0)
	{
		dtx_jrnl_ensure_dir();
		dtx_jrnl_path(path, sizeof(path));
		if (!my_jrnl_exit_registered)
		{
			on_proc_exit(dtx_jrnl_exit_close, (Datum) 0);
			my_jrnl_exit_registered = true;
		}
		my_jrnl_fd = BasicOpenFile(path, O_WRONLY | O_APPEND | O_CREAT | PG_BINARY);
		if (my_jrnl_fd < 0)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("pg_partdist: 打不开未决 2PC 日志 \"%s\": %m", path)));
		my_jrnl_fsynced_once = false;
	}

	if (write(my_jrnl_fd, &rec, sizeof(rec)) != sizeof(rec))
	{
		int			save_errno = errno;

		close(my_jrnl_fd);
		my_jrnl_fd = -1;
		errno = save_errno ? save_errno : ENOSPC;
		ereport(ERROR,
				(errcode_for_file_access(),
				 errmsg("pg_partdist: 未决 2PC 日志写入失败: %m")));
	}
	if (do_fsync)
	{
		int rc = my_jrnl_fsynced_once ? pg_fdatasync(my_jrnl_fd) : pg_fsync(my_jrnl_fd);

		if (rc != 0)
		{
			int			save_errno = errno;

			close(my_jrnl_fd);
			my_jrnl_fd = -1;
			errno = save_errno;
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("pg_partdist: 未决 2PC 日志 fsync 失败: %m")));
		}
		my_jrnl_fsynced_once = true;
	}
}

/* ---- shmem 内部操作（调用方持 mutex） ---- */

static DtxPendingEntry *
pending_find_locked(int64 gxid)
{
	int			i;

	for (i = 0; i < DTX_PENDING_MAX; i++)
		if (PendingCtl->e[i].gxid == gxid)
			return &PendingCtl->e[i];
	return NULL;
}

/* pending_insert_locked 的结果（自旋锁里不能 elog，告警由调用方放锁后打） */
#define PENDING_INS_OK			0
#define PENDING_INS_FULL		1	/* 登记表满，整条没登上 */
#define PENDING_INS_PAIRS_FULL	2	/* 合并后分片数超上限，超出的没登上 */

static int
pending_insert_locked(const DtxPendingEntry *ent)
{
	DtxPendingEntry *slot = pending_find_locked(ent->gxid);
	int			i,
				j;
	int			rc = PENDING_INS_OK;

	if (slot != NULL)
	{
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

			for (j = 0; j < slot->nxids; j++)
				if (slot->pairs[2 * j] == ent->pairs[2 * i] &&
					slot->pairs[2 * j + 1] == ent->pairs[2 * i + 1])
				{
					have = true;
					break;
				}
			if (have)
				continue;
			if (slot->nxids >= DTX_PENDING_MAX_PAIRS)
			{
				rc = PENDING_INS_PAIRS_FULL;
				break;
			}
			slot->pairs[2 * slot->nxids] = ent->pairs[2 * i];
			slot->pairs[2 * slot->nxids + 1] = ent->pairs[2 * i + 1];
			slot->nxids++;
		}
		return rc;
	}

	slot = pending_find_locked(0);
	if (slot == NULL)
		return PENDING_INS_FULL;	/* 满了：不覆盖别人（覆盖 = 那笔事务永失收敛通道） */
	PendingCtl->nused++;
	*slot = *ent;
	return PENDING_INS_OK;
}

static void
pending_insert_warn(int rc, int64 gxid)
{
	/* 容量耗尽仍报警；增加槽位不替代未决事务收敛。 */
	if (rc == PENDING_INS_FULL)
		elog(WARNING,
			 "pg_partdist: 未决 2PC 登记表已满（%d），gxid=" INT64_FORMAT
			 " 未登记——该事务只能靠恢复守护收敛", DTX_PENDING_MAX, gxid);
	else if (rc == PENDING_INS_PAIRS_FULL)
		elog(WARNING,
			 "pg_partdist: 未决 2PC 登记 gxid=" INT64_FORMAT " 合并后分片数超出上限 %d，"
			 "超出部分未登记——只能靠读者就地闭合收敛", gxid, DTX_PENDING_MAX_PAIRS);
}

static void
pending_remove_locked(int64 gxid)
{
	DtxPendingEntry *slot = pending_find_locked(gxid);

	if (slot != NULL)
	{
		memset(slot, 0, sizeof(*slot));
		PendingCtl->nused--;
	}
}

/* ---- 启动重放（shmem startup hook 语境，postmaster/单进程） ---- */

static void
dtx_jrnl_load_and_compact(void)
{
	char		path[MAXPGPATH];
	FILE	   *fp;
	DtxJrnlRec	rec;
	int			nopen = 0;
	int			nrec = 0;

	dtx_jrnl_path(path, sizeof(path));
	fp = AllocateFile(path, PG_BINARY_R);
	if (fp == NULL)
		return;					/* 没有日志 = 没有未决 */

	while (fread(&rec, sizeof(rec), 1, fp) == 1)
	{
		nrec++;
		if (rec.magic != DTX_JRNL_MAGIC)
			break;				/* 尾部半条/损坏：后面的不可信，止步 */
		if (rec.kind == DTX_JRNL_OPEN)
			pending_insert_warn(pending_insert_locked(&rec.ent), rec.ent.gxid);
		else if (rec.kind == DTX_JRNL_CLOSE)
			pending_remove_locked(rec.ent.gxid);
	}
	FreeFile(fp);
	nopen = PendingCtl->nused;

	/* 压实：只留 OPEN 项重写（临时文件 + durable_rename） */
	if (nrec > nopen)
	{
		char		tmp[MAXPGPATH];
		int			fd;
		int			i;
		bool		ok = true;

		snprintf(tmp, sizeof(tmp), "%s.tmp", path);
		fd = BasicOpenFile(tmp, O_WRONLY | O_CREAT | O_TRUNC | PG_BINARY);
		if (fd < 0)
			return;				/* 压不动就不压，功能不受影响 */
		for (i = 0; i < DTX_PENDING_MAX && ok; i++)
		{
			if (PendingCtl->e[i].gxid == 0)
				continue;
			memset(&rec, 0, sizeof(rec));
			rec.magic = DTX_JRNL_MAGIC;
			rec.kind = DTX_JRNL_OPEN;
			rec.ent = PendingCtl->e[i];
			if (write(fd, &rec, sizeof(rec)) != sizeof(rec))
				ok = false;
		}
		if (ok && pg_fsync(fd) != 0)
			ok = false;
		close(fd);
		if (ok)
			durable_rename(tmp, path, WARNING);
		else
			unlink(tmp);
	}

	if (nopen > 0)
		elog(LOG, "pg_partdist: 未决 2PC 日志重放：%d 条待收敛（共 %d 条记录）",
			 nopen, nrec);
}

/* ---- 对外：shmem 编排 ---- */

void
RequestDtxPendingShmem(void)
{
	RequestAddinShmemSpace(MAXALIGN(sizeof(DtxPendingCtl)));
	RequestNamedLWLockTranche("pg_partdist_pending_journal", 2);
}

void
DtxPendingShmemInit(void)
{
	bool		found;
	LWLockPadded *locks = GetNamedLWLockTranche("pg_partdist_pending_journal");

	PendingJournalLock = &locks[0].lock;
	DtxCoordLock = &locks[1].lock;
	PendingCtl = ShmemInitStruct("pg_partdist_dtx_pending",
								 sizeof(DtxPendingCtl), &found);
	if (!found)
	{
		int b;

		memset(PendingCtl, 0, sizeof(DtxPendingCtl));
		SpinLockInit(&PendingCtl->mutex);
		ConditionVariableInit(&PendingCtl->dispatch_cv);
		pg_atomic_init_u32(&PendingCtl->dispatch_generation, 0);
		for (b = 0; b < DTX_COORD_CV_BUCKETS; b++)
			ConditionVariableInit(&PendingCtl->coord_cv[b]);
		dtx_jrnl_load_and_compact();
	}
}

void
DtxCoordNotify(int64 dtxid)
{
	uint32 bucket;

	if (PendingCtl == NULL || dtxid <= 0)
		return;
	bucket = ((uint32) dtxid ^ (uint32) (dtxid >> 16)) & (DTX_COORD_CV_BUCKETS - 1);
	ConditionVariableBroadcast(&PendingCtl->coord_cv[bucket]);
}

void
DtxCoordPrepareToWait(int64 dtxid)
{
	uint32 bucket;

	if (PendingCtl == NULL || dtxid <= 0)
		return;
	bucket = ((uint32) dtxid ^ (uint32) (dtxid >> 16)) & (DTX_COORD_CV_BUCKETS - 1);
	ConditionVariablePrepareToSleep(&PendingCtl->coord_cv[bucket]);
}

void
DtxCoordSleep(int64 dtxid, int timeout_ms)
{
	uint32 bucket;
	long   wait_ms = (timeout_ms > 0) ? Min(timeout_ms, 20) : 4;

	CHECK_FOR_INTERRUPTS();
	if (PendingCtl == NULL || dtxid <= 0)
	{
		pg_usleep(wait_ms * 1000L);
		return;
	}
	bucket = ((uint32) dtxid ^ (uint32) (dtxid >> 16)) & (DTX_COORD_CV_BUCKETS - 1);
	(void) ConditionVariableTimedSleep(&PendingCtl->coord_cv[bucket],
									   wait_ms, PG_WAIT_EXTENSION);
}

void
DtxCoordEndWait(void)
{
	ConditionVariableCancelSleep();
}

void
DtxCoordWait(int64 dtxid, int timeout_ms)
{
	uint32 bucket;
	long   wait_ms = (timeout_ms > 0) ? Min(timeout_ms, 20) : 4;

	if (PendingCtl == NULL || dtxid <= 0)
	{
		CHECK_FOR_INTERRUPTS();
		pg_usleep(wait_ms * 1000L);
		return;
	}
	bucket = ((uint32) dtxid ^ (uint32) (dtxid >> 16)) & (DTX_COORD_CV_BUCKETS - 1);
	PG_TRY();
	{
		ConditionVariablePrepareToSleep(&PendingCtl->coord_cv[bucket]);
		(void) ConditionVariableTimedSleep(&PendingCtl->coord_cv[bucket],
										   wait_ms, PG_WAIT_EXTENSION);
		ConditionVariableCancelSleep();
	}
	PG_CATCH();
	{
		ConditionVariableCancelSleep();
		PG_RE_THROW();
	}
	PG_END_TRY();
}

uint32
DtxDispatchGeneration(void)
{
	if (PendingCtl == NULL)
		return 0;
	return pg_atomic_read_u32(&PendingCtl->dispatch_generation);
}

void
DtxWakeDispatcher(void)
{
	if (PendingCtl == NULL)
		return;
	pg_atomic_fetch_add_u32(&PendingCtl->dispatch_generation, 1);
	ConditionVariableBroadcast(&PendingCtl->dispatch_cv);
}

void
DtxWaitForDecision(uint32 generation)
{
	if (PendingCtl == NULL)
	{
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 250L, PG_WAIT_EXTENSION);
		ResetLatch(MyLatch);
		return;
	}
	ConditionVariablePrepareToSleep(&PendingCtl->dispatch_cv);
	if (generation == DtxDispatchGeneration())
		(void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
						 250L, PG_WAIT_EXTENSION);
	ConditionVariableCancelSleep();
	ResetLatch(MyLatch);
}

/* ---- 对外：登记 / 注销 / 查询 ---- */

void
DtxPendingRegister(int64 gxid, int64 coord_gsid, int64 dtxid,
				   int64 start_ts, int nxids, const uint32 *pairs)
{
	DtxPendingEntry ent;
	int			rc;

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

    /* Serialize durable OPEN/merge with CLOSE/removal. No RPC or heap buffer
     * acquisition is performed while this journal lock is held. */
    LWLockAcquire(PendingJournalLock, LW_EXCLUSIVE);
    PG_TRY();
    {
        dtx_jrnl_append(DTX_JRNL_OPEN, &ent, true);
        SpinLockAcquire(&PendingCtl->mutex);
        rc = pending_insert_locked(&ent);
        SpinLockRelease(&PendingCtl->mutex);
    }
    PG_FINALLY();
    { LWLockRelease(PendingJournalLock); }
    PG_END_TRY();
	pending_insert_warn(rc, gxid);
}

/* 崩溃恢复的 2PC 段重放路径：日志里通常已有，缺了才补（幂等） */
void
DtxPendingReRegister(int64 gxid, int64 coord_gsid, int64 dtxid,
					 int64 start_ts, int nxids, const uint32 *pairs)
{
	bool		have = true;
	DtxPendingEntry *slot;
	int			i,
				j;

	if (gxid == 0 || PendingCtl == NULL)
		return;
	/*
	 * P7-N82：同一 gxid 的多个 2PC 段（多条连接各 PREPARE 一次）各带一份分片清单 ——
	 * 登记在、但没覆盖本段全部 (shard, sxid) 时也要补（Register 按并集合并）。
	 */
	SpinLockAcquire(&PendingCtl->mutex);
	slot = pending_find_locked(gxid);
	if (slot == NULL)
		have = false;
	else
		for (i = 0; i < nxids && have; i++)
		{
			have = false;
			for (j = 0; j < slot->nxids; j++)
				if (slot->pairs[2 * j] == pairs[2 * i] &&
					slot->pairs[2 * j + 1] == pairs[2 * i + 1])
				{
					have = true;
					break;
				}
		}
	SpinLockRelease(&PendingCtl->mutex);
	if (!have)
		DtxPendingRegister(gxid, coord_gsid, dtxid, start_ts, nxids, pairs);
}

static bool dtx_shard_responsibility_moved(Oid shard);

bool
DtxPendingFinalized(int64 gxid)
{
    DtxPendingEntry ent;
    DtxPendingEntry *slot;
    bool have;
    volatile bool complete = true;
    int i;

    if (gxid == 0 || PendingCtl == NULL)
        return true;
    LWLockAcquire(PendingJournalLock, LW_EXCLUSIVE);
    PG_TRY();
    {
        SpinLockAcquire(&PendingCtl->mutex);
        slot = pending_find_locked(gxid);
        have = slot != NULL;
        if (have) ent = *slot;
        SpinLockRelease(&PendingCtl->mutex);
        /* A sweeper may have copied this gxid before another local branch
         * merged its PREPARE. Closing that old snapshot must never erase the
         * new branch. Check the FULL current union under the OPEN/CLOSE lock.
         * A postabort callback similarly covers only its own native branch. */
        for (i = 0; have && i < ent.nxids; i++)
        {
            ShardClogSlot clog;
            if ((!ShardClogReadSlot(ent.pairs[2*i], ent.pairs[2*i+1], &clog) ||
                 (clog.status != TXN_COMMITTED && clog.status != TXN_ABORTED)) &&
                !dtx_shard_responsibility_moved((Oid) ent.pairs[2*i]))
            {
                complete = false;
                break;
            }
        }
        if (have && complete)
        {
            dtx_jrnl_append(DTX_JRNL_CLOSE, &ent, true);
            SpinLockAcquire(&PendingCtl->mutex);
            pending_remove_locked(gxid);
            SpinLockRelease(&PendingCtl->mutex);
        }
    }
    PG_FINALLY();
    { LWLockRelease(PendingJournalLock); }
    PG_END_TRY();
    return complete;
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
dtx_inquire_core_ex(int64 coord_gsid, int64 dtxid, int64 *cts_out, bool *answered);

static int
dtx_inquire_core(int64 coord_gsid, int64 dtxid, int64 *cts_out)
{
	bool		answered;

	return dtx_inquire_core_ex(coord_gsid, dtxid, cts_out, &answered);
}

/*
 * ★ P7-N52（之三，2026-10-04）：answered = 有没有哪个候选给出了**权威**答复。
 * dtx_peek 在协调组 leader 上（排空 apply 之后）查无决议时现在返回一行 verdict=0
 * —— 那是"确实还没决议"；所有候选都只给 0 行（连不上 / 非 leader 且转问也问不到）
 * 则是"不知道"。返回值仍是 0/1/2（清扫等旧调用方语义不变）。
 */
#define DTX_INQ_POOL_SLOTS 1
typedef struct DtxInqConnSlot
{
	PGconn *conn;
	char	host[NAMEDATALEN];
	int		port;
} DtxInqConnSlot;

static DtxInqConnSlot dtx_inq_pool[DTX_INQ_POOL_SLOTS];
static bool			  dtx_inq_exit_registered = false;

static void
dtx_inq_pool_close_all(int code, Datum arg)
{
	int i;

	(void) code;
	(void) arg;
	for (i = 0; i < DTX_INQ_POOL_SLOTS; i++)
	{
		if (dtx_inq_pool[i].conn != NULL)
		{
			PQfinish(dtx_inq_pool[i].conn);
			dtx_inq_pool[i].conn = NULL;
		}
		dtx_inq_pool[i].host[0] = '\0';
		dtx_inq_pool[i].port = 0;
	}
}

static PGconn *
dtx_inq_pool_get(const char *host, int port, int *slot_out)
{
	int		i;
	int		free_i = -1;
	char	conninfo[320];

	*slot_out = -1;
	if (!dtx_inq_exit_registered)
	{
		before_shmem_exit(dtx_inq_pool_close_all, (Datum) 0);
		dtx_inq_exit_registered = true;
	}

	for (i = 0; i < DTX_INQ_POOL_SLOTS; i++)
	{
		if (dtx_inq_pool[i].conn != NULL &&
			dtx_inq_pool[i].port == port &&
			strcmp(dtx_inq_pool[i].host, host) == 0)
		{
			if (PQstatus(dtx_inq_pool[i].conn) == CONNECTION_OK &&
				PQtransactionStatus(dtx_inq_pool[i].conn) == PQTRANS_IDLE)
			{
				*slot_out = i;
				return dtx_inq_pool[i].conn;
			}
			PQfinish(dtx_inq_pool[i].conn);
			dtx_inq_pool[i].conn = NULL;
			free_i = i;
			break;
		}
		if (free_i < 0 && dtx_inq_pool[i].conn == NULL)
			free_i = i;
	}

	if (free_i < 0)
	{
		free_i = 0;
		if (dtx_inq_pool[0].conn != NULL)
		{
			PQfinish(dtx_inq_pool[0].conn);
			dtx_inq_pool[0].conn = NULL;
		}
	}

	snprintf(conninfo, sizeof(conninfo),
			 "host=%s port=%d dbname=postgres user=postgres "
			 "application_name=shardpg_dtx_peek connect_timeout=2 options='-c statement_timeout=2000'",
			 host, port);
	dtx_inq_pool[free_i].conn = PQconnectdb(conninfo);
	if (PQstatus(dtx_inq_pool[free_i].conn) != CONNECTION_OK)
	{
		PQfinish(dtx_inq_pool[free_i].conn);
		dtx_inq_pool[free_i].conn = NULL;
		return NULL;
	}
	strlcpy(dtx_inq_pool[free_i].host, host, NAMEDATALEN);
	dtx_inq_pool[free_i].port = port;
	*slot_out = free_i;
	return dtx_inq_pool[free_i].conn;
}

static int
dtx_inquire_core_ex(int64 coord_gsid, int64 dtxid, int64 *cts_out, bool *answered)
{
	char		sql[1024];
#define DTX_INQ_MAX_CAND 8
	char		hosts[DTX_INQ_MAX_CAND][NAMEDATALEN];
	int			ports[DTX_INQ_MAX_CAND];
	int			ncand = 0;
	int			ci;
	int			verdict = 0;
	bool		spi_ok = false;

	*cts_out = 0;
	*answered = false;

	if (dtxid == 0)
		return 0;

	/* Fast path: terminal decisions are immutable once observed. */
	verdict = DtxRecentVerdictByDtxid(dtxid, cts_out);
	if (verdict == 1 || verdict == 2)
	{
		*answered = true;
		return verdict;
	}
	verdict = 0;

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
			 "SELECT g.gsid, n.hostname, n.port FROM ("
			 "  SELECT x.gsid FROM ("
			 "    SELECT 1 AS pri, dp.coord_gsid AS gsid "
			 "      FROM partdist.dtx_participant dp "
			 "     WHERE dp.dtxid = %lld AND dp.coord_gsid IS NOT NULL "
			 "    UNION ALL SELECT 2, %lld WHERE %lld > 0"
			 "  ) x ORDER BY x.pri LIMIT 1) g "
			 "  JOIN partdist.partition_map p ON p.partition_id = g.gsid "
			 "  JOIN LATERAL (SELECT 0 AS pri, p.primary_node AS nid "
			 "                UNION ALL "
			 "                SELECT 1, s.nid FROM unnest(p.secondary_nodes) AS s(nid)"
			 "               ) c ON true "
			 "  JOIN partdist.node_map n ON n.node_id = c.nid "
			 " ORDER BY c.pri, n.node_id LIMIT %d",
			 (long long) dtxid, (long long) coord_gsid, (long long) coord_gsid,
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

			if (isnull || h == NULL)
				continue;
			pd = SPI_getbinval(SPI_tuptable->vals[r],
							   SPI_tuptable->tupdesc, 3, &pnull);
			if (pnull || DatumGetInt32(pd) <= 0)
				continue;
			coord_gsid = DatumGetInt64(gd);
			strlcpy(hosts[ncand], h, NAMEDATALEN);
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
		PGconn	   *conn;
		PGresult   *res;
		int			pslot = -1;

		conn = dtx_inq_pool_get(hosts[ci], ports[ci], &pslot);
		if (conn == NULL)
			continue;
		snprintf(sql, sizeof(sql),
				 "SELECT verdict, commit_ts FROM partdist.dtx_peek(%lld, %lld)",
				 (long long) coord_gsid, (long long) dtxid);
		res = PQexec(conn, sql);
		if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0)
		{
			verdict = atoi(PQgetvalue(res, 0, 0));
			*cts_out = strtoll(PQgetvalue(res, 0, 1), NULL, 10);
			*answered = true;
			PQclear(res);
			if (verdict == 0)
				break;		/* Authoritative "still undecided" from leader: stop scanning followers! */
			continue;
		}
		else if (pslot >= 0 &&
				 (PQstatus(conn) != CONNECTION_OK ||
				  PQtransactionStatus(conn) != PQTRANS_IDLE))
		{
			PQclear(res);
			PQfinish(conn);
			dtx_inq_pool[pslot].conn = NULL;
			continue;
		}
		PQclear(res);
	}
	if (verdict == 1 || verdict == 2)
	{
		if (verdict == 2 || *cts_out > 0)
			DtxRecentRemember(dtxid, dtxid, verdict, verdict == 1 ? *cts_out : 0);
		return verdict;
	}
	return 0;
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

static bool
dtx_replicate_verdict(const DtxPendingEntry *ent, int verdict, int64 cts)
{
	TransactionId	xid;
	char		   *payload = NULL;
	uint32			payload_len = 0;
	uint8			op;
	int				i;
	bool			appended = false;
	bool			ok = true;
	int				touched_before;
	volatile int	prev_no_diverge = -1;

	if (ent->nxids <= 0 || (verdict != 1 && verdict != 2))
		return true;

	/* 被标记的是那笔 prepared 事务的本地 xid，不是当前语句的 */
	xid = GxidLocalXid(ent->gxid);
	if (!TransactionIdIsValid(xid))
		return true;

	op = (verdict == 1) ? XLOG_XACT_COMMIT : XLOG_XACT_ABORT;
	touched_before = PartWALTouchedCount();

	PG_TRY();
	{
		payload = PartWALBuildVerdictMarker(ent->start_ts,
											verdict == 1 ? cts : 0,
											&payload_len);

		for (i = 0; i < ent->nxids; i++)
		{
			Oid				shard = (Oid) ent->pairs[2 * i];
			TransactionId	sxid = (TransactionId) ent->pairs[2 * i + 1];

			if (!OidIsValid(shard) || !TransactionIdIsNormal(sxid))
				continue;

			PartWALAppendMarkerForShardXid(shard, xid, op,
										   payload, payload_len, sxid);
			PartWALNoteTouchedPartition(shard);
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
		replicate_fail_streak = 0;
	}
	PG_CATCH();
	{
		ErrorData  *ed;

		PartWALSetNoDivergeFrom(prev_no_diverge);
		MemoryContextSwitchTo(TopMemoryContext);
		ed = CopyErrorData();
		FlushErrorState();

		/*
		 * ★ P7-N51（2026-10-03）：撤回本次登进 touched 表的分区。不撤的话，调用方（常常是
		 * 一条只读查询的可见性挂钩在闭合 in-doubt）自己的提交点 flush 会再复制一遍它、
		 * 照样被写栅栏拒 ⇒ **只读 SELECT 报错**（演示二断电后实测：w1 丢了组 104517 的主，
		 * 之后对 wallet 的每一次查询都 ERROR）。标记字节留在本地流里当孤儿，清扫时重试。
		 */
		PartWALTouchedTruncate(touched_before);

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
						   "清扫时重试复制；本节点若已不是该分片的主，待主权登记转到新主后自动注销。"),
				 errhint("本节点若已不是该分片的主，这是写栅栏的正常拒绝。")));
		FreeErrorData(ed);
		ok = false;
	}
	PG_END_TRY();

	if (payload != NULL)
		pfree(payload);
	return ok;
}

/*
 * P7-N12：本节点对这笔登记的责任是否已经转走 —— 登记里每个分片的**当前主**
 * （partition_map.primary_node）都不是本节点。
 *
 * 为什么这个判据够用：新主的升主序列在**登记 partition_map 之前**跑
 * dtx_close_indoubt（pg_raft_promote_prepare_ex），而只要本登记还在，
 * 回执就被挡住、决议就还在 ⇒ 新主那一步一定问得到判决并把闭合记录写进它的流
 * （它是 leader，写得进）。partition_map 已经指向别人 = 那一步已经跑过。
 * 任一分片查不到映射或仍指向本节点 ⇒ 不放行（宁可多留一轮）。
 * 只在清扫（普通 backend、可开 SPI）里调用。
 */
static bool
dtx_shard_responsibility_moved(Oid shard)
{
	const char *v = GetConfigOption("pg_raft.node_id", true, false);
	int			me = (v != NULL) ? atoi(v) : 0;
	bool		moved = false;
	char		q[256];

	if (me <= 0 || !OidIsValid(shard))
		return false;
	if (!IsTransactionState() || SPI_connect() != SPI_OK_CONNECT)
		return false;
	PG_TRY();
	{
		bool	isnull = true;
		int32	pn = 0;

		snprintf(q, sizeof(q),
				 "SELECT pm.primary_node FROM partdist.shard_identity si "
				 "  JOIN partdist.partition_map pm ON pm.partition_id = si.global_shard_id::oid "
				 " WHERE si.local_oid = %u LIMIT 1",
				 (unsigned) shard);
		if (SPI_execute(q, true, 1) == SPI_OK_SELECT && SPI_processed == 1)
			pn = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[0],
											 SPI_tuptable->tupdesc, 1, &isnull));
		if (!isnull && pn > 0 && pn != me)
			moved = true;
	}
	PG_CATCH();
	{
		FlushErrorState();
		moved = false;
	}
	PG_END_TRY();
	SPI_finish();
	return moved;
}

static bool
dtx_pending_responsibility_moved(const DtxPendingEntry *ent)
{
	const char *v = GetConfigOption("pg_raft.node_id", true, false);
	int			me = (v != NULL) ? atoi(v) : 0;
	bool		moved = true;
	int			i;

	if (me <= 0 || ent->nxids <= 0)
		return false;
	if (SPI_connect() != SPI_OK_CONNECT)
		return false;
	PG_TRY();
	{
		for (i = 0; i < ent->nxids && moved; i++)
		{
			char		q[256];
			bool		isnull = true;
			int32		pn = 0;

			snprintf(q, sizeof(q),
					 "SELECT pm.primary_node FROM partdist.shard_identity si "
					 "  JOIN partdist.partition_map pm ON pm.partition_id = si.global_shard_id::oid "
					 " WHERE si.local_oid = %u LIMIT 1",
					 (unsigned) ent->pairs[2 * i]);
			if (SPI_execute(q, true, 1) == SPI_OK_SELECT && SPI_processed == 1)
				pn = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[0],
												 SPI_tuptable->tupdesc, 1, &isnull));
			if (isnull || pn <= 0 || pn == me)
				moved = false;
		}
	}
	PG_CATCH();
	{
		FlushErrorState();
		moved = false;
	}
	PG_END_TRY();
	SPI_finish();
	return moved;
}

/*
 * 学到判决：整笔（本节点全部 pairs）幂等落分片 clog；复制给副本成功才注销登记。
 * 返回是否已注销（P7-N12：复制失败 ⇒ 登记保留，调用方按各自语境处置）。
 */
void
DtxRecentRemember(int64 gxid, int64 dtxid, int verdict, int64 cts)
{
	int			i;
	int64		eff_gxid = gxid ? gxid : dtxid;
	int64		eff_dtxid = dtxid ? dtxid : gxid;

	if ((eff_gxid == 0 && eff_dtxid == 0) || PendingCtl == NULL ||
		(verdict != 1 && verdict != 2))
		return;
	SpinLockAcquire(&PendingCtl->mutex);
	for (i = 0; i < DTX_RECENT_MAX; i++)
		if ((eff_gxid != 0 && PendingCtl->recent[i].gxid == eff_gxid) ||
			(eff_dtxid != 0 && PendingCtl->recent[i].dtxid == eff_dtxid))
			break;
	if (i == DTX_RECENT_MAX)
	{
		i = PendingCtl->recent_next;
		PendingCtl->recent_next = (i + 1) % DTX_RECENT_MAX;
	}
	PendingCtl->recent[i].gxid = eff_gxid;
	PendingCtl->recent[i].dtxid = eff_dtxid;
	PendingCtl->recent[i].verdict = verdict;
	PendingCtl->recent[i].cts = (verdict == 1) ? cts : 0;
	SpinLockRelease(&PendingCtl->mutex);
}

/* A fenced former primary cannot replicate a new verdict into a moved group.
 * Its local clog need not already be terminal: promotion finalized the new
 * owner's stream before publishing partition_map. Retire only after learning
 * an authoritative terminal verdict and rechecking the FULL current branch
 * union under the same journal lock used by PREPARE registration. The ordinary
 * local-owner finalizer deliberately keeps its stricter clog-terminal gate. */
static bool
dtx_pending_finalize_transferred(int64 gxid, int verdict, int64 cts)
{
	DtxPendingEntry ent;
	DtxPendingEntry *slot;
	bool have;
	volatile bool complete = false;

	if (gxid == 0 || PendingCtl == NULL ||
		(verdict != 1 && verdict != 2) || (verdict == 1 && cts <= 0))
		return false;
	LWLockAcquire(PendingJournalLock, LW_EXCLUSIVE);
	PG_TRY();
	{
		SpinLockAcquire(&PendingCtl->mutex);
		slot = pending_find_locked(gxid);
		have = slot != NULL;
		if (have) ent = *slot;
		SpinLockRelease(&PendingCtl->mutex);
		if (!have)
			complete = true;
		else if (dtx_pending_responsibility_moved(&ent))
		{
			dtx_jrnl_append(DTX_JRNL_CLOSE, &ent, true);
			SpinLockAcquire(&PendingCtl->mutex);
			pending_remove_locked(gxid);
			SpinLockRelease(&PendingCtl->mutex);
			DtxRecentRemember(ent.gxid, ent.dtxid, verdict, cts);
			complete = true;
		}
	}
	PG_FINALLY();
	{ LWLockRelease(PendingJournalLock); }
	PG_END_TRY();
	return complete;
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

int
DtxRecentVerdictByDtxid(int64 dtxid, int64 *cts_out)
{
	int			verdict = 0;
	int			i;

	*cts_out = 0;
	if (dtxid == 0 || PendingCtl == NULL)
		return 0;
	SpinLockAcquire(&PendingCtl->mutex);
	for (i = 0; i < DTX_RECENT_MAX; i++)
		if (PendingCtl->recent[i].dtxid == dtxid ||
			PendingCtl->recent[i].gxid == dtxid)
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

/* One autonomous request owns one shard quorum. No SQL row lock from a
 * previous shard survives into the next claim. Partial completion is durable;
 * the full pending union remains until EVERY pair is final. */
static bool
dtx_pending_apply_verdict(const DtxPendingEntry *ent, int verdict, int64 cts)
{
    int i;
    char port[16];
    const char *keys[] = {"host","port","dbname","user","application_name","options",NULL};
    const char *values[] = {"127.0.0.1",port,get_database_name(MyDatabaseId),"postgres",
                            "shardpg_dtx_pair","-c synchronous_commit=on -c statement_timeout=40000",NULL};

    if (TransactionIdIsValid(GetCurrentTransactionIdIfAny()))
        return false; /* Commit the caller's SQL writes before autonomous I/O. */
    snprintf(port,sizeof(port),"%d",PostPortNumber);
    if (ent->nxids > 1)
    {
        StringInfoData shards_buf, sxids_buf;
        char *q, *answer;
        bool ok;

        initStringInfo(&shards_buf);
        initStringInfo(&sxids_buf);
        for (i = 0; i < ent->nxids; i++)
        {
            appendStringInfo(&shards_buf, "%s%u", i ? "," : "", (Oid) ent->pairs[2 * i]);
            appendStringInfo(&sxids_buf, "%s'%u'", i ? "," : "", (TransactionId) ent->pairs[2 * i + 1]);
        }
        q = psprintf("SELECT partdist.dtx_apply_pairs(" INT64_FORMAT ",ARRAY[%s]::oid[],ARRAY[%s]::xid[],%d," INT64_FORMAT ")",
                     ent->gxid, shards_buf.data, sxids_buf.data, verdict, cts);
        answer = DtxRpcExecute(keys, values, q, false, 45000);
        ok = (strcmp(answer, "t") == 0);
        pfree(answer);
        pfree(q);
        pfree(shards_buf.data);
        pfree(sxids_buf.data);
        if (!ok) return false;
    }
    else
    {
        for (i = 0; i < ent->nxids; i++)
        {
            char *q = psprintf("SELECT partdist.dtx_apply_pair(" INT64_FORMAT ",%u::oid,'%u'::xid,%d," INT64_FORMAT ")",
                              ent->gxid,(Oid)ent->pairs[2*i],(TransactionId)ent->pairs[2*i+1],verdict,cts);
            char *answer = DtxRpcExecute(keys,values,q,false,45000);
            bool ok = strcmp(answer,"t")==0;
            pfree(answer);pfree(q);
            if (!ok) return false;
        }
    }
    DtxRecentRemember(ent->gxid, ent->dtxid, verdict, cts);
    return DtxPendingFinalized(ent->gxid);
}

PG_FUNCTION_INFO_V1(partdist_dtx_apply_pair);
Datum
partdist_dtx_apply_pair(PG_FUNCTION_ARGS)
{
    int64 gxid=PG_GETARG_INT64(0);
    Oid shard=PG_GETARG_OID(1);
    TransactionId sxid=PG_GETARG_TRANSACTIONID(2);
    int verdict=PG_GETARG_INT32(3);
    int64 cts=PG_GETARG_INT64(4),actual_cts=0;
    DtxPendingEntry ent;
    int i,actual;
    ShardClogSlot slot;

    LOCKTAG tag;
    SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, (uint32)(gxid>>32)^shard,
                      (uint32)gxid^(uint32)sxid, 3);
    if (LockAcquire(&tag, ExclusiveLock, false, true) == LOCKACQUIRE_NOT_AVAIL)
        PG_RETURN_BOOL(false);
    if (!superuser()) elog(ERROR,"DTX pair application requires superuser");
    if (!DtxPendingLookup(gxid,&ent)) PG_RETURN_BOOL(true);
    for(i=0;i<ent.nxids;i++)
        if(ent.pairs[2*i]==shard && ent.pairs[2*i+1]==sxid) break;
    if(i==ent.nxids) PG_RETURN_BOOL(false);
    actual=dtx_inquire_core(ent.coord_gsid,ent.dtxid,&actual_cts);
    if(actual!=verdict || (verdict==1 && (cts<=0 || cts!=actual_cts)))
        PG_RETURN_BOOL(false);
    {
        bool moved = dtx_shard_responsibility_moved(shard);
        if (!moved)
        {
            if(!ShardClogReadSlot(shard,sxid,&slot) || slot.global_xid!=(uint64)gxid)
                PG_RETURN_BOOL(false);
        }
        {
            char *q=psprintf("SELECT verdict=%d AND commit_ts=" INT64_FORMAT " FROM partdist.dtx_pair_receipt "
                            "WHERE gxid=" INT64_FORMAT " AND shard=%u AND sxid=%u",
                            verdict,verdict==1?cts:0,gxid,shard,sxid);
            SPI_connect();
            if(SPI_execute(q,true,1)==SPI_OK_SELECT && SPI_processed==1)
            {
                bool isnull;
                bool same=DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull));
                SPI_finish();pfree(q);
                if(!same) elog(ERROR,"DTX pair receipt conflicts with terminal decision");
                PG_RETURN_BOOL(true);
            }
            SPI_finish();pfree(q);
        }
        if (!moved)
        {
            ent.nxids=1;ent.pairs[0]=shard;ent.pairs[1]=sxid;
            if(!dtx_replicate_verdict(&ent,verdict,cts)) PG_RETURN_BOOL(false);
            if (!ShardXidDecisionWrite(shard,sxid,gxid,verdict==1,verdict==1?cts:0)) PG_RETURN_BOOL(false);
        }
        else
        {
            (void) ShardXidDecisionWrite(shard,sxid,gxid,verdict==1,verdict==1?cts:0);
        }
    }
    {
        char *q=psprintf("INSERT INTO partdist.dtx_pair_receipt(gxid,shard,sxid,verdict,commit_ts,dtxid) VALUES(" INT64_FORMAT ",%u,%u,%d," INT64_FORMAT "," INT64_FORMAT ") ON CONFLICT (gxid,shard,sxid) DO NOTHING",gxid,shard,sxid,verdict,verdict==1?cts:0,ent.dtxid);
        SPI_connect();SPI_execute(q,false,0);SPI_finish();pfree(q);
    }
    PG_RETURN_BOOL(true);
}

PG_FUNCTION_INFO_V1(partdist_dtx_apply_pairs);
Datum
partdist_dtx_apply_pairs(PG_FUNCTION_ARGS)
{
    int64           gxid = PG_GETARG_INT64(0);
    ArrayType      *shards_arr = PG_GETARG_ARRAYTYPE_P(1);
    ArrayType      *sxids_arr = PG_GETARG_ARRAYTYPE_P(2);
    int             verdict = PG_GETARG_INT32(3);
    int64           cts = PG_GETARG_INT64(4);
    int64           actual_cts = 0;
    Datum          *shard_datums = NULL;
    Datum          *sxid_datums = NULL;
    bool           *shard_nulls = NULL;
    bool           *sxid_nulls = NULL;
    int             nshards = 0;
    int             nsxids = 0;
    DtxPendingEntry ent;
    int             i, j, actual;
    bool            all_ok = true;
    StringInfoData  ins;
    int             nins = 0;

    if (!superuser())
        elog(ERROR, "DTX pair application requires superuser");

    deconstruct_array(shards_arr, OIDOID, 4, true, TYPALIGN_INT,
                      &shard_datums, &shard_nulls, &nshards);
    deconstruct_array(sxids_arr, XIDOID, 4, true, TYPALIGN_INT,
                      &sxid_datums, &sxid_nulls, &nsxids);
    if (nshards != nsxids || nshards <= 0)
        PG_RETURN_BOOL(false);

    for (i = 0; i < nshards; i++)
    {
        Oid           shard;
        TransactionId sxid;
        LOCKTAG       tag;

        if (shard_nulls[i] || sxid_nulls[i])
            PG_RETURN_BOOL(false);
        shard = DatumGetObjectId(shard_datums[i]);
        sxid = DatumGetTransactionId(sxid_datums[i]);
        SET_LOCKTAG_ADVISORY(tag, MyDatabaseId, (uint32) (gxid >> 32) ^ shard,
                             (uint32) gxid ^ (uint32) sxid, 3);
        if (LockAcquire(&tag, ExclusiveLock, false, true) == LOCKACQUIRE_NOT_AVAIL)
            PG_RETURN_BOOL(false);
    }

    if (!DtxPendingLookup(gxid, &ent))
        PG_RETURN_BOOL(true);

    actual = dtx_inquire_core(ent.coord_gsid, ent.dtxid, &actual_cts);
    if (actual != verdict || (verdict == 1 && (cts <= 0 || cts != actual_cts)))
        PG_RETURN_BOOL(false);

    /* Fetch any already-recorded receipts for this gxid in one query. */
    {
        char  *q = psprintf("SELECT shard, sxid, verdict, commit_ts FROM partdist.dtx_pair_receipt WHERE gxid=" INT64_FORMAT, gxid);
        int    nrows = 0;
        Oid   *done_shards = NULL;
        uint32 *done_sxids = NULL;

        SPI_connect();
        if (SPI_execute(q, true, 0) == SPI_OK_SELECT && SPI_processed > 0)
        {
            uint64 r;
            nrows = (int) SPI_processed;
            done_shards = palloc(sizeof(Oid) * nrows);
            done_sxids = palloc(sizeof(uint32) * nrows);
            for (r = 0; r < SPI_processed; r++)
            {
                bool isnull;
                int  rv;
                int64 rc;
                done_shards[r] = DatumGetObjectId(SPI_getbinval(SPI_tuptable->vals[r], SPI_tuptable->tupdesc, 1, &isnull));
                done_sxids[r] = (uint32) DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[r], SPI_tuptable->tupdesc, 2, &isnull));
                rv = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[r], SPI_tuptable->tupdesc, 3, &isnull));
                rc = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[r], SPI_tuptable->tupdesc, 4, &isnull));
                if (rv != verdict || rc != (verdict == 1 ? cts : 0))
                {
                    SPI_finish();
                    pfree(q);
                    elog(ERROR, "DTX pair receipt conflicts with terminal decision");
                }
            }
        }
        SPI_finish();
        pfree(q);

        initStringInfo(&ins);
        appendStringInfoString(&ins, "INSERT INTO partdist.dtx_pair_receipt(gxid,shard,sxid,verdict,commit_ts,dtxid) VALUES");

        {
            DtxPendingEntry batch_ent = ent;
            DtxPendingEntry rep_ent = ent;
            bool            pair_moved[DTX_PENDING_MAX_PAIRS];
            int             ntodo = 0;
            int             nrep = 0;

            batch_ent.nxids = 0;
            rep_ent.nxids = 0;
            for (i = 0; i < nshards; i++)
            {
                Oid             shard = DatumGetObjectId(shard_datums[i]);
                TransactionId   sxid = DatumGetTransactionId(sxid_datums[i]);
                bool            already = false;
                bool            moved = false;
                ShardClogSlot   slot;

                for (j = 0; j < nrows; j++)
                {
                    if (done_shards[j] == shard && done_sxids[j] == (uint32) sxid)
                    {
                        already = true;
                        break;
                    }
                }
                if (already)
                    continue;

                for (j = 0; j < ent.nxids; j++)
                    if (ent.pairs[2 * j] == shard && ent.pairs[2 * j + 1] == sxid)
                        break;
                if (j == ent.nxids)
                {
                    all_ok = false;
                    break;
                }

                moved = dtx_shard_responsibility_moved(shard);
                if (!moved)
                {
                    if (!ShardClogReadSlot(shard, sxid, &slot) || slot.global_xid != (uint64) gxid)
                    {
                        all_ok = false;
                        break;
                    }
                    rep_ent.pairs[2 * nrep] = shard;
                    rep_ent.pairs[2 * nrep + 1] = sxid;
                    nrep++;
                }

                batch_ent.pairs[2 * ntodo] = shard;
                batch_ent.pairs[2 * ntodo + 1] = sxid;
                pair_moved[ntodo] = moved;
                ntodo++;
            }
            batch_ent.nxids = ntodo;
            rep_ent.nxids = nrep;

            if (all_ok && ntodo > 0)
            {
                /* Replicate local verdict markers only on shards still owned by this primary! */
                if (nrep > 0 && !dtx_replicate_verdict(&rep_ent, verdict, cts))
                {
                    all_ok = false;
                }
                else
                {
                    for (i = 0; i < ntodo; i++)
                    {
                        Oid           shard = (Oid) batch_ent.pairs[2 * i];
                        TransactionId sxid = (TransactionId) batch_ent.pairs[2 * i + 1];

                        if (!pair_moved[i])
                        {
                            if (!ShardXidDecisionWrite(shard, sxid, gxid, verdict == 1, verdict == 1 ? cts : 0))
                            {
                                all_ok = false;
                                break;
                            }
                        }
                        else
                        {
                            (void) ShardXidDecisionWrite(shard, sxid, gxid, verdict == 1, verdict == 1 ? cts : 0);
                        }
                        appendStringInfo(&ins, "%s(" INT64_FORMAT ",%u,%u,%d," INT64_FORMAT "," INT64_FORMAT ")",
                                         nins ? "," : "", gxid, shard, sxid, verdict,
                                         verdict == 1 ? cts : 0, ent.dtxid);
                        nins++;
                    }
                }
            }
        }

        if (nins > 0)
        {
            appendStringInfoString(&ins, " ON CONFLICT (gxid, shard, sxid) DO NOTHING");
            SPI_connect();
            SPI_execute(ins.data, false, 0);
            SPI_finish();
        }
        pfree(ins.data);
    }

    if (all_ok)
        DtxRecentRemember(gxid, ent.dtxid, verdict, cts);
    PG_RETURN_BOOL(all_ok);
}

/* ---- 清扫（backend 语境） ---- */

int
DtxPendingSweep(void)
{
	DtxPendingEntry *snap;
	int			nsnap = 0;
	int			ndone = 0;
	int			i;

	if (PendingCtl == NULL)
		return 0;
	/* Autonomous decision lookups must not wait on SQL-log rows written by
	 * this same transaction. Commit them before starting another lookup. */
	if (TransactionIdIsValid(GetCurrentTransactionIdIfAny()))
		return 0;

	/* 1024 项约 2 MiB：在持自旋锁前分配，避免耗尽 backend 栈。 */
	snap = palloc(sizeof(DtxPendingEntry) * DTX_PENDING_MAX);
	SpinLockAcquire(&PendingCtl->mutex);
	for (i = 0; i < DTX_PENDING_MAX; i++)
		if (PendingCtl->e[i].gxid != 0)
			snap[nsnap++] = PendingCtl->e[i];
	SpinLockRelease(&PendingCtl->mutex);

	for (i = 0; i < nsnap; i++)
	{
		int64		cts = 0;
		int			verdict;

		if (TransactionIdIsValid(GetCurrentTransactionIdIfAny()))
			break;
		verdict = dtx_inquire_core(snap[i].coord_gsid,
											   snap[i].dtxid, &cts);

		CHECK_FOR_INTERRUPTS();
		if (verdict != 0)
		{
			if (dtx_pending_apply_verdict(&snap[i], verdict, cts))
				ndone++;
			else if (dtx_pending_finalize_transferred(snap[i].gxid, verdict, cts))
			{
				/* P7-N12：本节点已不是这些分片的主，新主升主时已闭合 in-doubt */
				elog(LOG, "pg_partdist: 未决登记 gxid=%lld 的判决未能由本节点复制，"
					 "但分片主权已登记到别的节点，视为已交接，注销",
					 (long long) snap[i].gxid);
				ndone++;
			}
			continue;
		}

		/*
		 * 自愈一：pairs 里已无任何 PREPARED 槽 ⇒ 终局已由别的通道写过
		 * （postabort、或人为清理），登记是残渣——注销。活的 prepared
		 * 事务必然带着 PREPARED 槽（at-prepare 同刻写入），不会误伤。
		 *
		 * 自愈二（2026-08-14 实测边界）：槽还是 PREPARED，但 pairs 的分片
		 * 表已整体不存在（表被 DROP 而 clog 目录残留——白名单撤除后 DROP
		 * 不走 RememberDrop GC 的路径）⇒ 数据都没了，终局无意义，同样是
		 * 残渣。判据取"全部 pairs 的 shard oid 均查无 relation"，任一存在
		 * 即不动（绝不误杀活账）。
		 */
		{
			bool		any_prepared = false;
			int			j;

			for (j = 0; j < snap[i].nxids; j++)
			{
				if (ShardTwoPhaseIsPrepared((Oid) snap[i].pairs[2 * j],
                                            (TransactionId) snap[i].pairs[2 * j + 1]))
				{
					any_prepared = true;
					break;
				}
			}
			if (any_prepared && SPI_connect() == SPI_OK_CONNECT)
			{
				bool		any_rel = false;

				for (j = 0; j < snap[i].nxids; j++)
				{
					char		q[96];

					snprintf(q, sizeof(q),
							 "SELECT 1 FROM pg_catalog.pg_class WHERE oid = %u",
							 (unsigned) snap[i].pairs[2 * j]);
					if (SPI_execute(q, true, 1) == SPI_OK_SELECT &&
						SPI_processed > 0)
					{
						any_rel = true;
						break;
					}
				}
				SPI_finish();
				if (!any_rel)
					any_prepared = false;	/* 表全没了：按残渣注销 */
			}
			/*
			 * ★ 防误杀（2026-08-14 三点追踪抓获）：崩溃重启后 PREPARED 槽的
			 * 重建（2PC 段 recover）与登记重建（journal 重放）不在同一时刻，
			 * 清扫若插在"登记已回来、槽还没回来"的空窗里，上面两条自愈判据
			 * 都会把**活账**当残渣注销——随后守护补取到 commit_ts 想落账时
			 * 登记已不在，判决永久落不上（实测：16:02:14 清扫注销 →
			 * 16:02:46 守护补到 dcts=23 却落账返回 0 → 行永久不可见）。
			 *
			 * 兜底判据：原生 prepared 事务还在 ⇒ 这笔账**一定是活的**，
			 * 无论槽/表此刻看起来如何，一律不注销。gid 前缀按 §5.4 两种形态
			 * 匹配（citus_… 与 shardpg_dtx_…），dtxid 为 0 时退化为不兜底。
			 */
			if (!any_prepared && snap[i].dtxid != 0 &&
				SPI_connect() == SPI_OK_CONNECT)
			{
				char		q[192];

				snprintf(q, sizeof(q),
						 "SELECT 1 FROM pg_prepared_xacts WHERE gid LIKE 'citus\\_%%'"
						 "    OR gid LIKE 'shardpg\\_dtx\\_%%'"
                         "    OR gid LIKE 'shardpg\\_fc\\_%%' LIMIT 1");
				if (SPI_execute(q, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
					any_prepared = true;	/* 还有活的 prepared：不敢注销 */
				SPI_finish();
			}

			if (!any_prepared)
			{
				elog(LOG, "pg_partdist: 未决登记 gxid=%lld 判决未知、槽位已无 PREPARED，按残渣注销（P7-N86 诊断）",
					 (long long) snap[i].gxid);
				DtxPendingFinalized(snap[i].gxid);
				ndone++;
			}
		}
	}
	pfree(snap);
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
static uint64 xact_epoch = 1;
static bool epoch_cb_registered = false;

static void
dtx_pending_xact_cb(XactEvent event, void *arg)
{
	if (event == XACT_EVENT_COMMIT || event == XACT_EVENT_ABORT)
		xact_epoch++;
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
		char		conninfo[256];

		if (selfconn != NULL)
		{
			PQfinish(selfconn);
			selfconn = NULL;
		}
		snprintf(conninfo, sizeof(conninfo),
				 "host=/tmp port=%d dbname=postgres user=postgres "
				 "connect_timeout=2 options='-c statement_timeout=5000'",
				 PostPortNumber);
		selfconn = PQconnectdb(conninfo);
		if (PQstatus(selfconn) != CONNECTION_OK)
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
		/* 学到即回写（幂等）；复制成功才注销，否则留给清扫；memo 使同快照后续元组零 RPC */
		(void) dtx_pending_apply_verdict(&ent, verdict, cts);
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

/*
 * ★ P7-N52：DtxReaderCloseOrphan — 快照读撞上"判决定不下来的 PREPARED"时的就地补救。
 *
 * 未决登记只在执行 PREPARE 的那台节点上；切主后新主上的 PREPARED 槽位没有登记，
 * DtxReaderResolve 无从问起。这里经自连对该分片跑一次 partdist.dtx_close_indoubt
 * （升主序列用的同一段代码：从流里映射 dtxid → 分片 xid、全网求决议、落分片 clog），
 * 调用方随后重读槽位。每个分片每个事务纪元最多跑一次（限流：同一次读不反复闭合）。
 * 返回 true = 闭合调用本身成功（不代表一定定下来了）。
 */
typedef struct DtxCloseMemo
{
	Oid			shard;
	uint64		epoch;
	bool		complete;		/* 本纪元那次闭合时全部数据节点可达（P7-N52 之四） */
} DtxCloseMemo;

static HTAB *close_memo = NULL;

bool
DtxReaderCloseOrphan(Oid shard, bool *search_complete)
{
	DtxCloseMemo *m;
	bool		found;
	PGconn	   *conn;
	PGresult   *res;
	char		sql[128];
	bool		ok = false;

	if (close_memo == NULL)
	{
		HASHCTL		ctl;

		memset(&ctl, 0, sizeof(ctl));
		ctl.keysize = sizeof(Oid);
		ctl.entrysize = sizeof(DtxCloseMemo);
		ctl.hcxt = TopMemoryContext;
		close_memo = hash_create("pg_partdist dtx close memo", 16, &ctl,
								 HASH_ELEM | HASH_BLOBS | HASH_CONTEXT);
	}
	(void) reader_memo_get(0, false);	/* 确保纪元回调已挂 */
	*search_complete = false;
	m = (DtxCloseMemo *) hash_search(close_memo, &shard, HASH_ENTER, &found);
	if (found && m->epoch == xact_epoch)
	{
		*search_complete = m->complete;
		return false;
	}
	m->epoch = xact_epoch;
	m->complete = false;

	conn = dtx_reader_selfconn();
	if (conn == NULL)
		return false;
	/*
	 * ★ P7-N52（之四）：可达性要在闭合**之后**量 —— 闭合期间问过的节点此刻仍可达，
	 * 才能说"全网都问到了"。
	 */
	snprintf(sql, sizeof(sql),
			 "SELECT partdist.dtx_close_indoubt(%u::oid), "
			 "partdist.pg_raft_all_data_peers_reachable()",
			 (unsigned) shard);
	res = PQexec(conn, sql);
	ok = (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1);
	if (ok)
		m->complete = (strcmp(PQgetvalue(res, 0, 1), "t") == 0);
	*search_complete = m->complete;
	PQclear(res);

	/* 闭合可能刚学到判决：清掉本纪元的失败标记，让后续元组能再问一次 */
	if (ok && reader_memo != NULL)
	{
		HASH_SEQ_STATUS hs;
		DtxReaderMemo *rm;

		hash_seq_init(&hs, reader_memo);
		while ((rm = (DtxReaderMemo *) hash_seq_search(&hs)) != NULL)
			if (rm->verdict == 0)
				rm->fail_epoch = 0;
	}
	return ok;
}

/* ---- T4.5②：决议主动广播（推送通道；拉取仍是兜底真相源） ---- */

/*
 * DtxBroadcastDecision — 决议多数派落盘后，把判决推给各参与节点。
 *
 * 语义（§3.3）：广播是**纯优化**——允许丢失、允许部分失败、绝不阻塞提交
 * 路径的正确性。收不到的分片由读者问询/清扫拉取收敛（那条路已实测 1s 级）。
 * 旧调用方负责捕获广播异常；本函数保证 SPI 清理，不自行吞掉 SPI 错误。
 *
 * 收件人来自本节点的 partdist.dtx_participant（参与者自治登记的权威表）
 * →节点地址经 node_map 解析；对每个节点调一次 dtx_apply_decision，
 * 对端按 dtxid 找自己的未决登记、幂等落分片 clog（与清扫同一落账函数）。
 * 保留的旧广播入口。fa23 的 "partdist_dtx_broadcast_fn" 已绑定到
 * DtxScheduleDecision，由后台 dtx_dispatch 轮询持久决议，不调用本函数。
 */
void
DtxBroadcastDecision(int64 dtxid, int verdict, int64 commit_ts)
{
	/* 参与者查询含最长 int64 和结束符需 321 字节；远端命令需 82 字节。 */
	char		sql[1024];
	char		hosts[16][NAMEDATALEN];
	int			ports[16];
	int			nnodes = 0;
	int			i;

	if (dtxid == 0 || (verdict != 1 && verdict != 2))
		return;

	/*
	 * ★ SPI 必须在**任何**出口关闭：旧路径从 dtx_write_decision 调用本函数，
	 * SPI 泄漏会让宿主事务收尾时报 "transaction left non-empty SPI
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
 * 返回落账笔数（0 = 本节点没参与 / 已收敛）。
 */
int
DtxApplyDecisionByDtxid(int64 dtxid, int verdict, int64 commit_ts)
{
	DtxPendingEntry *snap;
	int			nsnap = 0;
	int			ndone = 0;
	int			i;

	if (PendingCtl == NULL || dtxid == 0 || (verdict != 1 && verdict != 2))
		return 0;

	/* 1024 项约 2 MiB：在持自旋锁前分配，避免耗尽 backend 栈。 */
	snap = palloc(sizeof(DtxPendingEntry) * DTX_PENDING_MAX);
	SpinLockAcquire(&PendingCtl->mutex);
	for (i = 0; i < DTX_PENDING_MAX; i++)
		if (PendingCtl->e[i].gxid != 0 && PendingCtl->e[i].dtxid == dtxid)
			snap[nsnap++] = PendingCtl->e[i];
	SpinLockRelease(&PendingCtl->mutex);

	for (i = 0; i < nsnap; i++)
	{
		if (dtx_pending_apply_verdict(&snap[i], verdict, commit_ts) ||
			dtx_pending_finalize_transferred(snap[i].gxid, verdict, commit_ts))
			ndone++;
	}
	pfree(snap);
	return ndone;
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

	PG_RETURN_INT32(DtxApplyDecisionByDtxid(dtxid, (int) verdict, cts));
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
	int			verdict = dtx_inquire_core_ex(coord_gsid, dtxid, &cts, &answered);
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

/* ========================================================================= */
/* R12: Shared-Memory Business Route Table, Coordinator Phase-1 & Ctrl-PLSN  */
/* ========================================================================= */

static bool
dtx_raft_group_is_local_leader(int64 gsid)
{
	typedef bool (*RoleFn)(int64, bool *, int64 *, TimestampTz *);
	static void **role_rv = NULL;
	bool		leader = false;
	int64		term = 0;

	if (role_rv == NULL)
		role_rv = find_rendezvous_variable("pg_raft_data_group_role_fn");
	return (*role_rv != NULL &&
			((RoleFn) *role_rv)(gsid, &leader, &term, NULL) &&
			leader);
}

static int
dtx_i64_cmp(const void *a, const void *b)
{
	int64 va = *(const int64 *) a;
	int64 vb = *(const int64 *) b;

	return (va < vb) ? -1 : ((va > vb) ? 1 : 0);
}

bool
DtxRoutePublish(int64 gxid, int64 candidate_gsid, int64 *chosen_out)
{
	int			i;
	int			free_i = -1;
	int			oldest_i = -1;
	TimestampTz	now;

	*chosen_out = 0;
	if (PendingCtl == NULL || DtxCoordLock == NULL || gxid <= 0 || candidate_gsid <= 0)
		return false;

	now = GetCurrentTimestamp();
	LWLockAcquire(DtxCoordLock, LW_EXCLUSIVE);
	for (i = 0; i < DTX_ROUTE_SHMEM_MAX; i++)
	{
		if (PendingCtl->routes[i].gxid == gxid)
		{
			if (PendingCtl->routes[i].rejected)
			{
				LWLockRelease(DtxCoordLock);
				return false;
			}
			*chosen_out = PendingCtl->routes[i].coord_gsid;
			LWLockRelease(DtxCoordLock);
			return true;
		}
		if (free_i < 0 && PendingCtl->routes[i].gxid == 0)
			free_i = i;
	}
	if (free_i < 0)
	{
		/* Evict any stale entry older than 120s via ring cursor */
		for (i = 0; i < DTX_ROUTE_SHMEM_MAX; i++)
		{
			int idx = (PendingCtl->route_next + i) & (DTX_ROUTE_SHMEM_MAX - 1);
			if (TimestampDifferenceExceeds(PendingCtl->routes[idx].created_at, now, 120000))
			{
				oldest_i = idx;
				PendingCtl->route_next = (idx + 1) & (DTX_ROUTE_SHMEM_MAX - 1);
				break;
			}
		}
		free_i = oldest_i;
	}
	if (free_i < 0)
	{
		LWLockRelease(DtxCoordLock);
		return false;
	}
	PendingCtl->routes[free_i].gxid = gxid;
	PendingCtl->routes[free_i].coord_gsid = candidate_gsid;
	PendingCtl->routes[free_i].rejected = false;
	PendingCtl->routes[free_i].created_at = now;
	*chosen_out = candidate_gsid;
	LWLockRelease(DtxCoordLock);
	return true;
}

int
DtxRouteLookup(int64 gxid, int64 *coord_out)
{
	int i;

	*coord_out = 0;
	if (PendingCtl == NULL || DtxCoordLock == NULL || gxid <= 0)
		return 0;

	LWLockAcquire(DtxCoordLock, LW_SHARED);
	for (i = 0; i < DTX_ROUTE_SHMEM_MAX; i++)
	{
		if (PendingCtl->routes[i].gxid == gxid)
		{
			if (PendingCtl->routes[i].rejected)
			{
				LWLockRelease(DtxCoordLock);
				return -1;
			}
			*coord_out = PendingCtl->routes[i].coord_gsid;
			LWLockRelease(DtxCoordLock);
			return 1;
		}
	}
	LWLockRelease(DtxCoordLock);
	return 0;
}

void
DtxRouteRelease(int64 gxid, int64 coord_gsid, bool mark_rejected)
{
	int i;

	if (PendingCtl == NULL || DtxCoordLock == NULL || gxid <= 0)
		return;

	LWLockAcquire(DtxCoordLock, LW_EXCLUSIVE);
	for (i = 0; i < DTX_ROUTE_SHMEM_MAX; i++)
	{
		if (PendingCtl->routes[i].gxid == gxid &&
			(coord_gsid <= 0 || PendingCtl->routes[i].coord_gsid == coord_gsid))
		{
			if (mark_rejected)
				PendingCtl->routes[i].rejected = true;
			else
				memset(&PendingCtl->routes[i], 0, sizeof(DtxRouteEntry));
			break;
		}
	}
	LWLockRelease(DtxCoordLock);
}

static DtxCoordSlot *
dtx_coord_find_locked(int64 dtxid)
{
	int i;

	for (i = 0; i < DTX_COORD_SHMEM_MAX; i++)
		if (PendingCtl->coords[i].dtxid == dtxid)
			return &PendingCtl->coords[i];
	return NULL;
}

int
DtxCoordEnlist(int64 dtxid, int64 coord_gsid, const char *gid,
			   const char *host, int port,
			   const int64 *gsids, int ngsids, int64 native_fullxid)
{
	DtxCoordSlot	   *slot;
	DtxCoordBranchEnt  *br = NULL;
	int					i, j, k;

	if (PendingCtl == NULL || DtxCoordLock == NULL || dtxid <= 0 || coord_gsid <= 0 ||
		gid == NULL || host == NULL || port <= 0 || ngsids <= 0 ||
		ngsids > DTX_COORD_MAX_GSIDS)
		return 0;

	{
		int64 dummy_cts = 0;
		if (DtxRecentVerdictByDtxid(dtxid, &dummy_cts) != 0)
			ereport(ERROR,
					(errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("transaction already decided")));
	}

	if (!dtx_raft_group_is_local_leader(coord_gsid))
		ereport(ERROR, (errmsg("this node is not the coordinator shard leader")));

	LWLockAcquire(DtxCoordLock, LW_EXCLUSIVE);
	slot = dtx_coord_find_locked(dtxid);
	if (slot == NULL)
	{
		int free_i = -1;
		for (i = 0; i < DTX_COORD_SHMEM_MAX; i++)
		{
			if (PendingCtl->coords[i].dtxid == 0)
			{
				free_i = i;
				break;
			}
		}
		if (free_i < 0)
		{
			LWLockRelease(DtxCoordLock);
			return 0;			/* Shmem full: caller falls back to SQL */
		}
		slot = &PendingCtl->coords[free_i];
		memset(slot, 0, sizeof(*slot));
		slot->dtxid = dtxid;
		slot->coord_gsid = coord_gsid;
		slot->phase = DTX_PHASE_OPEN;
		slot->nbranches = 0;
		slot->created_at = GetCurrentTimestamp();
	}
	else if (slot->coord_gsid != coord_gsid || slot->phase != DTX_PHASE_OPEN)
	{
		LWLockRelease(DtxCoordLock);
		ereport(ERROR, (errmsg("coordinator changed or participant set already sealed")));
	}

	for (i = 0; i < slot->nbranches; i++)
	{
		if (strcmp(slot->branches[i].gid, gid) == 0)
		{
			br = &slot->branches[i];
			break;
		}
	}

	if (br != NULL)
	{
		if (strcmp(br->hostname, host) != 0 || br->port != port)
		{
			LWLockRelease(DtxCoordLock);
			ereport(ERROR, (errmsg("branch identity changed or shard set shrank")));
		}
		/* Verify old gsids subset of new gsids */
		for (j = 0; j < br->ngsids; j++)
		{
			bool found_g = false;
			for (k = 0; k < ngsids; k++)
				if (gsids[k] == br->gsids[j])
				{
					found_g = true;
					break;
				}
			if (!found_g)
			{
				LWLockRelease(DtxCoordLock);
				ereport(ERROR, (errmsg("branch identity changed or shard set shrank")));
			}
		}
		if (br->native_fullxid != 0 && native_fullxid != 0 &&
			br->native_fullxid != native_fullxid)
		{
			LWLockRelease(DtxCoordLock);
			ereport(ERROR, (errmsg("native branch identity changed")));
		}
		br->ngsids = (int16) ngsids;
		memcpy(br->gsids, gsids, sizeof(int64) * ngsids);
		if (br->native_fullxid == 0 && native_fullxid != 0)
			br->native_fullxid = native_fullxid;
	}
	else
	{
		if (slot->nbranches >= DTX_COORD_MAX_BRANCHES)
		{
			LWLockRelease(DtxCoordLock);
			ereport(ERROR, (errmsg("DTX coordinator branch limit exceeded")));
		}
		br = &slot->branches[slot->nbranches++];
		memset(br, 0, sizeof(*br));
		strlcpy(br->gid, gid, NAMEDATALEN);
		strlcpy(br->hostname, host, NAMEDATALEN);
		br->port = port;
		br->native_fullxid = native_fullxid;
		br->vote = -1;
		br->ngsids = (int16) ngsids;
		memcpy(br->gsids, gsids, sizeof(int64) * ngsids);
	}
	LWLockRelease(DtxCoordLock);
	return 1;
}

static int
dtx_coord_collect_shards_locked(const DtxCoordSlot *slot, int64 *out, int max_out)
{
	int64	tmp[DTX_COORD_MAX_BRANCHES * DTX_COORD_MAX_GSIDS];
	int		ntmp = 0;
	int		nout = 0;
	int		b, g, i;

	for (b = 0; b < slot->nbranches; b++)
		for (g = 0; g < slot->branches[b].ngsids; g++)
			tmp[ntmp++] = slot->branches[b].gsids[g];
	if (ntmp == 0)
		return 0;
	qsort(tmp, ntmp, sizeof(int64), dtx_i64_cmp);
	for (i = 0; i < ntmp && nout < max_out; i++)
		if (nout == 0 || tmp[i] != out[nout - 1])
			out[nout++] = tmp[i];
	return nout;
}

int
DtxCoordSeal(int64 dtxid, int64 *coord_out,
			 int64 *shards_out, int max_shards, int *nshards_out)
{
	DtxCoordSlot *slot;
	int64		  coord = 0;
	int			  nshards = 0;
	bool		  has_coord = false;
	int			  i;

	*coord_out = 0;
	*nshards_out = 0;
	if (PendingCtl == NULL || DtxCoordLock == NULL || dtxid <= 0)
		return 0;

	LWLockAcquire(DtxCoordLock, LW_EXCLUSIVE);
	slot = dtx_coord_find_locked(dtxid);
	if (slot == NULL)
	{
		LWLockRelease(DtxCoordLock);
		return 0;
	}
	if (slot->phase == DTX_PHASE_ABORT)
	{
		LWLockRelease(DtxCoordLock);
		ereport(ERROR, (errmsg("transaction already aborted")));
	}
	coord = slot->coord_gsid;
	nshards = dtx_coord_collect_shards_locked(slot, shards_out, max_shards);
	for (i = 0; i < nshards; i++)
		if (shards_out[i] == coord)
			has_coord = true;
	if (nshards <= 0 || !has_coord)
	{
		LWLockRelease(DtxCoordLock);
		ereport(ERROR, (errmsg("coordinator has no complete participant set")));
	}
	if (!dtx_raft_group_is_local_leader(coord))
	{
		LWLockRelease(DtxCoordLock);
		ereport(ERROR, (errmsg("coordinator lost leadership before prepare")));
	}
	if (slot->phase != DTX_PHASE_COMMITTING)
		slot->phase = DTX_PHASE_PREPARE;
	LWLockRelease(DtxCoordLock);

	DtxCoordNotify(dtxid);
	*coord_out = coord;
	*nshards_out = nshards;
	return 1;
}

const char *
DtxCoordBranchCommand(int64 dtxid, const char *gid)
{
	DtxCoordSlot *slot;
	const char	 *cmd = NULL;
	int			  i;

	if (PendingCtl == NULL || DtxCoordLock == NULL || dtxid <= 0 || gid == NULL)
		return NULL;

	LWLockAcquire(DtxCoordLock, LW_SHARED);
	slot = dtx_coord_find_locked(dtxid);
	if (slot != NULL)
	{
		for (i = 0; i < slot->nbranches; i++)
		{
			if (strcmp(slot->branches[i].gid, gid) == 0)
			{
				if (slot->phase == DTX_PHASE_PREPARE || slot->phase == DTX_PHASE_COMMITTING)
					cmd = "PREPARE";
				else if (slot->phase == DTX_PHASE_ABORT)
					cmd = "ABORT";
				else
					cmd = "OPEN";
				break;
			}
		}
	}
	LWLockRelease(DtxCoordLock);
	return cmd;
}

int
DtxCoordVote(int64 dtxid, const char *gid, bool ok)
{
	DtxCoordSlot	  *slot;
	DtxCoordBranchEnt *br = NULL;
	int8			   v = ok ? 1 : 0;
	int				   i;

	if (PendingCtl == NULL || DtxCoordLock == NULL || dtxid <= 0 || gid == NULL)
		return 0;

	LWLockAcquire(DtxCoordLock, LW_EXCLUSIVE);
	slot = dtx_coord_find_locked(dtxid);
	if (slot == NULL)
	{
		LWLockRelease(DtxCoordLock);
		return 0;
	}
	if (slot->phase == DTX_PHASE_ABORT)
	{
		LWLockRelease(DtxCoordLock);
		return -1;
	}
	if (ok && slot->phase != DTX_PHASE_PREPARE && slot->phase != DTX_PHASE_COMMITTING)
	{
		LWLockRelease(DtxCoordLock);
		ereport(ERROR, (errmsg("unexpected prepare vote")));
	}
	for (i = 0; i < slot->nbranches; i++)
	{
		if (strcmp(slot->branches[i].gid, gid) == 0)
		{
			br = &slot->branches[i];
			break;
		}
	}
	if (br == NULL || (br->vote != -1 && br->vote != v))
	{
		LWLockRelease(DtxCoordLock);
		ereport(ERROR, (errmsg("unknown branch or conflicting vote")));
	}
	br->vote = v;
	LWLockRelease(DtxCoordLock);

	DtxCoordNotify(dtxid);
	return 1;
}

const char *
DtxCoordVotesStatus(int64 dtxid)
{
	DtxCoordSlot *slot;
	const char	 *res = NULL;
	int			  i;
	bool		  any_false = false;
	bool		  all_true = true;

	if (PendingCtl == NULL || DtxCoordLock == NULL || dtxid <= 0)
		return NULL;

	LWLockAcquire(DtxCoordLock, LW_SHARED);
	slot = dtx_coord_find_locked(dtxid);
	if (slot != NULL)
	{
		if (slot->nbranches == 0)
			res = "WAIT";
		else
		{
			for (i = 0; i < slot->nbranches; i++)
			{
				if (slot->branches[i].vote == 0)
					any_false = true;
				if (slot->branches[i].vote != 1)
					all_true = false;
			}
			if (any_false)
				res = "ABORT";
			else if (all_true)
				res = "READY";
			else
				res = "WAIT";
		}
	}
	LWLockRelease(DtxCoordLock);
	return res;
}

int
DtxCoordEnterCommitting(int64 dtxid)
{
	DtxCoordSlot *slot;

	if (PendingCtl == NULL || DtxCoordLock == NULL || dtxid <= 0)
		return -1;

	LWLockAcquire(DtxCoordLock, LW_EXCLUSIVE);
	slot = dtx_coord_find_locked(dtxid);
	if (slot == NULL)
	{
		LWLockRelease(DtxCoordLock);
		return -1;
	}
	if (slot->phase == DTX_PHASE_ABORT)
	{
		LWLockRelease(DtxCoordLock);
		return 0;
	}
	if (slot->phase != DTX_PHASE_PREPARE && slot->phase != DTX_PHASE_COMMITTING)
	{
		int bad = slot->phase;
		LWLockRelease(DtxCoordLock);
		ereport(ERROR, (errmsg("cannot enter COMMITTING from phase %d", bad)));
	}
	slot->phase = DTX_PHASE_COMMITTING;
	LWLockRelease(DtxCoordLock);
	return 1;
}

void
DtxCoordRemove(int64 dtxid)
{
	DtxCoordSlot *slot;

	if (PendingCtl == NULL || DtxCoordLock == NULL || dtxid <= 0)
		return;

	LWLockAcquire(DtxCoordLock, LW_EXCLUSIVE);
	slot = dtx_coord_find_locked(dtxid);
	if (slot != NULL)
		memset(slot, 0, sizeof(*slot));
	LWLockRelease(DtxCoordLock);
}

/* ---- Control-PLSN Watermark Tracker (avoids redundant dtx_reindex_committed scans) ---- */

typedef struct StagedCtrlReplay
{
	Oid		shard_oid;
	int64	upto_plsn;
} StagedCtrlReplay;

static StagedCtrlReplay staged_ctrl[32];
static int				n_staged_ctrl = 0;

static DtxCtrlWatermark *
dtx_ctrl_wm_slot_locked(Oid shard_oid, bool create)
{
	int i;
	int free_i = -1;

	for (i = 0; i < DTX_CTRL_WM_MAX; i++)
	{
		if (PendingCtl->ctrl_wm[i].shard_oid == shard_oid)
			return &PendingCtl->ctrl_wm[i];
		if (free_i < 0 && !OidIsValid(PendingCtl->ctrl_wm[i].shard_oid))
			free_i = i;
	}
	if (!create || free_i < 0)
		return NULL;
	PendingCtl->ctrl_wm[free_i].shard_oid = shard_oid;
	PendingCtl->ctrl_wm[free_i].max_ctrl_plsn = 0;
	PendingCtl->ctrl_wm[free_i].replayed_plsn = 0;
	PendingCtl->ctrl_wm[free_i].initialized = false;
	return &PendingCtl->ctrl_wm[free_i];
}

void
DtxCtrlNoteAppend(Oid shard_oid, int64 plsn)
{
	DtxCtrlWatermark *wm;

	if (PendingCtl == NULL || !OidIsValid(shard_oid) || plsn <= 0)
		return;
	SpinLockAcquire(&PendingCtl->mutex);
	wm = dtx_ctrl_wm_slot_locked(shard_oid, true);
	if (wm != NULL && plsn > wm->max_ctrl_plsn)
		wm->max_ctrl_plsn = plsn;
	SpinLockRelease(&PendingCtl->mutex);
}

void
DtxCtrlInvalidate(Oid shard_oid)
{
	DtxCtrlWatermark *wm;

	if (PendingCtl == NULL || !OidIsValid(shard_oid))
		return;
	SpinLockAcquire(&PendingCtl->mutex);
	wm = dtx_ctrl_wm_slot_locked(shard_oid, false);
	if (wm != NULL)
		wm->initialized = false;
	SpinLockRelease(&PendingCtl->mutex);
}

void
DtxCtrlCommitCallback(bool committed)
{
	int i;

	if (n_staged_ctrl == 0)
		return;
	if (committed && PendingCtl != NULL)
	{
		SpinLockAcquire(&PendingCtl->mutex);
		for (i = 0; i < n_staged_ctrl; i++)
		{
			DtxCtrlWatermark *wm = dtx_ctrl_wm_slot_locked(staged_ctrl[i].shard_oid, true);
			if (wm != NULL)
			{
				if (staged_ctrl[i].upto_plsn > wm->replayed_plsn)
					wm->replayed_plsn = staged_ctrl[i].upto_plsn;
				wm->initialized = true;
			}
		}
		SpinLockRelease(&PendingCtl->mutex);
	}
	n_staged_ctrl = 0;
}

/* ---- SQL Wrappers for R12 Shmem Primitives ---- */

PG_FUNCTION_INFO_V1(partdist_dtx_route_shmem_publish);
Datum
partdist_dtx_route_shmem_publish(PG_FUNCTION_ARGS)
{
	int64 gxid = PG_GETARG_INT64(0);
	int64 cand = PG_GETARG_INT64(1);
	int64 chosen = 0;

	if (!DtxRoutePublish(gxid, cand, &chosen))
	{
		int64 dummy = 0;
		if (DtxRouteLookup(gxid, &dummy) < 0)
			PG_RETURN_INT64(-1);
		PG_RETURN_INT64(0);
	}
	PG_RETURN_INT64(chosen);
}

PG_FUNCTION_INFO_V1(partdist_dtx_route_shmem_lookup);
Datum
partdist_dtx_route_shmem_lookup(PG_FUNCTION_ARGS)
{
	int64 gxid = PG_GETARG_INT64(0);
	int64 coord = 0;
	int	  rc = DtxRouteLookup(gxid, &coord);

	if (rc < 0)
		PG_RETURN_INT64(-1);
	PG_RETURN_INT64(coord);
}

PG_FUNCTION_INFO_V1(partdist_dtx_route_shmem_release);
Datum
partdist_dtx_route_shmem_release(PG_FUNCTION_ARGS)
{
	int64 gxid = PG_GETARG_INT64(0);
	int64 coord = PG_GETARG_INT64(1);
	bool  rej = PG_GETARG_BOOL(2);

	DtxRouteRelease(gxid, coord, rej);
	PG_RETURN_BOOL(true);
}

PG_FUNCTION_INFO_V1(partdist_dtx_coord_shmem_enlist);
Datum
partdist_dtx_coord_shmem_enlist(PG_FUNCTION_ARGS)
{
	int64		dtxid = PG_GETARG_INT64(0);
	int64		coord = PG_GETARG_INT64(1);
	char	   *gid = text_to_cstring(PG_GETARG_TEXT_PP(2));
	char	   *host = text_to_cstring(PG_GETARG_TEXT_PP(3));
	int32		port = PG_GETARG_INT32(4);
	ArrayType  *sarr = PG_GETARG_ARRAYTYPE_P(5);
	int64		native = PG_ARGISNULL(6) ? 0 : PG_GETARG_INT64(6);
	Datum	   *elems = NULL;
	bool	   *nulls = NULL;
	int			n = 0, i, ns = 0;
	int64		gsids[DTX_COORD_MAX_GSIDS];

	deconstruct_array(sarr, INT8OID, 8, true, 'd', &elems, &nulls, &n);
	if (n <= 0 || n > DTX_COORD_MAX_GSIDS)
		PG_RETURN_BOOL(false);
	for (i = 0; i < n; i++)
		if (!nulls[i])
			gsids[ns++] = DatumGetInt64(elems[i]);
	if (ns <= 0)
		PG_RETURN_BOOL(false);

	PG_RETURN_BOOL(DtxCoordEnlist(dtxid, coord, gid, host, port, gsids, ns, native) == 1);
}

PG_FUNCTION_INFO_V1(partdist_dtx_coord_shmem_seal);
Datum
partdist_dtx_coord_shmem_seal(PG_FUNCTION_ARGS)
{
	int64			dtxid = PG_GETARG_INT64(0);
	int64			coord = 0;
	int64			shards[DTX_COORD_MAX_BRANCHES * DTX_COORD_MAX_GSIDS];
	int				nshards = 0;
	int				i;
	StringInfoData	buf;

	if (DtxCoordSeal(dtxid, &coord, shards, lengthof(shards), &nshards) != 1)
		PG_RETURN_NULL();

	initStringInfo(&buf);
	appendStringInfo(&buf, "{\"coord\":" INT64_FORMAT ",\"shards\":[", coord);
	for (i = 0; i < nshards; i++)
		appendStringInfo(&buf, "%s" INT64_FORMAT, i ? "," : "", shards[i]);
	appendStringInfoString(&buf, "]}");
	PG_RETURN_TEXT_P(cstring_to_text(buf.data));
}

PG_FUNCTION_INFO_V1(partdist_dtx_coord_shmem_cmd);
Datum
partdist_dtx_coord_shmem_cmd(PG_FUNCTION_ARGS)
{
	int64		dtxid = PG_GETARG_INT64(0);
	char	   *gid = text_to_cstring(PG_GETARG_TEXT_PP(1));
	const char *cmd = DtxCoordBranchCommand(dtxid, gid);

	if (cmd == NULL)
		PG_RETURN_NULL();
	PG_RETURN_TEXT_P(cstring_to_text(cmd));
}

PG_FUNCTION_INFO_V1(partdist_dtx_coord_shmem_vote);
Datum
partdist_dtx_coord_shmem_vote(PG_FUNCTION_ARGS)
{
	int64 dtxid = PG_GETARG_INT64(0);
	char *gid = text_to_cstring(PG_GETARG_TEXT_PP(1));
	bool  ok = PG_GETARG_BOOL(2);

	PG_RETURN_INT32(DtxCoordVote(dtxid, gid, ok));
}

PG_FUNCTION_INFO_V1(partdist_dtx_coord_shmem_enter_committing);
Datum
partdist_dtx_coord_shmem_enter_committing(PG_FUNCTION_ARGS)
{
	PG_RETURN_INT32(DtxCoordEnterCommitting(PG_GETARG_INT64(0)));
}

PG_FUNCTION_INFO_V1(partdist_dtx_coord_shmem_targets);
Datum
partdist_dtx_coord_shmem_targets(PG_FUNCTION_ARGS)
{
	int64		  dtxid = PG_GETARG_INT64(0);
	DtxCoordSlot *slot;
	char		  hp[DTX_COORD_MAX_BRANCHES][NAMEDATALEN + 16];
	int			  nhp = 0;
	int			  i, j;
	Datum		  datums[DTX_COORD_MAX_BRANCHES];

	if (PendingCtl == NULL || DtxCoordLock == NULL || dtxid <= 0)
		PG_RETURN_NULL();

	LWLockAcquire(DtxCoordLock, LW_SHARED);
	slot = dtx_coord_find_locked(dtxid);
	if (slot == NULL || slot->nbranches == 0)
	{
		LWLockRelease(DtxCoordLock);
		PG_RETURN_NULL();
	}
	for (i = 0; i < slot->nbranches; i++)
	{
		char item[NAMEDATALEN + 16];
		bool dup = false;

		snprintf(item, sizeof(item), "%d:%s", slot->branches[i].port, slot->branches[i].hostname);
		for (j = 0; j < nhp; j++)
			if (strcmp(hp[j], item) == 0)
				dup = true;
		if (!dup && nhp < DTX_COORD_MAX_BRANCHES)
			strlcpy(hp[nhp++], item, sizeof(hp[0]));
	}
	LWLockRelease(DtxCoordLock);

	for (i = 0; i < nhp; i++)
		datums[i] = CStringGetTextDatum(hp[i]);
	PG_RETURN_ARRAYTYPE_P(construct_array(datums, nhp, TEXTOID, -1, false, TYPALIGN_INT));
}

PG_FUNCTION_INFO_V1(partdist_dtx_coord_shmem_complete);
Datum
partdist_dtx_coord_shmem_complete(PG_FUNCTION_ARGS)
{
	ArrayType *arr = PG_GETARG_ARRAYTYPE_P(0);
	Datum	  *elems = NULL;
	bool	  *nulls = NULL;
	int		   n = 0, i, removed = 0;

	if (PendingCtl == NULL || DtxCoordLock == NULL)
		PG_RETURN_INT32(0);

	deconstruct_array(arr, INT8OID, 8, true, 'd', &elems, &nulls, &n);
	LWLockAcquire(DtxCoordLock, LW_EXCLUSIVE);
	for (i = 0; i < n; i++)
	{
		DtxCoordSlot *slot;
		if (nulls[i])
			continue;
		slot = dtx_coord_find_locked(DatumGetInt64(elems[i]));
		if (slot != NULL)
		{
			memset(slot, 0, sizeof(*slot));
			removed++;
		}
	}
	LWLockRelease(DtxCoordLock);
	PG_RETURN_INT32(removed);
}

PG_FUNCTION_INFO_V1(partdist_dtx_coord_shmem_min_open);
Datum
partdist_dtx_coord_shmem_min_open(PG_FUNCTION_ARGS)
{
	int64 min_id = 0;
	int	  i;

	if (PendingCtl == NULL || DtxCoordLock == NULL)
		PG_RETURN_NULL();

	LWLockAcquire(DtxCoordLock, LW_SHARED);
	for (i = 0; i < DTX_COORD_SHMEM_MAX; i++)
	{
		int64 id = PendingCtl->coords[i].dtxid;
		if (id > 0 && (min_id == 0 || id < min_id))
			min_id = id;
	}
	LWLockRelease(DtxCoordLock);

	if (min_id <= 0)
		PG_RETURN_NULL();
	PG_RETURN_INT64(min_id);
}

PG_FUNCTION_INFO_V1(partdist_dtx_coord_shmem_aborted);
Datum
partdist_dtx_coord_shmem_aborted(PG_FUNCTION_ARGS)
{
	ReturnSetInfo  *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	DtxCoordSlot   *snap;
	int				nsnap = 0;
	int				i, b;

	InitMaterializedSRF(fcinfo, 0);
	if (PendingCtl == NULL || DtxCoordLock == NULL)
		return (Datum) 0;

	snap = (DtxCoordSlot *) palloc(sizeof(DtxCoordSlot) * 32);
	LWLockAcquire(DtxCoordLock, LW_SHARED);
	for (i = 0; i < DTX_COORD_SHMEM_MAX && nsnap < 32; i++)
	{
		DtxCoordSlot *s = &PendingCtl->coords[i];
		bool		  all_false = true;

		if (s->dtxid <= 0 || s->nbranches <= 0)
			continue;
		for (b = 0; b < s->nbranches; b++)
			if (s->branches[b].vote != 0)
				all_false = false;
		if (all_false)
			snap[nsnap++] = *s;
	}
	LWLockRelease(DtxCoordLock);

	for (i = 0; i < nsnap; i++)
	{
		int64	shards[DTX_COORD_MAX_BRANCHES * DTX_COORD_MAX_GSIDS];
		int		ns = dtx_coord_collect_shards_locked(&snap[i], shards, lengthof(shards));
		Datum	sdatums[DTX_COORD_MAX_BRANCHES * DTX_COORD_MAX_GSIDS];
		Datum	vals[3];
		bool	nulls[3] = {false, false, false};
		int		k;

		if (ns <= 0)
			continue;
		for (k = 0; k < ns; k++)
			sdatums[k] = Int64GetDatum(shards[k]);
		vals[0] = Int64GetDatum(snap[i].dtxid);
		vals[1] = Int64GetDatum(snap[i].coord_gsid);
		vals[2] = PointerGetDatum(construct_array(sdatums, ns, INT8OID, 8, true, 'd'));
		tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, vals, nulls);
	}
	pfree(snap);
	return (Datum) 0;
}

PG_FUNCTION_INFO_V1(partdist_dtx_coord_shmem_stale);
Datum
partdist_dtx_coord_shmem_stale(PG_FUNCTION_ARGS)
{
	int32			min_age_ms = PG_GETARG_INT32(0);
	ReturnSetInfo  *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
	DtxCoordSlot   *snap;
	int				nsnap = 0;
	TimestampTz		now = GetCurrentTimestamp();
	int				i, b;

	InitMaterializedSRF(fcinfo, 0);
	if (PendingCtl == NULL || DtxCoordLock == NULL)
		return (Datum) 0;

	snap = (DtxCoordSlot *) palloc(sizeof(DtxCoordSlot) * 32);
	LWLockAcquire(DtxCoordLock, LW_SHARED);
	for (i = 0; i < DTX_COORD_SHMEM_MAX && nsnap < 32; i++)
	{
		DtxCoordSlot *s = &PendingCtl->coords[i];
		if (s->dtxid <= 0 || s->phase == DTX_PHASE_NONE || s->phase == DTX_PHASE_ABORT)
			continue;
		if (!TimestampDifferenceExceeds(s->created_at, now, Max(min_age_ms, 1)))
			continue;
		snap[nsnap++] = *s;
	}
	LWLockRelease(DtxCoordLock);

	for (i = 0; i < nsnap; i++)
	{
		int64		shards[DTX_COORD_MAX_BRANCHES * DTX_COORD_MAX_GSIDS];
		int			ns = dtx_coord_collect_shards_locked(&snap[i], shards, lengthof(shards));
		Datum		sdatums[DTX_COORD_MAX_BRANCHES * DTX_COORD_MAX_GSIDS];
		ArrayType  *sarr;
		const char *pstr = (snap[i].phase == DTX_PHASE_PREPARE) ? "PREPARE"
						 : (snap[i].phase == DTX_PHASE_COMMITTING) ? "COMMITTING" : "OPEN";
		int			k;

		for (k = 0; k < ns; k++)
			sdatums[k] = Int64GetDatum(shards[k]);
		sarr = construct_array(sdatums, ns, INT8OID, 8, true, 'd');

		for (b = 0; b < snap[i].nbranches; b++)
		{
			DtxCoordBranchEnt *br = &snap[i].branches[b];
			Datum vals[10];
			bool  nulls[10] = {false};

			vals[0] = Int64GetDatum(snap[i].dtxid);
			vals[1] = Int64GetDatum(snap[i].coord_gsid);
			vals[2] = CStringGetTextDatum(pstr);
			vals[3] = TimestampTzGetDatum(snap[i].created_at);
			vals[4] = CStringGetTextDatum(br->gid);
			vals[5] = CStringGetTextDatum(br->hostname);
			vals[6] = Int32GetDatum(br->port);
			if (br->native_fullxid != 0)
				vals[7] = Int64GetDatum(br->native_fullxid);
			else
				nulls[7] = true;
			if (br->vote == -1)
				nulls[8] = true;
			else
				vals[8] = BoolGetDatum(br->vote == 1);
			vals[9] = PointerGetDatum(sarr);
			tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, vals, nulls);
		}
	}
	pfree(snap);
	return (Datum) 0;
}

PG_FUNCTION_INFO_V1(partdist_dtx_ctrl_needs_reindex);
Datum
partdist_dtx_ctrl_needs_reindex(PG_FUNCTION_ARGS)
{
	Oid				  shard_oid = PG_GETARG_OID(0);
	int64			  upto = PG_GETARG_INT64(1);
	DtxCtrlWatermark *wm;
	bool			  needs = true;

	if (upto <= 0)
		PG_RETURN_BOOL(false);
	if (PendingCtl == NULL || !OidIsValid(shard_oid))
		PG_RETURN_BOOL(true);

	SpinLockAcquire(&PendingCtl->mutex);
	wm = dtx_ctrl_wm_slot_locked(shard_oid, false);
	if (wm != NULL && wm->initialized && Min(upto, wm->max_ctrl_plsn) <= wm->replayed_plsn)
		needs = false;
	SpinLockRelease(&PendingCtl->mutex);

	PG_RETURN_BOOL(needs);
}

PG_FUNCTION_INFO_V1(partdist_dtx_ctrl_mark_replayed);
Datum
partdist_dtx_ctrl_mark_replayed(PG_FUNCTION_ARGS)
{
	Oid   shard_oid = PG_GETARG_OID(0);
	int64 upto = PG_GETARG_INT64(1);
	int   i;

	if (!OidIsValid(shard_oid) || upto < 0)
		PG_RETURN_VOID();
	if (!IsTransactionState())
	{
		if (PendingCtl != NULL)
		{
			DtxCtrlWatermark *wm;
			SpinLockAcquire(&PendingCtl->mutex);
			wm = dtx_ctrl_wm_slot_locked(shard_oid, true);
			if (wm != NULL)
			{
				if (upto > wm->replayed_plsn)
					wm->replayed_plsn = upto;
				wm->initialized = true;
			}
			SpinLockRelease(&PendingCtl->mutex);
		}
		PG_RETURN_VOID();
	}

	for (i = 0; i < n_staged_ctrl; i++)
	{
		if (staged_ctrl[i].shard_oid == shard_oid)
		{
			if (upto > staged_ctrl[i].upto_plsn)
				staged_ctrl[i].upto_plsn = upto;
			PG_RETURN_VOID();
		}
	}
	if (n_staged_ctrl < lengthof(staged_ctrl))
	{
		staged_ctrl[n_staged_ctrl].shard_oid = shard_oid;
		staged_ctrl[n_staged_ctrl].upto_plsn = upto;
		n_staged_ctrl++;
	}
	PG_RETURN_VOID();
}
