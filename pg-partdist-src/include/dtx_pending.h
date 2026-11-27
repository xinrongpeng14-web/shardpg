/*
 * dtx_pending.h — T4.5：参与者节点的未决 2PC 登记表（决议收敛的地基）
 *
 * 语义：每笔含分片写的 prepared 事务在 PREPARE 时登记
 * (gxid, coord_gsid, dtxid, start_ts, pairs[])，直到**判决落进分片 clog**
 * 才注销（COMMIT PREPARED 本身不注销——终局要等决议）。登记持久化在
 * $PGDATA/pg_shard_clog/dtx_pending.jrnl（OPEN fsync 先于 PREPARE 的 WAL
 * 刷盘 ⇒ "prepared 存在 ⇒ 登记必在"），启动时重放重建 shmem 表——
 * 这补上了"COMMIT PREPARED 之后、判决落账之前崩溃"的孤儿窗口。
 * OPEN 和按分支注销的 CLOSE_PAIRS 由独立 LWLock 串行化；关闭一个原生
 * PREPARE 只删除它确认完成的 (shard,sxid)，不删除同一 gxid 的其他分支。
 * 旧 OPEN/CLOSE 可重放，新 CLOSE_PAIRS 写入后不支持退回旧二进制。
 * 现存日志格式尚无 CRC/独立历史锚点；完整日志丢失和结构仍合法的位损坏
 * 不由这个分支生命周期修复解决。检测到的短尾或错误记录保留并拒绝恢复。
 *
 * 收敛通道（§3.3/§4.2）：
 *   · 清扫：心跳工作者自连触发 partdist.dtx_pending_sweep()——逐项向协调组
 *     leader 只读问询（partdist.dtx_peek，绝不写推定中止），学到判决即幂等
 *     落分片 clog 并注销；
 *   · 读者 ③：可见性挂钩撞 PREPARED 且槽 start_ts ≤ 快照时，经缓存自连
 *     问询同一决议，学到即回写——同一 gxid 每事务只问一次（memo），
 *     保证同快照内跨分片答案一致；严格快照读取不能把未知结果当成未提交。
 */
#ifndef DTX_PENDING_H
#define DTX_PENDING_H

#include "postgres.h"
#include "datatype/timestamp.h"

#define DTX_PENDING_MAX			128
#define DTX_PENDING_MAX_PAIRS	256	/* = SHARD_XID_MAX_PER_XACT（2026-10-03：16 → 256） */

typedef struct DtxPendingEntry
{
	int64		gxid;			/* 0 = 空槽 */
	int64		coord_gsid;
	int64		dtxid;
	int64		start_ts;
	int32		nxids;
	uint32		pairs[2 * DTX_PENDING_MAX_PAIRS];	/* (shard, sxid)… */
} DtxPendingEntry;

extern void RequestDtxPendingShmem(void);
extern void DtxPendingShmemInit(void);

extern void DtxPendingRegister(int64 gxid, int64 coord_gsid, int64 dtxid,
							   int64 start_ts, int nxids, const uint32 *pairs);
extern void DtxPendingReRegister(int64 gxid, int64 coord_gsid, int64 dtxid,
								 int64 start_ts, int nxids, const uint32 *pairs);
/* Remove only the proven completed pairs, never all branches of a gxid. */
extern void DtxPendingFinalizePairs(const DtxPendingEntry *completed);
extern bool DtxPendingLookup(int64 gxid, DtxPendingEntry *out);
extern bool DtxPendingReferences(Oid shard, TransactionId sxid);
extern int	DtxPendingCount(void);
extern int64 DtxWaitOriginalReceipt(int64 coord_gsid, int64 xid, TimestampTz deadline);
extern int64 DtxReadReceipt(const char *host, int port, const char *sql, int budget_ms);
extern bool DtxPendingContainsDtxid(int64 dtxid);	/* R-P4-5 回执门 */
extern void DtxBroadcastDecision(int64 dtxid, int verdict, int64 commit_ts);
extern int	DtxApplyDecisionByDtxid(int64 dtxid, int verdict, int64 commit_ts);
#ifdef SHARDPG_FAULT_TESTING
extern int shardpg_test_dtx_delivery_fault;
#endif

/* 清扫核心（需要 backend 语境：SPI + libpq）；返回本轮注销数 */
extern int	DtxPendingSweep(void);

/*
 * 读者③使用有界独立查询，不能在可见性回调内直接执行 SPI。
 * 1=COMMIT（*cts_out 有效），2=ABORT，3=缺少本地登记，4=未知。
 * 0仅保留给明确的进行中回复；连接可达或未查到记录不证明未提交。
 */
extern int	DtxReaderResolve(int64 gxid, int64 *cts_out);
/* Bind the exact (local shard, shard xid, start timestamp) to committed
 * PREPARE and canonical decision evidence. Returns only 1, 2 or 4; never
 * interprets missing registration or peer reachability as an outcome. */
extern int DtxReaderResolveOrphan(Oid shard, TransactionId sxid, int64 start_ts,
                                int64 *cts_out);

/*
 * P7-N86：本节点最近学到的判决（登记注销后仍保留一段时间）。
 * 返回 0=不在表里 1=COMMIT（*cts_out 有效） 2=ABORT。
 */
extern int	DtxRecentVerdict(int64 gxid, int64 *cts_out);

/* 心跳工作者用：自连触发一轮清扫（无 DB 语境，纯 libpq） */
extern void DtxPendingSelfTriggerSweep(void);

/* dtx_participant.c 的 PRE_PREPARE 捕获（at-prepare 钩子取用） */
extern int64 PartDistPendingDtxid(void);

#endif							/* DTX_PENDING_H */
