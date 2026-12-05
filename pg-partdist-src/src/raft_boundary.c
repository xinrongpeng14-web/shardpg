/*
 * raft_boundary.c — SQL boundary functions consumed by the pg_raft
 * control plane.
 *
 * pg_raft (control plane) never touches pg_parwal internals directly;
 * it reaches the pg_partdist data plane only through these three
 * partdist-schema SQL functions:
 *
 *   get_partition_flush_lsn(partition_id)
 *       Latest partition_lsn durably written in local
 *       pg_parwal/<partition_id>/ — used as the failover switch point.
 *
 *   get_follower_applied_part_lsn(partition_id)
 *       Local follower replay progress from partdist.follower_partition_map.
 *       A secondary whose applied_part_lsn is behind the switch point must
 *       not be promoted.
 *
 *   partwal_notify_primary_switch(partition_id, old, new, switch_orig_lsn)
 *       Called after a Raft OP_PARTITION_PRIMARY entry is applied.
 *       ★ 2026-09-04（批次 #7）：**不再是 placeholder**。此前它整个函数体只有
 *       一句 ereport(LOG)，注释写着「follower replay is design-only」——
 *       也就是 raft 把主权翻过来之后数据面什么都没做。现在它做 FRD §11 步骤 5
 *       的数据面角色交接：升主解除副本读闸门并撤下回放 armed，降级收回身份
 *       （fail-closed）。仍未实装的是路由层本身。
 */
#include "postgres.h"
#include "shard_native_storage.h"
#include "dtx_coordinator.h"

#include "access/htup_details.h"
#include "access/heapam_xlog.h"
#include "access/xlog_internal.h"
#include "executor/spi.h"
#include "fmgr.h"
#include "funcapi.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "storage/fd.h"
#include "storage/lmgr.h"
#include "postmaster/interrupt.h"
#include "utils/builtins.h"
#include "utils/guc.h"		/* GetConfigOption：读 pg_raft.node_id */
#include "utils/memutils.h"	/* TopMemoryContext：P7-N4 稀疏索引 */
#include "utils/pg_lsn.h"
#include "utils/jsonb.h"
#include "utils/acl.h"
#include "utils/uuid.h"
#include "utils/timestamp.h"

#include <fcntl.h>
#include <errno.h>
#include <sys/stat.h>
#include <unistd.h>

#include "access/rmgr.h"
#include "access/xlogreader.h"	/* P7-N18：解码 DATA 记录取分片 xid */
#include "access/xlog_internal.h"	/* wal_segment_size */
#include "access/xlogrecord.h"	/* XLogRecord / SizeOfXLogRecord */
#include "miscadmin.h"			/* CHECK_FOR_INTERRUPTS */
#include "catalog/pg_type.h"
#include "utils/array.h"

#include "partition_wal.h"
#include "partition_wal_header.h"
#include "partition_wal_writer.h"
#include "partwal_pristine.h"
#include "partwal_conflict.h"
#include "shard_storage_guard.h"
#include "shard_durable_io.h"
#include "partwal_sync.h"		/* PartWALCtl：truncate 与追加者互斥 */
#include "dtx_record.h"			/* DTX-2PC 记录载荷（DTX_2PC_DESIGN.md §5） */
#include "shard_clog.h"			/* P7-N12：升主节点把 in-doubt 决议落进分片 clog */
#include "shard_xid.h"
#include "shard_twophase.h"
#include "shard_visibility.h"			/* P7-N18：follower append 时提前接住发号水位 */
#include "shard_fileset.h"	/* 批次 #10：PartDistRoutePromote */
#include "shard_replay.h"		/* 批次 #7：角色交接改副本身份/armed */
#include "global_mvcc.h"		/* MakeGlobalXid / PartDistLocalNodeId */

PG_FUNCTION_INFO_V1(pg_partdist_get_partition_flush_lsn);
PG_FUNCTION_INFO_V1(pg_partdist_get_follower_applied_part_lsn);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_notify_primary_switch);

Datum
pg_partdist_get_partition_flush_lsn(PG_FUNCTION_ARGS)
{
	Oid		partition_id = PG_GETARG_OID(0);
	uint64	last_lsn;

	last_lsn = GetLastWrittenPartitionLSN(partition_id);
	PG_RETURN_INT64((int64) last_lsn);
}

Datum
pg_partdist_get_follower_applied_part_lsn(PG_FUNCTION_ARGS)
{
	Oid				partition_id = PG_GETARG_OID(0);
	StringInfoData	sql;
	int				ret;
	bool			isnull;
	int64			applied_lsn = 0;

	if (SPI_connect() != SPI_OK_CONNECT)
		ereport(ERROR,
				(errmsg("pg_partdist: SPI_connect failed in get_follower_applied_part_lsn")));

	initStringInfo(&sql);
	appendStringInfo(&sql,
					 "SELECT applied_part_lsn "
					 "FROM partdist.follower_partition_map "
					 "WHERE partition_id = %u",
					 partition_id);
	ret = SPI_execute(sql.data, true, 1);
	pfree(sql.data);

	if (ret == SPI_OK_SELECT && SPI_processed > 0)
	{
		applied_lsn = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
												  SPI_tuptable->tupdesc,
												  1,
												  &isnull));
		if (isnull)
			applied_lsn = 0;
	}

	SPI_finish();
	PG_RETURN_INT64(applied_lsn);
}

/*
 * raft_local_node_id —— 本节点的 **raft** 编号。
 *
 * ★ 不能拿 PartDistLocalNodeId() 顶替：那是 Citus 的 groupid（本集群 worker1=1），
 * 而 partition_map.primary_node 用的是 pg_raft.node_id（本集群 worker1=2）。
 * 两套编号差 1，混用会让"我是不是新主"整个判反。
 * 读的是另一个扩展的 GUC，属只读耦合，不触碰 pg_raft 的代码。
 */
static int
raft_local_node_id(void)
{
	const char *v = GetConfigOption("pg_raft.node_id", true, false);

	return (v != NULL) ? atoi(v) : -1;
}

/* 全局 shardid → 本节点该分片的本地 OID；本节点不承载则 InvalidOid */
static Oid
local_oid_for_shard(Oid global_shard_id)
{
	StringInfoData sql;
	int			ret;
	bool		isnull;
	Oid			loid = InvalidOid;

	if (SPI_connect() != SPI_OK_CONNECT)
		return InvalidOid;

	initStringInfo(&sql);
	appendStringInfo(&sql,
					 "SELECT local_oid FROM partdist.shard_identity "
					 "WHERE global_shard_id = %u", global_shard_id);
	ret = SPI_execute(sql.data, true, 1);
	pfree(sql.data);

	if (ret == SPI_OK_SELECT && SPI_processed > 0)
	{
		Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
								1, &isnull);

		if (!isnull)
			loid = DatumGetObjectId(d);
	}
	SPI_finish();
	return loid;
}

/*
 * partwal_notify_primary_switch —— **数据面的角色交接**（FRD §11 步骤 5）。
 *
 * ★★ 这个函数此前整个函数体只有一句 ereport(LOG)，文件头注释白纸黑字写着
 * 「Placeholder until the real role-switch / replay handover lands」。
 * 也就是说 raft 把主权翻过来之后，**数据面什么都没做** —— 真正的升主动作
 * （追平 / 推 WAL 位点 / 认领）被挂在 pg_raft_promote_prepare 里，那是**上报
 * 之前**的路，不是交接。降级方向更是完全没人管。
 *
 * 现在把它做实。它由 group0 的 apply 调用，而 group0 的 apply 在**每个成员
 * 节点**上都跑，所以每个节点都能就地判断自己的新角色 —— 这正是交接该发生的
 * 地方，也是 promote_prepare 那条路根本够不着的（它只在**当选者**上跑）。
 *
 * 两个方向：
 *   - 升主：本节点成为该分片的主 ⇒ 它不再是任何人的副本，解除 T6.3c 那道
 *     读闸门；同时**撤掉回放槽位的 armed**，否则一次误触发的 replay_catchup
 *     会拿别人的流盖掉自己的表。
 *   - 降级：本节点交出主权 ⇒ **立刻收回"已升主"身份**，读闸门重新合上。
 *     方向是 fail-closed 的：交出去之后本地这份数据随时可能过期，宁可拦住。
 *
 * ★ 不在这里自动重新 arm 回放。降级归队要不要直接按游标追平，取决于有没有
 * 发生过快路径分叉（DTX_2PC_DESIGN.md §9.5：分叉的旧 leader 必须重做物理基线
 * 才能重新参选）。那个判断不属于交接，硬塞进来就是拿正确性换省事。
 */
Datum
pg_partdist_partwal_notify_primary_switch(PG_FUNCTION_ARGS)
{
	Oid			partition_id = PG_GETARG_OID(0);
	int32		old_primary_node = PG_GETARG_INT32(1);
	int32		new_primary_node = PG_GETARG_INT32(2);
	XLogRecPtr	switch_orig_lsn = PG_GETARG_LSN(3);
	int			me = raft_local_node_id();
	Oid			loid;

	{
		typedef bool (*PrimarySwitchPermitFn)(Oid, int32, int32, XLogRecPtr);
		void **slot = find_rendezvous_variable("partdist_verified_primary_switch_v1");
		PrimarySwitchPermitFn verify = (PrimarySwitchPermitFn) *slot;

		if (!superuser() || !OidIsValid(partition_id) || new_primary_node <= 0 ||
			verify == NULL || !verify(partition_id, old_primary_node,
									 new_primary_node, switch_orig_lsn))
			ereport(ERROR,
					(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
					 errmsg("primary switch lacks an exact committed Raft apply proof"),
					 errhint("Apply the verified group-zero record; direct SQL arguments are not authority.")));
	}

	ereport(LOG,
			(errmsg("pg_partdist: primary switch notified for partition %u: %d -> %d at %X/%X",
					partition_id,
					old_primary_node,
					new_primary_node,
					LSN_FORMAT_ARGS(switch_orig_lsn))));

	if (me <= 0)
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("cannot apply primary switch without a recovered local Raft identity")));

	loid = local_oid_for_shard(partition_id);
	if (!OidIsValid(loid))
		PG_RETURN_VOID();		/* 本节点不承载该分片：与我无关 */
	/* A stale global-to-local observation cannot authorize writes into an OID
	 * that is being reused for another physical incarnation. */
	ShardDurablePinTransaction();
	if (!ShardStorageTryTransactionWriteLock(loid))
		ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
					 errmsg("primary switch storage is reserved by an in-flight creation"),
					 errhint("Release the transition and retry the original committed switch.")));
	if (!ConditionalLockRelationOid(loid, AccessShareLock))
		ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
					 errmsg("primary switch relation is being changed or retired"),
					 errhint("Release the transition and retry the original committed switch.")));
	if (local_oid_for_shard(partition_id) != loid)
		ereport(ERROR, (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
					 errmsg("primary switch local shard identity changed while acquiring its storage fence")));

	if (new_primary_node == me)
	{
		/*
		 * ★ 批次 #10：走 FRD §11 步骤 5 点名的入口 —— 它除了置角色，还把本地
		 * fileset 登记进捕获反向哈希。不做这一步，新主对外服务的**第一条写**
		 * 要等 EnsurePartWALRegistered 惰性登记才进流；在交接点显式做掉，
		 * 那个窗口就没了。
		 */
		/*
		 * ★ P7-T8（2026-09-14）：交接广播只在副本的 locmap 可能对着别人的文件号时发。
		 *   · old_primary_node != 0 —— 真正的切主：前任主可能已让副本改配对到它的号，
		 *     哪怕这次当选的是最初的 leader 也要广播；
		 *   · old_primary_node == 0 —— 首次登记：本节点若**不是副本**（没有配对过
		 *     locmap 的回放槽位），它就是 fileset 源头、副本本就按它配对，广播多余；
		 *     本节点若是副本（首次选举被副本抢到），它的号与源头不同，照样广播。
		 *   必须在 PartDistRoutePromoteEx 置"已升主"**之前**判：ShardReplicaIsLocal
		 *   对已升主的槽位返回 false。
		 *   修复前：首次登记时副本常常还没就绪，广播提案凑不齐多数派 ⇒ plsn=1 被拒两次
		 *   （txn_layer_r2 [3] 实测 quorum_drops +2、last_drop_plsn=1），孤儿重推的
		 *   ERROR 还会打断这次 apply。P7-T8 丢提案额度超限的**稳定**来源另有一处
		 *   （[9] 窗口里的心跳自动修复），见 P7_REMEDIATION_PLAN 该条。
		 */
		PartDistRoutePromoteEx(loid,
							   old_primary_node != 0 || ShardReplicaIsLocal(loid));
		ereport(LOG,
				(errmsg("pg_partdist: 分片 %u（本地 OID %u）已接管为主，"
						"解除副本读闸门；此后拒绝对它触发回放",
						partition_id, loid)));

		/*
		 * ★ P7-N25：前任主若没有回放槽位（原始 placement 主从没当过副本），它从此收着本节点
		 * 的流却无从回放、按 R-P4-15 永远不可升主。拉一个一次性工作者**逐个检查其余全部成员**，
		 * 没有 armed 槽位的替它重供基线（不只查 old_primary：条目里的前任主可能滞后失真，P7-N27）。
		 * 只在"确有前任"（非首次登记）时拉；自己重新登记自己（old == me）不管。
		 */
		if (old_primary_node > 0 && old_primary_node != me)
			PartDistLaunchReprovision((int64) partition_id, 0);	/* 0 = 逐个检查全部其余成员 */
	}
	/*
	 * ★ P7-N27：不能只信条目里的 old_primary —— 它取自提案方的 partition_map，会滞后成 0
	 * 或指向更早的主。真正要纠正的状态是"本节点还以为自己是主"，那就直接看本地的
	 * 持久"已升主"标记：新主不是我、而我还标着已升主 ⇒ 我就是被取代的那个。
	 */
	else if (old_primary_node == me || ShardPromotedMarkRead(loid))
	{
		ShardReplicaSetPromoted(loid, false);
		/*
		 * ★ P7-N33：本节点刚交出主权，但协调者的路由多半还指着这里（同一条登记各节点
		 * 各自 apply，先后差 0.2–1.9 s 实测）。给读留一个短宽限：期间本地数据不会变
		 * （写已被 raft 栅栏挡死、也还没开始回放新主的流），读到的就是交权那一刻的已提交状态。
		 */
		ShardReplicaNoteDemoted(loid);
		ereport(LOG,
				(errmsg("pg_partdist: 分片 %u（本地 OID %u）主权已交给节点 %d，"
						"本节点收回「已升主」身份，读闸门重新合上",
						partition_id, loid, new_primary_node)),
				errdetail("本地这份数据自此可能落后于新主；要重新作为副本参与，"
						  "须先判定有无快路径分叉（§9.5），必要时重做物理基线。"));
	}

	PG_RETURN_VOID();
}

/* ------------------------------------------------------------------ */
/* P7-N12（之二）— 升主节点把 in-doubt 决议映射回分片 xid 并落账          */
/* ------------------------------------------------------------------ */

/*
 * 缺陷现场（2026-09-17 跨组转账 + 切主验收）：新主的升主序列跑 dtx_close_indoubt，
 * 找到判决后只追加一条 DTX_COMMIT/ABORT 记录 —— 它既不写本节点的分片 clog，回放侧
 * 也不认（分片 clog 只在回放**带分片 xid 的 MARKER** 时落判决，shard_replay.c）。
 * 于是新主自己和它后面的副本对这笔事务永远停在 PREPARED：已提交的行不可见、
 * 转账的一侧丢了（总额 24000→24002，最终主上 4 个 PREPARED 残留，复制失败告警 0 条）。
 *
 * 映射依据：参与者 PREPARE 时先追加 DTX_PREPARE(dtxid)，紧接着追加带分片 xid 尾的
 * PREPARE MARKER（dtx_participant.c），两条记录的**头部 gxid 相同**（同一笔事务的
 * 本地 xid）。按 dtxid 找到 DTX_PREPARE 的头部 gxid，再在其后找同 gxid 的 MARKER，
 * 尾块里就是分片 xid。
 */
static bool partwal_find_record(Oid partition_id, uint64 target,
								PartWALRecord *out_rec, char **out_data);

PG_FUNCTION_INFO_V1(pg_partdist_partwal_prepare_sxid);
PG_FUNCTION_INFO_V1(pg_partdist_shard_verdict_apply);

static Datum
pg_partdist_partwal_prepare_sxid_storage_impl(PG_FUNCTION_ARGS)
{
	Oid				partition_id = PG_GETARG_OID(0);
	int64			dtxid = PG_GETARG_INT64(1);
	int64			upto = PG_GETARG_INT64(2);
	TupleDesc		tupdesc;
	Datum			values[2];
	bool			nulls[2];
	HeapTuple		tuple;
	uint64			p;
	uint64			hit_plsn = 0;
	int64			hint = PG_NARGS() == 4 ? PG_GETARG_INT64(3) : 0;
	uint64			search_end;
	GlobalTransactionId hdr_gxid = 0;
	TransactionId	sxid = InvalidTransactionId;

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		ereport(ERROR, (errmsg("partwal_prepare_sxid: 返回类型必须是 record")));
	tupdesc = BlessTupleDesc(tupdesc);

	/* 1) 找 DTX_PREPARE(dtxid) 的头部 gxid */
	if (upto < 0 || hint < 0 || hint > upto || (PG_NARGS() == 4 && hint == 0))
		ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
						errmsg("invalid committed PREPARE search boundary")));
	search_end = hint ? hint : upto;
	for (p = hint ? hint : 1; p <= search_end && hit_plsn == 0; p++)
	{
		PartWALRecord	rec;
		char		   *data = NULL;

		if (!partwal_find_record(partition_id, p, &rec, &data))
			continue;
		if ((rec.flags & PARTWAL_FLAG_DTX) != 0 && data != NULL &&
			rec.data_len >= sizeof(DtxRecordPayload) &&
			rec.info == DTX_PREPARE &&
			((DtxRecordPayload *) data)->dtxid == (uint64) dtxid)
		{
			hit_plsn = p;
			hdr_gxid = rec.gxid;
		}
		if (data != NULL)
			pfree(data);
		CHECK_FOR_INTERRUPTS();
	}

	if (hint && !hit_plsn)
		ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
						errmsg("local PREPARE differs from the committed descriptor position")));

	/* 2) 其后 64 条内找同 gxid、带分片 xid 尾的 MARKER */
	for (p = hit_plsn + 1; hit_plsn != 0 && p <= hit_plsn + 64 && p <= (uint64) upto &&
		 !TransactionIdIsValid(sxid); p++)
	{
		PartWALRecord	rec;
		char		   *data = NULL;

		if (!partwal_find_record(partition_id, p, &rec, &data))
			continue;
		if ((rec.flags & PARTWAL_FLAG_MARKER) != 0 && rec.gxid == hdr_gxid &&
			data != NULL && rec.data_len >= sizeof(TxnMarkerPayload))
		{
			TxnMarkerPayload *m = (TxnMarkerPayload *) data;
			Size			  base = TxnMarkerPayloadSize(m->nsubxacts);

			if ((m->flags & PARTWAL_MARKER_HAS_SHARD_XID) != 0 &&
				rec.data_len >= base + sizeof(TransactionId))
				memcpy(&sxid, data + base, sizeof(TransactionId));
		}
		if (data != NULL)
			pfree(data);
	}

	memset(nulls, 0, sizeof(nulls));
	if (!TransactionIdIsNormal(sxid))
	{
		nulls[0] = true;
		nulls[1] = true;
	}
	values[0] = Int64GetDatum((int64) sxid);
	values[1] = Int64GetDatum((int64) hdr_gxid);
	tuple = heap_form_tuple(tupdesc, values, nulls);
	PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}

/*
 * shard_verdict_apply(partition_id, sxid, hdr_gxid, committed, commit_ts) → bool
 *
 * 与 leader 侧 dtx_pending.c 的 dtx_replicate_verdict 同构：先核验原决议，
 * 再追加带原物理身份和分片 xid 的判决 MARKER，取得多数派确认后落本地 clog
 * ——本节点此刻是该组 leader（升主序列），副本随流得到同一本账。
 * 复制失败保留原槽并返回 false；终局只能在分片多数派确认后发布。
 */
static Datum
pg_partdist_shard_verdict_apply_storage_impl(PG_FUNCTION_ARGS)
{
	Oid				partition_id = PG_GETARG_OID(0);
	TransactionId	sxid = ShardXidFromSql(PG_GETARG_INT64(1));
	GlobalTransactionId hdr_gxid = (GlobalTransactionId) PG_GETARG_INT64(2);
	bool			committed = PG_GETARG_BOOL(3);
	int64			cts = PG_GETARG_INT64(4);
	ShardClogSlot	slot;
	int64			sts = 0;
	char *volatile	payload = NULL;
	uint32			payload_len = 0;
	volatile bool	ok = false;
	int				touched_before;
	volatile int	prev_no_diverge = -1;
	bool            authority = false;
	uint64          local_gxid;
	Oid             types[7]={OIDOID,INT8OID,INT8OID,INT8OID,INT4OID,INT8OID,INT8OID};
	Datum           args[7];

	if (!superuser())
		ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("shard verdict recovery requires superuser")));
	if (!OidIsValid(partition_id) || !TransactionIdIsNormal(sxid) ||
		(committed && cts <= 0) || (!committed && cts != 0) ||
		!ShardClogReadSlot(partition_id,sxid,&slot) || slot.start_ts == 0)
		PG_RETURN_BOOL(false);
	local_gxid = slot.global_xid;
	if (SPI_connect() != SPI_OK_CONNECT) PG_RETURN_BOOL(false);
    args[0]=ObjectIdGetDatum(partition_id);args[1]=Int64GetDatum(sxid);
    args[2]=Int64GetDatum(slot.start_ts);args[3]=Int64GetDatum(hdr_gxid);
    args[4]=Int32GetDatum(committed?1:2);args[5]=Int64GetDatum(cts);
    args[6]=Int64GetDatum(local_gxid);
	PG_TRY();
	{
		if (SPI_execute_with_args("SELECT p.transport_gxid=$4 AND p.verdict=$5 AND p.commit_ts=$6 "
            "AND ($7=p.transport_gxid OR $7=p.dtxid) "
            "FROM partdist.prepared_branch_decision($1,$2,$3) p",
            7,types,args,NULL,false,1)==SPI_OK_SELECT && SPI_processed==1)
		{
			bool isnull;
			Datum d=SPI_getbinval(SPI_tuptable->vals[0],SPI_tuptable->tupdesc,1,&isnull);
			authority=!isnull && DatumGetBool(d);
		}
	}
	PG_FINALLY(); { SPI_finish(); } PG_END_TRY();
	if (!authority) PG_RETURN_BOOL(false);

	if (!ShardXidDecisionBegin(partition_id, sxid, local_gxid))
		PG_RETURN_BOOL(false);
	PG_TRY();
	{
		if (ShardClogReadSlot(partition_id, sxid, &slot) && slot.global_xid == local_gxid)
		{
			if ((slot.status==TXN_ABORTED && committed) ||
				(slot.status==TXN_COMMITTED && (!committed ||
				 (slot.commit_ts!=0 && slot.commit_ts!=(uint64)cts))))
				ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("local terminal verdict conflicts with the original canonical decision")));
			sts = (int64) slot.start_ts;
			touched_before = PartWALTouchedCount();

			PG_TRY(_verdict);
			{
				payload = PartWALBuildVerdictMarker(sts, committed ? cts : 0,
												  &payload_len);
				PartWALAppendMarkerForOriginShardXid(partition_id, hdr_gxid,
								committed ? XLOG_XACT_COMMIT : XLOG_XACT_ABORT,
								payload, payload_len, sxid);
				PartWALNoteMetadataPartition(partition_id);
				/* P7-N97：判决标记复制失败不打分叉标记（没有物理改动） */
				prev_no_diverge = PartWALSetNoDivergeFrom(touched_before);
				PartWALFlush(InvalidXLogRecPtr, false);
				PartWALSetNoDivergeFrom(prev_no_diverge);
				if (committed && slot.status==TXN_COMMITTED && slot.commit_ts==0)
				{
					/* Repair only the old un-timestamped COMMIT after proving
					 * its prepared identity and canonical CTS, then committing
					 * this exact replacement marker. Never alter RDL history. */
					ShardClogReplayVerdict(partition_id,sxid,true,sts,cts);
				}
				ok = ShardXidDecisionWrite(partition_id, sxid, local_gxid, hdr_gxid,
					sts, committed, committed ? cts : 0);
			}
			PG_CATCH(_verdict);
			{
				PartWALSetNoDivergeFrom(prev_no_diverge);
				PartWALTouchedTruncate(touched_before);
				/* Let the caller's transaction/subtransaction unwind all SPI,
				 * resource and lock state. Durable history remains for retry. */
				PG_RE_THROW();
			}
			PG_END_TRY(_verdict);
		}
	}
	PG_FINALLY();
	{
		ShardCommitDecisionUnpin(partition_id, sxid);
	}
	PG_END_TRY();
	if (payload != NULL)
		pfree(payload);
	PG_RETURN_BOOL(ok);
}

/* ------------------------------------------------------------------ */
/* P2 — 数据面 Raft 组的 parwal 边界函数                                */
/* ------------------------------------------------------------------ */

/*
 * 分区 Raft 组把 parwal 记录当作 Raft entry 复制：
 *
 *   partwal_read_record(partition_id, partition_lsn)
 *       Leader 侧：按 partition_lsn 从本节点 pg_parwal/<partition_id>/ 读出
 *       一条完整记录（头部字段 + 原始 WAL 字节），交给 pg_raft 打包成 entry。
 *
 *   partwal_follower_append(partition_id, partition_lsn, orig_lsn,
 *                           rmid, info, flags, gxid, data)
 *       Follower 侧的"平凡 apply"：把收到的记录**原样落盘**到本节点自己的
 *       pg_parwal/<partition_id>/（本节点 local_oid 与 leader 不同，由调用方
 *       用 P0 的 local_partition_for_shard(global_shard_id) 解析），fsync 后
 *       返回本地写入的 partition_lsn。此处不做 redo —— 物理回放是 P3。
 *
 *   follower_set_applied_part_lsn(partition_id, lsn)
 *       推进 follower_partition_map.applied_part_lsn。这是该表**第一个真实的
 *       C 写入方**：在此之前进度列恒为占位 0，切主安全线无从比较。
 */
PG_FUNCTION_INFO_V1(pg_partdist_partwal_read_record);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_follower_append);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_follower_append_fresh);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_verify_and_sync_record);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_verify_foreign_and_sync_record);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_foreign_marker_state);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_defer_sync_begin);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_defer_sync_end);

/* These legacy SQL entry points must not expose unsynchronized checkpoint
 * updates. A future coordinator may authorize an exact backend-local batch;
 * SQL arguments or superuser privilege alone are not that authorization.
 * The callback is a bounded local check and must never wait or enter SPI,
 * because end repeats it while holding PartWALCtl. */
static void
partwal_require_deferred_scope(void)
{
    typedef bool (*DeferredScope)(void);
    void **slot = find_rendezvous_variable("partdist_verified_deferred_sync_scope_v1");

    if (!superuser() || !slot || !*slot || !((DeferredScope) *slot)())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("deferred ParWAL sync requires an exact internal Raft batch scope")));
}

/* Raft callers hold a group transition. A business transaction can hold
 * the replay lock while waiting for that transition, so never wait here. */
static void
partwal_require_replay_exclusive(Oid partition_id)
{
    if (!PartWALConflictReplayTryExclusive(partition_id))
        ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                        errmsg("partition %u replay or business access is busy", partition_id),
                        errhint("Retry the same Raft request after active accesses finish.")));
}

/*
 * P7-N41 group commit：pg_raft 的批量 AppendEntries 接收端在批前/批后调这一对。
 * begin 之后本事务里的 partwal_follower_append* 只写字节不 fsync；end 对碰过的段
 * 各 fsync 一次、持久化 checkpoint（失败 ERROR），返回涉及的分区数。
 */
Datum
pg_partdist_partwal_defer_sync_begin(PG_FUNCTION_ARGS)
{
	partwal_require_deferred_scope();
	PartWALDeferSyncBegin();
	PG_RETURN_BOOL(true);
}

Datum
pg_partdist_partwal_defer_sync_end(PG_FUNCTION_ARGS)
{
	volatile int count = 0;
	partwal_require_deferred_scope();
	if (PartWALCtl == NULL || PartWALCtl->lock == NULL ||
		!LWLockConditionalAcquire(PartWALCtl->lock, LW_EXCLUSIVE))
		ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
						errmsg("deferred ParWAL synchronization is busy"),
						errhint("Retry the original authenticated batch.")));
	PG_TRY();
	{
		partwal_require_deferred_scope();
		count = PartWALDeferSyncEnd();
	}
	PG_FINALLY(); { LWLockRelease(PartWALCtl->lock); }
	PG_END_TRY();
	PG_RETURN_INT32(count);
}
PG_FUNCTION_INFO_V1(pg_partdist_follower_set_applied_part_lsn);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_truncate_to);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_stage_conflict_truncate);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_conflict_truncate_status);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_conflict_durable_intent);
PG_FUNCTION_INFO_V1(pg_partdist_replication_protocol);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_recovery_demote);
PG_FUNCTION_INFO_V1(pg_partdist_shard_storage_fence);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_resolve_conflict_truncate);
PG_FUNCTION_INFO_V1(pg_partdist_partwal_verify_prefix_inventory);

/*
 * 在 pg_parwal/<partition_id>/ 的段文件里定位 partition_lsn == target 的记录。
 * 命中则填充 *out_rec 并把原始字节 palloc 到 *out_data，返回 true。
 *
 * 这是**全扫描**实现（列目录 → 段名排序 → 从第一段开头逐条读），单次 O(n)。
 * P7-N4 之后它只作为 partwal_find_record 的兜底，见下方稀疏索引。
 */
static bool
partwal_find_record_scan(Oid partition_id, uint64 target,
						 PartWALRecord *out_rec, char **out_data)
{
	char			dirpath[MAXPGPATH];
	PartWALSegName *segfiles;
	int				nfiles = 0;
	int				i;
	bool			found = false;

	snprintf(dirpath, MAXPGPATH, "%s/%s/%u",
			 DataDir, PARTITION_WAL_DIR, partition_id);

	/* Writers use node-local orig_lsn for segment placement. Search every
	 * segment on a miss, including names lower than the previous writer's. */
	segfiles = PartWALListSegments(partition_id, &nfiles);
	if (nfiles == 0)
		return false;

	for (i = 0; i < nfiles && !found; i++)
	{
		char			filepath[MAXPGPATH];
		int				fd;
		PartWALRecord	rec;
		ssize_t			nb;

		snprintf(filepath, MAXPGPATH, "%s/%s", dirpath, segfiles[i]);
		fd = OpenTransientFile(filepath, O_RDONLY | PG_BINARY);
		if (fd < 0)
			continue;

		while ((nb = read(fd, &rec, sizeof(PartWALRecord)))
			   == (ssize_t) sizeof(PartWALRecord))
		{
			if (rec.magic != PARTWAL_MAGIC)
				break;

			if (rec.partition_id == partition_id &&
				rec.partition_lsn == target)
			{
				char   *buf = NULL;

				if (rec.data_len > 0)
				{
					buf = (char *) palloc(rec.data_len);
					if (read(fd, buf, rec.data_len) != (ssize_t) rec.data_len)
					{
						pfree(buf);
						break;
					}
				}
				*out_rec = rec;
				*out_data = buf;
				found = true;
				break;
			}

			if (rec.data_len > 0 &&
				lseek(fd, (off_t) rec.data_len, SEEK_CUR) < 0)
				break;
		}

		CloseTransientFile(fd);
	}

	return found;
}

/* Installed only around a Raft transition holding a verified, identity-bound
 * descriptor. The callback must match every field and byte in this backend;
 * SQL privileges or an RPC sender name are not proof. */
typedef bool (*PartWALRecordPermitFn)(Oid, uint64, XLogRecPtr, uint8,
                                     uint8, uint8, uint64, const char *, uint32);
static bool
partwal_valid_record_class(int flags)
{
    return flags == 0 || flags == PARTWAL_FLAG_DATA ||
           flags == PARTWAL_FLAG_MARKER || flags == PARTWAL_FLAG_CTRL ||
           flags == PARTWAL_FLAG_DTX;
}

static void
partwal_require_exact_permit(const char *name, Oid partition_id, uint64 plsn,
                             XLogRecPtr orig_lsn, uint8 rmid, uint8 info,
                             uint8 flags, uint64 gxid, const char *bytes, uint32 len)
{
    void **slot = find_rendezvous_variable(name);
    PartWALRecordPermitFn verify = (PartWALRecordPermitFn) *slot;

    if (verify == NULL || !verify(partition_id, plsn, orig_lsn, rmid, info,
                                  flags, gxid, bytes, len))
        ereport(ERROR,
                (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                 errmsg("ParWAL verification lacks an exact Raft provenance proof"),
                 errhint("Use the internal Raft transition and identity-bound RDL recovery path; SQL arguments alone are not authority.")));
}

typedef bool (*PartWALConflictPermitFn)(Oid, uint64, uint64, uint64,
                                       uint64, uint64, uint32, uint64);
static void
partwal_require_conflict_permit(Oid partition_id, uint64 group_id,
                                uint64 index, uint64 keep_plsn,
                                uint64 old_term, uint64 replacement_term,
                                uint32 operation, uint64 final_plsn)
{
    void **slot = find_rendezvous_variable("partdist_verified_parwal_conflict_v1");
    PartWALConflictPermitFn verify = (PartWALConflictPermitFn) *slot;

    if (verify == NULL || !verify(partition_id, group_id, index, keep_plsn,
                                  old_term, replacement_term, operation, final_plsn))
        ereport(ERROR,
                (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                 errmsg("ParWAL conflict transition lacks exact Raft authorization"),
                 errhint("Use the Raft transition holding the verified durable RDL and physical conflict proof.")));
}

/* ------------------------------------------------------------------ */
/* P7-N4 / P7-N7：按 plsn 查记录的后端本地稀疏索引                      */
/* ------------------------------------------------------------------ */

/*
 * 上面的全扫描单次 O(n)，却有三个热调用方：
 *   · 复制：leader 每复制一条记录要读两次（data_propose_one 取记录头、
 *     data_entry_fetch_hex 取字节），follower 追加时查重再读一次 ⇒ 写满 n 条总代价 O(n²)。
 *     2026-09-17 实测同一组吞吐从每秒二十多条掉到个位数，1500 行的跨组事务跑了 229 s；
 *   · 升主前置的 dtx_close_indoubt：对 1..flush_lsn 每个 plsn 各读一次 ⇒ O(n²)，
 *     1300 条记录要 51 s；
 *   · 升主前置的快路径分叉检查：从尾部往回读 200 条，每条都从流开头扫起。
 *   后两者叠加让升主前置跑到 69 s，是 P7-N4 活锁的成本面。
 *
 * 做法：每个 backend 为最近用过的若干分区各记一份稀疏索引 —— 段文件名列表 + 每隔
 * PWIDX_STRIDE 条记录一个检查点 (plsn, 段, 偏移, 载荷长度)。查 target 时二分找
 * plsn ≤ target 的最近检查点，**先回读该偏移处的记录头逐字段核对**，通过才从那里
 * 往后顺序读（通常不超过 STRIDE 条就命中）；没有索引时从流开头读并顺手建索引。
 *
 * Segment names reflect each originating writer's WAL coordinate. A larger
 * PLSN can therefore reside in an earlier file. Points are only hints for
 * exact matches in a valid stream. Every miss must search the full directory.
 *
 * 兜底：检查点核对不过（截断、段被删、文件被重写成别的内容）⇒ 丢掉该分区索引；
 * 快路径没找到 ⇒ **一律退回全扫描**。最坏情况就是改动前的行为。索引只在本 backend
 * 内有效（TopMemoryContext），不进共享内存，不需要任何跨进程失效通知。
 */
#define PWIDX_STRIDE		32
#define PWIDX_MAX_PARTS		8
#define PWIDX_MAX_POINTS	131072		/* ≈ 420 万条记录；满了不再加点，仍从最后一点往后读 */
/* 2026-10-12：段表不再有 256 段上限（PartWALListSegments），原来过了 256 段的记录快慢两条路都找不到 */

typedef struct PwIdxPoint
{
	uint64		plsn;
	off_t		off;
	uint32		data_len;
	int			seg;
} PwIdxPoint;

typedef struct PwIdx
{
	Oid			partition_id;	/* InvalidOid = 空槽 */
	uint64		last_use;
	int			nsegs;
	PartWALSegName *segs;		/* TopMemoryContext，升序 */
	int			npoints;
	int			cap;
	PwIdxPoint *points;			/* plsn 严格升序 */
} PwIdx;

static PwIdx pwidx_slots[PWIDX_MAX_PARTS];
static uint64 pwidx_clock = 0;

bool		partwal_record_index = true;	/* GUC pg_partdist.partwal_record_index */

static void
pwidx_drop(PwIdx *ix)
{
	if (ix->points != NULL)
		pfree(ix->points);
	if (ix->segs != NULL)
		pfree(ix->segs);
	memset(ix, 0, sizeof(PwIdx));
}

/* 列出分区目录下的全部段文件名（升序），数组分配在 TopMemoryContext。为空返回 0、*out = NULL。 */
static int
pwidx_list_segs(Oid partition_id, PartWALSegName **out)
{
	MemoryContext old = MemoryContextSwitchTo(TopMemoryContext);
	int			n = 0;

	*out = PartWALListSegments(partition_id, &n);
	MemoryContextSwitchTo(old);
	return n;
}

/* 取（或新建并建段表）该分区的索引槽；新建时按 LRU 淘汰。 */
static PwIdx *
pwidx_get(Oid partition_id)
{
	PwIdx	   *victim = NULL;
	int			i;

	for (i = 0; i < PWIDX_MAX_PARTS; i++)
	{
		PwIdx	   *ix = &pwidx_slots[i];

		if (ix->partition_id == partition_id)
		{
			ix->last_use = ++pwidx_clock;
			return ix;
		}
		if (victim == NULL || ix->partition_id == InvalidOid ||
			(victim->partition_id != InvalidOid && ix->last_use < victim->last_use))
			victim = ix;
	}

	pwidx_drop(victim);
	victim->nsegs = pwidx_list_segs(partition_id, &victim->segs);
	if (victim->nsegs <= 0)
	{
		pwidx_drop(victim);
		return NULL;
	}
	victim->partition_id = partition_id;
	victim->last_use = ++pwidx_clock;
	return victim;
}

static void
pwidx_add_point(PwIdx *ix, uint64 plsn, int seg, off_t off, uint32 data_len)
{
	if (ix->npoints > 0 && plsn <= ix->points[ix->npoints - 1].plsn)
		return;
	if (ix->npoints >= PWIDX_MAX_POINTS)
		return;
	if (ix->npoints >= ix->cap)
	{
		int			ncap = (ix->cap == 0) ? 256 : ix->cap * 2;

		if (ncap > PWIDX_MAX_POINTS)
			ncap = PWIDX_MAX_POINTS;
		if (ix->points == NULL)
			ix->points = (PwIdxPoint *)
				MemoryContextAlloc(TopMemoryContext, sizeof(PwIdxPoint) * ncap);
		else
			ix->points = (PwIdxPoint *)
				repalloc(ix->points, sizeof(PwIdxPoint) * ncap);
		ix->cap = ncap;
	}
	ix->points[ix->npoints].plsn = plsn;
	ix->points[ix->npoints].seg = seg;
	ix->points[ix->npoints].off = off;
	ix->points[ix->npoints].data_len = data_len;
	ix->npoints++;
}

/*
 * 越过已知段表末尾时重新列目录：已知的段名必须原样是新列表的前缀，
 * 否则（段被删/改名）返回 false，调用方丢弃索引。
 */
static bool
pwidx_refresh_segs(PwIdx *ix)
{
	PartWALSegName *fresh;
	int			n = pwidx_list_segs(ix->partition_id, &fresh);
	int			i;

	if (n < ix->nsegs)
	{
		if (fresh != NULL)
			pfree(fresh);
		return false;
	}
	for (i = 0; i < ix->nsegs; i++)
		if (strcmp(fresh[i], ix->segs[i]) != 0)
		{
			pfree(fresh);
			return false;
		}
	/* 已知段表是新列表的前缀：整张换成新列表 */
	if (ix->segs != NULL)
		pfree(ix->segs);
	ix->segs = fresh;
	ix->nsegs = n;
	return true;
}

/*
 * 快路径。返回 1 = 命中（已填 out）；0 = 没找到（调用方退回全扫描）；
 * -1 = 索引失效（已丢弃，调用方退回全扫描）。
 */
static int
partwal_find_record_indexed(Oid partition_id, uint64 target,
							PartWALRecord *out_rec, char **out_data)
{
	PwIdx	   *ix = pwidx_get(partition_id);
	int			seg = 0;
	off_t		off = 0;
	bool		extend;
	int			since;
	const PwIdxPoint *checkpoint = NULL;

	if (ix == NULL)
		return 0;

	if (ix->npoints > 0)
	{
		int			lo = 0,
					hi = ix->npoints - 1,
					best = -1;

		if (target < ix->points[0].plsn)
			return 0;			/* 比流里最早一条还小：不存在，交全扫描确认 */
		while (lo <= hi)
		{
			int			mid = (lo + hi) / 2;

			if (ix->points[mid].plsn <= target)
			{
				best = mid;
				lo = mid + 1;
			}
			else
				hi = mid - 1;
		}
		seg = ix->points[best].seg;
		off = ix->points[best].off;
		/* 只有从最后一个检查点往后读时才顺手延长索引 */
		extend = (best == ix->npoints - 1);
		since = 0;

		checkpoint = &ix->points[best];
	}
	else
	{
		extend = true;
		since = PWIDX_STRIDE;	/* 流里第一条记录也记成检查点 */
	}

	for (;;)
	{
		char		filepath[MAXPGPATH];
		int			fd;
		PartWALRecord rec;

		if (seg >= ix->nsegs && !pwidx_refresh_segs(ix))
		{
			pwidx_drop(ix);
			return -1;
		}
		if (seg >= ix->nsegs)
			return 0;			/* 读到流尾也没有 */

		snprintf(filepath, MAXPGPATH, "%s/%s/%u/%s", DataDir,
				 PARTITION_WAL_DIR, partition_id, ix->segs[seg]);
		fd = OpenTransientFile(filepath, O_RDONLY | PG_BINARY);
		if (fd < 0)
		{
			pwidx_drop(ix);
			return -1;
		}
		if (off > 0 && lseek(fd, off, SEEK_SET) != off)
		{
			CloseTransientFile(fd);
			pwidx_drop(ix);
			return -1;
		}

		for (;;)
		{
			off_t		rec_off = off;
			ssize_t		nread = read(fd, &rec, sizeof(PartWALRecord));

			/* Verify the hint on the same open file used to read the result.
			 * Replacement, short reads and stale offsets take the full path. */
			if (checkpoint)
			{
				if (nread != (ssize_t) sizeof(rec) || rec.magic != PARTWAL_MAGIC ||
					rec.partition_id != partition_id ||
					rec.partition_lsn != checkpoint->plsn ||
					rec.data_len != checkpoint->data_len)
				{
					CloseTransientFile(fd);
					pwidx_drop(ix);
					return -1;
				}
				checkpoint = NULL;
			}
			if (nread != (ssize_t) sizeof(rec))
				break;

			if (rec.magic != PARTWAL_MAGIC)
				break;			/* 与全扫描一致：本段到此为止 */
			off += (off_t) sizeof(PartWALRecord) + (off_t) rec.data_len;

			if (rec.partition_id == partition_id)
			{
				if (extend && ++since >= PWIDX_STRIDE)
				{
					pwidx_add_point(ix, rec.partition_lsn, seg, rec_off, rec.data_len);
					since = 0;
				}

				if (rec.partition_lsn == target)
				{
					char	   *buf = NULL;

					if (rec.data_len > 0)
					{
						buf = (char *) palloc(rec.data_len);
						if (read(fd, buf, rec.data_len) != (ssize_t) rec.data_len)
						{
							pfree(buf);
							CloseTransientFile(fd);
							return 0;
						}
					}
					CloseTransientFile(fd);
					*out_rec = rec;
					*out_data = buf;
					return 1;
				}
				if (rec.partition_lsn > target)
				{
					CloseTransientFile(fd);
					return 0;	/* Hint missed. The full scan also visits earlier files. */
				}
			}

			if (rec.data_len > 0 &&
				lseek(fd, (off_t) rec.data_len, SEEK_CUR) < 0)
				break;
		}
		CloseTransientFile(fd);
		seg++;
		off = 0;
	}
}

static bool
partwal_find_record(Oid partition_id, uint64 target,
					PartWALRecord *out_rec, char **out_data)
{
	if (partwal_record_index &&
		partwal_find_record_indexed(partition_id, target, out_rec, out_data) == 1)
		return true;
	return partwal_find_record_scan(partition_id, target, out_rec, out_data);
}

/* Read exactly the requested range; a short or torn segment is not proof. */
static void
partwal_read_exact_at(int fd, const char *path, void *buf, size_t len, off_t at)
{
	char *dst = (char *) buf;

	while (len > 0)
	{
		ssize_t n;

		do {
			n = pread(fd, dst, len, at);
		} while (n < 0 && errno == EINTR);
		if (n <= 0)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("partwal durability: could not read complete record from \"%s\"", path)));
		dst += n;
		len -= (size_t) n;
		at += n;
	}
}

/* PostgreSQL's pg_fsync may intentionally become a no-op when fsync is
 * reloaded off. Force the actual OS sync too, so an off/on reload between
 * checks cannot turn a skipped sync into a durability confirmation. */
static int
partwal_strict_fsync(int fd)
{
    return ShardDurableSyncFd(fd);
}

static int
partwal_strict_fsync_dir(const char *path)
{
    int fd, rc, saved;
    if (!enableFsync) { errno = EPERM; return -1; }
    fd = open(path, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) return -1;
    rc = ShardDurableSyncFd(fd);
    saved = errno;
    if (close(fd) != 0 && rc == 0) { rc = -1; saved = errno; }
    if (rc == 0 && !enableFsync) { rc = -1; saved = EPERM; }
    errno = saved;
    return rc;
}

/* A missing physical directory is not an empty replica. A Raft descriptor
 * alone cannot recreate the physical baseline or the rest of PG WAL. */
void
PartWALRequireExistingDirectory(Oid partition_id)
{
    char dir[MAXPGPATH], parent[MAXPGPATH];
    struct stat held, named;
    volatile int fd = -1;
    int saved;

    if (snprintf(dir, sizeof(dir), "%s/%s/%u", DataDir, PARTITION_WAL_DIR,
                 partition_id) >= (int) sizeof(dir) ||
        snprintf(parent, sizeof(parent), "%s/%s", DataDir, PARTITION_WAL_DIR) >= (int) sizeof(parent))
        elog(ERROR, "ParWAL directory path is too long");
    fd = open(dir, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("cannot open existing ParWAL directory for partition %u: %m", partition_id),
                        errhint("Preserve the replica history and restore its exact baseline before retrying.")));
    PG_TRY();
    {
        if (fstat(fd, &held) != 0 || lstat(dir, &named) != 0 ||
            !S_ISDIR(held.st_mode) || !S_ISDIR(named.st_mode) ||
            held.st_dev != named.st_dev || held.st_ino != named.st_ino)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("ParWAL directory identity changed for partition %u", partition_id)));
        if (partwal_strict_fsync(fd) != 0 || partwal_strict_fsync_dir(parent) != 0)
            ereport(ERROR, (errcode_for_file_access(),
                            errmsg("cannot synchronize ParWAL directory for partition %u: %m", partition_id)));
        if (lstat(dir, &named) != 0 || !S_ISDIR(named.st_mode) ||
            held.st_dev != named.st_dev || held.st_ino != named.st_ino)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("ParWAL directory was replaced for partition %u", partition_id)));
    }
    PG_FINALLY();
    {
        saved = errno;
        if (fd >= 0) (void) close(fd);
        errno = saved;
    }
    PG_END_TRY();
}

/* Verifiers can truncate an authorized partial tail. Never follow a
 * symlink or accept a hard-linked/replaced file as the replica segment. */
static int
partwal_open_verified_segment(const char *path, struct stat *opened)
{
    struct stat named;
    int fd = OpenTransientFile(path, O_RDWR | O_NOFOLLOW | PG_BINARY);

    if (fd < 0)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("cannot open ParWAL segment \"%s\": %m", path)));
    if (fstat(fd, opened) != 0 || lstat(path, &named) != 0 ||
        !S_ISREG(opened->st_mode) || !S_ISREG(named.st_mode) ||
        opened->st_nlink != 1 || named.st_nlink != 1 ||
        opened->st_dev != named.st_dev || opened->st_ino != named.st_ino)
    {
        (void) CloseTransientFile(fd);
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("ParWAL segment \"%s\" has an invalid or changed identity", path),
                        errhint("Preserve the segment and recover its exact replica history.")));
    }
    return fd;
}

static bool pristine_scope_active = false;
static Oid pristine_scope_partition = InvalidOid;
static RelFileNumber pristine_scope_relation = InvalidRelFileNumber;

/* Bounded backend-local proof, valid only inside the authenticated begin/end
 * scope while its exact transaction, storage fence and ParWAL lock remain. */
static bool
partwal_pristine_scope_held(Oid partition_id, RelFileNumber relfilenode)
{
    return pristine_scope_active && pristine_scope_partition == partition_id &&
           pristine_scope_relation == relfilenode && IsTransactionState() &&
           ShardStorageTransactionWriteHeld(partition_id) && PartWALCtl != NULL &&
           PartWALCtl->lock != NULL && LWLockHeldByMeInMode(PartWALCtl->lock, LW_EXCLUSIVE);
}

void
PartWALPristineInit(void)
{
    *find_rendezvous_variable("partdist_pristine_scope_held_v1") =
        (void *) partwal_pristine_scope_held;
}

void
PartWALInitializePristineCheckpoint(Oid partition_id)
{
    void **slot = find_rendezvous_variable("partdist_verified_pristine_checkpoint_v1");
    const PartWALPristineProviderV1 *provider = slot ? *slot : NULL;
    volatile bool scoped = false;
    RelFileNumber baseline = InvalidRelFileNumber;
    PartWALCheckpointFile checkpoint;
    PartWALSegName *segments;
    bool present;
    int nfiles = 0;

    if (!OidIsValid(partition_id) || !IsTransactionState() ||
        !ShardStorageTransactionWriteHeld(partition_id) || PartWALCtl == NULL ||
        PartWALCtl->lock == NULL || !LWLockHeldByMeInMode(PartWALCtl->lock, LW_EXCLUSIVE))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pristine checkpoint initialization lacks its transaction and exclusive ParWAL lock")));
    if (!provider || provider->version != 1 || provider->bytes != sizeof(*provider) ||
        !provider->begin || !provider->end)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pristine checkpoint authority is unavailable for partition %u", partition_id),
                        errhint("Preserve the files and resume the original authenticated baseline request.")));
    if (pristine_scope_active)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_IN_USE),
                        errmsg("another pristine checkpoint scope is already active")));

    PG_TRY();
    {
        HOLD_INTERRUPTS();
        PG_TRY(); { scoped = provider->begin(partition_id, &baseline); }
        PG_FINALLY(); { RESUME_INTERRUPTS(); }
        PG_END_TRY();
        if (!scoped || !RelFileNumberIsValid(baseline))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("partition %u has no verified pristine baseline and group history", partition_id),
                            errhint("Preserve its current files; restore the exact original identity or use controlled rejoin.")));
        pristine_scope_partition = partition_id;
        pristine_scope_relation = baseline;
        pristine_scope_active = true;
        PartWALRequireExistingDirectory(partition_id);
        present = ReadPartWALCheckpointDurable(partition_id, &checkpoint);
        segments = PartWALListSegmentsStrict(partition_id, &nfiles);
        if (segments) pfree(segments);
        if (nfiles != 0 || (present &&
            (checkpoint.relfilenode != baseline || checkpoint.last_wal_lsn != InvalidXLogRecPtr ||
             checkpoint.last_part_lsn != 0)))
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("partition %u is not the authorized pristine baseline", partition_id),
                            errhint("Preserve the checkpoint and segment history; do not reset the replica.")));
        if (!present)
            WritePartWALCheckpointPristine(partition_id, baseline);
        if (!ReadPartWALCheckpointDurable(partition_id, &checkpoint) ||
            checkpoint.relfilenode != baseline || checkpoint.last_wal_lsn != InvalidXLogRecPtr ||
            checkpoint.last_part_lsn != 0)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("partition %u pristine checkpoint outcome could not be verified", partition_id),
                            errhint("Retain the original request and retry after storage is available.")));
    }
    PG_FINALLY();
    {
        pristine_scope_active = false;
        pristine_scope_partition = InvalidOid;
        pristine_scope_relation = InvalidRelFileNumber;
        if (scoped) provider->end();
    }
    PG_END_TRY();
}

/* Only the scoped bootstrap coordinator can supply the independent proof.
 * Take PartWALCtl conditionally: caller already owns group transition, while
 * normal capture acquires PartWALCtl before the Raft journal. */
PG_FUNCTION_INFO_V1(pg_partdist_partwal_initialize_pristine);
Datum
pg_partdist_partwal_initialize_pristine(PG_FUNCTION_ARGS)
{
    Oid partition_id = PG_GETARG_OID(0);

    if (!superuser() || !OidIsValid(partition_id) ||
        !ShardStorageTransactionWriteHeld(partition_id))
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("pristine ParWAL initialization lacks an authorized transaction storage scope")));
    if (PartWALCtl == NULL || PartWALCtl->lock == NULL ||
        !LWLockConditionalAcquire(PartWALCtl->lock, LW_EXCLUSIVE))
        ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                        errmsg("partition %u ParWAL initialization is busy", partition_id),
                        errhint("Retry the original authenticated baseline request.")));
    PG_TRY();
    {
        PartWALInitializePristineCheckpoint(partition_id);
    }
    PG_FINALLY();
    {
        LWLockRelease(PartWALCtl->lock);
    }
    PG_END_TRY();
    PG_RETURN_BOOL(true);
}

/* A segment scan used to issue one pread per header (and per payload
 * chunk), even when its entire range was already sequential and locked.
 * Keep a bounded window ONLY for this open segment and this verification.
 * The caller owns PartWALCtl->lock; no bytes, file descriptor or durability
 * result survive the scan. Every header/body comparison and file/directory
 * sync below remains mandatory. Short reads and changed extents still fail. */
#define PARTWAL_VERIFY_READ_WINDOW (64 * 1024)
typedef struct PartWALReadWindow
{
    int fd;
    const char *path;
    off_t size;
    off_t start;
    size_t used;
    char bytes[PARTWAL_VERIFY_READ_WINDOW];
} PartWALReadWindow;

static void
partwal_window_read(PartWALReadWindow *window, void *buf, size_t len, off_t at)
{
    char *dest = buf;

    if (at < 0 || at > window->size || (uint64)len > (uint64)(window->size - at))
        ereport(ERROR, (errmsg("partwal durability: verification read exceeds segment extent")));
    while (len > 0)
    {
        size_t offset, available, take;
        if (window->used == 0 || at < window->start ||
            (uint64)(at - window->start) >= (uint64)window->used)
        {
            CHECK_FOR_INTERRUPTS();
            window->start = at;
            window->used = (size_t)Min((uint64)sizeof(window->bytes),
                                       (uint64)(window->size - at));
            partwal_read_exact_at(window->fd, window->path, window->bytes,
                                 window->used, at);
        }
        offset = (size_t)(at - window->start);
        available = window->used - offset;
        take = Min(len, available);
        memcpy(dest, window->bytes + offset, take);
        dest += take;
        at += (off_t)take;
        len -= take;
    }
}

/*
 * Verify the RDL copy against physical ParWAL under PartWALCtl->lock. A
 * matching record is synced even when the ordinary append writer never
 * opened an fd (the duplicate/no-op case). We may repair a missing record
 * only at the exact physical and checkpoint tail; conflicts and later bytes
 * are never truncated on the strength of a single RDL descriptor.
 *
 * The caller must verify every RDL entry in sequence. This function proves
 * one exact record, not the entire prior prefix or an independent baseline.
 */
static uint64
partwal_verify_and_sync_locked(Oid partition_id, uint64 target,
							   XLogRecPtr orig_lsn, uint8 rmid, uint8 info,
							   uint8 flags, GlobalTransactionId gxid,
							   const char *data, uint32 data_len)
{
	PartWALSegName *segfiles;
	PartWALCheckpointFile chk;
	char dirpath[MAXPGPATH];
	char partial_path[MAXPGPATH] = {0};
	off_t partial_at = 0;
	uint64 partial_plsn = 0;
	bool partial_is_last = false;
	struct stat st;
	uint64 physical_max = 0;
	bool have_chk;
	bool found = false;
	int nfiles = 0;
	int i;

	if (!OidIsValid(partition_id) || target == 0)
		ereport(ERROR, (errmsg("partwal durability: invalid partition or partition LSN")));
	PartWALRequireExistingDirectory(partition_id);
	snprintf(dirpath, sizeof(dirpath), "%s/%s/%u",
			 DataDir, PARTITION_WAL_DIR, partition_id);
	have_chk = ReadPartWALCheckpointDurable(partition_id, &chk);
	if (!have_chk)
	{
		if (target != 1)
			ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
							errmsg("partition %u is missing a historical ParWAL checkpoint", partition_id),
							errhint("Preserve its files and recover the original history or use controlled rejoin.")));
		PartWALInitializePristineCheckpoint(partition_id);
		have_chk = ReadPartWALCheckpointDurable(partition_id, &chk);
		if (!have_chk)
			elog(ERROR, "pristine ParWAL checkpoint disappeared after initialization");
	}
	/* Deferred state may advance a checkpoint. Establish its independently
	 * authorized existence first, then durably drain and reread it. */
	PartWALDeferSyncPartition(partition_id);
	if (!ReadPartWALCheckpointDurable(partition_id, &chk))
		elog(ERROR, "ParWAL checkpoint disappeared during deferred synchronization");

	segfiles = PartWALListSegmentsStrict(partition_id, &nfiles);
	for (i = 0; i < nfiles; i++)
	{
		char path[MAXPGPATH];
		volatile int fd = -1;
		PartWALReadWindow window;
		off_t at = 0;

		snprintf(path, sizeof(path), "%s/%s", dirpath, segfiles[i]);
		fd = partwal_open_verified_segment(path, &st);
		PG_TRY();
		{
		if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode))
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("partwal durability: invalid segment \"%s\": %m", path)));
        window.fd = fd;
        window.path = path;
        window.size = st.st_size;
        window.start = 0;
        window.used = 0;
		while (at < st.st_size)
		{
			PartWALRecord rec;
			off_t body_at;
			uint32 checked = 0;

			if (st.st_size - at < (off_t) sizeof(rec))
			{
				if (partial_path[0] != '\0')
					ereport(ERROR,
							(errmsg("partwal durability: multiple incomplete segment tails")));
				strlcpy(partial_path, path, sizeof(partial_path));
				partial_at = at;
				partial_is_last = (i == nfiles - 1);
				break;
			}
			partwal_window_read(&window, &rec, sizeof(rec), at);
			body_at = at + (off_t) sizeof(rec);
			if (rec.magic != PARTWAL_MAGIC || rec.partition_id != partition_id ||
				rec.version < PARTWAL_RECORD_VERSION_2 ||
				rec.version > PARTWAL_RECORD_VERSION_3)
				ereport(ERROR,
						(errmsg("partwal durability: malformed record in \"%s\" at offset %lld",
								path, (long long) at)));
			if (st.st_size - body_at < (off_t) rec.data_len)
			{
				if (partial_path[0] != '\0')
					ereport(ERROR,
							(errmsg("partwal durability: multiple incomplete segment tails")));
				strlcpy(partial_path, path, sizeof(partial_path));
				partial_at = at;
				partial_plsn = rec.partition_lsn;
				partial_is_last = (i == nfiles - 1);
				break;
			}
			if (rec.partition_lsn > physical_max)
				physical_max = rec.partition_lsn;
			if (rec.partition_lsn == target)
			{
				if (found || rec.orig_lsn != orig_lsn || rec.rmid != rmid ||
					rec.info != info || rec.flags != flags ||
					PartWALRecordGxid(&rec) != gxid || rec.data_len != data_len)
					ereport(ERROR,
							(errmsg("partwal durability: partition %u LSN %llu conflicts with RDL record",
									partition_id, (unsigned long long) target)));
				while (checked < data_len)
				{
					char chunk[8192];
					size_t n = Min(sizeof(chunk), (size_t) (data_len - checked));

					partwal_window_read(&window, chunk, n, body_at + checked);
					if (memcmp(chunk, data + checked, n) != 0)
						ereport(ERROR,
									(errmsg("partwal durability: partition %u LSN %llu payload conflicts with RDL",
											partition_id, (unsigned long long) target)));
					checked += (uint32) n;
				}
				if (partwal_strict_fsync(fd) != 0)
					ereport(ERROR,
							(errcode_for_file_access(),
							 errmsg("partwal durability: fsync failed for \"%s\": %m", path)));
				found = true;
			}
			at = body_at + (off_t) rec.data_len;
		}
		if (CloseTransientFile(fd) != 0)
		{
			fd = -1;
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("partwal durability: close failed for \"%s\": %m", path)));
		}
		fd = -1;
		}
		PG_FINALLY(); { if (fd >= 0) CloseTransientFile(fd); }
		PG_END_TRY();
	}
	if (segfiles != NULL)
		pfree(segfiles);
	if (partial_path[0] != '\0')
	{
		volatile int fd = -1;
		PartWALRecord expected;
		uint64 partial_len, expected_len, checked;
		struct stat tail_stat;

		/* A partial record can be discarded only beyond the complete,
		 * checkpointed predecessor and at the final physical segment. */
		if (found || physical_max != target - 1 ||
			(have_chk && chk.last_part_lsn != target - 1) ||
			(!have_chk && target != 1) ||
			(partial_plsn != 0 && partial_plsn != target) ||
			!partial_is_last)
			ereport(ERROR,
					(errmsg("partwal durability: incomplete tail cannot be safely repaired for partition %u LSN %llu",
							partition_id, (unsigned long long) target)));
		fd = partwal_open_verified_segment(partial_path, &tail_stat);
		PG_TRY();
		{
			if (fstat(fd, &tail_stat) != 0 || !S_ISREG(tail_stat.st_mode) ||
				tail_stat.st_size <= partial_at)
				ereport(ERROR, (errmsg("partwal durability: invalid partial tail \"%s\"", partial_path)));
			memset(&expected, 0, sizeof(expected));
			expected.magic = PARTWAL_MAGIC;
			expected.partition_id = partition_id;
			expected.orig_lsn = orig_lsn;
			expected.partition_lsn = target;
			expected.rmid = rmid;
			expected.info = info;
			expected.version = PARTWAL_RECORD_VERSION_3;
			expected.flags = flags;
			expected.data_len = data_len;
			expected.gxid = gxid;
			partial_len = (uint64) (tail_stat.st_size - partial_at);
			expected_len = sizeof(expected) + (uint64) data_len;
			if (partial_len >= expected_len)
				ereport(ERROR, (errmsg("partwal durability: incomplete tail length is inconsistent")));
			for (checked = 0; checked < partial_len; )
			{
				char bytes[8192];
				const char *want;
				size_t n;
				if (checked < sizeof(expected))
				{
					n = Min(sizeof(bytes), (size_t) (sizeof(expected) - checked));
					want = (const char *) &expected + checked;
				}
				else
				{
					n = Min(sizeof(bytes), (size_t) (expected_len - checked));
					want = data + (checked - sizeof(expected));
				}
				n = Min(n, (size_t) (partial_len - checked));
				partwal_read_exact_at(fd, partial_path, bytes, n, partial_at + (off_t) checked);
				if (memcmp(bytes, want, n) != 0)
					ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
								 errmsg("partwal durability: partial tail differs from the exact Raft record")));
				checked += n;
			}
			if (ftruncate(fd, partial_at) != 0 || partwal_strict_fsync(fd) != 0)
				ereport(ERROR, (errcode_for_file_access(),
								 errmsg("partwal durability: could not durably trim incomplete tail \"%s\": %m", partial_path)));
			if (CloseTransientFile(fd) != 0)
			{
				fd = -1;
				ereport(ERROR, (errcode_for_file_access(),
								 errmsg("partwal durability: could not close trimmed tail \"%s\": %m", partial_path)));
			}
			fd = -1;
			if (partwal_strict_fsync_dir(dirpath) != 0)
				ereport(ERROR, (errcode_for_file_access(),
								 errmsg("partwal durability: could not sync trimmed tail \"%s\": %m", partial_path)));
		}
		PG_FINALLY(); { if (fd >= 0) CloseTransientFile(fd); }
		PG_END_TRY();
	}

	if (have_chk && chk.last_part_lsn < target - 1)
		ereport(ERROR,
				(errmsg("partwal durability: checkpoint gap before partition %u LSN %llu",
						partition_id, (unsigned long long) target)));
	if (!found)
	{
		PartitionWALWriter *writer;

		if (physical_max != target - 1 ||
			(have_chk && chk.last_part_lsn != target - 1))
			ereport(ERROR,
					(errmsg("partwal durability: partition %u LSN %llu is missing with conflicting physical tail or checkpoint",
								partition_id, (unsigned long long) target)));
		writer = CreatePartitionWALWriter(partition_id, InvalidRelFileNumber);
		if (!AppendPartWALRecordAt(writer, target, orig_lsn, rmid, info,
								   data, data_len, gxid, flags))
			ereport(ERROR,
					(errmsg("partwal durability: tail repair for partition %u LSN %llu did not append",
								partition_id, (unsigned long long) target)));
		DestroyPartitionWALWriter(writer);
		PartWALDeferSyncPartition(partition_id);
	}
	else
	{
		/* Sync the segment directory entry before promoting the checkpoint. */
		if (partwal_strict_fsync_dir(dirpath) != 0)
			ereport(ERROR,
					(errcode_for_file_access(),
					 errmsg("partwal durability: directory fsync failed for \"%s\": %m",
							dirpath)));
		if (chk.last_part_lsn == target - 1)
		{
			chk.last_part_lsn = target;
			if (orig_lsn != InvalidXLogRecPtr)
				chk.last_wal_lsn = orig_lsn;
		}
		WritePartWALCheckpoint(partition_id, chk.relfilenode,
							   chk.last_wal_lsn, chk.last_part_lsn);
	}
	return target;
}

static bool partwal_verify_present_batch_locked(Oid,const PartWALVerifyRecord *,int,bool,bool,uint64 *,uint64);

static Datum
pg_partdist_partwal_verify_and_sync_record_storage_impl(PG_FUNCTION_ARGS)
{
	Oid partition_id = PG_GETARG_OID(0);
	int64 plsn = PG_GETARG_INT64(1);
	XLogRecPtr orig_lsn = PG_GETARG_LSN(2);
	int32 rmid = PG_GETARG_INT32(3);
	int32 info = PG_GETARG_INT32(4);
	int32 flags = PG_GETARG_INT32(5);
	int64 gxid = PG_GETARG_INT64(6);
	bytea *data = PG_GETARG_BYTEA_PP(7);
	uint64 result, through = 0;
	bool present = false;
	PartWALVerifyRecord record;

	if (!superuser())
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
					 errmsg("partwal durability recovery requires superuser")));

	/* GXID is an unsigned bit pattern transported as SQL bigint. Source
	 * node IDs >= 32768 legitimately make the SQL representation negative. */
	if (!OidIsValid(partition_id) || plsn <= 0 || rmid < 0 || rmid > UINT8_MAX || info < 0 ||
		info > UINT8_MAX || !partwal_valid_record_class(flags))
		ereport(ERROR, (errmsg("partwal durability: invalid RDL record fields")));
	partwal_require_exact_permit("partdist_verified_parwal_record_v1", partition_id,
			(uint64) plsn, orig_lsn, (uint8) rmid, (uint8) info, (uint8) flags,
			(uint64) gxid, VARDATA_ANY(data), (uint32) VARSIZE_ANY_EXHDR(data));
	if (PartWALCtl == NULL || PartWALCtl->lock == NULL)
		ereport(ERROR, (errmsg("partwal durability: partition WAL lock is unavailable")));
	record=(PartWALVerifyRecord){(uint64)plsn,orig_lsn,(uint64)gxid,
		(uint8)rmid,(uint8)info,(uint8)flags,(uint32)VARSIZE_ANY_EXHDR(data),VARDATA_ANY(data)};
	/* Match the bounded-batch verifier: an exact durable record needs only
	 * physical read/sync, not a new append lease or node-recovery writer
	 * admission. The native issuer pins RLI/layout while authorizing these
	 * exact bytes. Missing bytes still require the full writer below. */
	LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
	PG_TRY();
	{
		present=partwal_verify_present_batch_locked(partition_id,&record,1,false,true,&through, 0);
	}
	PG_FINALLY(); {LWLockRelease(PartWALCtl->lock);} PG_END_TRY();
	if (present) PG_RETURN_INT64(plsn);
	PartWALPrepareCaptureContext(partition_id);
	LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
	PG_TRY();
	{
		/* This is the only append path permitted while a conflict intent is
		 * pending. It compares every header/body byte supplied by the RDL
		 * recovery caller before syncing or repairing the physical record. */
		PartWALConflictRecoveryBegin();
		result = partwal_verify_and_sync_locked(partition_id, (uint64) plsn,
						orig_lsn, (uint8) rmid, (uint8) info, (uint8) flags,
						(GlobalTransactionId) gxid,
						VARDATA_ANY(data), (uint32) VARSIZE_ANY_EXHDR(data));
	}
	PG_FINALLY();
	{
		PartWALConflictRecoveryEnd();
		if (PartWALCtl != NULL)
			LWLockRelease(PartWALCtl->lock);
	}
	PG_END_TRY();
	PG_RETURN_INT64((int64) result);
}

/* Raft calls this only after proving the exact RDL/FGI descriptor was
 * authored by another admitted node. Persist the foreign fence even for an
 * exact physical retry: a previous attempt may have crashed after the bytes
 * reached disk but before publishing the role evidence. */
static Datum
pg_partdist_partwal_verify_foreign_and_sync_record_storage_impl(PG_FUNCTION_ARGS)
{
    Oid partition_id = PG_GETARG_OID(0);
    int64 plsn = PG_GETARG_INT64(1);
    XLogRecPtr orig_lsn = PG_GETARG_LSN(2);
    int32 rmid = PG_GETARG_INT32(3), info = PG_GETARG_INT32(4);
    int32 flags = PG_GETARG_INT32(5);
    int64 gxid = PG_GETARG_INT64(6);
    bytea *data = PG_GETARG_BYTEA_PP(7);
    uint64 result = 0;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("foreign ParWAL verification requires superuser")));
    if (!OidIsValid(partition_id) || plsn <= 0 || rmid < 0 || rmid > UINT8_MAX ||
        info < 0 || info > UINT8_MAX || flags < 0 || flags > UINT8_MAX ||
        (flags != 0 && flags != PARTWAL_FLAG_DATA && flags != PARTWAL_FLAG_MARKER))
        ereport(ERROR, (errmsg("foreign ParWAL verification requires a valid DATA or MARKER descriptor")));
    if (PartWALCtl == NULL || PartWALCtl->lock == NULL)
        elog(ERROR, "foreign ParWAL verification: partition WAL lock is unavailable");
    partwal_require_exact_permit("partdist_verified_parwal_record_v1", partition_id,
            (uint64) plsn, orig_lsn, (uint8) rmid, (uint8) info, (uint8) flags,
            (uint64) gxid, VARDATA_ANY(data), (uint32) VARSIZE_ANY_EXHDR(data));
    partwal_require_exact_permit("partdist_verified_foreign_record_v1", partition_id,
            (uint64) plsn, orig_lsn, (uint8) rmid, (uint8) info, (uint8) flags,
            (uint64) gxid, VARDATA_ANY(data), (uint32) VARSIZE_ANY_EXHDR(data));
    /* An old foreign record already covered by the durable page/xid-map
     * checkpoint is a read/sync operation. Re-verifying it must not announce
     * a NEW foreign append or invalidate a later local promotion. Hold the
     * replay fence, validate/sync the complete checkpoint and exact physical
     * record, and change no cursor or marker. Any absent/unreplayed record
     * retains the normal writer and foreign-before-ACK path below. */
    partwal_require_replay_exclusive(partition_id);
    PG_TRY();
    {
        ShardApplyCheckpoint checkpoint;
        if(ReadApplyCheckpoint(partition_id,&checkpoint,NULL) && checkpoint.durable_part_lsn>=(uint64)plsn)
        {
            PartWALVerifyRecord record={(uint64)plsn,orig_lsn,(uint64)gxid,
                (uint8)rmid,(uint8)info,(uint8)flags,(uint32)VARSIZE_ANY_EXHDR(data),VARDATA_ANY(data)};
            uint64 through=0;
            LWLockAcquire(PartWALCtl->lock,LW_EXCLUSIVE);
            PG_TRY(_foreign_present);
            {
                if(partwal_verify_present_batch_locked(partition_id,&record,1,false,true,&through, 0))
                    result=(uint64)plsn;
            }
            PG_FINALLY(_foreign_present); {LWLockRelease(PartWALCtl->lock);} PG_END_TRY(_foreign_present);
        }
    }
    PG_FINALLY(); {PartWALConflictReplayUnlock(partition_id,true);} PG_END_TRY();
    if(result) PG_RETURN_INT64((int64)result);
    PartWALPrepareCaptureContext(partition_id);
    partwal_require_replay_exclusive(partition_id);
    PG_TRY();
    {
        /* The durable foreign marker is written before any new physical
         * bytes or positive acknowledgement. A failed live-slot update also
         * occurs before physical mutation. RDL is the recovery authority. */
        ShardForeignMarkWrite(partition_id, true);
        ShardReplicaNoteForeignAppend(partition_id);
        LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
        PG_TRY();
        {
            PartWALConflictRecoveryBegin();
            result = partwal_verify_and_sync_locked(partition_id, (uint64) plsn,
                        orig_lsn, (uint8) rmid, (uint8) info, (uint8) flags,
                        (GlobalTransactionId) gxid,
                        VARDATA_ANY(data), (uint32) VARSIZE_ANY_EXHDR(data));
        }
        PG_FINALLY();
        {
            PartWALConflictRecoveryEnd();
            LWLockRelease(PartWALCtl->lock);
        }
        PG_END_TRY();
    }
    PG_FINALLY(); { PartWALConflictReplayUnlock(partition_id, true); }
    PG_END_TRY();
    PG_RETURN_INT64((int64) result);
}

static Datum
pg_partdist_partwal_foreign_marker_state_storage_impl(PG_FUNCTION_ARGS)
{
    Oid partition_id = PG_GETARG_OID(0);

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("foreign marker inspection requires superuser")));
    if (!OidIsValid(partition_id))
        ereport(ERROR, (errmsg("foreign marker inspection requires a valid partition")));
    PG_RETURN_BOOL(ShardForeignMarkRead(partition_id));
}

/* Fast path only for a completely present batch. One scan compares EVERY
 * requested header/body (including aliases), then syncs each touched segment
 * and the directory before checkpoint publication. It owns no cached proof.
 * A complete, checkpoint-aligned suffix can be appended after that one scan.
 * Every new record is synced before its checkpoint, including segment changes.
 * Missing checkpoints, gaps and partial tails keep the exact repair path;
 * this helper never truncates or guesses at a damaged checkpoint. */
static bool
partwal_verify_present_batch_locked(Oid partition_id,
								   const PartWALVerifyRecord *records, int count,
								   bool append_tail, bool present_only, uint64 *verified_through,
                                  uint64 required_tip)
{
	PartWALCheckpointFile chk;
	PartWALSegName *segments;
	bool small[32] = {false};
	bool *found = count <= (int) lengthof(small) ? small : palloc0(sizeof(bool) * count);
	bool complete = true;
	bool suffix_gap = false;
	char dir[MAXPGPATH];
	int nsegments, i, j;
	uint64 maximum = 0;
	uint64 physical_max = 0;
	XLogRecPtr maximum_wal = InvalidXLogRecPtr;

	*verified_through = 0;
	if (!records || count < 1)
		return false;
	if (!ReadPartWALCheckpointDurable(partition_id, &chk))
		return false;
	if (!present_only)
	{
		PartWALDeferSyncPartition(partition_id);
		if (!ReadPartWALCheckpointDurable(partition_id, &chk))
			elog(ERROR, "ParWAL checkpoint disappeared during deferred synchronization");
	}
	for (j = 0; j < count; j++)
	{
		if (j > 0 && (records[j - 1].plsn == PG_UINT64_MAX ||
					 records[j].plsn != records[j - 1].plsn + 1))
			return false;
		if (!append_tail && chk.last_part_lsn < records[j].plsn - 1)
			return false;
		if (present_only && chk.last_part_lsn < records[j].plsn)
			return false;
		if (records[j].plsn > maximum)
		{
			maximum = records[j].plsn;
			maximum_wal = records[j].orig_lsn;
		}
	}
	snprintf(dir, sizeof(dir), "%s/%s/%u", DataDir, PARTITION_WAL_DIR, partition_id);
	segments = PartWALListSegmentsStrict(partition_id, &nsegments);
	for (i = 0; i < nsegments; i++)
	{
		char path[MAXPGPATH];
		struct stat st;
		off_t at = 0;
		bool touched = false;
		volatile int fd = -1;
		PartWALReadWindow window;

		snprintf(path, sizeof(path), "%s/%s", dir, segments[i]);
		fd = partwal_open_verified_segment(path, &st);
		PG_TRY();
		{
		if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode))
			ereport(ERROR, (errcode_for_file_access(),
							 errmsg("partwal batch durability: invalid segment \"%s\": %m", path)));
        window.fd = fd;
        window.path = path;
        window.size = st.st_size;
        window.start = 0;
        window.used = 0;
		while (at < st.st_size)
		{
			PartWALRecord rec;
			off_t body_at;

			CHECK_FOR_INTERRUPTS();
			if (st.st_size - at < (off_t) sizeof(rec))
			{
				complete = false;
				break;
			}
			partwal_window_read(&window, &rec, sizeof(rec), at);
			body_at = at + (off_t) sizeof(rec);
			if (rec.magic != PARTWAL_MAGIC || rec.partition_id != partition_id ||
				rec.version < PARTWAL_RECORD_VERSION_2 ||
				rec.version > PARTWAL_RECORD_VERSION_3)
				ereport(ERROR, (errmsg("partwal batch durability: malformed record in \"%s\"", path)));
			if (st.st_size - body_at < (off_t) rec.data_len)
			{
				complete = false;
				break;
			}
			if (rec.partition_lsn > physical_max)
				physical_max = rec.partition_lsn;
			if (rec.partition_lsn >= records[0].plsn && rec.partition_lsn <= maximum)
			{
				/* The descriptor sequence above is strictly consecutive. */
				const PartWALVerifyRecord *expected;
				uint32 checked = 0;
				j = (int)(rec.partition_lsn - records[0].plsn);
				expected = &records[j];

				if (found[j] || rec.version != PARTWAL_RECORD_VERSION_3 ||
					rec.orig_lsn != expected->orig_lsn ||
					rec.rmid != expected->rmid || rec.info != expected->info ||
					rec.flags != expected->flags || PartWALRecordGxid(&rec) != expected->gxid ||
					rec.data_len != expected->len)
					ereport(ERROR, (errmsg("partwal batch durability: partition %u LSN %llu conflicts with RDL record",
										partition_id, (unsigned long long) expected->plsn)));
				while (checked < expected->len)
				{
					char bytes[8192];
					size_t n = Min(sizeof(bytes), (size_t) (expected->len - checked));

					partwal_window_read(&window, bytes, n, body_at + checked);
					if (memcmp(bytes, expected->data + checked, n) != 0)
						ereport(ERROR, (errmsg("partwal batch durability: partition %u LSN %llu payload conflicts with RDL",
												partition_id, (unsigned long long) expected->plsn)));
					checked += (uint32) n;
				}
				found[j] = true;
				touched = true;
			}
			at = body_at + (off_t) rec.data_len;
		}
		if (touched && partwal_strict_fsync(fd) != 0)
			ereport(ERROR, (errcode_for_file_access(),
						 errmsg("partwal batch durability: sync failed for \"%s\": %m", path)));
		if (CloseTransientFile(fd) != 0)
		{
			fd = -1;
			ereport(ERROR, (errcode_for_file_access(),
						 errmsg("partwal batch durability: close failed for \"%s\": %m", path)));
		}
		fd = -1;
		}
		PG_FINALLY(); { if (fd >= 0) CloseTransientFile(fd); }
		PG_END_TRY();
	}
	if (segments != NULL)
		pfree(segments);
	if (required_tip && physical_max != required_tip)
		return false;
	if (present_only)
	{
		/* Exact RDL permits and the transaction storage fence authorize this
		 * read/sync only. No capture token is needed to compare existing
		 * durable bytes. Never append, drain deferred state, rewrite or advance
		 * the checkpoint in this branch. A missing/partial tail must acquire
		 * the normal native writer authority outside PartWALCtl and retry. */
		for (j=0;j<count;j++) complete=complete && found[j];
		if (!complete) return false;
		if (partwal_strict_fsync_dir(dir)!=0)
			ereport(ERROR,(errcode_for_file_access(),errmsg("partwal present verification: directory sync failed: %m")));
		*verified_through=maximum;
		return true;
	}
	/* A flush can persist several complete, exactly authorized records before
	 * its checkpoint is published. Advance only the contiguous prefix after
	 * the old checkpoint, after syncing every matching segment and directory.
	 * A gap/later record is never inferred from max(PLSN). The remaining tail
	 * is still reconciled by the exact single-record path below. */
	if (chk.last_part_lsn != PG_UINT64_MAX && records[0].plsn > chk.last_part_lsn + 1)
		return false;
	{
		uint64 verified = chk.last_part_lsn;
		XLogRecPtr verified_wal = chk.last_wal_lsn;
		for (j = 0; j < count; j++)
		{
			if (records[j].plsn <= chk.last_part_lsn)
				continue;
			if (!found[j])
			{
				suffix_gap = true;
				continue;
			}
			if (suffix_gap || verified == PG_UINT64_MAX || records[j].plsn != verified + 1)
				return false;
			verified = records[j].plsn;
			if (records[j].orig_lsn != InvalidXLogRecPtr)
				verified_wal = records[j].orig_lsn;
		}
		if (verified > chk.last_part_lsn)
		{
			if (partwal_strict_fsync_dir(dir) != 0)
				ereport(ERROR, (errcode_for_file_access(),
							 errmsg("partwal batch durability: directory sync before checkpoint failed: %m")));
			WritePartWALCheckpoint(partition_id, chk.relfilenode, verified_wal, verified);
			chk.last_part_lsn = verified;
			chk.last_wal_lsn = verified_wal;
		}
	}
	/* The fallback must not rescan an already verified record while a later
	 * partial tail exists: single-record recovery rightly refuses that case.
	 * Publish only the exact, present, checkpointed prefix of this batch. */
	for (j = 0; j < count && found[j] && records[j].plsn <= chk.last_part_lsn; j++)
		*verified_through = records[j].plsn;
	if (*verified_through && partwal_strict_fsync_dir(dir) != 0)
		ereport(ERROR, (errcode_for_file_access(),
					 errmsg("partwal batch durability: directory sync before verified prefix failed: %m")));
	if (complete && append_tail)
	{
		int first_missing = count;
		uint64 next = physical_max;
		PartitionWALWriter *writer;

		for (j = 0; j < count; j++)
		{
			if (found[j])
			{
				if (first_missing != count) return false;
				continue;
			}
			if (first_missing == count) first_missing = j;
			if (next == PG_UINT64_MAX || records[j].plsn != ++next)
				return false;
		}
		if (first_missing < count)
		{
			/* No missing acknowledged prefix, unknown physical tail, aliases
			 * or gaps may be filled by a checkpoint-only guess. */
			if (chk.last_part_lsn != physical_max)
				return false;
			if (partwal_strict_fsync_dir(dir) != 0)
				ereport(ERROR, (errcode_for_file_access(),
						 errmsg("partwal batch durability: directory sync before append failed: %m")));
			writer = CreatePartitionWALWriter(partition_id, chk.relfilenode);
			PG_TRY();
			{
				for (j = first_missing; j < count; j++)
				{
					const PartWALVerifyRecord *record = &records[j];
					CHECK_FOR_INTERRUPTS();
					if (!AppendPartWALRecordAt(writer, record->plsn, record->orig_lsn,
							record->rmid, record->info, record->data, record->len,
							record->gxid, record->flags))
						ereport(ERROR, (errmsg("partwal batch durability: verified tail append changed at LSN %llu",
									(unsigned long long) record->plsn)));
					/* Keep the original per-record persistence boundary. This
					 * optimization removes repeated scans, not required syncs. */
					FlushPartitionWALWriter(writer, true);
					PartWALDeferSyncPartition(partition_id);
				}
				if (writer->fd >= 0)
				{
					int fd = writer->fd;
					writer->fd = -1;
					if (close(fd) != 0)
						ereport(ERROR, (errcode_for_file_access(),
									 errmsg("partwal batch durability: close after append failed: %m")));
				}
				/* All records/checkpoints are already synchronized. Close the
				 * native lease as well; freeing only the writer stranded a live
				 * owner and left abort cleanup pointing at freed memory. */
				DestroyPartitionWALWriter(writer);
			}
			PG_CATCH();
			{
				/* Never flush or publish another checkpoint while unwinding
				 * an uncertain write. RDL retains the exact repair bytes. */
				AbandonPartitionWALWriter(writer);
				PG_RE_THROW();
			}
			PG_END_TRY();
			return true;
		}
	}
	for (j = 0; j < count; j++)
		complete = complete && found[j];
	if (!complete)
		return false;
	if (partwal_strict_fsync_dir(dir) != 0)
		ereport(ERROR, (errcode_for_file_access(),
					 errmsg("partwal batch durability: directory sync failed for \"%s\": %m", dir)));
	if (chk.last_part_lsn == maximum - 1)
	{
		chk.last_part_lsn = maximum;
		if (maximum_wal != InvalidXLogRecPtr)
			chk.last_wal_lsn = maximum_wal;
	}
	WritePartWALCheckpoint(partition_id, chk.relfilenode, chk.last_wal_lsn, chk.last_part_lsn);
	return true;
}

/* Compare and fsync every record in a bounded, complete present prefix in one
 * segment pass. Use the ordinary verifier for a missing tail, an outstanding
 * foreign replay or a non-contiguous range. The original replay checkpoint,
 * storage fence, fsync and descriptor/header/body comparisons still apply. */
/* On ordinary abort another backend may already have flushed the original
 * DATA in its group commit. Accept only a consecutive exact original batch
 * followed by at most 16 later local HOT records from other transactions.
 * A protocol record, baseline, missing slot, gap or ambiguous physical tail
 * requires the ordinary recovery path. The writer's lease remains held. */
bool
PartWALVerifyPeerDrainedHOT(Oid relation, const PartWALVerifyRecord *original,
                           int count, uint64 tip)
{
    PartWALCheckpointFile checkpoint;
    PartWALVerifyRecord *range;
    TimestampTz reload = PgReloadTime;
    uint64 last, through = 0;
    int peers;

    Assert(LWLockHeldByMeInMode(PartWALCtl->lock, LW_EXCLUSIVE));
    if (count < 1 || !original || !original[0].plsn || !enableFsync ||
        ConfigReloadPending || !ReadPartWALCheckpointDurable(relation, &checkpoint) ||
        checkpoint.last_part_lsn != tip)
        return false;
    last = original[count - 1].plsn;
    if (last > tip || tip - last > 16)
        return false;
    peers = (int) (tip - last);
    range = palloc(sizeof(*range) * (count + peers));
    memcpy(range, original, sizeof(*range) * count);
    for (int i = 0; i < peers; i++)
    {
        PartWALRecord rec;
        char *bytes;
        XLogRecord native;
        uint64 pos = last + i + 1;

        if (!partwal_find_record(relation, pos, &rec, &bytes) ||
            rec.magic != PARTWAL_MAGIC || rec.version != PARTWAL_RECORD_VERSION_3 ||
            rec.partition_id != relation || rec.partition_lsn != pos ||
            rec.flags != PARTWAL_FLAG_DATA || rec.rmid != RM_HEAP_ID ||
            (rec.info & XLOG_HEAP_OPMASK) != XLOG_HEAP_HOT_UPDATE ||
            rec.orig_lsn <= range[count+i-1].orig_lsn ||
            rec.gxid == original[0].gxid || GxidNodeId(rec.gxid) != GxidNodeId(original[0].gxid) ||
            rec.data_len < SizeOfXLogRecord || !bytes)
            return false;
        memcpy(&native, bytes, SizeOfXLogRecord);
        if (native.xl_xid != GxidLocalXid(rec.gxid) || native.xl_tot_len != rec.data_len ||
            native.xl_info != rec.info || native.xl_rmid != rec.rmid)
            return false;
        range[count+i] = (PartWALVerifyRecord) {pos, rec.orig_lsn, rec.gxid,
            rec.rmid, rec.info, rec.flags, rec.data_len, bytes};
    }
    return partwal_verify_present_batch_locked(relation, range, count + peers,
                                                false, true, &through, tip) &&
           through == tip && enableFsync && !ConfigReloadPending && reload == PgReloadTime;
}

bool
PartWALVerifyPresentPrefix(Oid relation, const PartWALVerifyRecord *records,
                           int count, uint64 foreign_through, uint64 *replayed_through)
{
    uint64 through = 0;
    uint64 applied = 0;
    volatile bool ok = false;
    TimestampTz reload = PgReloadTime;
    int i;

    if (!superuser() || !OidIsValid(relation) || count < 1 || count > 65536 || !records || !replayed_through ||
        records[0].plsn != 1 || foreign_through > (uint64) count ||
        !enableFsync || ConfigReloadPending || !PartWALCtl || !PartWALCtl->lock)
        return false;
    for (i = 0; i < count; i++)
        if (records[i].plsn != (uint64)i + 1 || !partwal_valid_record_class(records[i].flags))
            return false;
    ShardDurablePinTransaction();
    if (!ShardStorageTryTransactionWriteLock(relation))
        return false;
    /* All page replay, promotion/demotion and conflict truncation take this
     * fence exclusively. A read-only byte comparison may coexist with other
     * readers. Unreplayed foreign records still require the original writer. */
    if (!PartWALConflictReplayTryShared(relation))
        return false;
    PG_TRY();
    {
        ShardApplyCheckpoint cp;
        if (foreign_through && ReadApplyCheckpoint(relation, &cp, NULL))
            applied = cp.durable_part_lsn;
        {
            LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
            PG_TRY(_prefix);
            {
                ok = partwal_verify_present_batch_locked(relation, records, count, false, true, &through, 0);
            }
            PG_FINALLY(_prefix); { LWLockRelease(PartWALCtl->lock); } PG_END_TRY(_prefix);
        }
    }
    PG_FINALLY(); { PartWALConflictReplayUnlock(relation, false); } PG_END_TRY();
    *replayed_through = applied;
    return ok && through == (uint64)count && enableFsync && !ConfigReloadPending && reload == PgReloadTime;
}

/* Only certify bytes already present, synced, and contiguous with an
 * independently durable apply checkpoint. No repair or cursor update. */
bool
PartWALVerifyFollowerRange(Oid relation, uint64 after, const PartWALVerifyRecord *records, int count)
{
    ShardApplyCheckpoint cp;
    uint64 through = 0;
    volatile bool ok = false;
    TimestampTz reload = PgReloadTime;

    if (count <= 0 || !records || records[0].plsn != after + 1 ||
        !enableFsync || ConfigReloadPending || !superuser() ||
        !ShardStorageTryTransactionWriteLock(relation) || !PartWALConflictReplayTryShared(relation))
        return false;
    PG_TRY();
    {
        if (ReadApplyCheckpoint(relation, &cp, NULL) && cp.durable_part_lsn == after)
        {
            LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
            PG_TRY(check_range);
            {
                ok = partwal_verify_present_batch_locked(relation, records, count, false, true, &through, 0);
            }
            PG_FINALLY(check_range); { LWLockRelease(PartWALCtl->lock); } PG_END_TRY(check_range);
        }
    }
    PG_FINALLY(); { PartWALConflictReplayUnlock(relation, false); } PG_END_TRY();
    return ok && through == records[count-1].plsn && enableFsync && !ConfigReloadPending && reload == PgReloadTime;
}

PG_FUNCTION_INFO_V1(pg_partdist_partwal_verify_and_sync_batch);
static Datum
pg_partdist_partwal_verify_and_sync_batch_storage_impl(PG_FUNCTION_ARGS)
{
	Oid partition_id = PG_GETARG_OID(0);
	ArrayType *payloads = PG_GETARG_ARRAYTYPE_P(1);
	ArrayType *hexes = PG_GETARG_ARRAYTYPE_P(2);
	PartWALVerifyRecord records[32];
	Oid types[2] = {TEXTARRAYOID, TEXTARRAYOID};
	Datum args[2] = {PointerGetDatum(payloads), PointerGetDatum(hexes)};
	uint64 total = 0;
	uint64 verified_through = 0;
	bool present=false;
	int count, i, j;

	if (!superuser())
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
					 errmsg("partwal batch durability requires superuser")));
	if (!OidIsValid(partition_id) || ARR_NDIM(payloads) != 1 || ARR_NDIM(hexes) != 1 ||
		ARR_DIMS(payloads)[0] != ARR_DIMS(hexes)[0] ||
		(count = ARR_DIMS(payloads)[0]) < 1 || count > 32 ||
		ARR_HASNULL(payloads) || ARR_HASNULL(hexes))
		ereport(ERROR, (errmsg("partwal batch durability requires 1..32 nonnull descriptor/byte pairs")));
	memset(records, 0, sizeof(records));
	if (SPI_connect() != SPI_OK_CONNECT)
		elog(ERROR, "partwal batch durability: SPI connection failed");
	if (SPI_execute_with_args(
		"SELECT (p::jsonb->>'partition_lsn')::bigint,"
		"coalesce(p::jsonb->>'orig_lsn','0/0')::pg_lsn,"
		"coalesce(p::jsonb->>'rmid','0')::integer,coalesce(p::jsonb->>'info','0')::integer,"
		"coalesce(p::jsonb->>'flags','0')::integer,"
		"coalesce(p::jsonb->>'gxid',p::jsonb->>'xid','0')::bigint,"
		"(p::jsonb->>'nbytes')::bigint,decode(h,'hex') "
		"FROM unnest($1,$2) WITH ORDINALITY AS t(p,h,ord) ORDER BY ord",
		2, types, args, NULL, true, 0) != SPI_OK_SELECT || SPI_processed != (uint64) count)
		elog(ERROR, "partwal batch durability: invalid descriptor input");
	for (i = 0; i < count; i++)
	{
		Datum v[8];
		bytea *raw;
		int32 rmid, info, flags;
		int64 plsn, gxid, nbytes;
		bool isnull;

		for (j = 0; j < 8; j++)
		{
			v[j] = SPI_getbinval(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, j+1, &isnull);
			if (isnull)
				elog(ERROR, "partwal batch durability: incomplete descriptor");
		}
		plsn = DatumGetInt64(v[0]); rmid = DatumGetInt32(v[2]);
		info = DatumGetInt32(v[3]); flags = DatumGetInt32(v[4]);
		gxid = DatumGetInt64(v[5]); nbytes = DatumGetInt64(v[6]);
		raw = DatumGetByteaPP(v[7]);
		if (plsn <= 0 || rmid < 0 || rmid > UINT8_MAX ||
			info < 0 || info > UINT8_MAX || !partwal_valid_record_class(flags) ||
			nbytes < 0 || (uint64) nbytes != VARSIZE_ANY_EXHDR(raw))
			elog(ERROR, "partwal batch durability: invalid record fields or byte count");
		total += (uint64) nbytes;
		if (total > 16*1024*1024 || (count > 1 && total > 1024*1024))
			elog(ERROR, "partwal batch durability: record batch exceeds memory bound");
		records[i].plsn = (uint64) plsn;
		records[i].orig_lsn = DatumGetLSN(v[1]);
		records[i].rmid = (uint8) rmid; records[i].info = (uint8) info; records[i].flags = (uint8) flags;
		records[i].gxid = (GlobalTransactionId) gxid;
		records[i].len = (uint32) nbytes;
		records[i].data = SPI_palloc(Max((size_t) nbytes, (size_t) 1));
		memcpy(records[i].data, VARDATA_ANY(raw), (size_t) nbytes);
		partwal_require_exact_permit("partdist_verified_parwal_record_v1", partition_id,
				records[i].plsn, records[i].orig_lsn, records[i].rmid,
				records[i].info, records[i].flags, records[i].gxid,
				records[i].data, records[i].len);
		/* No foreign PG WAL fence is published here. The native RDL/IGC
         * issuer may authorize local records or foreign CTRL/DTX; foreign
         * DATA retains the separate replay-serialized entry point. The
         * authorization binds every header and byte, never a whole shard. */
		partwal_require_exact_permit("partdist_verified_parwal_batch_v1", partition_id,
				records[i].plsn, records[i].orig_lsn, records[i].rmid,
				records[i].info, records[i].flags, records[i].gxid,
				records[i].data, records[i].len);
	}
	SPI_finish();
	if (PartWALCtl == NULL || PartWALCtl->lock == NULL)
		elog(ERROR, "partwal batch durability: partition WAL lock is unavailable");
	/* Most recovery/readiness invocations compare an already durable prefix.
	 * Finish that exact read/sync before considering a new append lease; a
	 * prepared writer otherwise reserves the group transition throughout the
	 * inventory and prevents the heartbeats that keep its term stable. */
	LWLockAcquire(PartWALCtl->lock,LW_EXCLUSIVE);
	PG_TRY();
	{
		present=partwal_verify_present_batch_locked(partition_id,records,count,false,true,&verified_through, 0);
	}
	PG_FINALLY(); {LWLockRelease(PartWALCtl->lock);} PG_END_TRY();
	if (!present)
	{
	PartWALPrepareCaptureContext(partition_id);
	LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
	PG_TRY();
	{
		PartWALConflictRecoveryBegin();
		if (!partwal_verify_present_batch_locked(partition_id, records, count, true,false,
												 &verified_through, 0))
			for (i = 0; i < count; i++)
				if (records[i].plsn > verified_through)
				(void) partwal_verify_and_sync_locked(partition_id, records[i].plsn,
					records[i].orig_lsn, records[i].rmid, records[i].info, records[i].flags,
					records[i].gxid, records[i].data, records[i].len);
	}
	PG_FINALLY();
	{
		PartWALConflictRecoveryEnd();
		LWLockRelease(PartWALCtl->lock);
	}
	PG_END_TRY();
	}
	for (i = 0; i < count; i++)
		pfree(records[i].data);
	PG_RETURN_INT32(count);
}

static Datum
pg_partdist_partwal_read_record_storage_impl(PG_FUNCTION_ARGS)
{
	Oid				partition_id = PG_GETARG_OID(0);
	int64			partition_lsn = PG_GETARG_INT64(1);
	PartWALRecord	rec;
	char		   *data = NULL;
	TupleDesc		tupdesc;
	Datum			values[6];
	bool			nulls[6];
	HeapTuple		tuple;
	bytea		   *payload;

	if (partition_lsn <= 0)
		PG_RETURN_NULL();

	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		ereport(ERROR,
				(errmsg("partwal_read_record: 返回类型必须是 record")));
	tupdesc = BlessTupleDesc(tupdesc);

	if (!partwal_find_record(partition_id, (uint64) partition_lsn, &rec, &data))
		PG_RETURN_NULL();

	payload = (bytea *) palloc(VARHDRSZ + rec.data_len);
	SET_VARSIZE(payload, VARHDRSZ + rec.data_len);
	if (rec.data_len > 0)
		memcpy(VARDATA(payload), data, rec.data_len);

	/*
	 * gxid 的 64 位位模式通过 SQL bigint 传输。来源节点号占高 16 位，
	 * 节点号 >= 32768 时显示为负数；读取方必须保留其原始位模式。
	 *
	 * 2.0 老段流由 PartWALRecordGxid() 归一成 node=0 的 gxid —— 直接整读
	 * rec.gxid 会把 36..39 的结构体填充垃圾当成节点号。
	 */
	memset(nulls, 0, sizeof(nulls));
	values[0] = LSNGetDatum(rec.orig_lsn);
	values[1] = Int32GetDatum((int32) rec.rmid);
	values[2] = Int32GetDatum((int32) rec.info);
	values[3] = Int32GetDatum((int32) rec.flags);
	values[4] = Int64GetDatum((int64) PartWALRecordGxid(&rec));
	values[5] = PointerGetDatum(payload);

	tuple = heap_form_tuple(tupdesc, values, nulls);
	if (data != NULL)
		pfree(data);

	PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}

PG_FUNCTION_INFO_V1(pg_partdist_shard_absorb_tail_xids);

/*
 * shard_absorb_tail_xids(partition_id, from_plsn, upto_plsn) → int
 *
 * ★ P7-N18（2026-09-18，之二）：升主前把 (from_plsn, upto_plsn] 这截**已复制、可能
 * 还没 apply** 的分区流里出现过的分片 xid 全部吸收进发号水位。
 *
 * 为什么需要它：MARKER 的发号水位 follower append 时已抬（见 follower_append_impl），
 * 但**单分片 heap 写的分片 xid 盖在 DATA 记录的 xmin/xmax 上、只由回放侧 redo 时喂进影子**
 * （ShardReplayNoteDataShardXid）。双重快切 + 可用性放行时新主 applied 远落后于 flush，
 * 那截未 redo 的 DATA 尾巴里的分片 xid 既不在水位、也不在影子 ⇒ ClaimOnPromote 取
 * Max(水位,影子) 仍偏小 ⇒ 新主重发旧宇宙用过的号 ⇒ 老元组"复活"成重复行（实测账户 700011
 * 被复读、总额 +1006）。这里在升主前置里一次性把尾巴扫一遍、解码 DATA 记录取分片 xid，
 * 连同 MARKER 尾块的发号水位，一并抬过 —— ClaimOnPromote 随后 [claim_wm, watermark)
 * 把这些号里没有提交标记的改判 ABORTED（老元组保持不可见），发号也不再撞。
 *
 * 只扫 (from_plsn, upto] —— 调用方传 from = 本节点回放 applied 游标（其下的号 redo 时
 * 已进影子），upto = flush。DATA 解码复用回放侧同一条路径（DecodeXLogRecord +
 * ShardDataRecordShardXid）。返回吸收到的记录条数（诊断用）。
 */
Datum
pg_partdist_shard_absorb_tail_xids(PG_FUNCTION_ARGS)
{
	Oid				partition_id = PG_GETARG_OID(0);
	int64			from = PG_GETARG_INT64(1);
	int64			upto = PG_GETARG_INT64(2);
	uint64			p;
	XLogReaderState *reader;
	TransactionId	max_next = InvalidTransactionId;   /* 要保证的 next_xid 下界 */
	int				n = 0;

	if (upto <= 0)
		PG_RETURN_INT32(0);
	if (from < 0)
		from = 0;

	reader = XLogReaderAllocate(wal_segment_size, NULL, XL_ROUTINE(), NULL);
	if (reader == NULL)
		ereport(ERROR,
				(errcode(ERRCODE_OUT_OF_MEMORY),
				 errmsg("shard_absorb_tail_xids: 无法分配 XLogReader")));

	for (p = (uint64) (from + 1); p <= (uint64) upto; p++)
	{
		PartWALRecord	rec;
		char		   *data = NULL;
		TransactionId	cand = InvalidTransactionId;

		if (!partwal_find_record(partition_id, p, &rec, &data))
			continue;

		if ((rec.flags & PARTWAL_FLAG_MARKER) != 0 && data != NULL &&
			rec.data_len >= sizeof(TxnMarkerPayload))
		{
			TxnMarkerPayload *m = (TxnMarkerPayload *) data;

			if (rec.data_len >= (uint32) TxnMarkerPayloadSizeEx(m->nsubxacts, m->flags))
			{
				if ((m->flags & PARTWAL_MARKER_HAS_ALLOC_WM) != 0)
					cand = (TransactionId) *TxnMarkerAllocWmPtr(m);        /* 已是 next_xid */
				else if ((m->flags & PARTWAL_MARKER_HAS_SHARD_XID) != 0)
					cand = ShardXidAdvance(*TxnMarkerShardXidPtr(m), 1);
			}
		}
		else if (data != NULL &&
				 (rec.flags & (PARTWAL_FLAG_MARKER | PARTWAL_FLAG_CTRL |
							   PARTWAL_FLAG_DTX)) == 0 &&
				 (rec.rmid == RM_HEAP_ID || rec.rmid == RM_HEAP2_ID) &&
				 rec.data_len >= SizeOfXLogRecord)
		{
			XLogRecord *xrec = (XLogRecord *) data;

			if (xrec->xl_tot_len == rec.data_len)
			{
				DecodedXLogRecord *dec;
				char			  *err = NULL;

				dec = (DecodedXLogRecord *)
					palloc(DecodeXLogRecordRequiredSpace(xrec->xl_tot_len));
				if (DecodeXLogRecord(reader, dec, xrec, rec.orig_lsn, &err))
				{
					TransactionId sx = ShardDataRecordShardXid(partition_id, xrec, dec);

					if (TransactionIdIsNormal(sx))
						cand = ShardXidAdvance(sx, 1);         /* 水位 = 已发号 + 1 */
				}
				pfree(dec);
			}
		}

		if (data != NULL)
			pfree(data);

		if (TransactionIdIsNormal(cand) &&
			(!TransactionIdIsValid(max_next) || ShardXidFollows(cand, max_next)))
		{
			max_next = cand;
			n++;
		}
		CHECK_FOR_INTERRUPTS();
	}

	XLogReaderFree(reader);

	if (TransactionIdIsNormal(max_next))
		ShardXidRaiseAllocWatermark(partition_id, max_next);

	PG_RETURN_INT32(n);
}

static Datum follower_append_impl(FunctionCallInfo fcinfo, bool fresh_append);

static Datum
pg_partdist_partwal_follower_append_storage_impl(PG_FUNCTION_ARGS)
{
	return follower_append_impl(fcinfo, false);
}

/*
 * T7.24：与上面同参数，但声明"这条是新追加"（落在本节点 raft 日志末尾之后）。
 * 另起入口而不是给原函数加第 9 个参数 —— 加参数要先 DROP 旧签名，9 个节点
 * 滚动升级期间会出现"新 pg_raft 调旧签名"的重载歧义窗口。
 */
static Datum
pg_partdist_partwal_follower_append_fresh_storage_impl(PG_FUNCTION_ARGS)
{
	return follower_append_impl(fcinfo, true);
}

static Datum
follower_append_impl(FunctionCallInfo fcinfo, bool fresh_append)
{
	Oid					partition_id = PG_GETARG_OID(0);
	int64				partition_lsn = PG_GETARG_INT64(1);
	XLogRecPtr			orig_lsn = PG_GETARG_LSN(2);
	int32				rmid = PG_GETARG_INT32(3);
	int32				info = PG_GETARG_INT32(4);
	int32				flags = PG_GETARG_INT32(5);
	int64				gxid = PG_GETARG_INT64(6);
	bytea			   *data = PG_GETARG_BYTEA_PP(7);
	PartitionWALWriter *writer;
	bool duplicate_exact = false;

	if (!superuser() || !OidIsValid(partition_id) || partition_lsn <= 0 ||
		rmid < 0 || rmid > UINT8_MAX || info < 0 || info > UINT8_MAX ||
		flags < 0 || flags > UINT8_MAX)
		ereport(ERROR, (errmsg("legacy follower append requires a valid authorized descriptor")));
	partwal_require_exact_permit("partdist_verified_parwal_record_v1", partition_id,
			(uint64) partition_lsn, orig_lsn, (uint8) rmid, (uint8) info,
			(uint8) flags, (uint64) gxid, VARDATA_ANY(data), (uint32) VARSIZE_ANY_EXHDR(data));
	/* Historical records encode DATA both as zero and as DATA. Preserve the
	 * exact original flags while applying the same foreign provenance guard. */
	if (flags == 0 || flags == PARTWAL_FLAG_DATA || flags == PARTWAL_FLAG_MARKER)
		partwal_require_exact_permit("partdist_verified_foreign_record_v1", partition_id,
				(uint64) partition_lsn, orig_lsn, (uint8) rmid, (uint8) info,
				(uint8) flags, (uint64) gxid, VARDATA_ANY(data), (uint32) VARSIZE_ANY_EXHDR(data));
	else if (flags != PARTWAL_FLAG_CTRL && flags != PARTWAL_FLAG_DTX)
		ereport(ERROR, (errmsg("legacy follower append has an invalid record class")));

	/*
	 * ★ 与其余段文件写入者互斥（见 AppendDtxRecord 里那段长注释）。
	 *
	 * 本函数虽然按 leader 指定的编号落盘、不做自增分配，但它同样要
	 * 读-改-写 checkpoint：writer 从 checkpoint 播种 last_partition_lsn，
	 * 落盘后回写。与并发的 PartWALFlush 交错会让"顺序追加"被误判成
	 * 重传去重（silently 丢字节）或空洞（ERROR 拒绝 ack）。
	 */
	if (PartWALCtl == NULL || PartWALCtl->lock == NULL)
		ereport(ERROR, (errmsg("follower append: partition WAL lock is unavailable")));
	PartWALPrepareCaptureContext(partition_id);
	partwal_require_replay_exclusive(partition_id);
	PG_TRY();
	{
	/* Exact remote provenance is already proven, including on retries.
	 * Fence before any ParWAL mutation, not after its acknowledgement. */
	if (flags == 0 || flags == PARTWAL_FLAG_DATA || flags == PARTWAL_FLAG_MARKER)
	{
		ShardForeignMarkWrite(partition_id, true);
		ShardReplicaNoteForeignAppend(partition_id);
	}
	if (PartWALCtl != NULL)
		LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
	PG_TRY();
	{
		/*
		 * The independently verified checkpoint supplies the local main-heap
		 * file number. The local OID and a remote WAL member are not that identity.
		 */
		writer = CreatePartitionWALWriter(partition_id, InvalidRelFileNumber);
		if (writer == NULL)
			ereport(ERROR,
					(errmsg("partwal_follower_append: 无法为分区 %u 创建写入器",
							partition_id)));

		/*
		 * ★★ R-P4-13 的真根因（2026-09-13 定因）：**去重只按编号、不看内容**。
		 *
		 * AppendPartWALRecordAt 对 `plsn <= 本地已有最大编号` 一律当"重传"丢弃。
		 * 可本地那一条未必是这一条：
		 *   · 某节点当 leader 时写了本地 DATA（[A] 先落盘），提案却没提交
		 *     （失多数派 / 丢了领导权）—— discard_uncommitted_entry 按设计
		 *     **不截 parwal 字节**（"留作孤儿等重推"，防误截并发事务的记录）；
		 *   · 新 leader 的日志是完整的（Leader Completeness），它把同一个
		 *     plsn 分给了**另一条**已提交的记录（实测是 DTX 判决）；
		 *   · 复制到旧 leader 这里：编号 <= 本地最大 ⇒ 判"重传" ⇒ 丢弃。
		 *   于是**副本流里躺着一条从未提交的 DATA，冒充那条已提交的判决**。
		 *   apply 照推游标，按 plsn 去读判决却读到 DATA，决议行从此登记不上 ——
		 *   这就是 R-P4-13 "日志游标齐平、本地却无决议行、且无任何告警"。
		 *   实测现场：:5433（分片本体）的 plsn=15 是 flags=1 info=0，而 raft
		 *   日志说 plsn=15 是 flags=8 info=2。
		 *
		 *   决议行缺失只是露出来的症状；同一机制下，被顶替的若是 DATA，
		 *   回放就会在副本上重放一条从未提交的物理变更。
		 *
		 * 修法：编号已存在时**逐字段核对**。一致 ⇒ 真重传，照旧去重；不一致 ⇒
		 * 本地那条是孤儿，按已提交的这条为准：截到 plsn-1 再写。
		 *
		 * 为什么"以传进来的为准"一定对：新 leader 日志完整，它能把这个编号分给
		 * 别的记录，说明**没有任何已提交记录用过这个编号** —— 本地那条必然未提交。
		 * （这与 raft 日志冲突截断时同步截 parwal 是同一条规则，只是那条路径只在
		 * 日志里真的有冲突条目时才会触发，而孤儿字节对应的日志条目早已被 discard。）
		 */
		if ((uint64) partition_lsn <= writer->last_partition_lsn)
		{
			PartWALRecord	old;
			char		   *old_data = NULL;
			bool			same = false;

			memset(&old, 0, sizeof(old));

			if (partwal_find_record(partition_id, (uint64) partition_lsn,
									&old, &old_data))
			{
				same = (old.flags == (uint8) flags &&
						old.info == (uint8) info &&
						old.rmid == (uint8) rmid &&
						old.orig_lsn == orig_lsn &&
						PartWALRecordGxid(&old) == (GlobalTransactionId) gxid &&
						old.data_len == (uint32) VARSIZE_ANY_EXHDR(data) &&
						(old.data_len == 0 ||
						 memcmp(old_data, VARDATA_ANY(data), old.data_len) == 0));
				if (old_data != NULL)
					pfree(old_data);
			}

			/*
			 * ★★ 只有**新追加**时才许截（2026-09-13 实测纠正第一版）。
			 *
			 * 第一版不分情形一律"截到 plsn-1 再写"。那**只截了分区流、没截
			 * raft 日志**：若这条是 leader 的**重传**（条目本来就在本节点
			 * raft 日志里），流里更靠后的记录可能是已提交、已 ack 的 ——
			 * 截掉之后 leader 按 match_index 不会重发，那段字节就永久丢了。
			 * 实测：一次重传 plsn=2 触发替换，把 3..51 一并截掉，
			 * dtx_replay_tx1 由 83/0 掉到 76/7。
			 *
			 * 两种情形分开处置：
			 *   · 新追加：本节点 raft 日志里没有比它更靠后的条目，分区流里
			 *     更靠后的记录**必然**是孤儿（它们对应的日志条目早被 discard）
			 *     ⇒ 截掉是安全的。R-P4-13 正是这一种。
			 *   · 重传：不截。本地字节与已提交记录不一致是**已经发生**的分叉
			 *     （改动前它会被静默去重吞掉），标记分叉交给既有修复路径
			 *     （重做物理基线会清标），并照常 ack —— 不 ack 只会让 leader
			 *     无限重试同一条，复制卡死。
			 */
			if (!same && !fresh_append)
			{
				char reason[256];

				snprintf(reason, sizeof(reason),
						 "follower_append: plsn=%lld 本地字节（flags=%u info=%u）与重传的已提交记录"
						 "（flags=%d info=%d）不一致",
						 (long long) partition_lsn, (unsigned) old.flags,
						 (unsigned) old.info, flags, info);
				ShardMarkDiverged(partition_id, reason);
				ereport(ERROR,
						(errmsg("partwal_follower_append: 分区 %u 的 plsn=%lld 与重传的已提交记录不一致，"
								"已拒绝确认（不截断）", partition_id, (long long) partition_lsn),
						 errdetail("%s", reason),
						 errhint("先核对 Raft 描述符和物理基线，不能确认不一致的副本记录。")));
			}
			else if (!same)
			{
				ereport(ERROR,
						(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
						 errmsg("partwal_follower_append_fresh: conflicting physical record requires staged Raft reconciliation"),
						 errdetail("partition %u, partition_lsn %lld; local flags=%u info=%u, incoming flags=%d info=%d",
								   partition_id, (long long) partition_lsn,
								   (unsigned) old.flags, (unsigned) old.info, flags, info),
						 errhint("Reconcile the authoritative RDL entry and staged ParWAL intent; do not truncate physical bytes based on this SQL call alone.")));
			}
			else
				duplicate_exact = true;
		}

		/*
		 * **按 leader 指定的 partition_lsn 落盘**，而不是本地自增。
		 *
		 * 本节点同时是若干分区的 primary、又是另一些分区的 secondary，同一个
		 * pg_parwal 目录树下既有本地 demux 写入、也有 follower 收到的复制流。
		 * 若 follower 用本地计数器，编号空间会和 leader 的永久错位，
		 * applied_part_lsn 指向的记录在本地根本不存在。
		 *
		 * 返回值：真正写入返回该编号；重传去重（已落过盘）也返回该编号 ——
		 * 对调用方而言"这条已持久化"是同一个结论，都应当 ack。
		 */
		/* Remote DATA/MARKER provenance was fenced before this append,
		 * including exact retries; CTRL/DTX remain non-foreign. */
		(void) AppendPartWALRecordAt(writer,
									 (uint64) partition_lsn, orig_lsn,
									 (uint8) rmid, (uint8) info,
									 VARDATA_ANY(data), (uint32) VARSIZE_ANY_EXHDR(data),
									 (GlobalTransactionId) gxid, (uint8) flags);

		/*
		 * ★ P7-N18（2026-09-18，shardpg-test 线解冻）：**在 append 时就抬发号水位**。
		 *
		 * 缺陷：leader 把它的发号水位（HAS_ALLOC_WM）/分片 xid（HAS_SHARD_XID）盖在
		 * MARKER 尾块里，但原来只有 redo 侧（shard_replay.c）读它抬水位。升主前置的追平
		 * 上界只到本节点 applied_part_lsn（get_follower_applied_part_lsn）—— 2 vCPU 饱和、
		 * in_txn_replication 跳过推进、或 p_force 兜底放行时，[applied+1, flush] 这截
		 * **已复制、未 apply** 的尾巴里的分片 xid 没进水位；新主 ShardXidClaimOnPromote 取
		 * Max(水位, 影子) 仍是陈旧值 ⇒ 重发旧主已用过、已提交的分片 xid ⇒ 分片 clog 撞号、
		 * 判决落错事务 ⇒ 2PC 跨分片原子性破坏、切主后总额漂移（N18 正例 N12 run 5 +2）。
		 *
		 * 修法（候选①的落点）：这条记录此刻已按 leader 编号落盘、马上要 fsync 后 ack，
		 * 与字节**同等持久**。就在这里把它尾块携带的发号水位接住 —— 未 apply 的尾巴由此
		 * 一并覆盖，ClaimOnPromote 无需改动即正确。RaiseAllocWatermark 只增不减、幂等，
		 * 只在真正抬高时才落盘（≈ 每个新分片 xid 一次，与 leader 发号同频），重传/去重路径
		 * 上重复调用无副作用。锁序：本处持 PartWALCtl->lock，内部另取 ShardXidCtl->lock，
		 * 无反向嵌套（发号路径取 ShardXidCtl 后即释放再写 parwal）。
		 */
		if ((flags & PARTWAL_FLAG_MARKER) != 0)
		{
			char   *mbody = VARDATA_ANY(data);
			Size	mlen = VARSIZE_ANY_EXHDR(data);

			if (mlen >= sizeof(TxnMarkerPayload))
			{
				TxnMarkerPayload *m = (TxnMarkerPayload *) mbody;

				if (mlen >= TxnMarkerPayloadSizeEx(m->nsubxacts, m->flags))
				{
					if ((m->flags & PARTWAL_MARKER_HAS_ALLOC_WM) != 0)
					{
						TransactionId wm = (TransactionId) *TxnMarkerAllocWmPtr(m);

						if (TransactionIdIsNormal(wm))
							ShardXidReplayAlloc(partition_id, wm, (uint64) partition_lsn);
					}
					else if ((m->flags & PARTWAL_MARKER_HAS_SHARD_XID) != 0)
					{
						TransactionId sx = (TransactionId) *TxnMarkerShardXidPtr(m);

						if (TransactionIdIsNormal(sx))
							ShardXidReplayAlloc(partition_id, ShardXidAdvance(sx, 1), (uint64) partition_lsn);
					}
				}
			}
		}

		/* 必须在 ack 之前落盘：多数派 ack == 多数派字节已持久化 */
		FlushPartitionWALWriter(writer, true);
		DestroyPartitionWALWriter(writer);
		if (duplicate_exact)
			(void) partwal_verify_and_sync_locked(partition_id,
											   (uint64) partition_lsn, orig_lsn,
											   (uint8) rmid, (uint8) info,
											   (uint8) flags, (GlobalTransactionId) gxid,
											   VARDATA_ANY(data),
											   (uint32) VARSIZE_ANY_EXHDR(data));
	}
	PG_FINALLY();
	{
		if (PartWALCtl != NULL)
			LWLockRelease(PartWALCtl->lock);
	}
	PG_END_TRY();

	}
	PG_FINALLY(); { PartWALConflictReplayUnlock(partition_id, true); }
	PG_END_TRY();

	PG_RETURN_INT64(partition_lsn);
}

/* Legacy direct truncation cannot provide a crash-recoverable Raft/ParWAL
 * boundary. Preserve the SQL symbol for upgrade compatibility, but refuse
 * it until the caller uses a durable intent and reconciles RDL on restart. */
Datum
pg_partdist_partwal_truncate_to(PG_FUNCTION_ARGS)
{
	ereport(ERROR,
			(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
			 errmsg("partwal_truncate_to requires a durable Raft conflict intent"),
			 errhint("Use the staged conflict API and reconcile exact RDL bytes before resolving its intent.")));
	PG_RETURN_BOOL(false);
}

static Jsonb *
partwal_conflict_json(const PartWALConflictIntent *intent, bool present)
{
	StringInfoData buf;
	PartWALCheckpointFile chk;
	bool have_chk;
	const char *phase;
	const char *resolution;

	initStringInfo(&buf);
	if (!present)
	{
		appendStringInfoString(&buf, "{\"phase\":\"none\"}");
		return DatumGetJsonbP(DirectFunctionCall1(jsonb_in,
										  CStringGetDatum(buf.data)));
	}
	phase = intent->state == PARTWAL_CONFLICT_PENDING ? "pending" : "resolved";
	resolution = intent->resolution == PARTWAL_CONFLICT_RESTORE_OLD ? "restore_old" :
		intent->resolution == PARTWAL_CONFLICT_COMMIT_NEW ? "commit_new" : "none";
	have_chk = ReadPartWALCheckpoint(intent->partition_id, &chk);
	appendStringInfo(&buf,
		"{\"phase\":\"%s\",\"partition_id\":%u,\"group_id\":%llu,"
		"\"conflict_index\":%llu,\"keep_plsn\":%llu,\"old_term\":%llu,"
		"\"replacement_term\":%llu,\"resolution\":\"%s\","
		"\"final_plsn\":%llu,\"checkpoint_plsn\":",
		phase, intent->partition_id,
		(unsigned long long) intent->group_id,
		(unsigned long long) intent->conflict_index,
		(unsigned long long) intent->keep_plsn,
		(unsigned long long) intent->old_term,
		(unsigned long long) intent->replacement_term,
		resolution,
		(unsigned long long) intent->final_plsn);
	if (have_chk)
		appendStringInfo(&buf, "%llu", (unsigned long long) chk.last_part_lsn);
	else
		appendStringInfoString(&buf, "null");
	appendStringInfoChar(&buf, '}');
	return DatumGetJsonbP(DirectFunctionCall1(jsonb_in,
										  CStringGetDatum(buf.data)));
}

static Datum
pg_partdist_partwal_verify_prefix_inventory_storage_impl(PG_FUNCTION_ARGS)
{
	Oid partition_id = PG_GETARG_OID(0);
	int64 keep_plsn = PG_GETARG_INT64(1);
	PartWALPrefixInventory inventory;
	StringInfoData buf;
	Jsonb *status;

	if (!superuser())
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
					 errmsg("partwal physical inventory requires superuser")));
	if (keep_plsn < 0)
		ereport(ERROR, (errmsg("partwal conflict: invalid prefix inventory boundary")));
	if (PartWALCtl == NULL || PartWALCtl->lock == NULL)
		ereport(ERROR, (errmsg("partwal conflict: partition WAL lock unavailable")));
	if (!PartWALConflictReplayTryShared(partition_id))
		ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
						errmsg("partition %u replay is busy during physical inventory", partition_id),
						errhint("Retry the same operation after replay or conflict recovery finishes.")));
	PG_TRY();
	{
		LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
		PG_TRY();
		{
			inventory = PartWALConflictVerifyPrefix(partition_id,
											 (uint64) keep_plsn);
		}
		PG_FINALLY();
		{
			LWLockRelease(PartWALCtl->lock);
		}
		PG_END_TRY();
	}
	PG_FINALLY();
	{
		PartWALConflictReplayUnlock(partition_id, false);
	}
	PG_END_TRY();
	initStringInfo(&buf);
	appendStringInfo(&buf,
		"{\"verified_from_plsn\":1,\"verified_through_plsn\":%lld,"
		"\"prefix_count\":%llu,\"physical_max_plsn\":%llu}",
		(long long) keep_plsn,
		(unsigned long long) inventory.prefix_count,
		(unsigned long long) inventory.physical_max_plsn);
	status = DatumGetJsonbP(DirectFunctionCall1(jsonb_in,
										  CStringGetDatum(buf.data)));
	PG_RETURN_JSONB_P(status);
}

static Datum
pg_partdist_partwal_recovery_demote_storage_impl(PG_FUNCTION_ARGS)
{
	Oid shard = PG_GETARG_OID(0);
	int64 group = PG_GETARG_INT64(1);
	int64 generation = PG_GETARG_INT64(2);
	int64 term = PG_GETARG_INT64(3);
	int64 committed = PG_GETARG_INT64(4);
	int64 replay_plsn = PG_GETARG_INT64(5);
	pg_uuid_t *request = PG_GETARG_UUID_P(6);
	bool nonzero = false;
	int i;
	typedef bool (*RecoveryProofFn)(Oid, uint64, uint64, uint64, uint64,
								 uint64, const unsigned char *);
	void **rv;

	if (!superuser())
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
					 errmsg("Raft recovery demotion requires superuser")));
	for (i = 0; i < UUID_LEN; i++)
		nonzero |= request->data[i] != 0;
	if (!OidIsValid(shard) || group <= 0 || generation <= 0 || term <= 0 ||
		committed <= 0 || replay_plsn < 0 || !nonzero)
		ereport(ERROR, (errmsg("invalid recovery demotion identity or boundary")));
	rv = find_rendezvous_variable("partdist_verified_recovery_demote_v1");
	if (*rv == NULL || !((RecoveryProofFn) *rv)(shard, (uint64) group,
			(uint64) generation, (uint64) term, (uint64) committed,
			(uint64) replay_plsn, request->data))
		ereport(ERROR,
				(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
				 errmsg("Raft recovery demotion lacks an exact scoped authorization"),
				 errhint("Use the verified Raft recovery path after draining business access; retry the same request.")));
	if (!PartWALConflictReplayTryExclusive(shard))
		ereport(ERROR,
				(errcode(ERRCODE_LOCK_NOT_AVAILABLE),
				 errmsg("shard %u recovery demotion is waiting for an in-flight replay or role operation", shard),
				 errhint("Release the Raft transition lock and retry the same request.")));
	PG_TRY();
	{
		ShardReplicaRecoveryDemote(shard);
	}
	PG_FINALLY();
	{
		PartWALConflictReplayUnlock(shard, true);
	}
	PG_END_TRY();
	PG_RETURN_BOOL(true);
}

Datum
pg_partdist_replication_protocol(PG_FUNCTION_ARGS)
{
	StringInfoData buf;
	void **prepare = find_rendezvous_variable("partdist_partwal_prepare_capture_v2");
	void **capture = find_rendezvous_variable("partdist_partwal_capture_v1");
	void **replicate = find_rendezvous_variable("partdist_partwal_replicate_hook");
	void **try_fence = find_rendezvous_variable("partdist_shard_storage_try_fence_v1");
	void **held_fence = find_rendezvous_variable("partdist_shard_storage_fence_held_v1");

	initStringInfo(&buf);
	appendStringInfo(&buf,
		"{\"api_version\":1,\"exact_record_scoped_proof\":1,"
		"\"foreign_verifier\":1,\"durable_conflict_intent\":1,"
		"\"primary_switch_scoped_proof\":1,"
		"\"recovery_demote_scoped_proof\":1,\"partwal_sql_storage_fence\":1,"
		"\"prepare_capture_version\":2,"
		"\"capture_hook_required\":true,\"replicate_hook_required_for_touched\":true,"
		"\"prepare_hook_installed\":%s,\"capture_hook_installed\":%s,"
		"\"replicate_hook_installed\":%s,\"storage_try_hook_installed\":%s,"
		"\"storage_held_hook_installed\":%s}",
		*prepare ? "true" : "false", *capture ? "true" : "false",
		*replicate ? "true" : "false", *try_fence ? "true" : "false",
		*held_fence ? "true" : "false");
	PG_RETURN_JSONB_P(DatumGetJsonbP(DirectFunctionCall1(jsonb_in,
													 CStringGetDatum(buf.data))));
}

static Datum
pg_partdist_partwal_conflict_durable_intent_storage_impl(PG_FUNCTION_ARGS)
{
	Oid partition_id = PG_GETARG_OID(0);
	PartWALConflictIntent intent;
	Jsonb *status;
	bool present;

	if (!superuser())
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
					 errmsg("partwal durable conflict status requires superuser")));
	if (!OidIsValid(partition_id))
		ereport(ERROR, (errmsg("partwal conflict: invalid partition")));
	if (!PartWALConflictReplayTryShared(partition_id))
		ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
						errmsg("partition %u replay is busy during conflict intent verification", partition_id),
						errhint("Retry the same operation after replay or conflict recovery finishes.")));
	PG_TRY();
	{
		present = PartWALConflictReadDurable(partition_id, &intent);
		status = partwal_conflict_json(&intent, present);
	}
	PG_FINALLY();
	{
		PartWALConflictReplayUnlock(partition_id, false);
	}
	PG_END_TRY();
	PG_RETURN_JSONB_P(status);
}

static Datum
pg_partdist_partwal_conflict_truncate_status_storage_impl(PG_FUNCTION_ARGS)
{
	Oid partition_id = PG_GETARG_OID(0);
	PartWALConflictIntent intent;
	bool present;
	Jsonb *status;

	if (!superuser())
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
					 errmsg("partwal conflict status requires superuser")));

	if (PartWALCtl == NULL || PartWALCtl->lock == NULL)
		ereport(ERROR, (errmsg("partwal conflict: partition WAL lock unavailable")));
	LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
	PG_TRY();
	{
		present = PartWALConflictRead(partition_id, &intent);
		status = partwal_conflict_json(&intent, present);
	}
	PG_FINALLY();
	{
		LWLockRelease(PartWALCtl->lock);
	}
	PG_END_TRY();
	PG_RETURN_JSONB_P(status);
}

static Datum
pg_partdist_partwal_stage_conflict_truncate_storage_impl(PG_FUNCTION_ARGS)
{
	Oid partition_id = PG_GETARG_OID(0);
	int64 group_id = PG_GETARG_INT64(1);
	int64 conflict_index = PG_GETARG_INT64(2);
	int64 keep_plsn = PG_GETARG_INT64(3);
	int64 old_term = PG_GETARG_INT64(4);
	int64 replacement_term = PG_GETARG_INT64(5);
	PartWALConflictIntent intent;
	Jsonb *status;

	if (!superuser())
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
					 errmsg("partwal conflict mutation requires superuser")));
	if (!OidIsValid(partition_id) || group_id <= 0 || conflict_index <= 0 || keep_plsn < 0 ||
		old_term <= 0 || replacement_term <= 0 || replacement_term == old_term)
		ereport(ERROR, (errmsg("partwal conflict: invalid stage arguments")));
	if (PartWALCtl == NULL || PartWALCtl->lock == NULL)
		ereport(ERROR, (errmsg("partwal conflict: partition WAL lock unavailable")));
	partwal_require_replay_exclusive(partition_id);
	PG_TRY();
	{
		partwal_require_conflict_permit(partition_id, (uint64) group_id,
				(uint64) conflict_index, (uint64) keep_plsn, (uint64) old_term,
				(uint64) replacement_term, 1, 0);
		PartWALConflictCheckApplyBoundary(partition_id, (uint64) keep_plsn);
		LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
		PG_TRY();
		{
			PartWALConflictStage(partition_id, (uint64) group_id,
								 (uint64) conflict_index, (uint64) keep_plsn,
								 (uint64) old_term, (uint64) replacement_term,
								 &intent);
			status = partwal_conflict_json(&intent, true);
		}
		PG_FINALLY();
		{
			LWLockRelease(PartWALCtl->lock);
		}
		PG_END_TRY();
	}
	PG_FINALLY();
	{
		PartWALConflictReplayUnlock(partition_id, true);
	}
	PG_END_TRY();
	PG_RETURN_JSONB_P(status);
}

static Datum
pg_partdist_partwal_resolve_conflict_truncate_storage_impl(PG_FUNCTION_ARGS)
{
	Oid partition_id = PG_GETARG_OID(0);
	int64 group_id = PG_GETARG_INT64(1);
	int64 conflict_index = PG_GETARG_INT64(2);
	int64 old_term = PG_GETARG_INT64(3);
	int64 replacement_term = PG_GETARG_INT64(4);
	char *mode = text_to_cstring(PG_GETARG_TEXT_PP(5));
	int64 expected_final = PG_GETARG_INT64(6);
	uint32 resolution;
	PartWALConflictIntent intent;
	PartWALConflictIntent existing;
	Jsonb *status;

	if (!superuser())
		ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
					 errmsg("partwal conflict mutation requires superuser")));
	if (strcmp(mode, "restore_old") == 0)
		resolution = PARTWAL_CONFLICT_RESTORE_OLD;
	else if (strcmp(mode, "commit_new") == 0)
		resolution = PARTWAL_CONFLICT_COMMIT_NEW;
	else
		ereport(ERROR, (errmsg("partwal conflict: resolution must be restore_old or commit_new")));
	if (!OidIsValid(partition_id) || group_id <= 0 || conflict_index <= 0 || old_term <= 0 ||
		replacement_term <= 0 || replacement_term == old_term || expected_final < 0)
		ereport(ERROR, (errmsg("partwal conflict: invalid resolution arguments")));
	if (PartWALCtl == NULL || PartWALCtl->lock == NULL)
		ereport(ERROR, (errmsg("partwal conflict: partition WAL lock unavailable")));
	partwal_require_replay_exclusive(partition_id);
	PG_TRY();
	{
		if (!PartWALConflictRead(partition_id, &existing))
			ereport(ERROR, (errmsg("partwal conflict: no durable stage to authorize")));
		partwal_require_conflict_permit(partition_id, (uint64) group_id,
				(uint64) conflict_index, existing.keep_plsn, (uint64) old_term,
				(uint64) replacement_term,
				resolution == PARTWAL_CONFLICT_RESTORE_OLD ? 2 : 3,
				(uint64) expected_final);
		LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
		PG_TRY();
		{
			PartWALConflictResolve(partition_id, (uint64) group_id,
								   (uint64) conflict_index, (uint64) old_term,
								   (uint64) replacement_term, resolution,
								   (uint64) expected_final, &intent);
			status = partwal_conflict_json(&intent, true);
		}
		PG_FINALLY();
		{
			LWLockRelease(PartWALCtl->lock);
		}
		PG_END_TRY();
	}
	PG_FINALLY();
	{
		PartWALConflictReplayUnlock(partition_id, true);
	}
	PG_END_TRY();
	PG_RETURN_JSONB_P(status);
}

Datum
pg_partdist_follower_set_applied_part_lsn(PG_FUNCTION_ARGS)
{
	Oid				partition_id = PG_GETARG_OID(0);
	int64			applied_lsn = PG_GETARG_INT64(1);
	StringInfoData	sql;
	int				ret;

	if (SPI_connect() != SPI_OK_CONNECT)
		PG_RETURN_BOOL(false);

	/*
	 * local_relname / global_shard_id 取自 P0 的 shard_identity；该表还没这个
	 * 分片时退化成 OID 文本，保证进度列在任何情况下都能推进（它才是本函数的
	 * 职责，命名只是附带信息）。
	 */
	initStringInfo(&sql);
	appendStringInfo(&sql,
					 "INSERT INTO partdist.follower_partition_map "
					 "(partition_id, local_relname, applied_part_lsn, global_shard_id) "
					 "SELECT %u, coalesce(si.local_relname, %u::text), %lld, si.global_shard_id "
					 "FROM (SELECT 1) d "
					 "LEFT JOIN partdist.shard_identity si ON si.local_oid = %u "
					 "ON CONFLICT (partition_id) DO UPDATE SET "
					 "applied_part_lsn = GREATEST(partdist.follower_partition_map.applied_part_lsn, "
					 "EXCLUDED.applied_part_lsn), "
					 "global_shard_id = coalesce(EXCLUDED.global_shard_id, "
					 "partdist.follower_partition_map.global_shard_id)",
					 partition_id, partition_id, (long long) applied_lsn,
					 partition_id);
	ret = SPI_execute(sql.data, false, 0);
	pfree(sql.data);

	SPI_finish();
	PG_RETURN_BOOL(ret == SPI_OK_INSERT);
}

/* ------------------------------------------------------------------ */
/* DTX-2PC — 分布式事务记录的写入与解析                                 */
/* ------------------------------------------------------------------ */

/*
 * partwal_append_dtx_record(partition_id, kind, dtxid, coord_gsid,
 *                           commit_ts, verdict, participants[])
 *
 * 在本节点该分区的 parwal 流里追加一条 DTX 记录并 fsync，返回分配到的
 * partition_lsn。设计依据 DTX_2PC_DESIGN.md §5。
 *
 * 记录随后由 prepare 接线的复制挂钩（pg_raft_partwal_replicate）按普通增量
 * 复制出去 —— DTX 记录与 DATA 记录共用同一个 partition_lsn 序号空间和同一条
 * 复制通道，flags 保证它在 follower 侧不被误当作 WAL 字节。
 */
uint64
AppendDtxRecord(Oid partition_id, int kind, int64 dtxid, int64 coord_gsid,
				int64 commit_ts, int32 verdict,
				const int64 *partvals, int nparts,
				TransactionId xid)
{
	PartitionWALWriter *writer;
	DtxRecordPayload   *payload;
	Size				paylen;
	uint64				assigned;
	bool                sealed_record;

	/* 两种协调者决议记录携带参与者清单 */
	if (kind != DTX_DECISION && kind != DTX_COMMIT_DECISION)
		nparts = 0;

	paylen = DtxPayloadSize(nparts);
	payload = (DtxRecordPayload *) palloc0(paylen);
	payload->dtxid = (uint64) dtxid;
	payload->coord_gsid = coord_gsid;
	payload->commit_ts = (uint64) commit_ts;
	payload->verdict = (kind == DTX_DECISION || kind == DTX_COMMIT_DECISION)
		? (uint32) verdict : 0;
	payload->nparticipants = (uint32) nparts;
	if (nparts > 0)
		memcpy(DtxPayloadParticipants(payload), partvals,
			   sizeof(int64) * nparts);

	/*
	 * ★ 必须持 PartWALCtl->lock（2026-08-08 修，实测复现）。
	 *
	 * partition_lsn 不是从共享内存分配的：CreatePartitionWALWriter 从**磁盘
	 * checkpoint 文件**播种 writer->last_partition_lsn，AppendPartWALRecord
	 * 在**进程私有内存**里 +1，落盘后再回写 checkpoint —— 一次彻头彻尾的
	 * read-modify-write。本函数此前是全树唯一不加锁的事务外写入者，于是：
	 *
	 *   backend A（本函数，PRE_PREPARE 写 DTX 记录）读到 checkpoint=100
	 *   backend B（PartWALFlush，持锁 drain）也读到 100，分配 101、写盘、回写
	 *   backend A 继续，也分配 101 —— 两条记录同号，且 expected==0 走自增分支，
	 *   AppendPartWALRecordAt 的重号校验根本碰不到，**静默**。
	 *
	 * 后果是静默的副本分歧：按编号回读只返回第一条，另一条永不进 Raft、
	 * 永不到 follower，而流里没有空洞、没有任何报错。实测在一张 2 分片表上
	 * 并发跑 120 笔跨分片 2PC + 120 笔单分片 INSERT，604 条记录只有 582 个
	 * 不同编号 —— 22 条重号，每条都是"一条 DTX + 一条 DATA"。
	 *
	 * 调用点（PRE_PREPARE 的 PartDistDtxPrePrepareFinish、COMMIT PREPARED 的
	 * 阶段 3、以及 SQL 入口）此时都不持有该锁，不会自锁。
	 */
	sealed_record=DtxDriverPrepareRecordEnter(partition_id,(uint8)kind,PARTWAL_FLAG_DTX,
		TransactionIdIsValid(xid)?MakeGlobalXid(PartDistLocalNodeId(),xid):InvalidGlobalXid,
		(const char *)payload,(uint32)paylen);
	PartWALPrepareCaptureContext(partition_id);
	if (PartWALCtl != NULL)
		LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
	PG_TRY();
	{
		PartWALRequireExistingDirectory(partition_id);
		writer = CreatePartitionWALWriter(partition_id, InvalidRelFileNumber);
		if (writer == NULL)
			ereport(ERROR,
					(errmsg("partwal_append_dtx_record: 无法为分区 %u 创建写入器",
							partition_id)));

		/*
		 * orig_lsn 恒为 0：DTX 记录不是 WAL 记录，没有 leader 侧 end LSN。
		 * 回放侧按 flags 在分派处就把它路由走，永不进 rm_redo，也永不用它盖页 LSN。
		 * info 存 DtxRecordKind（不是 XLog info）；rmid 存 RM_XACT_ID 仅为可读性。
		 *
		 * xid：PREPARE 标记要带本分区上的本地 top-level xid —— 升主回放时，
		 * "这笔 in-doubt 的本地事务属于哪个全局事务"就只剩这一条线索（DATA 记录
		 * 里只有 xid，没有 dtx 信息）。恢复守护补写的 COMMIT/ABORT 标记不在原事务
		 * 里，传 InvalidTransactionId。
		 */
		AppendPartWALRecord(writer,
							InvalidXLogRecPtr,
							(uint8) RM_XACT_ID,
							(uint8) kind,
							(const char *) payload,
							(uint32) paylen,
							TransactionIdIsValid(xid)
								? MakeGlobalXid(PartDistLocalNodeId(), xid)
								: InvalidGlobalXid,
							PARTWAL_FLAG_DTX);
		FlushPartitionWALWriter(writer, true);
		assigned = writer->last_partition_lsn;
		DestroyPartitionWALWriter(writer);
	}
	PG_FINALLY();
	{
		if (PartWALCtl != NULL)
			LWLockRelease(PartWALCtl->lock);
		DtxDriverPrepareRecordEnd(sealed_record);
	}
	PG_END_TRY();
	pfree(payload);

	return assigned;
}

PG_FUNCTION_INFO_V1(pg_partdist_partwal_append_dtx_record);

/* Called only from an exact backend-scoped Raft operation. The callback must
 * remain installed and validate the complete bytes for the entire append;
 * SQL privileges or knowledge of the wire format are not authorization. */
static Datum
pg_partdist_partwal_append_dtx_driver_storage_impl(PG_FUNCTION_ARGS)
{
    Oid partition_id = PG_GETARG_OID(0);
    bytea *payload = PG_GETARG_BYTEA_PP(1);
    const unsigned char *data = (const unsigned char *) VARDATA_ANY(payload);
    Size len = VARSIZE_ANY_EXHDR(payload);
    DtxDriverWireInfo *info = palloc0(sizeof(*info));
    typedef bool (*DriverWriteProof)(Oid, uint8, const unsigned char *, size_t);
    void **slot = find_rendezvous_variable("partdist_dtx_driver_write_scope_v1");
    DriverWriteProof proof = (DriverWriteProof) *slot;
    PartitionWALWriter *writer;
    uint64 assigned;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("DTX driver append requires a Raft-controlled operation")));
    DtxDriverWireValidate(data, len, info);
    if (!OidIsValid(partition_id) || !proof || !proof(partition_id, info->kind, data, len))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("DTX driver append lacks an exact active Raft authorization")));
    PartWALPrepareCaptureContext(partition_id);
    if (PartWALCtl == NULL)
        ereport(ERROR, (errmsg("ParWAL shared state is unavailable")));
    LWLockAcquire(PartWALCtl->lock, LW_EXCLUSIVE);
    PG_TRY();
    {
        /* Recheck the scoped bytes after capture preparation and before any
         * physical append. The provider also verifies group and capability. */
        if (*slot != (void *) proof || !proof(partition_id, info->kind, data, len))
            ereport(ERROR, (errmsg("DTX driver authorization changed before append")));
        PartWALRequireExistingDirectory(partition_id);
        writer = CreatePartitionWALWriter(partition_id, InvalidRelFileNumber);
        if (!writer)
            ereport(ERROR, (errmsg("cannot create DTX driver ParWAL writer")));
        AppendPartWALRecord(writer, InvalidXLogRecPtr, (uint8) RM_XACT_ID,
                            info->kind, (const char *) data, (uint32) len,
                            InvalidGlobalXid, PARTWAL_FLAG_DTX);
        FlushPartitionWALWriter(writer, true);
        assigned = writer->last_partition_lsn;
        DestroyPartitionWALWriter(writer);
    }
    PG_FINALLY();
    {
        LWLockRelease(PartWALCtl->lock);
    }
    PG_END_TRY();
    PG_RETURN_INT64((int64) assigned);
}

PG_FUNCTION_INFO_V1(pg_partdist_partwal_append_dtx_driver);

static Datum
pg_partdist_partwal_append_dtx_record_storage_impl(PG_FUNCTION_ARGS)
{
	Oid					partition_id = PG_GETARG_OID(0);
	int32				kind = PG_GETARG_INT32(1);
	int64				dtxid = PG_GETARG_INT64(2);
	int64				coord_gsid = PG_GETARG_INT64(3);
	int64				commit_ts = PG_GETARG_INT64(4);
	int32				verdict = PG_GETARG_INT32(5);
	ArrayType		   *parts = PG_ARGISNULL(6) ? NULL : PG_GETARG_ARRAYTYPE_P(6);
	int					nparts = 0;
	int64			   *partvals = NULL;
	uint64				assigned;

	if (!DtxRecordKindIsValid(kind))
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("partwal_append_dtx_record: 非法的记录子类型 %d", kind),
				 errdetail("合法值：1=PREPARE 2=DECISION 3=COMMIT 4=ABORT 5=FORGET 6=COMMIT_DECISION。")));

	if (kind == DTX_COMMIT_DECISION &&
		(verdict != DTX_VERDICT_COMMIT || commit_ts != 0 || parts == NULL))
		ereport(ERROR, (errmsg("COMMIT_DECISION requires COMMIT, no timestamp, and participants")));

	if (kind == DTX_DECISION &&
		verdict != (int32) DTX_VERDICT_COMMIT && verdict != (int32) DTX_VERDICT_ABORT)
		ereport(ERROR,
				(errcode(ERRCODE_INVALID_PARAMETER_VALUE),
				 errmsg("partwal_append_dtx_record: DECISION 记录的 verdict 必须是 1(COMMIT) 或 2(ABORT)，实际 %d",
						verdict)));

	if (parts != NULL)
	{
		Datum  *elems;
		bool   *nulls;
		int		n;
		int		i;

		if (ARR_NDIM(parts) > 1)
			ereport(ERROR,
					(errmsg("partwal_append_dtx_record: participants 必须是一维数组")));
		deconstruct_array(parts, INT8OID, 8, true, 'd', &elems, &nulls, &n);
		partvals = (int64 *) palloc(sizeof(int64) * (n > 0 ? n : 1));
		for (i = 0; i < n; i++)
			if (!nulls[i])
				partvals[nparts++] = DatumGetInt64(elems[i]);
	}

	assigned = AppendDtxRecord(partition_id, kind, dtxid, coord_gsid,
							   commit_ts, verdict, partvals, nparts,
							   InvalidTransactionId);

	PG_RETURN_INT64((int64) assigned);
}

/*
 * partwal_read_dtx_record(partition_id, partition_lsn)
 *
 * 把一条 DTX 记录解析成可读字段，供运维与回归断言用。
 * 该 partition_lsn 上不是 DTX 记录时返回 NULL（调用方据此判别记录类型）。
 */
static void
partwal_require_driver_header(const PartWALRecord *record, Oid partition, int64 plsn)
{
    if (record->magic != PARTWAL_MAGIC || record->version != PARTWAL_RECORD_VERSION_3 ||
        record->partition_id != partition || record->partition_lsn != (uint64)plsn ||
        record->orig_lsn != InvalidXLogRecPtr || record->gxid != InvalidGlobalXid ||
        record->rmid != RM_XACT_ID || record->flags != PARTWAL_FLAG_DTX)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("DTX driver record has a noncanonical physical header")));
}

static Datum
partwal_read_dtx_record_internal(FunctionCallInfo fcinfo, bool required)
{
	Oid					partition_id = PG_GETARG_OID(0);
	int64				partition_lsn = PG_GETARG_INT64(1);
	PartWALRecord		rec;
	char			   *data = NULL;
	DtxRecordPayload   *payload;
	TupleDesc			tupdesc;
	Datum				values[6];
	bool				nulls[6];
	HeapTuple			tuple;
	ArrayType		   *parts_arr;
	Datum			   *part_datums;
	uint32				i;

	if (partition_lsn <= 0)
		PG_RETURN_NULL();
	if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
		ereport(ERROR,
				(errmsg("partwal_read_dtx_record: 返回类型必须是 record")));
	tupdesc = BlessTupleDesc(tupdesc);

	if (!partwal_find_record(partition_id, (uint64) partition_lsn, &rec, &data))
	{
		if (required)
			ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
							errmsg("required committed ParWAL record is missing: partition %u position %lld",
								   partition_id, (long long) partition_lsn)));
		PG_RETURN_NULL();
	}

    if(required)
    {
        int32 expected_info=PG_GETARG_INT32(2),expected_flags=PG_GETARG_INT32(3);
        bytea *expected=PG_GETARG_BYTEA_PP(4);
        if(rec.info!=expected_info || rec.flags!=expected_flags ||
           rec.data_len!=(uint32)VARSIZE_ANY_EXHDR(expected) ||
           (rec.data_len>0 && (data==NULL || memcmp(data,VARDATA_ANY(expected),rec.data_len)!=0)))
            ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),
                errmsg("committed ParWAL record differs from its RDL descriptor: partition %u position %lld",
                       partition_id,(long long)partition_lsn)));
    }

	/* 分类一律以 flags 判定，不以 data_len 判定（FRD §4.1 契约） */
	if ((rec.flags & PARTWAL_FLAG_DTX) == 0)
	{
		if (data != NULL)
			pfree(data);
		PG_RETURN_NULL();
	}
	if (rec.flags != PARTWAL_FLAG_DTX)
		ereport(ERROR,
				(errcode(ERRCODE_DATA_CORRUPTED),
				 errmsg("invalid DTX record flags %u at partition %u position %lld",
						(unsigned) rec.flags, partition_id, (long long) partition_lsn)));
	/* A future or corrupt kind must never be interpreted as the legacy
	 * payload just because its length happens to fit. New driver records
	 * require their own exact committed-descriptor verification and decoder. */
    if (required && rec.info >= DTX_DRIVER_PREPARE_SET && rec.info <= DTX_DRIVER_FINAL)
    {
        DtxDriverWireInfo *driver = palloc0(sizeof(*driver));
        partwal_require_driver_header(&rec, partition_id, partition_lsn);
        DtxDriverWireValidate((const unsigned char *)data, rec.data_len, driver);
        if (driver->kind != rec.info)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("DTX driver frame kind differs from its ParWAL header")));
        /* Known driver records have a separate exact-descriptor replayer.
         * They are never reinterpreted as the legacy native-struct payload. */
        pfree(driver);
        if (data) pfree(data);
        PG_RETURN_NULL();
    }
	if (!DtxRecordKindIsValid((int) rec.info))
		ereport(ERROR,
				(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
				 errmsg("unknown DTX record kind %u at partition %u position %lld",
						(unsigned) rec.info, partition_id, (long long) partition_lsn),
				 errhint("Use a version that can verify and replay this exact record; preserve the log.")));

	if (data == NULL || rec.data_len < sizeof(DtxRecordPayload))
		ereport(ERROR,
				(errmsg("partwal_read_dtx_record: 分区 %u plsn %lld 的 DTX 载荷过短(%u 字节)",
						partition_id, (long long) partition_lsn, rec.data_len)));

	payload = (DtxRecordPayload *) data;
	if (rec.data_len != DtxPayloadSize(payload->nparticipants))
		ereport(ERROR,
				(errmsg("partwal_read_dtx_record: 分区 %u plsn %lld 的 DTX 载荷长度不符"
						"（头部 %u，按 nparticipants=%u 应为 %zu）",
						partition_id, (long long) partition_lsn, rec.data_len,
						payload->nparticipants,
						DtxPayloadSize(payload->nparticipants))));

	part_datums = (Datum *) palloc(sizeof(Datum) *
								   (payload->nparticipants > 0 ? payload->nparticipants : 1));
	for (i = 0; i < payload->nparticipants; i++)
		part_datums[i] = Int64GetDatum(DtxPayloadParticipants(payload)[i]);
	parts_arr = construct_array(part_datums, (int) payload->nparticipants,
								INT8OID, 8, true, 'd');

	memset(nulls, 0, sizeof(nulls));
	values[0] = Int32GetDatum((int32) rec.info);           /* kind        */
	values[1] = Int64GetDatum((int64) payload->dtxid);
	values[2] = Int64GetDatum(payload->coord_gsid);
	values[3] = Int64GetDatum((int64) payload->commit_ts);
	values[4] = Int32GetDatum((int32) payload->verdict);
	values[5] = PointerGetDatum(parts_arr);

	tuple = heap_form_tuple(tupdesc, values, nulls);
	pfree(data);
	PG_RETURN_DATUM(HeapTupleGetDatum(tuple));
}

/* Exploratory readers may ask beyond the tail. Recovery must distinguish a
 * non-DTX record from a missing record inside its committed physical bound. */
PG_FUNCTION_INFO_V1(pg_partdist_partwal_read_dtx_record);
static Datum
pg_partdist_partwal_read_dtx_record_storage_impl(PG_FUNCTION_ARGS)
{
    return partwal_read_dtx_record_internal(fcinfo, false);
}

PG_FUNCTION_INFO_V1(pg_partdist_partwal_read_dtx_record_required);
static Datum
pg_partdist_partwal_read_dtx_record_required_storage_impl(PG_FUNCTION_ARGS)
{
    return partwal_read_dtx_record_internal(fcinfo, true);
}

PG_FUNCTION_INFO_V1(pg_partdist_partwal_read_dtx_driver_required);
static Datum
partwal_read_dtx_driver_required_storage(PG_FUNCTION_ARGS)
{
    Oid partition = PG_GETARG_OID(0);
    int64 plsn = PG_GETARG_INT64(1);
    int info = PG_GETARG_INT32(2), flags = PG_GETARG_INT32(3);
    bytea *expected = PG_GETARG_BYTEA_PP(4);
    PartWALRecord record;
    char *data = NULL;
    DtxDriverWireInfo *driver;
    Datum result;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("DTX driver recovery requires superuser")));
    if (!OidIsValid(partition) || plsn <= 0)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid DTX driver recovery location")));
    if (!partwal_find_record(partition, (uint64)plsn, &record, &data))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("required driver recovery ParWAL position is missing")));
    if (record.info != info || record.flags != flags ||
        record.data_len != (uint32)VARSIZE_ANY_EXHDR(expected) ||
        (record.data_len && (!data || memcmp(data, VARDATA_ANY(expected), record.data_len))))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("driver recovery ParWAL differs from its committed RDL descriptor")));
    if (!(record.flags & PARTWAL_FLAG_DTX) ||
        (record.flags == PARTWAL_FLAG_DTX && DtxRecordKindIsValid(record.info)))
    {
        if (data) pfree(data);
        PG_RETURN_NULL();
    }
    if (record.flags != PARTWAL_FLAG_DTX || info < DTX_DRIVER_PREPARE_SET || info > DTX_DRIVER_FINAL)
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("unknown DTX driver recovery record")));
    partwal_require_driver_header(&record, partition, plsn);
    driver = palloc0(sizeof(*driver));
    DtxDriverWireValidate((const unsigned char *)data, record.data_len, driver);
    if (driver->kind != info)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("DTX driver recovery frame kind differs from its descriptor")));
    result = DtxDriverWireJson(driver);
    pfree(driver);
    if (data) pfree(data);
    PG_RETURN_DATUM(result);
}

/* The caller must independently bind these bytes to a committed RDL entry
 * and sync/compare the exact local ParWAL header and body. This half proves
 * the branch identity, original TSO verdict, durable physical replay and
 * resulting clog slot; SQL catalog visibility alone proves none of them. */
static bool
marker_branch_matches(const char *data, Size len, TransactionId sxid, uint64 sts, uint64 cts)
{
    TxnMarkerPayload marker;
    uint32 recorded_sxid;
    if (!TransactionIdIsNormal(sxid) || sts == 0 || len < sizeof(marker))
        return false;
    memcpy(&marker, data, sizeof(marker));
    if ((marker.flags & ~PARTWAL_MARKER_KNOWN_FLAGS) != 0 ||
        (marker.flags & (PARTWAL_MARKER_HAS_SHARD_XID | PARTWAL_MARKER_STS_IS_TSO |
                         PARTWAL_MARKER_CTS_IS_TSO)) !=
                       (PARTWAL_MARKER_HAS_SHARD_XID | PARTWAL_MARKER_STS_IS_TSO |
                         (cts > 0 ? PARTWAL_MARKER_CTS_IS_TSO : 0)) ||
        marker.nsubxacts > (len-sizeof(marker))/sizeof(TransactionId) ||
        len != TxnMarkerPayloadSizeEx(marker.nsubxacts,marker.flags) ||
        marker.start_ts != sts || marker.commit_ts != cts)
        return false;
    memcpy(&recorded_sxid, data+TxnMarkerPayloadSize(marker.nsubxacts),sizeof(recorded_sxid));
    return recorded_sxid == sxid;
}

static bool
terminal_marker_replayed(Oid shard, uint64 plsn, const char *data, Size len,
                         uint64 gxid, TransactionId sxid, uint64 sts,
                         int verdict, uint64 cts)
{
    ShardApplyCheckpoint checkpoint;
    ShardClogSlot slot;
    if (!OidIsValid(shard) || gxid == 0 || plsn == 0 ||
        (verdict != 1 && verdict != 2) || (verdict == 1 ? cts == 0 : cts != 0) ||
        !marker_branch_matches(data,len,sxid,sts,cts) ||
        !ReadApplyCheckpoint(shard,&checkpoint,NULL) ||
        checkpoint.durable_part_lsn < plsn || !ShardClogReadSlot(shard,sxid,&slot))
        return false;
    return slot.global_xid == gxid && slot.start_ts == sts && slot.commit_ts == cts &&
           slot.status == (verdict == 1 ? TXN_COMMITTED : TXN_ABORTED);
}

/* Decode only a complete timestamped shard PREPARE payload. The SQL caller
 * separately proves its operation/header and committed descriptor identity. */
static bool
prepared_marker_identity(const char *data, Size len, uint32 *sxid, uint64 *sts)
{
    TxnMarkerPayload marker;
    if (len < sizeof(marker)) return false;
    memcpy(&marker,data,sizeof(marker));
    if (marker.nsubxacts > (len-sizeof(marker))/sizeof(TransactionId) ||
        len != TxnMarkerPayloadSizeEx(marker.nsubxacts,marker.flags) ||
        !(marker.flags & PARTWAL_MARKER_HAS_SHARD_XID)) return false;
    memcpy(sxid,data+TxnMarkerPayloadSize(marker.nsubxacts),sizeof(*sxid));
    if (marker.start_ts > PG_INT64_MAX ||
        !marker_branch_matches(data,len,*sxid,marker.start_ts,0)) return false;
    *sts=marker.start_ts;
    return true;
}

PG_FUNCTION_INFO_V1(pg_partdist_prepared_marker_identity);
Datum
pg_partdist_prepared_marker_identity(PG_FUNCTION_ARGS)
{
    bytea *data = PG_GETARG_BYTEA_PP(0);
    uint32 sxid;
    uint64 sts;
    char *json;
    if (!prepared_marker_identity(VARDATA_ANY(data),VARSIZE_ANY_EXHDR(data),&sxid,&sts))
        PG_RETURN_NULL();
    json=psprintf("{\"sxid\":%u,\"start_ts\":%llu}",sxid,(unsigned long long)sts);
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in,CStringGetDatum(json)));
}

PG_FUNCTION_INFO_V1(pg_partdist_native_clog_verdict_sync);

/* A preparation receipt reads the original logical slot and independent
 * two-phase membership; it must not create or repair either. Actual DATA
 * and both prepare markers are verified separately against native RDL. */
PG_FUNCTION_INFO_V1(pg_partdist_native_clog_prepare_sync);
Datum
pg_partdist_native_clog_prepare_sync(PG_FUNCTION_ARGS)
{
    Oid oid=PG_GETARG_OID(0);
    TransactionId sxid=ShardXidFromSql(PG_GETARG_INT64(1));
    int64 gxid=PG_GETARG_INT64(2),sts=PG_GETARG_INT64(3);
    ShardClogSlot slot;
    TimestampTz reload=PgReloadTime;
    bool valid;
    if(!superuser())
        ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("native prepare verification requires superuser")));
    if(!enableFsync || ConfigReloadPending || gxid<=0 || sts<=0 ||
       !OidIsValid(oid) || !ShardClogReadSlotRaw(oid,sxid,&slot)) PG_RETURN_BOOL(false);
    valid=slot.global_xid==(uint64)gxid && slot.start_ts==(uint64)sts &&
          slot.status==TXN_RUNNING && slot.commit_ts==0 && slot.parent_xid==0 &&
          ShardTwoPhaseIsPrepared(oid,sxid) && ShardClogVerifyAndSyncSlot(oid,sxid,&slot);
    PG_RETURN_BOOL(valid && enableFsync && !ConfigReloadPending && PgReloadTime==reload);
}

Datum
pg_partdist_native_clog_verdict_sync(PG_FUNCTION_ARGS)
{
    if (!superuser())
        ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                       errmsg("native branch verification requires superuser")));
    PG_RETURN_BOOL(ShardClogVerifyAndSyncVerdict(PG_GETARG_OID(0),
        ShardXidFromSql(PG_GETARG_INT64(1)),(uint64)PG_GETARG_INT64(2),
        (uint64)PG_GETARG_INT64(3),(uint64)PG_GETARG_INT64(4),
        PG_GETARG_BOOL(5),(uint64)PG_GETARG_INT64(6)));
}

/* Read-only branches vote through a real PREPARE marker but own no shard-xid
 * slot. Their physical parent still needs a terminal marker, with its original
 * identity and timestamp. Never manufacture a clog slot for them. */
static bool
readonly_marker_matches(const char *data, Size len, uint64 sts, uint64 cts)
{
    TxnMarkerPayload marker;
    uint32 sxid;
    if (len<sizeof(marker) || !sts || sts>PG_INT64_MAX) return false;
    memcpy(&marker,data,sizeof(marker));
    if ((marker.flags & ~PARTWAL_MARKER_KNOWN_FLAGS)!=0 ||
        (marker.flags & (PARTWAL_MARKER_STS_IS_TSO | PARTWAL_MARKER_CTS_IS_TSO)) !=
          (PARTWAL_MARKER_STS_IS_TSO | (cts ? PARTWAL_MARKER_CTS_IS_TSO : 0)) ||
        marker.nsubxacts>(len-sizeof(marker))/sizeof(TransactionId) ||
        len!=TxnMarkerPayloadSizeEx(marker.nsubxacts,marker.flags) ||
        marker.start_ts!=sts || marker.commit_ts!=cts) return false;
    if (marker.flags & PARTWAL_MARKER_HAS_SHARD_XID)
    {
        memcpy(&sxid,data+TxnMarkerPayloadSize(marker.nsubxacts),sizeof(sxid));
        if (sxid!=InvalidTransactionId) return false;
    }
    return true;
}

PG_FUNCTION_INFO_V1(pg_partdist_readonly_marker_start);
Datum
pg_partdist_readonly_marker_start(PG_FUNCTION_ARGS)
{
    bytea *data=PG_GETARG_BYTEA_PP(0);
    TxnMarkerPayload marker;
    if (VARSIZE_ANY_EXHDR(data)<sizeof(marker)) PG_RETURN_NULL();
    memcpy(&marker,VARDATA_ANY(data),sizeof(marker));
    if (!readonly_marker_matches(VARDATA_ANY(data),VARSIZE_ANY_EXHDR(data),marker.start_ts,0))
        PG_RETURN_NULL();
    PG_RETURN_INT64((int64)marker.start_ts);
}

PG_FUNCTION_INFO_V1(pg_partdist_readonly_marker_matches);
Datum
pg_partdist_readonly_marker_matches(PG_FUNCTION_ARGS)
{
    bytea *data=PG_GETARG_BYTEA_PP(0);
    PG_RETURN_BOOL(readonly_marker_matches(VARDATA_ANY(data),VARSIZE_ANY_EXHDR(data),
        (uint64)PG_GETARG_INT64(1),(uint64)PG_GETARG_INT64(2)));
}

PG_FUNCTION_INFO_V1(pg_partdist_confirm_existing_parwal);
static Datum
pg_partdist_confirm_existing_parwal_storage_impl(PG_FUNCTION_ARGS)
{
    Oid shard=PG_GETARG_OID(0);
    if (!superuser()) elog(ERROR,"ParWAL recovery requires superuser");
    PartWALNoteMetadataPartition(shard);
    PartWALFlush(InvalidXLogRecPtr,false);
    PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(pg_partdist_append_readonly_terminal);
static Datum
pg_partdist_append_readonly_terminal_storage_impl(PG_FUNCTION_ARGS)
{
    Oid shard=PG_GETARG_OID(0);
    uint64 origin=(uint64)PG_GETARG_INT64(1);
    bytea *prepare=PG_GETARG_BYTEA_PP(2);
    int64 cts=PG_GETARG_INT64(3);
    bool committed=PG_GETARG_BOOL(4);
    TxnMarkerPayload marker;
    TxnMarkerPayload *terminal;
    Size len;
    if (!superuser()) elog(ERROR,"read-only branch completion requires superuser");
    if (!OidIsValid(shard) || !origin || (committed ? cts<=0 : cts!=0) ||
        VARSIZE_ANY_EXHDR(prepare)<sizeof(marker))
        elog(ERROR,"invalid read-only terminal identity");
    memcpy(&marker,VARDATA_ANY(prepare),sizeof(marker));
    if (!readonly_marker_matches(VARDATA_ANY(prepare),VARSIZE_ANY_EXHDR(prepare),marker.start_ts,0))
        elog(ERROR,"read-only terminal requires its original no-write PREPARE");
    len=TxnMarkerPayloadSize(marker.nsubxacts);
    terminal=palloc0(len);
    memcpy(terminal,VARDATA_ANY(prepare),len);
    terminal->flags=PARTWAL_MARKER_STS_IS_TSO | (committed ? PARTWAL_MARKER_CTS_IS_TSO : 0);
    terminal->commit_ts=(uint64)cts;
    PartWALAppendMarkerForOriginShardXid(shard,origin,
        committed ? XLOG_XACT_COMMIT : XLOG_XACT_ABORT,(char *)terminal,len,InvalidTransactionId);
    PartWALNoteMetadataPartition(shard);
    PartWALFlush(InvalidXLogRecPtr,false);
    pfree(terminal);
    PG_RETURN_VOID();
}

PG_FUNCTION_INFO_V1(pg_partdist_marker_branch_matches);
Datum
pg_partdist_marker_branch_matches(PG_FUNCTION_ARGS)
{
    bytea *data=PG_GETARG_BYTEA_PP(0);
    PG_RETURN_BOOL(marker_branch_matches(VARDATA_ANY(data),VARSIZE_ANY_EXHDR(data),
        ShardXidFromSql(PG_GETARG_INT64(1)),(uint64)PG_GETARG_INT64(2),(uint64)PG_GETARG_INT64(3)));
}

PG_FUNCTION_INFO_V1(pg_partdist_terminal_marker_replayed);
static Datum
pg_partdist_terminal_marker_replayed_storage_impl(PG_FUNCTION_ARGS)
{
    bytea *data = PG_GETARG_BYTEA_PP(2);
    if (!superuser())
        ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("terminal marker recovery requires superuser")));
    PG_RETURN_BOOL(terminal_marker_replayed(PG_GETARG_OID(0),(uint64)PG_GETARG_INT64(1),
        VARDATA_ANY(data),VARSIZE_ANY_EXHDR(data),(uint64)PG_GETARG_INT64(3),
        ShardXidFromSql(PG_GETARG_INT64(4)),(uint64)PG_GETARG_INT64(5),
        PG_GETARG_INT32(6),(uint64)PG_GETARG_INT64(7)));
}

PG_FUNCTION_INFO_V1(pg_partdist_shard_clog_recovery_identity);
static Datum
pg_partdist_shard_clog_recovery_identity_storage_impl(PG_FUNCTION_ARGS)
{
    ShardClogSlot slot;
    char *json;
    if (!superuser())
        ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("clog recovery identity requires superuser")));
    if (!ShardClogReadSlot(PG_GETARG_OID(0),ShardXidFromSql(PG_GETARG_INT64(1)),&slot))
        PG_RETURN_NULL();
    json=psprintf("{\"gxid\":%llu,\"start_ts\":%llu,\"commit_ts\":%llu,\"status\":%u}",
        (unsigned long long)slot.global_xid,(unsigned long long)slot.start_ts,
        (unsigned long long)slot.commit_ts,slot.status);
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in,CStringGetDatum(json)));
}

/* Hold a transaction-scoped creation fence across all SQL calls made by a
 * Raft operation. This is conditional to avoid waiting under a group lock;
 * failure must unwind the caller's transition and retry the same request. */
static Datum
partwal_storage_transaction_call(FunctionCallInfo fcinfo, PGFunction operation)
{
    Oid shard = PG_GETARG_OID(0);
    Datum result;
    TimestampTz reload_time = PgReloadTime;
    if (!enableFsync || ConfigReloadPending)
        ereport(ERROR, (errcode(enableFsync ? ERRCODE_LOCK_NOT_AVAILABLE : ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("ParWAL operation requires fsync=on and no pending configuration reload")));
    ShardDurablePinTransaction();
    if (!ShardStorageTryTransactionWriteLock(shard))
        ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                        errmsg("shard %u storage is reserved by an in-flight creation", shard),
                        errhint("Release the Raft transition and retry the same request.")));
    result = operation(fcinfo);
    if (!enableFsync || ConfigReloadPending || PgReloadTime != reload_time)
        ereport(ERROR, (errcode(enableFsync ? ERRCODE_LOCK_NOT_AVAILABLE : ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("configuration changed or is pending during a ParWAL operation"),
                        errhint("Retry the original request after configuration reload completes.")));
    return result;
}

Datum
pg_partdist_shard_storage_fence(PG_FUNCTION_ARGS)
{
    Oid shard = PG_GETARG_OID(0);
    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("shard storage fence requires superuser")));
    if (!enableFsync || ConfigReloadPending)
        ereport(ERROR, (errcode(enableFsync ? ERRCODE_LOCK_NOT_AVAILABLE : ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("shard storage fence requires fsync=on and no pending configuration reload")));
    ShardDurablePinTransaction();
    if (!ShardStorageTryTransactionWriteLock(shard))
        ereport(ERROR, (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                        errmsg("shard %u storage is reserved by an in-flight creation", shard),
                        errhint("Release the Raft transition and retry the same request.")));
    PG_RETURN_BOOL(true);
}

Datum
pg_partdist_partwal_verify_and_sync_record(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_verify_and_sync_record_storage_impl);
}

Datum
pg_partdist_partwal_verify_foreign_and_sync_record(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_verify_foreign_and_sync_record_storage_impl);
}

Datum
pg_partdist_partwal_follower_append(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_follower_append_storage_impl);
}

Datum
pg_partdist_partwal_follower_append_fresh(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_follower_append_fresh_storage_impl);
}

Datum
pg_partdist_partwal_verify_prefix_inventory(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_verify_prefix_inventory_storage_impl);
}

Datum
pg_partdist_partwal_recovery_demote(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_recovery_demote_storage_impl);
}

Datum
pg_partdist_partwal_conflict_durable_intent(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_conflict_durable_intent_storage_impl);
}

Datum
pg_partdist_partwal_conflict_truncate_status(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_conflict_truncate_status_storage_impl);
}

Datum
pg_partdist_partwal_stage_conflict_truncate(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_stage_conflict_truncate_storage_impl);
}

Datum
pg_partdist_partwal_resolve_conflict_truncate(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_resolve_conflict_truncate_storage_impl);
}

Datum
pg_partdist_partwal_verify_and_sync_batch(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_verify_and_sync_batch_storage_impl);
}

Datum
pg_partdist_partwal_read_record(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_read_record_storage_impl);
}

Datum
pg_partdist_partwal_foreign_marker_state(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_foreign_marker_state_storage_impl);
}

Datum
pg_partdist_partwal_append_dtx_record(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_append_dtx_record_storage_impl);
}

Datum
pg_partdist_partwal_append_dtx_driver(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_append_dtx_driver_storage_impl);
}

Datum
pg_partdist_partwal_read_dtx_record(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_read_dtx_record_storage_impl);
}

Datum
pg_partdist_partwal_read_dtx_record_required(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_read_dtx_record_required_storage_impl);
}

Datum
pg_partdist_partwal_read_dtx_driver_required(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, partwal_read_dtx_driver_required_storage);
}

Datum
pg_partdist_partwal_prepare_sxid(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_partwal_prepare_sxid_storage_impl);
}

Datum
pg_partdist_shard_verdict_apply(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_shard_verdict_apply_storage_impl);
}

Datum
pg_partdist_confirm_existing_parwal(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_confirm_existing_parwal_storage_impl);
}

Datum
pg_partdist_append_readonly_terminal(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_append_readonly_terminal_storage_impl);
}

Datum
pg_partdist_terminal_marker_replayed(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_terminal_marker_replayed_storage_impl);
}

Datum
pg_partdist_shard_clog_recovery_identity(PG_FUNCTION_ARGS)
{
    return partwal_storage_transaction_call(fcinfo, pg_partdist_shard_clog_recovery_identity_storage_impl);
}
