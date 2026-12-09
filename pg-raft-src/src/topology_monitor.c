#include "postgres.h"

#include "pg_raft.h"

#include "libpq-fe.h"
#include "pgstat.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "postmaster/interrupt.h"
#include "postmaster/postmaster.h"
#include "storage/ipc.h"
#include "storage/latch.h"
#include "storage/proc.h"
#include "storage/procarray.h"
#include "storage/lwlock.h"
#include "utils/backend_status.h"
#include "utils/memutils.h"
#include "tcop/tcopprot.h"
#include "utils/guc.h"
#include "utils/wait_event.h"

/*
 * BGWorker 入口必须导出到动态符号表，否则 PostgreSQL 的 load_external_function
 * (dlsym) 找不到它（PGXS 默认 -fvisibility=hidden 会隐藏普通函数）。
 */
PGDLLEXPORT void pg_raft_topology_monitor_main(Datum main_arg);

/* Maintenance commands are top-level transactions on one local backend.
 * Reuse preserves consecutive topology-probe failures between ticks. */
static PGconn *maintenance_conn;

static void
close_maintenance_conn(int code, Datum arg)
{
    if (maintenance_conn)
        PQfinish(maintenance_conn);
    maintenance_conn = NULL;
}

static PGconn *
maintenance_connection(void)
{
    static bool registered;
    char conninfo[256];

    if (!registered)
    {
        before_shmem_exit(close_maintenance_conn, (Datum)0);
        registered = true;
    }
    if (maintenance_conn && PQtransactionStatus(maintenance_conn) == PQTRANS_IDLE &&
        PQstatus(maintenance_conn) == CONNECTION_OK)
        return maintenance_conn;
    close_maintenance_conn(0, (Datum)0);
    pg_raft_format_conninfo("127.0.0.1", PostPortNumber, conninfo, sizeof(conninfo));
    maintenance_conn = PQconnectdb(conninfo);
    if (PQstatus(maintenance_conn) != CONNECTION_OK)
    {
        elog(DEBUG1, "pg_raft: maintenance connection failed: %s", PQerrorMessage(maintenance_conn));
        close_maintenance_conn(0, (Datum)0);
    }
    return maintenance_conn;
}

/*
 * 通过 libpq 自连本实例，在一个【真正的 client backend】里触发探测+failover。
 *
 * 为什么不在 BGWorker 内直接 SPI：探测会查询 partdist 元数据表，SPI_execute 会
 * 经过 Citus 的 planner/executor hook，而这些 hook 依赖只在 client backend 初始化
 * 的状态（如 Citus 的 per-backend 数据），在 BGWorker 上下文中会段错误。改为 libpq
 * 自连后，pg_raft_force_probe() 在常规 client backend 中运行，Citus hook 一切正常
 * —— 这与一直可用的手动 SELECT pg_raft_force_probe() 完全同构。
 */
static void
pg_raft_self_trigger_probe(void)
{
    PGconn     *conn;
    PGresult   *res;

    conn = maintenance_connection();
    if (!conn)
        return;

    res = PQexec(conn, "SELECT partdist.pg_raft_force_probe()");
    if (PQresultStatus(res) != PGRES_TUPLES_OK)
        elog(DEBUG1, "pg_raft: self-probe exec failed: %s",
             PQerrorMessage(conn));
    PQclear(res);
}

/*
 * DTX-2PC 参与者恢复守护的自动接线（DTX_2PC_DESIGN.md §7）。
 *
 * 与 self-probe 同一手法：BGW 内不做 SPI，经 libpq 连回本节点，让
 * partdist.dtx_recover_prepared() 作为**顶层 SQL** 执行 —— 它内部还要再开
 * libpq 自连接跑 COMMIT/ROLLBACK PREPARED（不允许出现在事务块里），
 * 天然要求顶层语境。
 *
 * 每个节点都跑：恢复是参与者本地的事，与本节点是否 group0 leader 无关；
 * 没有 prepared 事务时守护空转一条 SELECT，成本可忽略。
 * 这是 §7 设计里"master 挂了之后由守护兜底"的兜底方——没有它，master 崩溃后
 * 参与者的 in-doubt 事务（连同行锁）会一直挂到有人手工调 SQL 为止。
 */
static void
pg_raft_self_trigger_dtx_recover(void)
{
    char      qry[96];
    PGconn   *conn;
    PGresult *res;

    conn = maintenance_connection();
    if (!conn)
        return;
    snprintf(qry, sizeof(qry), "SELECT partdist.dtx_recover_prepared(%d)",
             pg_raft_dtx_recover_timeout_ms);
    res = PQexec(conn, qry);
    if (PQresultStatus(res) != PGRES_TUPLES_OK)
        elog(DEBUG1, "pg_raft: dtx 恢复自触发执行失败: %s", PQerrorMessage(conn));
    PQclear(res);
}

/*
 * 后台追平通道的自触发（计划文档 §12.4 #5）。
 *
 * 与 self-probe / dtx 恢复同一手法，理由却更硬：追平**必须**在 client backend
 * 里跑。BGW tick 没有 SPI，既读不到数据组条目的 parwal 字节，也回读不了已滑出
 * 环窗口的老条目 —— 这正是"无写入流量时落后 follower 不自行收敛"的成因，
 * 落后超过环容量（128）时更是永久卡死。
 *
 * 每个节点都跑，但只对**本节点是 leader 的组**做事；一个 leader 组都没有时
 * 连接都不开（pg_raft_catchup_wanted_local 是纯 shmem 读）。
 */
static void
pg_raft_self_trigger_catchup(void)
{
    PGconn   *conn;
    PGresult *res;

    conn = maintenance_connection();
    if (!conn)
        return;

    res = PQexec(conn, "SELECT partdist.pg_raft_catchup()");
    if (PQresultStatus(res) != PGRES_TUPLES_OK)
        elog(DEBUG1, "pg_raft: 追平通道执行失败: %s", PQerrorMessage(conn));
    else if (PQntuples(res) > 0 && strcmp(PQgetvalue(res, 0, 0), "0") != 0)
        elog(LOG, "pg_raft: 后台追平通道补发 %s 条", PQgetvalue(res, 0, 0));
    PQclear(res);

    /*
     * P7-N53（2026-10-03）：顺带做一次路由对账（partition_map → pg_dist_placement）。
     * 主权登记 apply 时漏拨的（控制面快照安装那一刻实测漏过）在这里补上；函数不存在（老版本 SQL）就忽略。
     */
    res = PQexec(conn, "SELECT CASE WHEN to_regprocedure('partdist.reconcile_routing()') IS NULL THEN 0 "
                       "ELSE partdist.reconcile_routing() END");
    if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) > 0 &&
        strcmp(PQgetvalue(res, 0, 0), "0") != 0)
        elog(LOG, "pg_raft: 路由对账补拨 %s 个分片", PQgetvalue(res, 0, 0));
    PQclear(res);
}

void
pg_raft_topology_monitor_main(Datum main_arg)
{
    TimestampTz last_probe = 0;
    TimestampTz last_tick = 0;
    bool election_worker = DatumGetBool(main_arg);


    /*
     * ★ SIGHUP 必须显式接（2026-08-04 审查修正）：BGWorker 默认不处理它，
     * 没有这两行时所有 pg_raft.* 的 SIGHUP 级 GUC（raft_enabled、心跳/选举
     * 超时、dtx 守护参数……）对本进程 `pg_reload_conf()` 都**静默无效**，
     * 只有重启才生效——raft_21 H 在套件负载下超时才把这个缺口暴露出来
     * （守护一直按旧的 dtx_recover_timeout_ms 算年龄）。
     */
    /* The inherited bgworker_die handler raises FATAL directly from the
     * signal context, even while queued for an LWLock. A dying designated
     * waiter can strand RELEASE_OK and other backends during fast shutdown.
     * die() defers termination until the lock's interrupt holdoff is over. */
    pqsignal(SIGTERM, die);
    pqsignal(SIGHUP, SignalHandlerForConfigReload);
    BackgroundWorkerUnblockSignals();
    BackgroundWorkerInitializeConnection("postgres", NULL, 0);

    elog(LOG, "pg_raft: %s started (node_id=%d, raft=%s)",
         election_worker ? "election worker" : "topology monitor",
         pg_raft_node_id, pg_raft_raft_enabled ? "on" : "off");

    /*
     * ★ 2026-10-12：本进程**只推进共识 tick**（选举计时 / 心跳 / 复制），不再做任何阻塞的自连 SQL。
     *
     * 原来探测、后台追平（pg_raft_catchup）、DTX 恢复守护都在这个循环里用阻塞的
     * PQconnectdb + PQexec 跑。演示二断电的 w2 拉起后，pg_raft_catchup 要给它补几十个组、
     * 一跑十几二十秒；CPU 打满时连自连握手都要几秒。这期间 tick 不转，本节点当主的
     * **所有**组都断心跳 —— follower 15 s 超时、预选也通过（它确实没收到心跳），
     * 于是整片改选；每次换主又给旧主排物理基线，CPU 更满，切主风暴自我放大，
     * 最后还把重供打断在半截、留下无主的组（P059）。
     * 这三件事挪到独立的 pg_raft maintenance 进程（pg_raft_maintenance_main），
     * 阻塞多久都不碍心跳。非 Raft 开发模式下没有那个进程，探测仍在这里做。
     */
    for (;;)
    {
        long wait_ms = pg_raft_raft_enabled
            ? pg_raft_heartbeat_ms
            : pg_raft_probe_interval_ms;

        /* The heartbeat interval is measured between ticks. A slow RPC in
         * the preceding tick has already used part or all of that interval. */
        if (pg_raft_raft_enabled && last_tick != 0)
            wait_ms = Max(1L, wait_ms - TimestampDifferenceMilliseconds(
                                      last_tick, GetCurrentTimestamp()));
        (void) WaitLatch(MyLatch,
                         WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                         wait_ms,
                         PG_WAIT_EXTENSION);
        ResetLatch(MyLatch);

        CHECK_FOR_INTERRUPTS();

        if (ConfigReloadPending)
        {
            ConfigReloadPending = false;
            ProcessConfigFile(PGC_SIGHUP);
        }

        if (pg_raft_raft_enabled)
        {
            /*
             * 真 Raft：推进状态机（选举超时 / 心跳）。仅读写本节点共享内存 +
             * 通过 libpq 与对端的 pg_raft_rpc() 收发，不在 BGWorker 内做 SPI，安全。
             */
            last_tick = GetCurrentTimestamp();
            if (election_worker)
                pg_raft_election_tick();
            else
                pg_raft_consensus_tick();
        }
        else
        {
            TimestampTz now = GetCurrentTimestamp();

            /* 非 Raft 开发模式：维持 node 1 的本地 lease；探测仍在本进程做（没有 maintenance 进程）。 */
            pg_raft_try_acquire_leader();
            if (pg_raft_is_leader_local() &&
                (last_probe == 0 || now - last_probe >= pg_raft_probe_interval_ms * 1000L))
            {
                pg_raft_self_trigger_probe();
                last_probe = now;
            }
        }
    }
}

/*
 * pg_raft maintenance —— 2026-10-12 从 topology monitor 拆出来的"慢活"进程。
 *
 * 跑的是原来夹在共识 tick 之间的三件阻塞自连 SQL：控制面探测（本节点是 group0 leader 时）、
 * 后台追平 + 路由对账（本节点当着任何组的主时）、DTX 恢复守护（每个节点）。
 * 节流间隔与原来相同；它们自己慢多久都只拖本进程，不拖心跳。
 * 与 topology monitor 一起注册（见 pg_raft.c register_topology_worker）；Raft 关着时空转。
 */
PGDLLEXPORT void pg_raft_maintenance_main(Datum main_arg);
PGDLLEXPORT void pg_raft_apply_main(Datum main_arg);

/*
 * ★ 2026-10-12：自动归队扫尾（partdist.reprovision_sweep）。用**常驻**连接调：扫尾要"连续两轮
 * 不健康才重供"，上一轮的结果记在那个后端里。连接坏了就丢掉重建（只是从头记，最多晚一轮）；
 * 函数还没装（老版本 SQL）就什么都不做。
 */
static PGconn *sweep_conn = NULL;

static void
pg_raft_self_trigger_reprovision_sweep(void)
{
    PGresult *res;

    if (sweep_conn != NULL && PQstatus(sweep_conn) != CONNECTION_OK)
    {
        PQfinish(sweep_conn);
        sweep_conn = NULL;
    }
    if (sweep_conn == NULL)
    {
        char conninfo[256];

        pg_raft_format_conninfo("127.0.0.1", PostPortNumber, conninfo, sizeof(conninfo));
        sweep_conn = PQconnectdb(conninfo);
        if (PQstatus(sweep_conn) != CONNECTION_OK)
        {
            elog(DEBUG1, "pg_raft: 归队扫尾自连接失败: %s", PQerrorMessage(sweep_conn));
            PQfinish(sweep_conn);
            sweep_conn = NULL;
            return;
        }
    }
    res = PQexec(sweep_conn,
                 "SELECT CASE WHEN to_regprocedure('partdist.reprovision_sweep()') IS NULL THEN 0 "
                 "ELSE partdist.reprovision_sweep() END");
    if (PQresultStatus(res) != PGRES_TUPLES_OK)
    {
        elog(LOG, "pg_raft: 归队扫尾执行失败: %s", PQerrorMessage(sweep_conn));
        PQfinish(sweep_conn);
        sweep_conn = NULL;
    }
    else if (PQntuples(res) > 0 && strcmp(PQgetvalue(res, 0, 0), "0") != 0)
        elog(LOG, "pg_raft: 归队扫尾排上 %s 个重供", PQgetvalue(res, 0, 0));
    PQclear(res);
}

/*
 * ★ P7-N94（2026-10-17）：共置分片对齐主。同一哈希段的共置分片（customer_X 与 orders_Y）是两个
 * 独立的 Raft 组、成员相同，宕机后各自选主，新主可能落在不同 worker 上；Citus 仍把共置连接整条
 * 发到其中一台，另一张表在那台只是副本壳表 ⇒ 报错。只有 master 知道共置关系（Citus 元数据），
 * 所以只在 master（pg_raft.coordinator_node_id）上跑：经常驻自连调 partdist.align_colocated_leaders()，
 * 请其余分片的现任主把领导权转交到锚分片的主所在节点（目标先预热回放、基线收尾才转）。函数没装就什么都不做。
 */
static PGconn *align_conn = NULL;

/*
 * A control allocation is authoritative in the independent committed Raft
 * journal, while its SQL projection can disappear with a surrounding PG
 * transaction (including ROLLBACK PREPARED). Keep one client backend across
 * rounds so the reconciliation cursor can sweep that journal. Each SELECT is
 * its own autocommit transaction; a lock held by a prepared transaction must
 * delay this maintenance task only briefly, never the consensus tick.
 */
static PGconn *allocation_conn = NULL;

/* Control entries may be committed by another backend, including a backend
 * that subsequently PREPAREs or rolls back its SQL transaction. Apply each
 * committed entry in its own ordinary autocommit transaction: publishing an
 * applied cursor belongs after that transaction commits, never to the caller
 * of the Raft RPC. This worker only drives replay; consensus.c owns the
 * cursor/transaction protocol. */
static PGconn *control_apply_conn = NULL;

static void
pg_raft_self_apply_control_committed(void)
{
    int64 committed;
    int64 applied;
    int i;

    if (control_apply_conn != NULL &&
        PQstatus(control_apply_conn) != CONNECTION_OK)
    {
        PQfinish(control_apply_conn);
        control_apply_conn = NULL;
    }
    if (control_apply_conn == NULL)
    {
        char conninfo[256];
        PGresult *res;

        pg_raft_format_conninfo("127.0.0.1", PostPortNumber,
                                conninfo, sizeof(conninfo));
        control_apply_conn = PQconnectdb(conninfo);
        if (PQstatus(control_apply_conn) != CONNECTION_OK)
            goto fail;
        res = PQexec(control_apply_conn,
                     /* This dedicated applier does not drive heartbeats. A physical
                      * handover may need several bounded quorum RPCs; 3s was
                      * shorter than one 5s RPC and cancelled every successful
                      * persistence attempt before its SQL projection committed. */
                     "SET lock_timeout='200ms'; SET statement_timeout='30s'");
        if (res == NULL || PQresultStatus(res) != PGRES_COMMAND_OK)
        {
            if (res != NULL)
                PQclear(res);
            goto fail;
        }
        PQclear(res);
    }

    /* A missing or stale hint must still schedule the first real SQL pass.
     * Its production recovery/apply checks are authoritative; the hint only
     * avoids repeated full identity/membership scans for loop bookkeeping. */
    if (!pg_raft_control_apply_position_hint(&committed, &applied))
        committed = applied = 0;
    /* Always run one short autocommit pass so the bounded RDL-to-SQL
     * diagnostic projection heals even when the applied cursor is current.
     * Additional passes drain a real state-machine gap. */
    for (i = 0; i < 32 && (i == 0 || applied < committed); i++)
    {
        PGresult *res = PQexec(control_apply_conn,
                               "SELECT partdist.pg_raft_apply_committed()");
        int64 next_committed;
        int64 next_applied;

        if (res == NULL || PQresultStatus(res) != PGRES_TUPLES_OK ||
            PQntuples(res) != 1 || PQgetisnull(res, 0, 0) ||
            strcmp(PQgetvalue(res, 0, 0), "t") != 0)
        {
            if (res != NULL)
                PQclear(res);
            goto fail;
        }
        PQclear(res);
        if (!pg_raft_control_apply_position_hint(&next_committed, &next_applied))
            break; /* Retry through the real SQL applier on the next tick. */
        if (next_applied <= applied)
            break;
        committed = next_committed;
        applied = next_applied;
    }
    return;

fail:
    if (control_apply_conn != NULL)
    {
        elog(DEBUG1, "pg_raft: control apply deferred: %s",
             PQerrorMessage(control_apply_conn));
        PQfinish(control_apply_conn);
        control_apply_conn = NULL;
    }
}

static void
pg_raft_self_reconcile_group_allocations(void)
{
    PGresult *res;

    if (allocation_conn != NULL && PQstatus(allocation_conn) != CONNECTION_OK)
    {
        PQfinish(allocation_conn);
        allocation_conn = NULL;
    }
    if (allocation_conn == NULL)
    {
        char conninfo[256];

        pg_raft_format_conninfo("127.0.0.1", PostPortNumber, conninfo, sizeof(conninfo));
        allocation_conn = PQconnectdb(conninfo);
        if (PQstatus(allocation_conn) != CONNECTION_OK)
        {
            elog(DEBUG1, "pg_raft: allocation reconciliation connect failed: %s",
                 PQerrorMessage(allocation_conn));
            PQfinish(allocation_conn);
            allocation_conn = NULL;
            return;
        }
        res = PQexec(allocation_conn, "SET lock_timeout = '200ms'");
        if (res == NULL || PQresultStatus(res) != PGRES_COMMAND_OK)
        {
            elog(LOG, "pg_raft: allocation reconciliation lock timeout setup failed: %s",
                 PQerrorMessage(allocation_conn));
            if (res != NULL)
                PQclear(res);
            PQfinish(allocation_conn);
            allocation_conn = NULL;
            return;
        }
        PQclear(res);
        res = PQexec(allocation_conn, "SET statement_timeout = '3s'");
        if (res == NULL || PQresultStatus(res) != PGRES_COMMAND_OK)
        {
            elog(LOG, "pg_raft: allocation reconciliation statement timeout setup failed: %s",
                 PQerrorMessage(allocation_conn));
            if (res != NULL)
                PQclear(res);
            PQfinish(allocation_conn);
            allocation_conn = NULL;
            return;
        }
        PQclear(res);
    }

    /* SQL resolves function names before CASE can branch. Probe extension
     * upgrades in a separate query so an older schema stays quiet. */
    res = PQexec(allocation_conn,
                 "SELECT to_regprocedure('partdist.pg_raft_reconcile_group_allocations(integer)')");
    if (res == NULL || PQresultStatus(res) != PGRES_TUPLES_OK ||
        PQntuples(res) != 1)
    {
        elog(DEBUG1, "pg_raft: allocation reconciliation availability probe failed: %s",
             PQerrorMessage(allocation_conn));
        if (res != NULL)
            PQclear(res);
        if (PQstatus(allocation_conn) != CONNECTION_OK)
        {
            PQfinish(allocation_conn);
            allocation_conn = NULL;
        }
        return;
    }
    if (PQgetisnull(res, 0, 0))
    {
        PQclear(res);
        return;
    }
    PQclear(res);

    res = PQexec(allocation_conn,
                 "SELECT partdist.pg_raft_reconcile_group_allocations(32)");
    if (res == NULL || PQresultStatus(res) != PGRES_TUPLES_OK)
    {
        elog(DEBUG1, "pg_raft: allocation reconciliation deferred: %s",
             PQerrorMessage(allocation_conn));
        if (PQstatus(allocation_conn) != CONNECTION_OK)
        {
            if (res != NULL)
                PQclear(res);
            PQfinish(allocation_conn);
            allocation_conn = NULL;
            return;
        }
    }
    else if (PQntuples(res) > 0 && strcmp(PQgetvalue(res, 0, 0), "0") != 0)
        elog(DEBUG1, "pg_raft: replayed %s committed group allocations",
             PQgetvalue(res, 0, 0));
    if (res != NULL)
        PQclear(res);

    /* Use a second autocommit statement. Failure to recover one local
     * physical replica cannot roll back the control allocation projection.
     * An old SQL installation has no recovery function yet. */
    res = PQexec(allocation_conn,
                 "SELECT to_regprocedure('partdist.pg_raft_restore_local_replicas()')");
    if (res == NULL || PQresultStatus(res) != PGRES_TUPLES_OK ||
        PQntuples(res) != 1 || PQgetisnull(res, 0, 0))
    {
        if (res != NULL)
            PQclear(res);
        return;
    }
    PQclear(res);
    /* Full physical/RDL replay can exceed a short control-apply deadline.
     * It is now separate from that worker, with a bounded 30s work budget.
     * Relation/SQL lock waits retain their existing 200ms bound. */
    res = PQexec(allocation_conn, "SET statement_timeout='30s'");
    if (res == NULL || PQresultStatus(res) != PGRES_COMMAND_OK)
    {
        if (res != NULL) PQclear(res);
        return;
    }
    PQclear(res);
    res = PQexec(allocation_conn, "SELECT partdist.pg_raft_restore_local_replicas()");
    if (res == NULL || PQresultStatus(res) != PGRES_TUPLES_OK)
        elog(DEBUG1, "pg_raft: local replica discovery deferred: %s",
             PQerrorMessage(allocation_conn));
    if (res != NULL)
        PQclear(res);
    res = PQexec(allocation_conn, "SET statement_timeout='3s'");
    if (res != NULL) PQclear(res);
}

static void
pg_raft_self_trigger_colocation_align(void)
{
    PGresult *res;

    if (align_conn != NULL && PQstatus(align_conn) != CONNECTION_OK)
    {
        PQfinish(align_conn);
        align_conn = NULL;
    }
    if (align_conn == NULL)
    {
        char conninfo[256];

        pg_raft_format_conninfo("127.0.0.1", PostPortNumber, conninfo, sizeof(conninfo));
        align_conn = PQconnectdb(conninfo);
        if (PQstatus(align_conn) != CONNECTION_OK)
        {
            elog(DEBUG1, "pg_raft: 共置对齐自连接失败: %s", PQerrorMessage(align_conn));
            PQfinish(align_conn);
            align_conn = NULL;
            return;
        }
    }
    res = PQexec(align_conn,
                 "SELECT CASE WHEN to_regprocedure('partdist.align_colocated_leaders()') IS NULL "
                 "             OR to_regclass('pg_catalog.pg_dist_partition') IS NULL THEN 0 "
                 "ELSE partdist.align_colocated_leaders() END");
    if (PQresultStatus(res) != PGRES_TUPLES_OK)
    {
        elog(LOG, "pg_raft: 共置对齐执行失败: %s", PQerrorMessage(align_conn));
        PQfinish(align_conn);
        align_conn = NULL;
    }
    else if (PQntuples(res) > 0 && strcmp(PQgetvalue(res, 0, 0), "0") != 0)
        elog(LOG, "pg_raft: 共置对齐转交了 %s 个分片的主", PQgetvalue(res, 0, 0));
    PQclear(res);
}

/* Consensus progress must not depend on the maintenance worker completing
 * network catch-up, DTX recovery or routing. In particular a slow/offline
 * learner previously delayed local SQL apply for minutes. This worker only
 * drives bounded standalone application/projection transactions; it grants
 * neither votes nor acknowledgements and never advances a cursor itself. */
void
pg_raft_apply_main(Datum main_arg)
{
    (void) main_arg;
    pqsignal(SIGTERM, die);
    pqsignal(SIGHUP, SignalHandlerForConfigReload);
    BackgroundWorkerUnblockSignals();
    BackgroundWorkerInitializeConnection("postgres", NULL, 0);
    elog(LOG, "pg_raft: apply worker started (node_id=%d)", pg_raft_node_id);
    for (;;)
    {
        (void) WaitLatch(MyLatch, WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                         1000L, PG_WAIT_EXTENSION);
        ResetLatch(MyLatch);
        CHECK_FOR_INTERRUPTS();
        if (ConfigReloadPending)
        {
            ConfigReloadPending = false;
            ProcessConfigFile(PGC_SIGHUP);
        }
        if (pg_raft_raft_enabled)
            pg_raft_self_apply_control_committed();
    }
}

/* The node's maintenance process owns the budget. Sample only client
 * processes of this postmaster. Linux schedstat's second counter is time
 * runnable but waiting for CPU, distinct from either CPU usage or I/O sleep.
 * Missing schedstat still leaves the active WAL write/sync wait signal. */
bool pg_raft_adaptive_follower_replay = false;

/* A library update can precede the database's SQL update. Preserve the
 * existing one-argument maintenance path until this database can return the
 * detailed batch result. SIGHUP or a postmaster restart is not required. */
static bool
follower_catalog_supports_budget(void)
{
    static TimestampTz next_check;
    static bool supported;
    TimestampTz now = GetCurrentTimestamp();
    PGconn *conn;
    PGresult *res;

    if (now < next_check)
        return supported;
    if (!(conn = maintenance_connection()))
        return false;
    res = PQexec(conn, "SELECT pg_catalog.to_regprocedure("
                 "'partdist.pg_raft_replay_follower_batch(bigint,integer)') IS NOT NULL");
    supported = res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1 &&
                !PQgetisnull(res, 0, 0) && strcmp(PQgetvalue(res, 0, 0), "t") == 0;
    next_check = TimestampTzPlusMilliseconds(now, 60000);
    PQclear(res);
    return supported;
}

typedef struct FollowerPressureSample
{
    int pid;
    TimestampTz birth;
    TimestampTz sampled;
    uint64 runnable_ns;
} FollowerPressureSample;

static bool
follower_foreground_busy(void)
{
    static FollowerPressureSample *samples;
    static int cursor;
    static TimestampTz last_sample;
    static PgStat_Counter last_sync_time;
    TimestampTz now = GetCurrentTimestamp();
    int wal_waits = 0, delayed = 0, observed = 0, count;
    int self = maintenance_conn ? PQbackendPID(maintenance_conn) : 0;
    bool slow_sync = false;

    if (!samples)
        samples = MemoryContextAllocZero(TopMemoryContext,
                                         sizeof(*samples) * (MaxBackends + 1));
    pgstat_clear_backend_activity_snapshot();
    count = pgstat_fetch_stat_numbackends();
    for (int i = 0; i < count && observed < 16; i++)
    {
        LocalPgBackendStatus *local;
        PgBackendStatus *be;
        PGPROC *proc;
        uint32 event;

        cursor = cursor % count + 1;
        local = pgstat_get_local_beentry_by_index(cursor);
        if (!local || local->backend_id < 1 || local->backend_id > MaxBackends)
            continue;
        be = &local->backendStatus;
        if (be->st_backendType != B_BACKEND || be->st_procpid == self ||
            (be->st_appname && strcmp(be->st_appname, "pg_raft_follower_budget") == 0) ||
            (be->st_state != STATE_RUNNING &&
             (be->st_state != STATE_IDLE || now < be->st_state_start_timestamp ||
              now - be->st_state_start_timestamp > USECS_PER_SEC)) ||
            (be->st_activity_raw && strncmp(be->st_activity_raw,
                "SELECT partdist.pg_raft_", strlen("SELECT partdist.pg_raft_")) == 0))
            continue;
        proc = BackendPidGetProc(be->st_procpid);
        if (!proc) continue;
        observed++;
        event = proc->wait_event_info;
        if (event == WAIT_EVENT_WAL_SYNC || event == WAIT_EVENT_WAL_WRITE ||
            (event >> 24 == PG_WAIT_LWLOCK >> 24 &&
             (event & 0xffff) == WALWriteLock->tranche))
            wal_waits++;
#ifdef __linux__
        {
            char path[64];
            unsigned long long execution, runnable;
            FILE *file;
            FollowerPressureSample *previous = &samples[local->backend_id];

            snprintf(path, sizeof(path), "/proc/%d/schedstat", be->st_procpid);
            file = fopen(path, "r");
            if (file)
            {
                if (fscanf(file, "%llu %llu", &execution, &runnable) == 2)
                {
                    if (previous->pid == be->st_procpid &&
                        previous->birth == be->st_proc_start_timestamp &&
                        runnable >= previous->runnable_ns && now > previous->sampled &&
                        now - previous->sampled < 5000000 &&
                        runnable - previous->runnable_ns > (uint64)(now - previous->sampled) * 50)
                        delayed++;
                    *previous = (FollowerPressureSample){be->st_procpid,
                        be->st_proc_start_timestamp, now, runnable};
                }
                fclose(file);
            }
        }
#endif
    }
    pgstat_clear_backend_activity_snapshot();
    /* Short queries can finish between two wait-event samples. When the
     * server records WAL I/O timing, include actual sync time accumulated
     * locally while foreground sessions are present. Never require timing
     * to be enabled for the direct WAL wait signal to work. */
    if (track_wal_io_timing)
    {
        PgStat_Counter sync_time;

        pgstat_clear_snapshot();
        sync_time = pgstat_fetch_stat_wal()->wal_sync_time;
        if (observed && last_sample && now > last_sample && sync_time >= last_sync_time)
            slow_sync = sync_time - last_sync_time > (now - last_sample) / 20;
        last_sync_time = sync_time;
        last_sample = now;
    }
    return wal_waits > 0 || delayed > 0 || slow_sync;
}

/* Run physical evidence checks and catalog accounting in a connected
 * transaction. Heartbeat, election and projection workers stay independent. */
static void
pg_raft_self_replay_follower(void)
{
    RaftFollowerWork work;
    int64 group = pg_raft_follower_work_hint(false, 0, 0, &work, NULL);
    char sql[96];
    PGconn *conn;
    PGresult *res;

    if (!group || !(conn = maintenance_connection())) return;
    snprintf(sql, sizeof(sql), "SELECT partdist.pg_raft_replay_follower_batch(" INT64_FORMAT ")", group);
    res = PQexec(conn, sql);
    if (res && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1)
    {
        int applied = atoi(PQgetvalue(res,0,0));

        if (applied > 0)
            pg_raft_follower_work_result(&work, applied, 0, 0);
    }
    else
        elog(DEBUG1, "pg_raft: follower batch for group " INT64_FORMAT " deferred: %s", group, PQerrorMessage(conn));
    PQclear(res);
}

/* Arbitration only. The SQL backend still proves the local Raft prefix,
 * and the existing replay pool owns page application and durable accounting. */
typedef struct FollowerLane
{
    PGconn *conn;
    RaftFollowerWork work;
    int limit;
    bool answered;
} FollowerLane;

static FollowerLane follower_lanes[2];
static long follower_wait_ms = 1000;

static void
follower_disconnect(FollowerLane *lane)
{
    if (lane->conn)
        PQfinish(lane->conn);
    memset(lane, 0, sizeof(*lane));
}

static void
follower_lanes_exit(int code, Datum arg)
{
    for (int i = 0; i < lengthof(follower_lanes); i++)
        follower_disconnect(&follower_lanes[i]);
}

static void
follower_poll_lane(FollowerLane *lane)
{
    PGresult *res;
    int reason = RAFT_FOLLOWER_TRANSIENT;

    if (!lane->work.group)
        return;
    if (PQflush(lane->conn) < 0 || !PQconsumeInput(lane->conn))
        goto failed;
    while (!PQisBusy(lane->conn))
    {
        res = PQgetResult(lane->conn);
        if (!res)
        {
            if (!lane->answered)
                goto failed;
            lane->work.group = 0;
            return;
        }
        if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1 &&
            PQnfields(res) == 3 && !PQgetisnull(res,0,0) &&
            !PQgetisnull(res,0,1) && !PQgetisnull(res,0,2))
        {
            int result = atoi(PQgetvalue(res,0,0));
            int64 durable = strtoll(PQgetvalue(res,0,1),NULL,10);
            int64 bound = strtoll(PQgetvalue(res,0,2),NULL,10);

            const char *state;
            char activity[192];

            switch (result)
            {
                case RAFT_FOLLOWER_CAUGHT_UP: state = "caught up"; break;
                case RAFT_FOLLOWER_ROLE_CHANGED: state = "role changed"; break;
                case RAFT_FOLLOWER_CATALOG_FENCE: state = "mapping or admission fence"; break;
                case RAFT_FOLLOWER_EXECUTION_GUARD: state = "executor admission guard deferred replay"; break;
                case RAFT_FOLLOWER_AWAITING_COMMIT: state = "waiting for local Raft commit"; break;
                case RAFT_FOLLOWER_ADMISSION_HISTORY: state = "admission or genesis evidence unavailable"; break;
                case RAFT_FOLLOWER_JOURNAL_UNAVAILABLE: state = "local journal unavailable"; break;
                case RAFT_FOLLOWER_MISSING_HISTORY: state = "missing local history"; break;
                case RAFT_FOLLOWER_UNSUPPORTED_PREFIX: state = "unverified prefix"; break;
                case RAFT_FOLLOWER_UNVERIFIED_BATCH: state = "physical or transaction proof unavailable"; break;
                case RAFT_FOLLOWER_TRANSIENT: state = "storage or connection busy"; break;
                default: state = "progress"; break;
            }
            snprintf(activity,sizeof(activity),"follower replay: group " INT64_FORMAT
                     ", %s, limit %d, checkpoint " INT64_FORMAT ", bound " INT64_FORMAT,
                     lane->work.group,state,lane->limit,durable,bound);
            pgstat_report_activity(STATE_IDLE,activity);
            pg_raft_follower_work_result(&lane->work, result, durable, bound);
            elog(DEBUG1, "pg_raft: adaptive follower group " INT64_FORMAT
                 " limit %d result %d checkpoint " INT64_FORMAT " bound " INT64_FORMAT,
                 lane->work.group, lane->limit, result, durable, bound);
            lane->answered = true;
        }
        else
        {
            const char *state = PQresultErrorField(res, PG_DIAG_SQLSTATE);
            if (state && strncmp(state,"08",2) && strcmp(state,"55P03") &&
                strcmp(state,"40001") && strcmp(state,"57014"))
                reason = RAFT_FOLLOWER_UNVERIFIED_BATCH;
            elog(DEBUG1, "pg_raft: adaptive follower group " INT64_FORMAT " deferred: %s",
                 lane->work.group,PQresultErrorMessage(res));
            PQclear(res);
            goto failed;
        }
        PQclear(res);
    }
    return;
failed:
    pg_raft_follower_work_result(&lane->work, reason, 0, 0);
    follower_disconnect(lane);
}

static bool
follower_send_lane(FollowerLane *lane, const RaftFollowerWork *work, int limit)
{
    char sql[168];

    if (!lane->conn)
    {
        char conninfo[256];
        const char *keys[] = {"dbname", "application_name", NULL};
        const char *values[] = {conninfo, "pg_raft_follower_budget", NULL};

        pg_raft_format_conninfo("127.0.0.1", PostPortNumber, conninfo, sizeof(conninfo));
        lane->conn = PQconnectdbParams(keys,values,1);
        if (PQstatus(lane->conn) != CONNECTION_OK || PQsetnonblocking(lane->conn,1) != 0)
            goto failed;
    }
    snprintf(sql,sizeof(sql),"SELECT r[1],r[2],r[3] FROM partdist.pg_raft_replay_follower_batch("
             INT64_FORMAT ",%d) r", work->group, limit);
    if (!PQsendQuery(lane->conn,sql))
        goto failed;
    lane->work = *work;
    lane->limit = limit;
    lane->answered = false;
    return true;
failed:
    pg_raft_follower_work_result(work, RAFT_FOLLOWER_TRANSIENT, 0, 0);
    follower_disconnect(lane);
    return false;
}

/* Charge verifier setup once per substantial batch. Under pressure defer the
 * next admission. A bounded turn every twenty seconds prevents indefinite
 * starvation while both the foreground and the backlog remain active. */
static bool
follower_schedule(bool enabled, TimestampTz now)
{
    static TimestampTz quiet_after, last_dispatch, next_probe;
    static bool registered, yielding;
    static int lanes, idle_message;
    int busy = 0;
    bool pressured;
    int deferred;

    if (!registered)
    {
        const char *pool_size = GetConfigOption("pg_partdist.replay_workers", true, false);
        /* This GUC is fixed when the postmaster starts. Keep a single lane
         * if the physical worker count could not be resolved. */
        lanes = pool_size ? Min(lengthof(follower_lanes), Max(1, atoi(pool_size))) : 1;
        before_shmem_exit(follower_lanes_exit,(Datum)0);
        registered = true;
    }
    for (int i = 0; i < lengthof(follower_lanes); i++)
    {
        FollowerLane *lane = &follower_lanes[i];
        follower_poll_lane(lane);
        if (lane->work.group) busy++;
        else if (!enabled && lane->conn) follower_disconnect(lane);
    }
    if (!enabled)
        return busy != 0;

    if (now < next_probe)
        return true;
    next_probe = TimestampTzPlusMilliseconds(now,250);
    /* Pressure is a reason to defer an eligible admission. In an idle or
     * evidence-blocked interval there is no I/O budget to revoke. Avoid a
     * process-wide /proc and statistics poll until a free lane has work. */
    follower_wait_ms = 250;
    if (busy >= lanes)
        return true;
    if (!pg_raft_follower_work_hint(true, follower_lanes[0].work.group,
                                    follower_lanes[1].work.group, NULL, &deferred))
    {
        if (!busy)
        {
            int message = deferred == RAFT_FOLLOWER_AWAITING_COMMIT ? 3 : (deferred ? 2 : 1);
            next_probe = TimestampTzPlusMilliseconds(now,1000);
            follower_wait_ms = 1000;
            if (idle_message != message)
                pgstat_report_activity(STATE_IDLE,message == 3 ?
                "follower replay: waiting for local Raft commit" : deferred ?
                "follower replay: waiting to recheck a deferred group" :
                "follower replay: no due work after checking local commits");
            idle_message = message;
        }
        yielding = false;
        return true;
    }
    idle_message = 0;
    if (follower_foreground_busy())
        quiet_after = TimestampTzPlusMilliseconds(now,1250);
    pressured = now < quiet_after;
    if (pressured && (busy || (last_dispatch &&
        !TimestampDifferenceExceeds(last_dispatch,now,20000))))
    {
        if (!yielding)
            pgstat_report_activity(STATE_IDLE,"follower replay: yielding to foreground");
        yielding = true;
        return true;
    }
    yielding = false;
    for (int i = 0; i < lanes; i++)
    {
        FollowerLane *lane = &follower_lanes[i];
        RaftFollowerWork work;

        if (lane->work.group)
            continue;
        if (!pg_raft_follower_work_hint(true, follower_lanes[0].work.group,
                                        follower_lanes[1].work.group, &work, NULL))
        {
            if (!busy) next_probe = TimestampTzPlusMilliseconds(now,1000);
            break;
        }
        if (follower_send_lane(lane, &work, pressured ? 12 : 32))
        {
            last_dispatch = now;
            busy++;
        }
        if (pressured) break;
    }
    return true;
}

void
pg_raft_maintenance_main(Datum main_arg)
{
    TimestampTz last_probe = 0;
    TimestampTz last_dtx_recover = 0;
    TimestampTz last_catchup = 0;
    TimestampTz last_sweep = 0;
    TimestampTz last_align = 0;
    TimestampTz last_allocation_reconcile = 0;
    TimestampTz next_follower_batch = 0;
    TimestampTz next_maintenance_tick = 0;


    (void) main_arg;

    pqsignal(SIGTERM, die);
    pqsignal(SIGHUP, SignalHandlerForConfigReload);
    BackgroundWorkerUnblockSignals();
    BackgroundWorkerInitializeConnection("postgres", NULL, 0);

    elog(LOG, "pg_raft: maintenance worker started (node_id=%d)", pg_raft_node_id);

    for (;;)
    {
        bool adaptive;

        /*
         * 固定 1 s 一圈，不跟 pg_raft.heartbeat_ms 走：心跳间隔会被调大（测试里调到 60 s 造"提交后不再有
         * 心跳推送已提交"的窗口），那时本进程的追平 / 路由对账 / DTX 恢复也跟着一分钟才转一圈。
         * 各项自己的节流间隔在下面。
         */
        (void) WaitLatch(MyLatch,
                         WL_LATCH_SET | WL_TIMEOUT | WL_EXIT_ON_PM_DEATH,
                         pg_raft_adaptive_follower_replay && pg_raft_follower_replay ? follower_wait_ms : 1000L,
                         PG_WAIT_EXTENSION);
        ResetLatch(MyLatch);

        CHECK_FOR_INTERRUPTS();

        if (ConfigReloadPending)
        {
            ConfigReloadPending = false;
            ProcessConfigFile(PGC_SIGHUP);
        }

        if (!pg_raft_raft_enabled)
            continue;

        adaptive = pg_raft_adaptive_follower_replay && pg_raft_follower_replay &&
                   follower_catalog_supports_budget();
        if (!follower_schedule(adaptive,GetCurrentTimestamp()) &&
            pg_raft_follower_replay && GetCurrentTimestamp() >= next_follower_batch)
        {
            TimestampTz started = GetCurrentTimestamp();
            TimestampTz finished;
            long elapsed;
            pg_raft_self_replay_follower();
            finished = GetCurrentTimestamp();
            elapsed = TimestampDifferenceMilliseconds(started,finished);
            next_follower_batch = TimestampTzPlusMilliseconds(finished,Max(2000L,8 * Min(elapsed,3750L)));
        }

        /* Only the replay controller samples at 250 ms. Preserve the
         * ordinary maintenance scan cadence while the controller is active. */
        if (adaptive && GetCurrentTimestamp() < next_maintenance_tick)
            continue;
        next_maintenance_tick = TimestampTzPlusMilliseconds(GetCurrentTimestamp(),1000);

        /*
         * 仅当本节点是 Leader 才触发控制面探测。探测较重（查 node_map + 连各
         * 节点），按 probe_interval_ms 节流。
         */
        if (pg_raft_is_leader_local())
        {
            TimestampTz now = GetCurrentTimestamp();

            if (last_probe == 0 ||
                now - last_probe >= pg_raft_probe_interval_ms * 1000L)
            {
                pg_raft_self_trigger_probe();
                last_probe = now;
            }
        }

        /*
         * 后台追平通道：按 catchup_interval_ms 节流。只有本节点确实是某个组的
         * leader（或还有待看结局的 prepared 事务，P7-N115）时才开连接 ——
         * 否则每个节点每 5 秒空转一次自连接。
         */
        if (pg_raft_catchup_interval_ms > 0 && pg_raft_catchup_wanted_local())
        {
            TimestampTz now = GetCurrentTimestamp();

            if (last_catchup == 0 ||
                now - last_catchup >= pg_raft_catchup_interval_ms * 1000L)
            {
                pg_raft_self_trigger_catchup();
                last_catchup = GetCurrentTimestamp();
            }
        }

        /* 自动归队扫尾：本节点当着任何组的主时，每 60 s 一轮（见 pg_raft_self_trigger_reprovision_sweep） */
        if (pg_raft_any_group_leader_local())
        {
            TimestampTz now = GetCurrentTimestamp();

            if (last_sweep == 0 || now - last_sweep >= 60 * 1000000L)
            {
                pg_raft_self_trigger_reprovision_sweep();
                last_sweep = GetCurrentTimestamp();
            }
        }

        /* 共置对齐（P7-N94）：只在 master 上、每 5 s 一轮 */
        if (pg_raft_coordinator_node_id > 0 && pg_raft_node_id == pg_raft_coordinator_node_id)
        {
            TimestampTz now = GetCurrentTimestamp();

            if (last_align == 0 || now - last_align >= 5 * 1000000L)
            {
                pg_raft_self_trigger_colocation_align();
                last_align = GetCurrentTimestamp();
            }
        }

        /* Every member recovers its own SQL projection from committed control
         * entries, including after this node's local PREPARE rollback. */
        {
            TimestampTz now = GetCurrentTimestamp();

            if (last_allocation_reconcile == 0 ||
                now - last_allocation_reconcile >= 5 * 1000000L)
            {
                pg_raft_self_reconcile_group_allocations();
                last_allocation_reconcile = GetCurrentTimestamp();
            }
        }

        /* DTX-2PC 恢复守护：按 dtx_recover_interval_ms 节流，每个节点都跑 */
        if (pg_raft_dtx_2pc_enabled && pg_raft_dtx_recover_interval_ms > 0)
        {
            TimestampTz now = GetCurrentTimestamp();

            if (last_dtx_recover == 0 ||
                now - last_dtx_recover >= pg_raft_dtx_recover_interval_ms * 1000L)
            {
                pg_raft_self_trigger_dtx_recover();
                last_dtx_recover = GetCurrentTimestamp();
            }
        }
    }
}
