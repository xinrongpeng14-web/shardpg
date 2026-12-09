#ifndef PG_RAFT_H
#define PG_RAFT_H

/* Stable lock mapping independent of a Raft group's recyclable shmem slot. */
#define PG_RAFT_HARDSTATE_LOCK_PARTITIONS 64
#define PG_RAFT_DURABLE_LOG_LOCK_PARTITIONS 128

#include "postgres.h"
#ifdef SHARDPG_FAULT_TESTING
extern bool pg_raft_test_retirement_exit_after_sync;
extern int pg_raft_test_learner_admission_fault;
extern bool pg_raft_test_transfer_drop_campaign_reply;
#endif
/* Must be called outside spinlocks; serializes the node-wide history file. */
extern bool pg_raft_history_check(int64 group_id, bool new_group, bool hardstate_exists);
/* Caller must prove a committed allocation and durable nonvoting RLI STAGING
 * state. A known group may then finish its never-voted initial file setup. */
extern bool pg_raft_history_prepare_staged(int64 group_id);
/* 0 unseen, 1 historically used, -1 missing/corrupt/foreign node history. */
extern int pg_raft_history_status(int64 group_id);
/* Immutable, explicitly initialized cluster identity. A missing/corrupt local
 * certificate fences this node; it is never inferred from pg_raft.peers.
 * The gid+1 map is only valid while the control plane prevents global gid
 * reuse. Local replica rejoin requires its own fenced lifecycle protocol. */
extern bool pg_raft_cluster_identity(unsigned char out[16]);
extern bool pg_raft_bootstrap_voters(int *out, int *n_voters);
extern bool pg_raft_cluster_bootstrap(unsigned char uuid[16], int voters[32],
                                       int *n_voters);
extern bool pg_raft_group_generation(int64 group_id, uint64 *out);
#include "executor/spi.h"
#include "storage/lwlock.h"
#include "utils/guc.h"
#include "utils/timestamp.h"

/* SQL 可调用函数里再次进入 SPI 时，可能返回 SPI_ERROR_CONNECT（表示已经连接）。 */
static inline bool
pg_raft_spi_begin(bool *must_finish)
{
    int rc = SPI_connect();

    if (rc == SPI_OK_CONNECT)
    {
        *must_finish = true;
        return true;
    }
    if (rc == SPI_ERROR_CONNECT)
    {
        *must_finish = false;
        return true;
    }
    *must_finish = false;
    return false;
}

static inline void
pg_raft_spi_end(bool must_finish)
{
    if (must_finish)
        SPI_finish();
}

#define PG_RAFT_OP_NODE_STATUS       "OP_NODE_STATUS"
#define PG_RAFT_OP_GROUP_ALLOCATE    "OP_GROUP_ALLOCATE"
#define PG_RAFT_OP_PARTITION_PRIMARY "OP_PARTITION_PRIMARY"
/* ★ P7-N58：多个数据组的新主登记合成一条控制面条目
 * payload = {"pp":[[分区, 新主, 任期, 前任主, [从副本...]], ...]} —— 紧凑格式，环里一条只有 768 字节 */
#define PG_RAFT_OP_PARTITION_PRIMARY_BATCH "OP_PARTITION_PRIMARY_BATCH"
/* ★ P7-N39：新 leader 上任提的**本任期空条目**（Raft 标准动作），没有任何副作用，
 * 存在的唯一目的是把上一任期继承来的尾巴一起带上提交点。*/
#define PG_RAFT_OP_NOOP              "OP_NOOP"
/* ★ P7-N102：只改某分区登记的从副本集（副本迁移用）；payload = {"partition_id":P,"primary_term":T,"secondary_nodes":[...]} */
#define PG_RAFT_OP_PARTITION_SECONDARIES "OP_PARTITION_SECONDARIES"
#define PG_RAFT_OP_TABLE_ACTIVATE "OP_TABLE_ACTIVATE"
/* ★ P7-N112：删分区登记（删表清理用）；payload = {"partition_ids":[P, ...]}。
 * 登记是经控制面日志写进各节点 partition_map 的，删也必须走日志：原来各节点直接 DELETE，
 * 之后有节点装快照、重放日志时这些行会被写回来。 */
#define PG_RAFT_OP_PARTITION_DROP "OP_PARTITION_DROP"

#define PG_RAFT_MAX_HOSTNAME 256

typedef struct RaftLeaderShmem
{
    int            leader_node_id;
    int64          current_term;
    TimestampTz    lease_until;
} RaftLeaderShmem;

extern int  pg_raft_node_id;
extern int  pg_raft_max_groups;          /* T7.23（P7-R2）：组表大小 */
extern int  pg_raft_probe_interval_ms;
extern int  pg_raft_self_connect_timeout_s;   /* P7-N8：连回本节点的建连超时 */
extern int  pg_raft_replicate_batch_max;      /* P7-N41：group commit 每批记录上限（1 = 逐条） */
extern int  pg_raft_probe_fail_threshold;
extern int  pg_raft_leader_lease_ms;
/* 协调节点(master)：group 0 leader 优先落于此节点；且不得作为数据组成员。0=不指定 */
extern int  pg_raft_coordinator_node_id;

/* 纯 C Raft 选举共识（raft_consensus.c） */
extern bool  pg_raft_raft_enabled;
extern char *pg_raft_peers;
extern bool  pg_raft_peers_check_hook(char **newval, void **extra, GucSource source);   /* P7-N102 */
extern int   pg_raft_election_timeout_ms;
extern int   pg_raft_propose_wait_ms;
extern int   pg_raft_heartbeat_ms;

extern Size pg_raft_consensus_shmem_size(void);
extern void pg_raft_consensus_shmem_init(void);
extern void pg_raft_managed_database_install_hooks(void);
extern void pg_raft_driver_install_hooks(void);
extern void pg_raft_consensus_tick(void);
extern void pg_raft_election_tick(void);
extern bool pg_raft_consensus_is_leader(void);
extern int  pg_raft_consensus_leader_id(void);
extern int64 pg_raft_consensus_term(void);
extern int64 pg_raft_consensus_commit_index(void);
extern int64 pg_raft_consensus_last_applied(void);
extern int64 pg_raft_consensus_propose(const char *op_type, const char *payload);
extern bool pg_raft_consensus_apply_pending(void);
extern void pg_raft_consensus_apply_all_data(void);
/* prepare 接线：PartWALFlush 经 rendezvous "partdist_partwal_replicate_hook" 调用 */
extern void pg_raft_partwal_replicate(Oid partition_id);
extern bool pg_raft_partwal_maintenance_ready(Oid partition_id);
extern void pg_raft_partwal_prepare_capture(void);
extern void pg_raft_partwal_prepare_capture_v2(Oid partition_id);
extern int pg_raft_partwal_handover_status(Oid partition_id, const char *payload, uint32 length);
extern void pg_raft_partwal_capture(Oid partition_id, uint64 plsn, uint64 orig_lsn,
                                    uint8 rmid, uint8 info, uint8 flags,
                                    uint64 gxid, const char *bytes, uint32 len);

/* 后台追平通道（计划文档 §12.4 #5）：TopologyMonitor 经 libpq 自连触发 */
extern int  pg_raft_catchup_interval_ms;
/* 控制面日志压缩阈值（条），0=关；压缩点之前只能靠 InstallSnapshot 追平 */
extern int  pg_raft_compact_threshold;
struct ShardFollowerBatch;
extern bool pg_raft_follower_replay;
extern bool pg_raft_adaptive_follower_replay;

typedef enum RaftFollowerBatchResult
{
    RAFT_FOLLOWER_CAUGHT_UP = 0,
    RAFT_FOLLOWER_ROLE_CHANGED = -1,
    RAFT_FOLLOWER_CATALOG_FENCE = -2,
    RAFT_FOLLOWER_MISSING_HISTORY = -3,
    RAFT_FOLLOWER_UNSUPPORTED_PREFIX = -4,
    RAFT_FOLLOWER_UNVERIFIED_BATCH = -5,
    RAFT_FOLLOWER_TRANSIENT = -6,
    RAFT_FOLLOWER_AWAITING_COMMIT = -7,
    RAFT_FOLLOWER_ADMISSION_HISTORY = -8,
    RAFT_FOLLOWER_JOURNAL_UNAVAILABLE = -9,
    RAFT_FOLLOWER_EXECUTION_GUARD = -10
} RaftFollowerBatchResult;
/* Local routing for a completed maintenance query. The executor independently
 * checks the durable upper bound and role before applying any records. */
typedef struct RaftFollowerWork
{
    int slot;
    int64 group;
    uint64 incarnation;
    int64 term;
    int64 config;
} RaftFollowerWork;
extern int64 pg_raft_follower_work_hint(bool adaptive, int64 busy1, int64 busy2,
                                        RaftFollowerWork *work, int *deferred);
extern void pg_raft_follower_work_result(const RaftFollowerWork *work, int reason,
                                         int64 durable, int64 bound);
extern bool pg_raft_follower_batch_guard(Oid, const struct ShardFollowerBatch *, bool);
extern bool pg_raft_any_group_leader_local(void);
extern bool pg_raft_catchup_wanted_local(void);   /* P7-N115：leader 组，或有待看结局的 prepared 事务 */
/* Scheduling hint only. Never use these shared cursors as an ACK, a recovery
 * proof, or permission to advance application. The SQL applier validates disk. */
extern bool pg_raft_control_apply_position_hint(int64 *committed, int64 *applied);
extern bool pg_raft_data_group_role_reason(int64 group_id, bool *is_leader, int64 *term,
                                           TimestampTz *last_seen, const char **reason);
extern bool pg_raft_data_group_role(int64 group_id, bool *is_leader, int64 *term,
                                    TimestampTz *leader_seen_at);
/* Historical route reconciliation only; does not authorize serving data. */
extern bool pg_raft_data_group_consensus_role(int64 group_id, bool *is_leader,
                                             int64 *term);
extern void pg_raft_wait_read_ingress(int64 group_id, Oid relation, int budget_ms);
extern bool pg_raft_data_group_service_ready(int64 group_id, int64 *term);

/* DTX-2PC（DTX_2PC_DESIGN.md §9.3）：master 侧驱动 + 参与者自治登记 */
extern bool pg_raft_dtx_2pc_enabled;
extern int  pg_raft_dtx_recover_interval_ms;
extern int  pg_raft_dtx_recover_timeout_ms;
extern int  pg_raft_promote_catchup_slice_ms;
extern int  pg_raft_promote_catchup_deadline_ms;
extern int  pg_raft_replica_verification_timeout_ms;
extern void pg_raft_dtx_install_hooks(void);
extern bool pg_raft_dtx_note_participant(int64 dtxid, const char *gid,
                                         const int64 *gsids, int ngsids);

extern RaftLeaderShmem *RaftLeaderShmemData;
extern LWLock *RaftLeaderLock;

extern int64 pg_raft_propose_node_status_internal(int node_id, const char *status);
extern int64 pg_raft_propose_partition_primary_internal(Oid partition_id, int primary_node,
                                                        const char *secondary_nodes_json,
                                                        int old_primary_node,
                                                        uint64 switch_partition_lsn,
                                                        const char *switch_orig_lsn,
                                                        int64 primary_term);
extern void pg_raft_topology_probe_and_failover(void);
extern void pg_raft_failover_partitions_for_node(int down_node_id);
extern void pg_raft_rejoin_partitions_for_node(int up_node_id);

extern Size pg_raft_shmem_size(void);
extern void pg_raft_shmem_request(void);
extern void pg_raft_shmem_startup(void);

extern bool pg_raft_is_leader_local(void);
extern void pg_raft_try_acquire_leader(void);
extern void pg_raft_topology_monitor_main(Datum main_arg);

extern bool pg_raft_apply_node_status(int node_id, const char *status);
/* InstallSnapshot 的 apply 侧：用快照整体替换控制面状态机并同步路由层 */
extern bool pg_raft_apply_snapshot_state(const char *node_map_json,
                                         const char *partition_map_json);
extern bool pg_raft_apply_partition_primary(Oid partition_id, int primary_node,
                                            const char *secondaries_array_literal,
                                            int old_primary_node,
                                            uint64 switch_partition_lsn,
                                            const char *switch_orig_lsn,
                                            int64 primary_term);
extern bool pg_raft_apply_payload_sql(const char *op_type, const char *payload_json);
extern bool pg_raft_apply_payload_sql_at(const char *op_type,
                                         const char *payload_json,
                                         int64 log_index, int64 log_term);
extern bool pg_raft_replicate_to_peers(const char *op_type, const char *payload_json);

extern void pg_raft_format_conninfo(const char *hostname, int port,
                                    char *conninfo, size_t len);

#endif /* PG_RAFT_H */
