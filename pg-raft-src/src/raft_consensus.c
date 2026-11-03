/*
 * raft_consensus.c — 纯 C Raft：Leader 选举 + 日志复制 + 多数派提交
 *
 * P1（分区级 Raft 组）起，本文件的状态机不再是"每节点一份单例"，而是
 * **按 group_id 索引的集合**（见 docs/raft_module_revision_plan.md §11.5）：
 *
 *   group 0            控制面 Raft（拓扑/成员/failover 决议），行为与组化前完全一致
 *   group > 0          数据面分区组，group_id == partdist.shard_identity.global_shard_id
 *                      （即 Citus shardid，跨节点一致；见 P0）
 *
 * 每组各自持有 state/term/voted_for/leader_id/election_deadline、日志与复制游标、
 * 成员集与 HardState 文件；单个 BGW tick 多路复用全部活跃组。
 *
 * 节点间 RPC（libpq → 普通 client backend，不碰 SPI/Citus/Go）：
 *   RequestVote : pg_raft_rpc('RV <term> <candidate> <last_idx> <last_term> [<group>]')
 *   AppendEntries(心跳): pg_raft_rpc('AE <term> <leader> 0 0 [<group>]')
 *   AppendEntries(带日志): pg_raft_append_entries(term, leader, prev_idx, prev_term,
 *                     leader_commit, entry_idx, entry_term, entry_op, entry_payload,
 *                     [group_id])
 *   group 参数缺省为 0，故与组化前的调用方保持二进制/线协议兼容。
 *
 * 日志存本节点共享内存 pg_raft_log；提交后通过 pg_raft_apply_payload_sql 写入
 * partdist 元数据表，使任意 Leader 节点都能接管控制面。
 */
#include "pg_raft.h"
#include "raft_durable_log.h"
#include "raft_cluster_identity.h"
#include "raft_membership.h"
#include "raft_control_membership.h"
#include "raft_membership_replay.h"
#include "raft_local_incarnation.h"
#include "raft_node_identity_rdl.h"

#include "access/xact.h"             /* 内核补丁 0004：pre_record_commit_hook */
#include "access/transam.h"          /* P7-N115：prepared 事务的结局（TransactionIdDidCommit） */
#include "access/xlog.h"            /* GetSystemIdentifier for local seen marker */
#include "fmgr.h"
#include "utils/uuid.h"
#include "funcapi.h"
#include "libpq-fe.h"
#include "miscadmin.h"
#include "executor/spi.h"
#include "storage/ipc.h"
#include "storage/fd.h"
#include "storage/lwlock.h"
#include "storage/lock.h"
#include "storage/lmgr.h"
#include "postmaster/postmaster.h"   /* PostPortNumber：dtx 恢复连回本节点 */
#include "storage/procarray.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "lib/stringinfo.h"
#include "catalog/pg_type.h"
#include "utils/array.h"
#include "utils/builtins.h"
#include "utils/jsonb.h"
#include "access/xact.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
#include "utils/memutils.h"           /* P7-N41：TopMemoryContext */
#include "utils/resowner.h"           /* P7-N41：合并心跳逐组子事务 */
#include "utils/guc.h"               /* application_name：MX 闸门（T4.4） */
#include "port/atomics.h"            /* publish initialized group slots */
#include "port/pg_crc32c.h"
#include "port.h"                    /* pg_strong_random */

#include <sys/select.h>              /* R-P4-7：有界 RPC 的 select 轮询 */

#include <errno.h>
#include <ctype.h>
#include <signal.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <unistd.h>
#include <dirent.h>                  /* P7-N110：启动时清 hardstate 临时文件 */
#include <stdlib.h>
#include <string.h>

#define RAFT_FOLLOWER  0
#define RAFT_CANDIDATE 1
#define RAFT_LEADER    2

/* 1 coordinator + 16 worker 拓扑共 17 个 group0 成员；parse_peers 超限会静默丢弃 */
#define RAFT_MAX_PEERS     32
#define RAFT_LOG_CAPACITY  128

/* data_entry_apply 返回 false 的原因（写进 RaftLogShmem.last_apply_fail） */
#define RAFT_APPLYFAIL_NONE       0
#define RAFT_APPLYFAIL_NO_PART    1   /* group_local_partition() <= 0：P0 映射没建好 */
#define RAFT_APPLYFAIL_NO_SPI     2   /* 拿不到 SPI */
#define RAFT_APPLYFAIL_SPI_EXEC   3   /* follower_set_applied_part_lsn 执行失败 */
#define RAFT_OP_LEN        32
#define RAFT_PAYLOAD_MAX   768

/*
 * parwal 记录分类位的**镜像**（权威定义在
 * pg-partdist-src/include/partition_wal_header.h 的 PARTWAL_FLAG_*）。
 *
 * pg_raft 有意不在编译期依赖 pg_partdist 的头文件（两个扩展只经 SQL 边界函数
 * 和 rendezvous variable 交互），所以这里只镜像一个值：数据组复制时 flags 是
 * **不透明透传**的——leader 从 partwal_read_record 读出多少就原样写回
 * partwal_follower_append，pg_raft 不解释它。唯一需要的常量是"描述符里没有
 * flags 时（旧 leader 发来的条目）按什么处理"，取 DATA(0x01)。
 * 若 partition_wal_header.h 改了 DATA 位的取值，这里必须同步。
 */
#define PARTWAL_FLAG_DATA  1
#define PARTWAL_FLAG_DTX   8

/*
 * ★ 用户事务内的复制路径不做 inline apply（2026-08-03 实测的 2PC 死锁）。
 *
 * 症状：分片上存在 prepared 事务时，`dtx_decide` **永久阻塞**在
 * `Lock / transactionid`。
 *
 * 根因：prepare 路径在**用户事务内**触发复制（PartWALFlush 的挂钩），而
 * group_propose 末尾的 group_apply_pending() 会 UPSERT
 * `partdist.follower_partition_map` 的进度行；该事务随后进入 PREPARED 状态，
 * **这把行锁就一直被持有**。而 2PC 恰恰要求事务在等决议期间保持 prepared——
 * 协调者的 dtx_decide 自己复制时再触发 apply，就撞上那把锁，永久等待。
 * 这不是夹具问题：只要"prepare 后保持 in-doubt、再做决议"这个 2PC 基本形态
 * 成立，就必然撞上。
 *
 * 处置：用户事务内的复制路径（prepare 挂钩、dtx 决议）跳过 inline apply。
 * 进度游标是**单调幂等**的，推迟到下一次 client backend 路径再推进无损；
 * 代价只是 applied_part_lsn 比 commit_index 落后一小段，而它本就允许滞后
 * （切主安全线比的是"谁追平了"）。commit_index 与多数派持久化不受影响——
 * **提交点语义完全不变**。
 */
static bool in_txn_replication = false;
#define RAFT_HARDSTATE_MAGIC   UINT32_C(0x52484654)
/*
 * v2 起 hardstate 增加 last_applied。v1 文件仍可读（last_applied 视为 0），
 * 避免升级时丢掉 current_term/voted_for 造成任期回退。
 * v3 起再增加 base_index/base_term —— 日志压缩的基点（快照 last_included_*）。
 * 低版本文件读上来时基点为 0，等价于"没压缩过"，语义与压缩前完全一致。
 */
#define RAFT_HARDSTATE_VERSION 3
#define RAFT_HARDSTATE_VERSION_MIN 1
#define RAFT_HARDSTATE_RAW_MAX 64
#define RAFT_SEEN_MAGIC UINT32_C(0x5253454e)
#define RAFT_SEEN_VERSION 1
/* v1 布局 = v2 去掉末尾的 last_applied，用 offsetof 取以免手算漏掉结构体填充 */
#define RAFT_HARDSTATE_V1_SIZE  offsetof(RaftHardStateFile, last_applied)
#define RAFT_HARDSTATE_V2_SIZE  offsetof(RaftHardStateFile, base_index)

/* group 0 = 控制面；其余为数据面分区组 */
#define RAFT_CONTROL_GROUP  INT64CONST(0)
/*
 * T7.23（P7-R2）：组数上限不再是编译期常量。
 *
 * 原来 `RAFT_MAX_GROUPS = 32` 写死在共享内存布局里，每节点至多 31 个数据组 ——
 * 一张 32 分片的分布表就能把整个节点的组表吃满，再建组只剩一条 WARNING。
 * 现在由 PGC_POSTMASTER GUC `pg_raft.max_groups` 决定组表大小；默认仍是 32，
 * 与改动前逐字节同构，不调它就什么都不变。
 *
 * 为什么不顺手把上限调很高：每个组带一个 RAFT_LOG_CAPACITY 条、每条约 0.8 KB
 * 的日志环，约 104 KB/组 —— 256 个组就是 26 MB 共享内存，9 节点 234 MB。
 * 那是一个要按机器配置来定的数，不该由代码替运维决定。真正把单组成本降下来
 * 需要日志外部化（E1–E4，曾整条回滚），那是另一件事。
 */
#define RAFT_MAX_GROUPS_DEFAULT 32
int         pg_raft_max_groups = RAFT_MAX_GROUPS_DEFAULT;
#define RAFT_MAX_GROUPS     (RaftGroups != NULL ? RaftGroups->max_groups : pg_raft_max_groups)

typedef struct RaftConsensusShmem
{
    slock_t      mutex;
    int          state;
    int64        current_term;
    int          voted_for;
    int          leader_id;
    TimestampTz  election_deadline;
    /*
     * 受控切主（pg_raft_group_campaign）：下一个 tick 无条件发起一次选举，由 tick 读后清零。
     * 不能只把 election_deadline 置到期：现任 leader 的下一次心跳（AE）会
     * reset_election_deadline_locked() 把它推回去，而心跳与本节点 tick 同为 1 s 周期，
     * 实测一次置位常被心跳抢先抹掉、选举根本没发起（N23 回归 [2] 首跑）。
     */
    bool         campaign_pending;
    /*
     * P7-N50（2026-10-03）：最近一次收到**现任 leader** 的 AppendEntries / 心跳的时刻。
     * PreVote 用：这之后一个选举超时之内，本节点不支持任何人预选（leader 明明活着）。
     */
    TimestampTz  last_leader_contact;
} RaftConsensusShmem;

typedef struct RaftLogEntry
{
    int64  index;
    int64  term;
    char   op_type[RAFT_OP_LEN];
    char   payload[RAFT_PAYLOAD_MAX];
} RaftLogEntry;

/* ★ P7-N39：控制面补提本任期空条目的重试间隔 */
#define RAFT_CTRL_NOOP_RETRY_MS  5000

/* ★ P7-N115：每组同时记几个"写过本组日志行的 prepared 事务" */
#define RAFT_PREP_TRACK 8

/*
 * ★ P7-N114：批量复制凑够多数派之后，再给落在后面的成员留多久（ms）。
 * 各成员通常几十毫秒内都回齐，行为与原来"等齐全部"一样；某个成员盘忙、一批要收好几秒时，
 * 不再陪它等到超时 —— 提交先走，它交给后台追平通道。
 */
#define RAFT_STRAGGLER_GRACE_MS 1000

typedef struct RaftLogShmem
{
    slock_t      mutex;
    uint64       mutation_epoch; /* local log content/base changes, under mutex */
    int64        last_log_index;
    int64        commit_index;
    int64        last_applied;
    /*
     * 日志压缩基点：index <= base_index 的条目已被快照取代并从
     * partdist.raft_log 删除，环里也不再保证有。base_term 是 base_index
     * 那一条的 term —— prev 一致性检查与选举的"日志新旧"比较在压缩点上
     * 只能靠它（条目本身已经没有了）。0/0 表示从未压缩过。
     */
    int64        base_index;
    int64        base_term;
    int64        peer_next_index[RAFT_MAX_PEERS];
    int64        peer_match_index[RAFT_MAX_PEERS];
    TimestampTz  peer_durable_ack_at[RAFT_MAX_PEERS]; /* positive, term-fenced ACK only */
    int64        peer_durable_ack_term[RAFT_MAX_PEERS];
    TimestampTz  peer_last_ack[RAFT_MAX_PEERS];  /* 对端最近一次应答 AppendEntries RPC 的时刻
                                                 * （接受或拒绝都算"活着"；P7-W6 多数派存活
                                                 * 探测，见 pg_raft_group_quorum_alive）。0 = 从未 */
    TimestampTz  peer_last_fail[RAFT_MAX_PEERS]; /* 对端最近一次 RPC 失败（连不上/超时）的时刻。
                                                 * fail 晚于 ack ⇒ 判死，停机的 follower 一个
                                                 * 心跳周期内就能判出，不用等时间窗过期 */
    bool         repl_inited;
    int          apply_owner_pid;   /* 串行化 apply 的认领（0 = 无人持有），
                                     * 保证 N 先于 N+1 生效。
                                     *
                                     * ★ 为什么是 PID 而不是 bool（#39）：持有者
                                     * 可能死在三条路上，归还机制各不相同 ——
                                     *   ERROR   → PG_CATCH 归还（longjmp 可接）；
                                     *   FATAL   → proc_exit 跑 before_shmem_exit
                                     *             回调但**不走 PG_CATCH**，且
                                     *             postmaster 对 FATAL 退出不重置
                                     *             shmem —— bool 版在这里永久泄漏，
                                     *             该组 apply 从此停摆（实测：对端
                                     *             节点重置引发的 Connection reset
                                     *             FATAL 正是 h 轮回归全线卡死的根因）；
                                     *   kill -9 → postmaster 整体重置节点、重建
                                     *             shmem，天然清零，无需处理。
                                     * 回调只清 **owner == MyProcPid** 的认领，
                                     * 所以必须存 PID。**没有探活、没有抢占** ——
                                     * 抢占一个还活着的持有者会破坏单写者不变式
                                     * （上一次尝试因此回退）。*/

    /* Historical SQL counter names are retained for compatibility. A quorum
     * timeout now retains the appended suffix; these counters do not prove
     * that an entry was removed, nor that a replica is recoverable. */
    int64        ring_full_waits;   /* 因环满而阻塞等 apply 的次数 */
    int64        ring_full_drops;   /* 等到超时仍无空位、提案被丢弃的次数 */
    int64        quorum_drops;      /* 多数派不足导致条目被丢弃的次数 */
    int64        last_drop_plsn;    /* 最近一次被丢弃的数据条目的 partition_lsn */
    int          last_apply_fail;   /* data_entry_apply 最近一次返回 false 的原因，
                                     * 见 RAFT_APPLYFAIL_*。apply 推不动时这是唯一
                                     * 线索 —— 三条 false 分支从日志上完全看不出
                                     * 区别，而它们的处置完全不同。 */

    /*
     * ★ P7-N37（2026-09-20）：控制面 apply 抛错后的重试账本。
     *
     * 原语义是"控制面条目 apply 抛错 ⇒ 当作已应用、游标照推"——一次**瞬时**
     * 失败（锁超时、死锁、临时资源不足）就能让这个节点**永久**错过一条登记。
     * 实测：协调者 apply OP_PARTITION_PRIMARY 撞上一把行锁、300 ms 锁超时，
     * 这条"谁是主"就此丢失，它的路由从此指着旧主，直到该分片下一次切主。
     * （P7-N34 那条"回滚后由下一次 AE 重做"的注释，在老语义下其实并不成立。）
     *
     * 现在：同一条目失败始终保留游标重试，不以超时为跳过历史的依据。
     * 永久错误需要修复状态机或经过验证的恢复操作。计数放共享内存：每次 AE RPC 是**不同的
     * backend**，进程内静态变量每轮都归零，等于永不放弃。
     */
    int64        ctrl_fail_index;   /* 正在重试的控制面条目 index（0 = 无） */
    int          ctrl_fail_count;   /* 它连续失败了几次 */
    TimestampTz  ctrl_fail_since;   /* 第一次失败的时刻 */

    RaftLogEntry ring[RAFT_LOG_CAPACITY];
} RaftLogShmem;

/*
 * 一个 Raft 组的完整状态。members[] 存成员节点 id（空表示"全体 peers"，
 * 控制面即如此）；复制游标仍按全局 peer 槽位下标寻址，成员集只作过滤，
 * 这样 peer_next_index/peer_match_index 与 peers[] 天然对齐。
 */
typedef struct RaftGroupState
{
    volatile bool       in_use;        /* publish only after all slot locks/state are initialized */
    int64               group_id;
    uint64              slot_generation; /* local shared-memory lifetime, not Raft group generation */
    uint32              lifetime_pins;   /* backend holders; RaftGroups->mutex */
    bool                closing;         /* prevents new holders; existing holders may finish */
    bool                hs_loaded;      /* HardState 是否已从文件恢复进 shmem */
    bool                bootstrap_allowed; /* explicit create, never unknown RPC */
    bool                hs_failed;      /* sticky I/O/validation failure, protected by cons.mutex */
    bool                physical_conflict_pending; /* cons.mutex; transition lock serializes changes */
    bool                hs_disk_expected; /* following raw snapshot under group hardstate lock */
    size_t              hs_disk_len;
    unsigned char       hs_disk_raw[RAFT_HARDSTATE_RAW_MAX];
    bool                log_restored;   /* SQL 日志是否已灌回环（不能用 last_log_index>0 判） */
    /* Recovery evidence only. Neither field grants a vote: the live learner,
     * joint-quorum and local baseline/incarnation protocols remain fenced. */
    bool                membership_replayed;
    uint64              membership_replayed_epoch;
    RaftMembershipMachine recovered_membership;
    bool                report_pending; /* 数据组新任 leader 尚未向控制面登记（tick 里重试投递） */
    int64               last_data_plsn; /* 本组已成功 propose 的最大 partition_lsn（prepare 接线的增量下界；重启后从环回推，幂等兜底） */
    bool                replicate_in_progress; /* 本组的 prepare 复制正在进行（串行化，见 replicate_claim） */
    int                 replicate_pid;         /* 持有者 backend PID；持有者消失时由等待者回收 */
    TimestampTz         replicate_wait_seen;   /* P7-N99：最近一次有人在 replicate_claim 里排队的时刻（追平通道见到就让路） */
    int                 n_members;
    int                 members[RAFT_MAX_PEERS];

    /* Legacy single-set CONFIG bookkeeping, retained only for migration and
     * diagnosis. It is not joint consensus or sufficient voting evidence;
     * the membership-change capability remains disabled. */
    bool                config_from_log;    /* 成员集已由日志接管，partition_map 不再覆盖 */
    int64               pending_cfg_index;  /* 未提交的 CONFIG 条目 index；0 = 无 */
    int                 n_committed_members;
    int                 committed_members[RAFT_MAX_PEERS];
    /* Cache describes only a completely written and directory-synced file.
     * Access is serialized by the group-id hardstate LWLock. */
    bool                hs_saved_valid;
    int64               hs_saved_term;
    int                 hs_saved_vote;
    int64               hs_saved_commit;
    int64               hs_saved_applied;
    int64               hs_saved_base_index;
    int64               hs_saved_base_term;
    /*
     * P7-N41：raft_log.committed 已标到哪。原来每条心跳都跑一次
     * UPDATE ... WHERE committed=false（百组 × 每秒），绝大多数一行都不改。
     * 该列只是重启恢复 commit_index 的辅助（权威在 hardstate），按水位跳过即可；
     * 截断 / 删行时水位退回。
     */
    int64               sql_marked_upto;
    int64               projection_next; /* bounded cyclic journal -> SQL diagnostic reconciliation */
    /*
     * P7-N57（2026-10-04）：本节点**已知**没有该组的分片副本（拒收过数据条目，或当选后
     * 升主前置判了不可升主）。这种成员不主动竞选 —— 否则两个都没数据的成员之间互相投票、
     * 轮流当选再让位，唯一有数据的成员抽签式地才轮得到（演示二实测 105499 号组从任期 1
     * 漂到 23）。收到数据条目且本地已有分片时清掉。只在 tick 里读、在 RPC 后端里写，布尔量无需加锁。
     */
    bool                no_local_shard;
    /*
     * ★ P7-N46 根因（2026-10-04）：SQL 日志要从哪个 index 起按环重写（0 = 不需要）。
     * 写 raft_log 行的事务（AppendEntries RPC / 提案会话）后来回滚时，行随之撤销，
     * 环里的条目却还在 ⇒ SQL 日志出洞。回滚回调在这里记下最小受影响 index，
     * 下一个有 SPI 的落盘点（persist_log_entry_sql）按环把那一段补写回去。
     */
    int64               repersist_from;
    /*
     * ★ P7-N115（2026-10-21）：PREPARE 掉的事务里写过本组 raft_log 行的，记下事务号和 index 范围。
     * 事务一 PREPARE，上面那套回滚回调就管不着了：之后的 ROLLBACK PREPARED 在别的会话里执行，
     * 行随之撤销，环里的条目还在、谁也不知道 —— 重启后环按 SQL 日志重建，洞就固定下来
     * （lab 实测：两次 2PC 失败后主的 SQL 日志缺 13–19、23–28，新副本追到 12 就卡住）。
     * 追平通道每次先看一遍：事务提交了就清掉，回滚了就按环把那一段补写回去。受 log.mutex 保护。
     */
    TransactionId       prep_xid[RAFT_PREP_TRACK];
    int64               prep_lo[RAFT_PREP_TRACK];
    int64               prep_hi[RAFT_PREP_TRACK];
    int64               prep_ovf_lo;    /* 槽位记满时合并到这里（0 = 无）：等本机没有 prepared 事务了再补 */
    int64               prep_ovf_hi;
    /* ★ P7-N116：本组日志缺条、从其他成员也补不回来时，上一次告警的时刻（60 s 报一次） */
    TimestampTz         hole_warned_at;
    /*
     * ★ P7-N62（2026-10-04）：本组最近一次以 leader 身份跑 tick 的时刻（0 = 本次启动以来没当过）。
     * 供 partdist 的读闸门判"本机此刻（或刚刚）是不是该组 leader"：被断电后重新拉起的旧主
     * 本地还带着持久的"已升主"标记，路由若仍指着它，它会拿断电前的旧数据回答读。
     */
    TimestampTz         leader_seen_at;
    RaftConsensusShmem  cons;
    RaftLogShmem        log;
} RaftGroupState;

typedef struct RaftPeer
{
    int   node_id;
    char  host[256];
    int   port;
} RaftPeer;

typedef struct RaftGroupTable
{
    slock_t         mutex;              /* 仅保护注册表本身（in_use/group_id/members） */
    int             n_groups;
    int             max_groups;         /* T7.23：建表时的 pg_raft.max_groups，此后恒定 */
    /* All backends share the slot binding used by per-group ACK/progress
     * arrays. Slots are append-only for the lifetime of shared memory, even
     * when backends observe different committed address prefixes. This is
     * routing/cache state only and conveys no identity or voting authority. */
    int             address_count;
    RaftPeer        addresses[RAFT_MAX_PEERS];
    /*
     * ★ P7-N21（2026-09-19）：显式拆过的组的墓碑。hearsay（收到对端 RV/AE 时按对端通告
     * 自动建组）不许把墓碑里的组再建出来；显式 pg_raft_group_create 清墓碑。受 mutex 保护。
     */
    int64           tomb_gid[64];
    TimestampTz     tomb_at[64];
    int             tomb_next;
    RaftGroupState  groups[FLEXIBLE_ARRAY_MEMBER];
} RaftGroupTable;

/* 组上下文：把"选中的那一组"显式传递，避免任何隐式当前组全局量 */
typedef struct RaftGroupCtx
{
    int64               group_id;
    uint64              slot_generation;
    RaftGroupState     *g;
    RaftConsensusShmem *cons;
    RaftLogShmem       *log;
} RaftGroupCtx;

typedef struct RaftHardStateFile
{
    uint32 magic;
    uint32 version;
    int64  current_term;
    int32  voted_for;
    int64  commit_index;
    int64  last_applied;
    int64  base_index;      /* v3：日志压缩基点 = 快照 last_included_index */
    int64  base_term;       /* v3：该条目的 term = 快照 last_included_term */
} RaftHardStateFile;

/* Local historical participation hint, not a cluster identity certificate. */
typedef struct RaftSeenFile
{
    uint32 magic;
    uint32 version;
    uint64 system_identifier;
    int64  group_id;
    pg_crc32c checksum;
} RaftSeenFile;

/* Immutable provenance of the initial empty physical placement. RLI ACTIVE
 * is written only after this independently durable file and the empty
 * descriptor/hardstate are verified. This is not a later learner baseline
 * or a substitute for validating live ParWAL/RDL/apply progress. */
typedef struct RaftInitialBaselineFile
{
    uint32 magic;
    uint32 version;
    uint64 system_identifier;
    uint64 group_id;
    uint64 group_generation;
    uint64 local_incarnation;
    uint64 allocation_index;
    uint64 allocation_term;
    uint32 node_id;
    Oid local_oid;
    Oid relfilenode;
    unsigned char cluster_uuid[16];
    unsigned char allocation_request[16];
    unsigned char activation_request[16];
    pg_crc32c checksum;
} RaftInitialBaselineFile;

#define RAFT_INITIAL_BASELINE_MAGIC 0x52424931U

StaticAssertDecl(sizeof(RaftHardStateFile) <= RAFT_HARDSTATE_RAW_MAX,
                 "hardstate raw buffer must cover current file format");

bool  pg_raft_raft_enabled = false;
bool  pg_raft_dtx_2pc_enabled = true;
int   pg_raft_dtx_recover_interval_ms = 10000;
int   pg_raft_dtx_recover_timeout_ms  = 30000;
/* 升主前置：每 tick 最多推进多久 / 多久之后按可用性优先放行（见 data_group_promote_prepare） */
int   pg_raft_promote_catchup_slice_ms    = 2000;
int   pg_raft_promote_catchup_deadline_ms = 60000;
char *pg_raft_peers = NULL;
int   pg_raft_election_timeout_ms = 1500;
int   pg_raft_heartbeat_ms = 400;
int   pg_raft_propose_wait_ms = 10000;
int   pg_raft_catchup_interval_ms = 5000;
int   pg_raft_compact_threshold = 500;

static RaftGroupTable *RaftGroups = NULL;

static RaftPeer peers[RAFT_MAX_PEERS];
static int      n_peers = 0;
static bool     peers_parsed = false;
static char    *peers_parsed_src = NULL;   /* P7-N102：上次解析的 pg_raft.peers 原文（变了才重解析） */
static bool     groups_restored = false;
/* Backend-local immutable bootstrap view. peers is an address book, never
 * the control group's voting configuration. A changed/invalid certificate
 * fences this backend until restart; no caller guesses voters from peers. */
static int      control_genesis[RAFT_MAX_PEERS];
static int      control_genesis_count = 0;
static unsigned char control_cluster_uuid[16];
static bool     control_genesis_loaded = false;
static bool     control_genesis_failed = false;
static bool     control_rli_ready = false;
/* Backend-local permit for the narrow hardstate bootstrap window.  It is
 * set only after validating the common certificate and checking that a
 * reused genesis voter ID already has its original durable files. */
static bool     control_certificate_prechecked = false;
static RniGenesis control_node_genesis;
static RniNodeLedger *control_node_ledger = NULL; /* backend-local verified snapshot */
static unsigned char control_node_cert[RNI_CERT_MAX_BYTES];
static size_t control_node_cert_len = 0;
static RniNodeIdentity control_local_identity;
static int control_local_identity_state = 0;
/* Only the dedicated standalone API may submit a new control allocation. */
static bool     allocation_request_api_active = false;
static bool     node_identity_api_active = false;

PG_FUNCTION_INFO_V1(pg_raft_rpc);
PG_FUNCTION_INFO_V1(pg_raft_peer_hello);
PG_FUNCTION_INFO_V1(pg_raft_peer_hello_v2);
PG_FUNCTION_INFO_V1(pg_raft_node_identity_status);
PG_FUNCTION_INFO_V1(pg_raft_stage_node_identity);
PG_FUNCTION_INFO_V1(pg_raft_register_node_address);
PG_FUNCTION_INFO_V1(pg_raft_activate_node_identity);

static bool control_nonvoter_caught_up(RaftGroupCtx *ctx,
                                              const RniNodeEvent *event,
                                              int64 term, int identity_state, const char **why);
PG_FUNCTION_INFO_V1(pg_raft_verify_group_allocation);
PG_FUNCTION_INFO_V1(pg_raft_request_group_allocation);
PG_FUNCTION_INFO_V1(pg_raft_group_allocation_status);
PG_FUNCTION_INFO_V1(pg_raft_reconcile_group_allocations);
PG_FUNCTION_INFO_V1(pg_raft_restore_local_replicas);
PG_FUNCTION_INFO_V1(pg_raft_append_entries);
PG_FUNCTION_INFO_V1(pg_raft_apply_committed);
PG_FUNCTION_INFO_V1(pg_raft_group_create);
PG_FUNCTION_INFO_V1(pg_raft_group_bootstrap_allocated);
PG_FUNCTION_INFO_V1(pg_raft_group_drop);
PG_FUNCTION_INFO_V1(pg_raft_hardstate_purge);     /* P7-N110 */
PG_FUNCTION_INFO_V1(pg_raft_group_campaign);
PG_FUNCTION_INFO_V1(pg_raft_group_reset);
PG_FUNCTION_INFO_V1(pg_raft_group_status);
PG_FUNCTION_INFO_V1(pg_raft_membership_status);
PG_FUNCTION_INFO_V1(pg_raft_control_add_learner);
PG_FUNCTION_INFO_V1(pg_raft_control_promote_learner);
PG_FUNCTION_INFO_V1(pg_raft_control_remove_voter);
PG_FUNCTION_INFO_V1(pg_raft_control_finalize);
PG_FUNCTION_INFO_V1(pg_raft_control_term_barrier);
PG_FUNCTION_INFO_V1(pg_raft_control_membership_request_status);
PG_FUNCTION_INFO_V1(pg_raft_group_propose);
PG_FUNCTION_INFO_V1(pg_raft_data_propose);
PG_FUNCTION_INFO_V1(pg_raft_group_change_member);
PG_FUNCTION_INFO_V1(pg_raft_group_membership_change_supported);

static void restore_hard_state_if_needed(RaftGroupCtx *ctx);
static void restore_hard_state_under_lock(RaftGroupCtx *ctx);
static bool raft_journal_create_initial(RaftGroupCtx *ctx);
static bool raft_journal_prepare_staged_initial(RaftGroupCtx *ctx);
static void raft_hardstate_tmp_cleanup(void);       /* P7-N110 */
static bool persist_hard_state_unlocked(RaftGroupCtx *ctx);
static void current_last_log_info_locked(RaftGroupCtx *ctx, int64 *last_idx,
                                         int64 *last_term);
static bool candidate_log_is_up_to_date_locked(RaftGroupCtx *ctx,
                                               int64 cand_last_idx,
                                               int64 cand_last_term);
static void parse_peers(void);
static bool refresh_control_genesis(void);
static bool raft_peer_allowed(int claimed_sender);
static bool raft_group_ctx(int64 group_id, RaftGroupCtx *ctx);
static bool raft_group_ensure(int64 group_id, const int *members, int n_members,
                              RaftGroupCtx *ctx, bool hearsay);
static bool raft_group_ensure_under_hs_lock(int64 group_id, const int *members,
                                           int n_members, RaftGroupCtx *ctx,
                                           bool hearsay);
static bool data_group_local_active_files(int64 group_id);
static bool group_membership_known(RaftGroupCtx *ctx);
static bool group_resolve_membership(RaftGroupCtx *ctx);
static bool group_membership_machine_locked(RaftGroupCtx *ctx, RaftMembershipMachine *machine);
static bool raft_membership_protocol_active(int64 group_id);
static bool raft_membership_change_supported(int64 group_id);
static int64 compute_new_commit_index(RaftGroupCtx *ctx, int64 current_term);
static void replicate_group_upto(RaftGroupCtx *ctx, int64 cur_plsn, Oid partition_id);
static void restore_groups_if_needed(void);
static Oid data_bootstrap_preflight(int64 gid, uint64 generation, bool initial,
                                    int64 *allocation_index, int64 *allocation_term,
                                    unsigned char request_id[16], Oid *relfilenode);
static char *data_entry_fetch_hex(RaftGroupCtx *ctx, int64 partition_lsn);
static int64 group_local_partition(RaftGroupCtx *ctx);

/*
 * 「当前是否处于 SPI 可用的语境」。两处依赖它：
 *
 *  1. 数据组的 entry 携带真实 parwal 字节，取字节要走 SPI（partwal_read_record）；
 *  2. 环外条目回读 —— 环只有 RAFT_LOG_CAPACITY 条，更老的条目只能从
 *     partdist.raft_log 读回来（log_get_entry_ext）。
 *
 * BGW tick 里没有 SPI，两件都做不了：对数据组只发心跳，对落后超过环容量的
 * follower 只能空转。追平由 client backend 语境驱动 —— propose 路径，或
 * 后台追平通道 pg_raft_catchup()（TopologyMonitor 经 libpq 自连触发）。
 */
static bool raft_spi_ctx = false;

static bool raft_persist_spi_begin(bool *spi_owned);
static bool raft_config_persist(RaftGroupCtx *ctx, const char *payload);
static void group_apply_pending(RaftGroupCtx *ctx);
static bool dtx_dtxid_from_gid(const char *gid, int64 *dtxid);
static void dtx_ack_sweep(void);
static void dtx_forget_sweep(void);
static int  dtx_gc_dist_transaction(void);
static void raft_persist_spi_end(bool spi_owned);
static int64 entry_partition_lsn(const char *payload);
/* 批量 apply 随批携带的 DTX 登记项（§6.2/§9.7 逐条语义的保留通道） */
typedef struct DtxApplyItem
{
    int64 plsn;
    int   info;         /* 2=DECISION 5=FORGET */
} DtxApplyItem;
static bool  data_apply_advance(RaftGroupCtx *ctx, int64 plsn,
                                const DtxApplyItem *dtx_items, int ndtx);
static void  data_apply_dtx_one(RaftGroupCtx *ctx, int64 local_oid,
                                int64 plsn, int info);
static int entry_record_flags(const char *payload);
static int entry_record_info(const char *payload);
static void data_group_try_report(RaftGroupCtx *ctx);
static void replicate_claim(RaftGroupCtx *ctx);
static bool control_term_progress_locked(RaftGroupCtx *ctx, int64 term,
                                         int64 *committed, int64 *pending);
static int64 control_term_barrier(RaftGroupCtx *ctx, int64 term);
static bool replicate_try_claim(RaftGroupCtx *ctx);
static void replicate_release(RaftGroupCtx *ctx);
static bool replicate_has_waiter(RaftGroupCtx *ctx);
static bool catchup_batch_to_peer(RaftGroupCtx *ctx, int slot);
static void step_down_if_higher(RaftGroupCtx *ctx, int64 their_term);
static void control_maybe_compact(RaftGroupCtx *ctx);
static bool raft_journal_read(RaftGroupCtx *ctx, int64 index,
                              RaftLogEntry *out, char **hex_out);

/* ---- 共享内存 ---- */

Size
pg_raft_consensus_shmem_size(void)
{
    return MAXALIGN(offsetof(RaftGroupTable, groups) +
                    mul_size((Size) pg_raft_max_groups, sizeof(RaftGroupState)));
}

static void
raft_group_init_slot(RaftGroupState *g, int64 group_id,
                     const int *members, int n_members,
                     bool bootstrap_allowed)
{
    int i;
    uint64 next_generation = g->slot_generation + 1;

    Assert(!g->in_use && g->lifetime_pins == 0 && next_generation != 0);
    memset(g, 0, sizeof(*g));
    g->group_id = group_id;
    g->slot_generation = next_generation;
    g->hs_loaded = false;
    g->bootstrap_allowed = bootstrap_allowed;

    g->n_members = 0;
    if (members != NULL)
    {
        for (i = 0; i < n_members && g->n_members < RAFT_MAX_PEERS; i++)
            g->members[g->n_members++] = members[i];
    }

    SpinLockInit(&g->cons.mutex);
    g->cons.state = RAFT_FOLLOWER;
    g->cons.current_term = 0;
    g->cons.voted_for = 0;
    g->cons.leader_id = 0;
    g->cons.election_deadline = 0;

    SpinLockInit(&g->log.mutex);
    g->log.last_log_index = 0;
    g->log.commit_index = 0;
    g->log.last_applied = 0;
    g->log.repl_inited = false;
    g->log.apply_owner_pid = 0;
    g->log.ring_full_waits = 0;
    g->log.ring_full_drops = 0;
    g->log.quorum_drops = 0;
    g->log.last_drop_plsn = 0;
    g->log.last_apply_fail = RAFT_APPLYFAIL_NONE;
    g->log.ctrl_fail_index = 0;
    g->log.ctrl_fail_count = 0;
    g->log.ctrl_fail_since = 0;
    memset(g->log.peer_last_ack, 0, sizeof(g->log.peer_last_ack));
    memset(g->log.peer_last_fail, 0, sizeof(g->log.peer_last_fail));

    g->last_data_plsn = 0;
    g->replicate_in_progress = false;
    g->replicate_pid = 0;

    /* Publish only a fully initialized slot. Runtime readers acquire lifetime
     * pins under the table lock; retirement still requires the durable
     * authorization and closing/drain protocol before reuse is allowed. */
    pg_write_barrier();
    g->in_use = true;
}

void
pg_raft_consensus_shmem_init(void)
{
    bool found;

    RaftGroups = (RaftGroupTable *)
        ShmemInitStruct("pg_raft_groups", pg_raft_consensus_shmem_size(), &found);

    if (!found)
    {
        memset(RaftGroups, 0, pg_raft_consensus_shmem_size());
        SpinLockInit(&RaftGroups->mutex);
        RaftGroups->max_groups = pg_raft_max_groups;
        RaftGroups->n_groups = 0;
        /* 控制面组恒存在，且成员为全体 peers（members 留空表示全体） */
        raft_group_init_slot(&RaftGroups->groups[0], RAFT_CONTROL_GROUP,
                             NULL, 0, true);
        RaftGroups->n_groups = 1;
        raft_hardstate_tmp_cleanup();       /* P7-N110 */
    }
}

/* Only callback scans holding RaftGroups->mutex use this visibility test.
 * Runtime contexts must acquire a transaction/scope lifetime pin instead. */
static inline bool
raft_group_slot_visible(const RaftGroupState *g)
{
    bool visible = g->in_use;

    if (visible)
        pg_read_barrier();
    return visible;
}

/* Data contexts retain a backend pin through the entire top transaction.
 * This deliberately includes subtransaction abort: an outer operation can
 * still hold a context obtained before an inner SPI failure. COMMIT, ABORT
 * and PREPARE release pins after transaction callbacks/locks; prepared
 * business state has separate retirement checks and is not a live pointer.
 * Background consensus scopes have no SQL transaction and release their
 * pins in PG_FINALLY. No memory allocation, I/O or waiting occurs under the
 * table spinlock. Control slot 0 is permanent and cannot be retired. */
#define RAFT_PIN_TRANSACTION 1U
#define RAFT_PIN_SCOPE       2U
typedef struct RaftLocalPin
{
    uint64 generation;
    unsigned flags;
} RaftLocalPin;
static RaftLocalPin *raft_local_pins;
static unsigned raft_pin_scope_depth;

static void
raft_pins_release(unsigned flags)
{
    int i;

    if (raft_local_pins == NULL || RaftGroups == NULL)
        return;
    HOLD_INTERRUPTS();
    SpinLockAcquire(&RaftGroups->mutex);
    for (i = 0; i < RAFT_MAX_GROUPS; i++)
    {
        RaftLocalPin *pin = &raft_local_pins[i];
        RaftGroupState *g = &RaftGroups->groups[i];
        if (!(pin->flags & flags))
            continue;
        pin->flags &= ~flags;
        if (pin->flags == 0)
        {
            /* Never decrement a newer incarnation even after a programming
             * error. Production reuse must wait for all holders to drain. */
            Assert(g->in_use && g->slot_generation == pin->generation &&
                   g->lifetime_pins > 0);
            if (g->in_use && g->slot_generation == pin->generation &&
                g->lifetime_pins > 0)
                g->lifetime_pins--;
            pin->generation = 0;
        }
    }
    SpinLockRelease(&RaftGroups->mutex);
    RESUME_INTERRUPTS();
}

static void
raft_pins_resource_release(ResourceReleasePhase phase, bool isCommit,
                            bool isTopLevel, void *arg)
{
    if (phase == RESOURCE_RELEASE_AFTER_LOCKS && isTopLevel)
        raft_pins_release(RAFT_PIN_TRANSACTION);
}

static void
raft_pins_backend_exit(int code, Datum arg)
{
    raft_pins_release(RAFT_PIN_TRANSACTION | RAFT_PIN_SCOPE);
}

static void
raft_pins_prepare(void)
{
    if (raft_local_pins == NULL)
    {
        RaftLocalPin *pins = MemoryContextAllocZero(TopMemoryContext,
                                sizeof(RaftLocalPin) * RAFT_MAX_GROUPS);
        /* Register before any pin can exist. ERROR here cannot leak shared
         * holders; duplicate empty cleanup registrations are harmless. */
        before_shmem_exit(raft_pins_backend_exit, (Datum) 0);
        RegisterResourceReleaseCallback(raft_pins_resource_release, NULL);
        raft_local_pins = pins;
    }
}

static void
raft_pins_scope_begin(void)
{
    raft_pins_prepare();
    if (raft_pin_scope_depth == UINT_MAX)
        elog(ERROR, "pg_raft: group lifetime scope nesting exhausted");
    raft_pin_scope_depth++;
}

static void
raft_pins_scope_end(void)
{
    Assert(raft_pin_scope_depth > 0);
    if (--raft_pin_scope_depth == 0)
        raft_pins_release(RAFT_PIN_SCOPE);
}

/* Called with the table lock and interrupts held, after pins_prepare. */
static bool
raft_group_ctx_locked(int slot, RaftGroupCtx *ctx)
{
    RaftGroupState *g = &RaftGroups->groups[slot];
    RaftLocalPin *pin = &raft_local_pins[slot];
    unsigned flag;

    if (!g->in_use)
        return false;
    if (g->group_id != RAFT_CONTROL_GROUP)
    {
        flag = TopTransactionResourceOwner != NULL ? RAFT_PIN_TRANSACTION :
               raft_pin_scope_depth != 0 ? RAFT_PIN_SCOPE : 0;
        if (flag == 0 || (g->closing && pin->flags == 0) ||
            (pin->flags && pin->generation != g->slot_generation))
            return false;
        if (pin->flags == 0)
        {
            if (g->lifetime_pins == UINT32_MAX)
                return false;
            g->lifetime_pins++;
            pin->generation = g->slot_generation;
        }
        pin->flags |= flag;
    }
    ctx->group_id = g->group_id;
    ctx->slot_generation = g->slot_generation;
    ctx->g = g;
    ctx->cons = &g->cons;
    ctx->log = &g->log;
    return true;
}

static bool
raft_group_ctx_slot(int slot, RaftGroupCtx *ctx)
{
    bool found;
    if (RaftGroups == NULL || slot < 0 || slot >= RAFT_MAX_GROUPS)
        return false;
    raft_pins_prepare();
    HOLD_INTERRUPTS();
    SpinLockAcquire(&RaftGroups->mutex);
    found = raft_group_ctx_locked(slot, ctx);
    SpinLockRelease(&RaftGroups->mutex);
    RESUME_INTERRUPTS();
    return found;
}

/* Read-only diagnostics do not themselves take a lifetime pin. They cannot
 * authorize retirement or prove a replica's durable recovery state. */
PG_FUNCTION_INFO_V1(pg_raft_group_lifetime_status);
Datum
pg_raft_group_lifetime_status(PG_FUNCTION_ARGS)
{
    int64 gid = PG_GETARG_INT64(0);
    uint64 generation = 0;
    uint32 holders = 0;
    unsigned local_flags = 0;
    bool closing = false, found = false;
    int i;
    char *result;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("pg_raft: superuser required")));
    if (RaftGroups != NULL)
    {
        SpinLockAcquire(&RaftGroups->mutex);
        for (i = 0; i < RAFT_MAX_GROUPS; i++)
        {
            RaftGroupState *g = &RaftGroups->groups[i];
            if (g->in_use && g->group_id == gid)
            {
                generation = g->slot_generation;
                holders = g->lifetime_pins;
                closing = g->closing;
                found = true;
                if (raft_local_pins != NULL &&
                    raft_local_pins[i].generation == generation)
                    local_flags = raft_local_pins[i].flags;
                break;
            }
        }
        SpinLockRelease(&RaftGroups->mutex);
    }
    result = psprintf("{\"group_id\":%lld,\"present\":%s,\"slot_generation\":%llu,"
                      "\"holders\":%u,\"closing\":%s,\"local_transaction_pin\":%s,"
                      "\"local_scope_pin\":%s,\"retirement_supported\":false}",
                      (long long) gid, found ? "true" : "false",
                      (unsigned long long) generation, holders,
                      closing ? "true" : "false",
                      (local_flags & RAFT_PIN_TRANSACTION) ? "true" : "false",
                      (local_flags & RAFT_PIN_SCOPE) ? "true" : "false");
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(result)));
}

/* Lookup and pin are one indivisible table operation. */
static bool
raft_group_ctx(int64 group_id, RaftGroupCtx *ctx)
{
    int i;
    bool found = false;

    if (RaftGroups == NULL)
        return false;

    raft_pins_prepare();
    HOLD_INTERRUPTS();
    SpinLockAcquire(&RaftGroups->mutex);
    for (i = 0; i < RAFT_MAX_GROUPS; i++)
    {
        RaftGroupState *g = &RaftGroups->groups[i];

        if (g->in_use && g->group_id == group_id)
        {
            found = raft_group_ctx_locked(i, ctx);
            break;
        }
    }
    SpinLockRelease(&RaftGroups->mutex);
    RESUME_INTERRUPTS();
    return found;
}

/*
 * 取得组；不存在则创建。Follower 从 leader 的 RPC 里第一次听说某个数据组时，
 * 也走这里自动建组。
 */
/* P7-N21：拆组墓碑（见 raft_group_ensure） */
static void
raft_tombstone_add(int64 group_id)
{
    if (RaftGroups == NULL || group_id == RAFT_CONTROL_GROUP)
        return;
    SpinLockAcquire(&RaftGroups->mutex);
    RaftGroups->tomb_gid[RaftGroups->tomb_next] = group_id;
    RaftGroups->tomb_at[RaftGroups->tomb_next] = GetCurrentTimestamp();
    RaftGroups->tomb_next = (RaftGroups->tomb_next + 1) % lengthof(RaftGroups->tomb_gid);
    SpinLockRelease(&RaftGroups->mutex);
}

static void
raft_tombstone_clear(int64 group_id)
{
    int i;

    if (RaftGroups == NULL)
        return;
    SpinLockAcquire(&RaftGroups->mutex);
    for (i = 0; i < lengthof(RaftGroups->tomb_gid); i++)
        if (RaftGroups->tomb_gid[i] == group_id)
            RaftGroups->tomb_gid[i] = 0;
    SpinLockRelease(&RaftGroups->mutex);
}

/* The mapping follows the persistent file's group id, never the recyclable
 * shared-memory slot.  Obtain it before RaftGroups->mutex, cons.mutex or
 * log.mutex; never wait for an LWLock while holding any of those spinlocks. */
static LWLock *
raft_hardstate_lock(int64 group_id)
{
    uint64 slot = (uint64) group_id % PG_RAFT_HARDSTATE_LOCK_PARTITIONS;

    return &GetNamedLWLockTranche("pg_raft_hardstate")[slot].lock;
}

static bool
raft_hardstate_healthy(RaftGroupCtx *ctx)
{
    bool healthy;

    SpinLockAcquire(&ctx->cons->mutex);
    healthy = !ctx->g->hs_failed;
    SpinLockRelease(&ctx->cons->mutex);
    return healthy;
}

/* The caller must hold the group's transition lock. Set before creating a
 * staged physical-conflict intent; clear only after verified durable resolve.
 * Unlike hs_failed, this deliberately allows AppendEntries reconciliation. */
static void
raft_physical_conflict_set(RaftGroupCtx *ctx, bool pending)
{
    SpinLockAcquire(&ctx->cons->mutex);
    ctx->g->physical_conflict_pending = pending;
    if (pending)
    {
        ctx->cons->state = RAFT_FOLLOWER;
        ctx->cons->leader_id = 0;
        ctx->cons->campaign_pending = false;
    }
    SpinLockRelease(&ctx->cons->mutex);
}

static bool
raft_admission_healthy(RaftGroupCtx *ctx)
{
    bool healthy;

    SpinLockAcquire(&ctx->cons->mutex);
    healthy = !ctx->g->hs_failed && !ctx->g->physical_conflict_pending;
    SpinLockRelease(&ctx->cons->mutex);
    return healthy;
}

/* Cannot ERROR here: callers include commit/abort callbacks.  Keep the error
 * sticky for this slot and prevent subsequent use of its leader identity. */
static void
raft_hardstate_fail(RaftGroupCtx *ctx)
{
    SpinLockAcquire(&ctx->cons->mutex);
    ctx->g->hs_failed = true;
    ctx->g->hs_saved_valid = false;
    ctx->cons->state = RAFT_FOLLOWER;
    ctx->cons->leader_id = 0;
    ctx->cons->campaign_pending = false;
    SpinLockRelease(&ctx->cons->mutex);
}

/* Caller holds RaftGroups->mutex. Existing voters may be repeated in another
 * order, but a different or unknown set must not be filled from an explicit
 * registration. A genuinely new slot is initialized separately. */
static bool
raft_group_accept_members_locked(RaftGroupState *g, const int *members, int n_members)
{
    int i, j;

    if (members == NULL || n_members <= 0)
        return true;
    if (n_members > RAFT_MAX_PEERS || g->n_members < 0 || g->n_members > RAFT_MAX_PEERS)
        return false;
    for (i = 0; i < n_members; i++)
        for (j = 0; j < i; j++)
            if (members[i] == members[j])
                return false;
    /* An existing slot with unknown members may already have accepted votes
     * or log entries. Even a currently empty slot has not been proved new or
     * free of older durable state; do not infer voters from this argument. */
    if (g->n_members == 0)
        return false;
    if (g->n_members != n_members)
        return false;
    for (i = 0; i < n_members; i++)
    {
        bool found = false;
        for (j = 0; j < g->n_members; j++)
            if (members[i] == g->members[j])
                found = true;
        if (!found)
            return false;
    }
    return true;
}

static bool
raft_group_ensure(int64 group_id, const int *members, int n_members,
                  RaftGroupCtx *ctx, bool hearsay)
{
    LWLock *lock = raft_hardstate_lock(group_id);
    bool result = false;

    LWLockAcquire(lock, LW_EXCLUSIVE);
    PG_TRY();
    {
        result = raft_group_ensure_under_hs_lock(group_id, members, n_members,
                                                 ctx, hearsay);
    }
    PG_FINALLY();
    {
        LWLockRelease(lock);
    }
    PG_END_TRY();
    return result;
}

static bool
raft_group_ensure_under_hs_lock(int64 group_id, const int *members,
                                int n_members, RaftGroupCtx *ctx, bool hearsay)
{
    int i;

    if (RaftGroups == NULL)
        return false;

    if (raft_group_ctx(group_id, ctx))
    {
        /* Already known: do not replace an established voter set. */
        if (members != NULL && n_members > 0)
        {
            bool accepted;

            SpinLockAcquire(&RaftGroups->mutex);
            accepted = ctx->g->in_use && ctx->g->group_id == group_id &&
                       raft_group_accept_members_locked(ctx->g, members, n_members);
            SpinLockRelease(&RaftGroups->mutex);
            if (!accepted)
                ereport(ERROR,
                        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                         errmsg("pg_raft: cannot replace members of existing group %lld", (long long) group_id),
                         errhint("Only an identical voter set can be re-registered; membership changes are currently disabled.")));
        }
        return true;
    }

    /*
     * ★ P7-N21（2026-09-19）：刚被显式拆掉的组，不许 hearsay 再建出来。
     *
     * 拆组是节点本地动作，在途的 RV/AE 会在已拆的节点上把组按通告**再建一个空壳**：
     * 日志为空、last_data_plsn = 0。实测（09-18 15:16）清场时 102756/102757 在三台上被
     * 这样复活，:5434 当上这个"僵尸组"的 leader；同一时刻它正在 DROP 该组分片表的壳，
     * 提交路径上的 DROP 通知要经该组复制 ⇒ replicate_group_upto 从 plsn 1 起把整条
     * 分区流历史（800 条）逐条重提，领导权还在三台间来回抖，一条 DROP 卡了 13 分钟
     * （更早一次 fm_* 表几千条历史，卡 56 分钟）—— 这就是 P7-N21。
     * 显式建组（pg_raft_group_create）清墓碑，合法重建不受影响；墓碑 10 分钟后失效。
     */
    if (hearsay)
    {
        bool tomb = false;

        /* An RPC arriving between durable STAGING and final activation must
         * not publish a half-created slot or turn an interrupted bootstrap
         * into a generic hardstate recreation. Network traffic never creates
         * a local data replica. */
        if (group_id > RAFT_CONTROL_GROUP &&
            !data_group_local_active_files(group_id))
            return false;

        /* Network traffic cannot establish a never-seen local group. Check
         * history before allocating a slot, so early RPCs cannot poison a
         * future explicit bootstrap with a half-created unknown shell. */
        if (!pg_raft_history_check(group_id, false, true))
            return false;

        SpinLockAcquire(&RaftGroups->mutex);
        for (i = 0; i < lengthof(RaftGroups->tomb_gid); i++)
            if (RaftGroups->tomb_gid[i] == group_id &&
                !TimestampDifferenceExceeds(RaftGroups->tomb_at[i],
                                            GetCurrentTimestamp(), 600 * 1000))
            {
                tomb = true;
                break;
            }
        SpinLockRelease(&RaftGroups->mutex);
        if (tomb)
            return false;
    }
    else
        raft_tombstone_clear(group_id);

    SpinLockAcquire(&RaftGroups->mutex);

    /*
     * ★ P7-N36（2026-09-20）：**在锁内复查一次**。
     *
     * 上面那次"组在不在"的检查（raft_group_ctx）是**不持锁**的，而分配空槽在锁内 ——
     * 两个后端同时为同一个 group_id 走到这里，就会各插一个槽位。节点重启时最容易撞上：
     * 每个后端都会 restore_groups_if_needed()（groups_restored 是**每后端**静态量），
     * 同时对端的 AE/RV 又按 hearsay 建组。实测 w2 重启后同一毫秒里两个后端各建了一次
     * 组 102895（槽位 2 与槽位 4）。
     *
     * 后果不是"多占一个槽位"这么轻：多出来的那个槽是**独立的状态机**，它自己的选举
     * 计时器一到就发起竞选、抬高任期，把该组真正的 leader 一次次逼下台（实测一个组的
     * 任期被抬到 12，写入反复撞"本节点不是该分区组的 leader"）。
     */
    for (i = 0; i < RAFT_MAX_GROUPS; i++)
    {
        if (RaftGroups->groups[i].in_use &&
            RaftGroups->groups[i].group_id == group_id)
        {
            bool accepted = raft_group_accept_members_locked(&RaftGroups->groups[i], members, n_members);

            SpinLockRelease(&RaftGroups->mutex);
            if (!accepted)
                ereport(ERROR,
                        (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                         errmsg("pg_raft: cannot replace members of existing group %lld", (long long) group_id),
                         errhint("Only an identical voter set can be re-registered; membership changes are currently disabled.")));
            return raft_group_ctx(group_id, ctx);    /* 别人刚建好，用它那个 */
        }
    }

    for (i = 0; i < RAFT_MAX_GROUPS; i++)
    {
        if (!RaftGroups->groups[i].in_use &&
            RaftGroups->groups[i].lifetime_pins == 0 &&
            RaftGroups->groups[i].slot_generation != UINT64_MAX)
        {
            raft_group_init_slot(&RaftGroups->groups[i], group_id,
                                 members, n_members, !hearsay);
            RaftGroups->n_groups++;
            SpinLockRelease(&RaftGroups->mutex);
            elog(LOG, "pg_raft: 创建 Raft 组 %lld（槽位 %d）",
                 (long long) group_id, i);
            return raft_group_ctx(group_id, ctx);
        }
    }
    SpinLockRelease(&RaftGroups->mutex);

    elog(WARNING, "pg_raft: Raft 组数量已达上限 %d，无法创建组 %lld",
         RAFT_MAX_GROUPS, (long long) group_id);
    return false;
}

/* 控制面组的便捷入口：所有旧的单例 API 都落到它 */
static bool
raft_control_ctx(RaftGroupCtx *ctx)
{
    return raft_group_ctx(RAFT_CONTROL_GROUP, ctx);
}

/*
 * 从控制面下发的 partition_map 导出某数据组的成员集（DTX_2PC_DESIGN.md §9.2）。
 *
 * partition_map 由 group 0 的 apply 在**每个节点**各写一份（计划文档 §13），
 * 所以这是本地可读、无需新增 RPC 的权威来源 —— 正是"成员集必须来自控制面下发，
 * 不能从收到的报文里推断"的落地形态。
 *
 * 成员集 = {primary_node} ∪ secondary_nodes，剔除协调节点（master 不作数据副本）。
 * 返回成员数；0 表示导不出来（该分区尚未登记，例如全新组的首次选举之前——
 * 那种情况必须由 pg_raft_group_create(gid, members) 显式给出）。
 *
 * 需要 SPI，只能在 SQL/客户端 backend 路径调用，**不能在 BGW tick 里调**。
 */
static int
group_members_from_partition_map(int64 group_id, int *members)
{
    StringInfoData sql;
    bool  spi_owned;
    bool  isnull;
    int   n = 0;

    if (group_id == RAFT_CONTROL_GROUP || group_id <= 0)
        return 0;
    if (!raft_persist_spi_begin(&spi_owned))
        return 0;

    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT primary_node, "
                     "       COALESCE(array_to_string(secondary_nodes, ','), '') "
                     "  FROM partdist.partition_map WHERE partition_id = %llu::oid",
                     (unsigned long long) group_id);

    if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
    {
        Datum d;
        int   primary_node = 0;
        char *sec = NULL;

        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        if (!isnull)
            primary_node = DatumGetInt32(d);
        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull);
        if (!isnull)
            sec = TextDatumGetCString(d);

        if (primary_node > 0 && primary_node != pg_raft_coordinator_node_id)
            members[n++] = primary_node;

        if (sec != NULL && sec[0] != '\0')
        {
            char *tok, *saveptr = NULL;

            for (tok = strtok_r(sec, ",", &saveptr);
                 tok != NULL && n < RAFT_MAX_PEERS;
                 tok = strtok_r(NULL, ",", &saveptr))
            {
                int id = atoi(tok);
                int j;

                if (id <= 0 || id == pg_raft_coordinator_node_id)
                    continue;
                for (j = 0; j < n; j++)
                    if (members[j] == id)
                        break;
                if (j == n)
                    members[n++] = id;
            }
        }
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);
    return n;
}

/* Until durable data-group configuration recovery exists, only the
 * control group's immutable bootstrap voter set can be resolved. */
static bool
group_resolve_membership(RaftGroupCtx *ctx)
{
    /* partition_map is a transactional projection, not durable evidence of a
     * data-group voter set. Only the immutable control genesis is known until
     * committed configuration recovery is implemented. */
    return ctx->group_id == RAFT_CONTROL_GROUP && group_membership_known(ctx);
}

/*
 * ★ 成员集语义（2026-08-03 修，DTX_2PC_DESIGN.md §9.2）
 *
 * 旧语义把 `n_members == 0` 重载为"全体节点"。这对**控制面组**成立（组 0 的
 * 成员本来就是全部节点），对**数据组永远不成立**——一个分片的副本集必然是全体
 * 节点的真子集。实测后果（9 节点环境，以 SQL 默认的 NULL 成员集建组）：
 *   · cluster_size 算成 9、多数派算成 5，而只有 3 个节点持有该分片的数据；
 *   · 该组向**全集群**广播 RequestVote/AppendEntries，非副本节点收到后
 *     照样 hearsay 自动建组（同样是空成员集）并参与投票；
 *   · 实测真正持有数据的 worker 反而掉成 term=0 的 follower，分片彻底不可用，
 *     且非副本节点可以赢得它根本没有数据的分片的领导权。
 *   · 更本质的危险：同一个组在不同节点上有两套不相交的多数派定义
 *     （3 副本算 2/3，hearsay 节点算 5/9），Leader Completeness 失去交集保证。
 *
 * 当前语义：数据组的 `n_members == 0` 表示**成员集未知**，而不是"全体"；
 * 未知组不能选举、投票或确认复制。控制组仅从受信任的 genesis manifest 加载
 * 初始投票集合，不能把本地 peers 地址簿当作 voters。
 * partition_map 与 raft_group 是事务性投影，尚未证明与配置日志、快照和投票
 * 历史原子一致，当前一律不能授予数据组投票权限。数据组恢复和创建保持禁用，
 * 等待持久配置及本地 incarnation 的完整恢复协议。
 */
static bool
group_membership_known(RaftGroupCtx *ctx)
{
    if (ctx->group_id == RAFT_CONTROL_GROUP)
        return control_genesis_loaded && !control_genesis_failed &&
               control_rli_ready && control_genesis_count > 0 && !ctx->g->config_from_log;
    /* Legacy SQL membership is only a projection; durable configuration
     * provenance and local-incarnation fencing have not been integrated. */
    return false;
}

/* 该节点是否为已证明配置中的投票成员。 */
static bool
group_has_member(RaftGroupCtx *ctx, int node_id)
{
    int i;
    RniNodeIdentity identity;

    if (!control_rli_ready || control_node_ledger == NULL || node_id <= 0 ||
        node_id >= PG_UINT16_MAX ||
        rni_ledger_lookup(control_node_ledger, (uint32) node_id, &identity) != RNI_ACTIVE ||
        (node_id == pg_raft_node_id && control_local_identity_state != RNI_ACTIVE))
        return false;

    if (raft_membership_protocol_active(ctx->group_id))
    {
        RaftMembershipMachine machine;
        bool known, voter;

        SpinLockAcquire(&ctx->log->mutex);
        known = group_membership_machine_locked(ctx, &machine);
        voter = known && raft_membership_is_voter(&machine.effective, (uint32) node_id) == 1;
        SpinLockRelease(&ctx->log->mutex);
        return voter;
    }
    if (ctx->group_id == RAFT_CONTROL_GROUP)
    {
        if (!group_membership_known(ctx))
            return false;
        for (i = 0; i < control_genesis_count; i++)
            if (control_genesis[i] == node_id)
                return true;
        return false;
    }
    if (!group_membership_known(ctx) || ctx->g->n_members <= 0)
        return false;
    for (i = 0; i < ctx->g->n_members; i++)
        if (ctx->g->members[i] == node_id)
            return true;
    return false;
}

/* Reject votes if either voter or candidate is not in the known set. An
 * unknown configuration can never prove eligibility. A nonempty set loaded
 * from legacy partition_map still lacks durable configuration provenance and
 * is NOT proof of safe membership reconfiguration. */
static bool
known_voters_allow_request(RaftGroupCtx *ctx, int candidate_id)
{
    bool live;

    SpinLockAcquire(&RaftGroups->mutex);
    live = ctx->g->in_use && ctx->g->group_id == ctx->group_id;
    SpinLockRelease(&RaftGroups->mutex);
    if (live && raft_membership_protocol_active(ctx->group_id))
    {
        RniNodeIdentity identity;
        RaftMembershipMachine machine;
        bool allowed;

        if (control_node_ledger == NULL || control_local_identity_state != RNI_ACTIVE ||
            rni_ledger_lookup(control_node_ledger, candidate_id, &identity) != RNI_ACTIVE)
            return false;
        SpinLockAcquire(&ctx->log->mutex);
        allowed = group_membership_machine_locked(ctx, &machine) &&
                  raft_membership_is_voter(&machine.effective, (uint32) pg_raft_node_id) == 1 &&
                  raft_membership_is_voter(&machine.effective, (uint32) candidate_id) == 1;
        SpinLockRelease(&ctx->log->mutex);
        return allowed;
    }
    return live && group_membership_known(ctx) &&
           group_has_member(ctx, pg_raft_node_id) && group_has_member(ctx, candidate_id);
}

/* A known learner may receive replication without voting, but only a leader
 * in the receiver's known voters may advance term or append. Unknown group
 * membership cannot authorize an ACK. Legacy partition_map derivation is not
 * a proof of durable membership, and dynamic changes remain disabled. */
static bool
known_voters_allow_leader(RaftGroupCtx *ctx, int leader_id)
{
    bool live;
    SpinLockAcquire(&RaftGroups->mutex);
    live = ctx->g->in_use && ctx->g->group_id == ctx->group_id;
    SpinLockRelease(&RaftGroups->mutex);
    return live && group_membership_known(ctx) && group_has_member(ctx,leader_id);
}

/* FINAL takes effect on append, so the former leader is already absent from
 * effective voters when its ACK gets lost. Permit only same-term replay of
 * that exact pending FINAL / its commit heartbeat. This grants no right to
 * append later commands, raise the term, or obtain a vote. The caller holds
 * the group transition lock through this check and durable prefix handling. */
static bool
control_outgoing_append_allowed(RaftGroupCtx *ctx, int leader_id, int64 term,
                                int64 prev_index, int64 prev_term, int64 commit,
                                int64 entry_index, int64 entry_term,
                                const char *op, const char *payload,
                                const char *data_hex)
{
    RaftMembershipMachine machine;
    RniNodeIdentity identity;
    int64 current_term;
    bool live, known;

    if (ctx->group_id != RAFT_CONTROL_GROUP || !raft_membership_protocol_active(0) ||
        leader_id <= 0 || leader_id >= PG_UINT16_MAX || term <= 0 ||
        prev_index < 0 || prev_term < 0 || commit < 0 || entry_index < 0 ||
        entry_term < 0 || data_hex != NULL ||
        (entry_index == 0 ? (op != NULL || payload != NULL) :
                           (op == NULL || strcmp(op, "OP_CONFIG") != 0)) ||
        control_node_ledger == NULL ||
        rni_ledger_lookup(control_node_ledger, leader_id, &identity) != RNI_ACTIVE)
        return false;
    SpinLockAcquire(&RaftGroups->mutex);
    live = ctx->g->in_use && ctx->g->group_id == ctx->group_id;
    SpinLockRelease(&RaftGroups->mutex);
    if (!live)
        return false;
    SpinLockAcquire(&ctx->cons->mutex);
    current_term = ctx->cons->current_term;
    SpinLockRelease(&ctx->cons->mutex);
    SpinLockAcquire(&ctx->log->mutex);
    known = group_membership_machine_locked(ctx, &machine);
    SpinLockRelease(&ctx->log->mutex);
    return known && current_term > 0 &&
           raft_control_outgoing_append_allowed(&machine, leader_id, current_term,
                                                 term, prev_index, prev_term,
                                                 commit, entry_index, entry_term,
                                                 payload) == 1;
}

/* 本组的集群规模（用于多数派计算）；数据组成员集未知时返回 0 */
static int
group_cluster_size(RaftGroupCtx *ctx)
{
    if (raft_membership_protocol_active(ctx->group_id))
    {
        RaftMembershipMachine machine;
        int count = 0, i;

        SpinLockAcquire(&ctx->log->mutex);
        if (group_membership_machine_locked(ctx, &machine))
        {
            count = machine.effective.old_count;
            for (i = 0; i < machine.effective.new_count; i++)
            {
                int j;
                bool found = false;

                for (j = 0; j < machine.effective.old_count; j++)
                    if (machine.effective.new_voters[i] == machine.effective.old_voters[j])
                        found = true;
                if (!found)
                    count++;
            }
        }
        SpinLockRelease(&ctx->log->mutex);
        return count; /* display only; joint quorum is not a scalar majority */
    }
    if (ctx->group_id == RAFT_CONTROL_GROUP)
        return group_membership_known(ctx) ? control_genesis_count : 0;
    if (group_membership_known(ctx) && ctx->g->n_members > 0)
        return ctx->g->n_members;
    return 0;                   /* 成员集未知：规模无从谈起 */
}

static int
cluster_majority(RaftGroupCtx *ctx)
{
    int size = group_cluster_size(ctx);

    /*
     * 规模未知时返回一个**不可能达到**的票数（ack 数上限是 n_peers <=
     * RAFT_MAX_PEERS）。调用方本应在更早的门禁处就已返回，这里是兜底：
     * 万一有路径漏网，也必须 fail-closed（永远提交不了），
     * 绝不能退化成 0/2+1 = 1 而"一票自行提交"。
     */
    if (size <= 0)
        return RAFT_MAX_PEERS + 1;
    return size / 2 + 1;
}

/* ---- 日志辅助 ---- */

static RaftLogEntry *log_slot(RaftGroupCtx *ctx, int64 index);


/* ---- P2：数据组条目（parwal 记录）---- */

/*
 * 数据组的 Raft entry 是一条**描述符**（小 JSON，塞得进 RAFT_PAYLOAD_MAX），
 * 真实 WAL 字节随同一次 AppendEntries 以 bytea 参数下发：
 *
 *   {"partition_lsn":N,"orig_lsn":"X/Y","rmid":R,"info":I,
 *    "flags":F,"gxid":G,"nbytes":B}
 *
 * 这样既复用了全部既有 Raft 机制（ring / prev_log 一致性检查 / 多数派提交 /
 * raft_log 持久化），又不必把任意长的字节流塞进 768 字节的 payload。
 * follower 必须**先把字节落盘 fsync 再 ack**，故"多数派提交"即"多数派已持久化"。
 */
#define RAFT_OP_PARWAL "OP_PARWAL"

/* T7.20（P7-R1）：成员变更条目。payload = {"members":[a,b,c]} */
#define RAFT_OP_CONFIG "OP_CONFIG"

/* The control log now always reconstructs and maintains its configuration
 * machine. Management availability must not choose recovery/consensus rules:
 * closing an administrative feature cannot restore obsolete genesis voters.
 * Data groups still need physical baseline and incarnation admission. */
static bool
raft_membership_protocol_active(int64 group_id)
{
    return group_id == RAFT_CONTROL_GROUP;
}

/* Public mutation remains closed until the runtime transition and recovery
 * protocol is verified. This switch must never select how logs are replayed. */
static bool
raft_membership_change_supported(int64 group_id)
{
    (void) group_id;
    return false;
}

/*
 * 从 CONFIG 载荷里解出成员列表。
 *
 * 只扫**第一个 `[` 与其后第一个 `]` 之间**的整数。这么写是有意的：载荷是本模块
 * 自己生成的、形如 `{"members":[2,3,4]}`，而它会经 `partdist.raft_log.payload`
 * （jsonb）往返一次被规范化（键序、空格都可能变），按文本比对或按固定偏移取值
 * 都不可靠 —— 只认括号里的数字，两种形态都能吃下。
 * 反过来这也是一条约束：**CONFIG 载荷里不许再出现第二个数组或别的数字字段**。
 */
static int
raft_config_parse(const char *payload, int *out)
{
    const char *p = payload;
    int         n = 0;

    if (payload == NULL)
        return 0;
    while (*p && *p != '[')
        p++;
    if (*p != '[')
        return 0;
    p++;
    while (*p && *p != ']' && n < RAFT_MAX_PEERS)
    {
        if (*p >= '0' && *p <= '9')
        {
            int v = 0;

            while (*p >= '0' && *p <= '9')
                v = v * 10 + (*p++ - '0');
            out[n++] = v;
        }
        else
            p++;
    }
    return n;
}

/* 把成员列表写成 CONFIG 载荷（JSON 数组，供 jsonb 列收下） */
static void
raft_config_format(const int *members, int n, StringInfo out)
{
    int i;

    appendStringInfoString(out, "{\"members\":[");
    for (i = 0; i < n; i++)
        appendStringInfo(out, "%s%d", i ? "," : "", members[i]);
    appendStringInfoString(out, "]}");
}

/*
 * 一条 CONFIG 条目进了日志 —— **立刻**生效（Raft 的 append-time 规则）。
 *
 * 不在 log->mutex 里做：成员集由 RaftGroups->mutex 罩着，两把自旋锁嵌套没有
 * 必要也不安全，调用方一律在释放日志锁之后再调本函数。
 */
static void
raft_config_apply(RaftGroupCtx *ctx, int64 index, const char *payload)
{
    int members[RAFT_MAX_PEERS];
    int n = raft_config_parse(payload, members);
    int i;

    if (n <= 0)
    {
        elog(WARNING, "pg_raft: 组 %lld 的 CONFIG 条目 %lld 解不出成员集，忽略",
             (long long) ctx->group_id, (long long) index);
        return;
    }

    SpinLockAcquire(&RaftGroups->mutex);
    /* 第一次被日志接管时，把当时的成员集记作"已提交态"，作为回滚目标 */
    if (!ctx->g->config_from_log)
    {
        ctx->g->n_committed_members = ctx->g->n_members;
        for (i = 0; i < ctx->g->n_members; i++)
            ctx->g->committed_members[i] = ctx->g->members[i];
        ctx->g->config_from_log = true;
    }
    ctx->g->n_members = n;
    for (i = 0; i < n; i++)
        ctx->g->members[i] = members[i];
    ctx->g->pending_cfg_index = index;
    SpinLockRelease(&RaftGroups->mutex);

    elog(LOG, "pg_raft: 组 %lld 成员集经日志条目 %lld 生效，共 %d 个成员（未提交）",
         (long long) ctx->group_id, (long long) index, n);
}

/*
 * 日志被截断到 new_last 之后：未提交的那条 CONFIG 若被截掉，成员集必须退回
 * 上一个**已提交**的配置。
 *
 * 不退回的后果不是"多算一个成员"，而是**本节点与其它节点对多数派的定义不一致** ——
 * 与 group_membership_known() 头注释里那个 hearsay 事故同一个形态。
 */
static void
raft_config_rollback(RaftGroupCtx *ctx, int64 new_last)
{
    bool reverted = false;
    int  i;

    /* 无锁快路径：见 raft_config_note_commit 的注释 */
    if (ctx->g->pending_cfg_index == 0)
        return;

    SpinLockAcquire(&RaftGroups->mutex);
    if (ctx->g->pending_cfg_index > 0 && ctx->g->pending_cfg_index > new_last)
    {
        ctx->g->n_members = ctx->g->n_committed_members;
        for (i = 0; i < ctx->g->n_committed_members; i++)
            ctx->g->members[i] = ctx->g->committed_members[i];
        ctx->g->pending_cfg_index = 0;
        reverted = true;
    }
    SpinLockRelease(&RaftGroups->mutex);

    if (reverted)
        elog(LOG, "pg_raft: 组 %lld 的未提交成员变更随日志截断（到 %lld）回滚",
             (long long) ctx->group_id, (long long) new_last);
}

/* 未提交的 CONFIG 落在提交点之下 ⇒ 变更定案，当前成员集升为"已提交态" */
static void
raft_config_note_commit(RaftGroupCtx *ctx, int64 commit_index)
{
    bool settled = false;
    int  i;

    /*
     * ★★ 无锁快路径，**不是优化而是必需**（2026-09-12 实测，A/B 对照定因）。
     *
     * 本函数挂在两条**最热**的路上：每一次 group_propose（提交路径上，每条
     * parwal 记录一次）和每一次 pg_raft_append_entries（每个心跳每个组一次）。
     * 第一版无条件去抢 `RaftGroups->mutex` —— 那是**全局**的组表自旋锁，被
     * 全部 32 个组、全部 backend 共用。在这台 2 核机上，把它压进提交路径的
     * 结果是心跳被挤掉、选举频繁触发：实测 `replica_gate_p6` 由 33/0 掉到
     * 23/10 与 32/1（两轮），症状是"分区组 leader 就位"刚断言完，紧接着的
     * 本地写入就被"本节点不是该分区组的 leader"拒掉。改前的同一套 33/0。
     *
     * pending_cfg_index 只在持锁时被写，无锁读它做**早退判据**是安全的：
     * 读到 0 说明此刻没有未决变更，不必进锁；真有变更时读到非 0，再进锁复核。
     * 成员变更是罕见操作，慢路径多一次锁毫无代价。
     */
    if (ctx->g->pending_cfg_index == 0)
        return;

    SpinLockAcquire(&RaftGroups->mutex);
    if (ctx->g->pending_cfg_index > 0 &&
        ctx->g->pending_cfg_index <= commit_index)
    {
        ctx->g->n_committed_members = ctx->g->n_members;
        for (i = 0; i < ctx->g->n_members; i++)
            ctx->g->committed_members[i] = ctx->g->members[i];
        ctx->g->pending_cfg_index = 0;
        settled = true;
    }
    SpinLockRelease(&RaftGroups->mutex);

    if (settled)
    {
        StringInfoData payload;

        elog(LOG, "pg_raft: 组 %lld 的成员变更已提交，成员集定案",
             (long long) ctx->group_id);

        /*
         * ★ 定案即落注册表，**不等 apply**。
         *   apply 只在拿得到 apply 认领的那个 backend 上推进，follower 上
         *   未必及时跑到；而注册表是重启恢复成员集的来源 —— 落后一拍就意味着
         *   "重启后恢复出旧成员集"，也就是两套多数派定义。
         *   raft_config_persist 内部拿不到 SPI 会自己返回 false，不致报错。
         */
        SpinLockAcquire(&RaftGroups->mutex);
        i = ctx->g->n_members;
        SpinLockRelease(&RaftGroups->mutex);
        if (i > 0)
        {
            int cur[RAFT_MAX_PEERS];
            int k;

            SpinLockAcquire(&RaftGroups->mutex);
            for (k = 0; k < i && k < RAFT_MAX_PEERS; k++)
                cur[k] = ctx->g->members[k];
            SpinLockRelease(&RaftGroups->mutex);

            initStringInfo(&payload);
            raft_config_format(cur, i, &payload);
            (void) raft_config_persist(ctx, payload.data);
            pfree(payload.data);
        }
    }
}

/* 从描述符 JSON 里抠出一个整型字段（不引 jsonb，简单扫描即可） */
static int
entry_int_field(const char *payload, const char *key, int dflt)
{
    const char *p;
    int         v = 0;

    if (payload == NULL)
        return dflt;
    p = strstr(payload, key);
    if (p == NULL)
        return dflt;
    p = strchr(p, ':');
    if (p == NULL)
        return dflt;
    if (sscanf(p + 1, " %d", &v) != 1)
        return dflt;
    return v;
}

/*
 * 描述符里的 flags / info。旧 leader 发来的条目可能没有 "flags"，
 * 按 DATA 处理 —— 与 PartWALRecordIsData() 对 flags==0 的兼容判定一致。
 */
static int
entry_record_flags(const char *payload)
{
    return entry_int_field(payload, "\"flags\"", PARTWAL_FLAG_DATA);
}

static int
entry_record_info(const char *payload)
{
    return entry_int_field(payload, "\"info\"", 0);
}

/* 从描述符 JSON 里抠出 partition_lsn（不引 jsonb，简单扫描即可） */
static int64
entry_partition_lsn(const char *payload)
{
    const char *p;
    long long   v = 0;

    if (payload == NULL)
        return 0;
    p = strstr(payload, "\"partition_lsn\"");
    if (p == NULL)
        return 0;
    p = strchr(p, ':');
    if (p == NULL)
        return 0;
    if (sscanf(p + 1, " %lld", &v) != 1)
        return 0;
    return (int64) v;
}

/* 本节点承载该组分片的本地 OID（P0：global_shard_id -> local_oid） */
static int64
group_local_partition(RaftGroupCtx *ctx)
{
    StringInfoData sql;
    bool           spi_owned;
    bool           isnull;
    int64          local_oid = 0;

    if (!raft_persist_spi_begin(&spi_owned))
        return 0;

    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT partdist.local_partition_for_shard(%lld)::bigint",
                     (long long) ctx->group_id);
    if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
    {
        local_oid = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
                                                SPI_tuptable->tupdesc,
                                                1, &isnull));
        if (isnull)
            local_oid = 0;
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);
    return local_oid;
}

/* Leader 侧：按 partition_lsn 取出本节点 parwal 记录的原始字节（hex） */
static char *
data_entry_fetch_hex(RaftGroupCtx *ctx, int64 partition_lsn)
{
    StringInfoData sql;
    bool           spi_owned;
    bool           isnull;
    char          *hex = NULL;
    int64          local_oid;

    if (partition_lsn <= 0)
        return NULL;

    local_oid = group_local_partition(ctx);
    if (local_oid <= 0)
        return NULL;

    if (!raft_persist_spi_begin(&spi_owned))
        return NULL;

    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT encode(data, 'hex') FROM partdist.partwal_read_record(%u::oid, %lld)",
                     (unsigned) local_oid, (long long) partition_lsn);
    if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
    {
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                                1, &isnull);
        if (!isnull)
        {
            MemoryContext oldctx = MemoryContextSwitchTo(TopTransactionContext);
            hex = TextDatumGetCString(d);
            MemoryContextSwitchTo(oldctx);
        }
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);
    return hex;
}

/*
 * ★ 2026-10-12：follower 侧 —— leader 发来"只有头、没有字节"的数据条目（leader 本地 pg_parwal 里
 * 那条记录没了，见 replicate_to_peer）时，看本节点自己的流里是不是**已经有这条**：同一个
 * partition_lsn、头部（orig_lsn / rmid / info / flags / gxid）逐项相同 ⇒ 字节早已在本地落盘，
 * 可以收下条目并 ack（"多数派 ack == 多数派字节已持久化"不变）。否则 false（不收、不 ack）。
 *
 * 实测（演示二 P059）：条目 31..35 是原始主 w3 自己当主时写的、已提交；w1/w4 的日志里有、
 * 本地流里的字节却被半程的全量基线截掉了；w3 的日志被回滚掉了这几条、字节却都在。
 * 原来 leader 取不到字节就只发心跳，w3 永远追不上、整组无主。
 */
/* 2026-10-12：本节点流里最后一条已落盘记录的 partition_lsn（-1 = 查不到） */
static int64
data_local_flush_plsn(RaftGroupCtx *ctx)
{
    StringInfoData sql;
    bool           spi_owned;
    int64          local_oid = group_local_partition(ctx);
    int64          v = -1;

    if (local_oid <= 0 || !raft_persist_spi_begin(&spi_owned))
        return -1;
    initStringInfo(&sql);
    appendStringInfo(&sql, "SELECT partdist.get_partition_flush_lsn(%u::oid)", (unsigned) local_oid);
    if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
    {
        bool  isnull;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);

        if (!isnull)
            v = DatumGetInt64(d);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);
    return v;
}

/* A durable data descriptor must state the exact byte count carried in its
 * independent RDL record. The physical record is verified and synced from
 * those RDL bytes before the follower is allowed to ACK. */
static bool
data_entry_size_matches_hex(const char *payload, const char *hex)
{
    const char *p;
    char *end;
    long long declared;
    size_t hexlen;
    size_t i;

    if (payload == NULL || hex == NULL)
        return false;
    p = strstr(payload, "\"nbytes\"");
    if (p == NULL || strstr(p + 1, "\"nbytes\"") != NULL ||
        (p = strchr(p, ':')) == NULL)
        return false;
    p++;
    while (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n')
        p++;
    errno = 0;
    declared = strtoll(p, &end, 10);
    if (end == p || errno == ERANGE || declared < 0)
        return false;
    p = end;
    while (*p == ' ' || *p == '\t' || *p == '\r' || *p == '\n')
        p++;
    if (*p != ',' && *p != '}')
        return false;
    hexlen = strlen(hex);
    if ((hexlen & 1) != 0 || (uint64) declared != (uint64) (hexlen / 2))
        return false;
    for (i = 0; i < hexlen; i++)
        if (!isxdigit((unsigned char) hex[i]))
            return false;
    return true;
}

/* An existing descriptor is never ACK proof by itself. Verify its exact
 * RDL-stored bytes against the physical ParWAL record and durably sync the
 * segment/checkpoint before reporting success. This also repairs only the
 * missing physical tail after a process crash; the partdist function rejects
 * conflicting bytes, later records, and checkpoint gaps. No journal lock is
 * held while entering SPI. */
static bool
data_entry_verify_and_sync(RaftGroupCtx *ctx, const char *payload,
                           const char *rdl_hex)
{
    StringInfoData sql;
    bool spi_owned;
    bool ok = false;
    int64 local_oid = group_local_partition(ctx);
    int64 plsn = entry_partition_lsn(payload);
    char orig_lsn[64];
    long long gxid = 0;
    int rmid = 0, info = 0, flags = 0;
    const char *p;

    if (local_oid <= 0 || plsn <= 0 ||
        !data_entry_size_matches_hex(payload, rdl_hex))
        return false;
    orig_lsn[0] = '\0';
    p = strstr(payload, "\"orig_lsn\"");
    if (p != NULL && (p = strchr(p, ':')) != NULL)
        (void) sscanf(p + 1, " \"%63[^\"]\"", orig_lsn);
    if (orig_lsn[0] == '\0')
        strlcpy(orig_lsn, "0/0", sizeof(orig_lsn));
    p = strstr(payload, "\"rmid\"");
    if (p != NULL && (p = strchr(p, ':')) != NULL)
        (void) sscanf(p + 1, " %d", &rmid);
    p = strstr(payload, "\"info\"");
    if (p != NULL && (p = strchr(p, ':')) != NULL)
        (void) sscanf(p + 1, " %d", &info);
    p = strstr(payload, "\"flags\"");
    if (p != NULL && (p = strchr(p, ':')) != NULL)
        (void) sscanf(p + 1, " %d", &flags);
    p = strstr(payload, "\"gxid\"");
    if (p == NULL)
        p = strstr(payload, ",\"xid\"");
    if (p != NULL && (p = strchr(p, ':')) != NULL)
        (void) sscanf(p + 1, " %lld", &gxid);

    if (!raft_persist_spi_begin(&spi_owned))
        return false;
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT partdist.partwal_verify_and_sync_record("
                     "%u::oid,%lld::bigint,%s::pg_lsn,%d,%d,%d,%lld::bigint,"
                     "decode(%s,'hex'))",
                     (unsigned) local_oid, (long long) plsn,
                     quote_literal_cstr(orig_lsn), rmid, info, flags, gxid,
                     quote_literal_cstr(rdl_hex));
    if (SPI_execute(sql.data, false, 1) == SPI_OK_SELECT && SPI_processed == 1)
    {
        bool isnull;
        Datum got = SPI_getbinval(SPI_tuptable->vals[0],
                                 SPI_tuptable->tupdesc, 1, &isnull);
        ok = !isnull && DatumGetInt64(got) == plsn;
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);
    return ok;
}

static bool
data_entry_verify_and_fence_on_error(RaftGroupCtx *ctx, const char *payload,
                                     const char *rdl_hex)
{
    volatile bool valid = false;

    PG_TRY();
    {
        valid = data_entry_verify_and_sync(ctx, payload, rdl_hex);
    }
    PG_CATCH();
    {
        /* The physical outcome is unknown after an I/O ERROR. A new RPC
         * cannot vote or ACK until independently validated recovery. */
        raft_hardstate_fail(ctx);
        PG_RE_THROW();
    }
    PG_END_TRY();
    return valid;
}

/*
 * data_apply_dtx_one — 单条 DTX 记录的本地登记（调用方持有 SPI）。
 *
 * ★ DECISION（info==2，DTX_2PC_DESIGN.md §6.2）：每个组成员在 apply 它时
 * 各自把决议登记进本地 partdist.dtx_decision。这正是"协调权随 Raft 选举
 * 自动转移"的落地点：协调组切主后，新 leader 手里天然就有全表，
 * dtx_status 立刻可答，不需要任何状态搬迁。载荷由 partwal_read_dtx_record
 * 从**本节点刚落盘的字节**解析，因此 follower 上的登记与 leader 逐字段
 * 相同。ON CONFLICT DO NOTHING —— 决议槽一次性，重复 apply 幂等。
 *
 * ★ FORGET（info==5，§9.7）：presumed abort 的标准收尾。协调组 leader 在
 * acked ⊇ participants 后追加它并复制到多数派；每个成员 apply 它时把该
 * dtxid 的决议行从本地索引删除 —— 删除经由组日志复制，所以**全体成员
 * 同步回收**，选举转移后也不留分叉的表。此后按协议不会再有人来问这笔
 * 决议（全部写过的参与者都已闭合并留标记）。
 */
static void
data_apply_dtx_one(RaftGroupCtx *ctx, int64 local_oid, int64 plsn, int info)
{
    StringInfoData sql;

    if (info == 5)
    {
        initStringInfo(&sql);
        appendStringInfo(&sql,
                         "DELETE FROM partdist.dtx_decision dd "
                         "USING partdist.partwal_read_dtx_record(%u::oid, %lld) d "
                         "WHERE dd.dtxid = d.dtxid",
                         (unsigned) local_oid, (long long) plsn);
        if (SPI_execute(sql.data, false, 0) != SPI_OK_DELETE)
            elog(WARNING,
                 "pg_raft: 组 %lld apply FORGET 记录（plsn=%lld）删除决议行失败",
                 (long long) ctx->group_id, (long long) plsn);
        pfree(sql.data);
        initStringInfo(&sql);
        appendStringInfo(&sql,
                         "DELETE FROM partdist.dtx_commit_decided dd "
                         "USING partdist.partwal_read_dtx_record(%u::oid,%lld) d "
                         "WHERE dd.dtxid=d.dtxid",
                         (unsigned) local_oid, (long long) plsn);
        if (SPI_execute(sql.data, false, 0) != SPI_OK_DELETE)
            elog(ERROR, "could not forget COMMIT decision");
        pfree(sql.data);
    }
    else if (info == 6)
    {
        initStringInfo(&sql);
        appendStringInfo(&sql,
                         "INSERT INTO partdist.dtx_commit_decided"
                         "(dtxid,coord_gsid,participants,decided_plsn) "
                         "SELECT d.dtxid,d.coord_gsid,d.participants,%lld "
                         "FROM partdist.partwal_read_dtx_record(%u::oid,%lld) d "
                         "WHERE d.kind=6 AND d.verdict=1 AND d.commit_ts=0 "
                         "ON CONFLICT(dtxid) DO NOTHING",
                         (long long) plsn, (unsigned) local_oid, (long long) plsn);
        if (SPI_execute(sql.data, false, 0) != SPI_OK_INSERT)
            elog(ERROR, "could not index durable COMMIT decision");
        pfree(sql.data);
    }
    else if (info == 2)
    {
        initStringInfo(&sql);
        appendStringInfo(&sql,
                         "INSERT INTO partdist.dtx_decision"
                         "(dtxid, coord_gsid, verdict, commit_ts, participants, decided_plsn) "
                         "SELECT d.dtxid, d.coord_gsid, d.verdict, d.commit_ts, "
                         "       coalesce(d.participants, '{}'::bigint[]), %lld "
                         "FROM partdist.partwal_read_dtx_record(%u::oid, %lld) d "
                         "WHERE d.dtxid IS NOT NULL "
                         "ON CONFLICT (dtxid) DO NOTHING",
                         (long long) plsn, (unsigned) local_oid,
                         (long long) plsn);
        if (SPI_execute(sql.data, false, 0) != SPI_OK_INSERT)
            elog(WARNING,
                 "pg_raft: 组 %lld 的 DECISION 记录(plsn=%lld)登记进 dtx_decision 失败",
                 (long long) ctx->group_id, (long long) plsn);
        else if (SPI_processed == 0)
        {
            /*
             * ★ R-P4-13 诊断：插入 0 行此前**一声不响** —— SPI_OK_INSERT 照样
             *   返回，于是"apply 游标推进了、决议行却没有"这件事从日志上完全
             *   看不出来（原登记里"日志里没有任何 DECISION 登记痕迹，既无成功
             *   记录也无失败告警"说的正是这一格）。
             *   0 行有两种可能，处置完全相反：① 行已经在（ON CONFLICT 生效，
             *   正常）；② 本节点字节里**读不出**这条 DTX 记录（WHERE d.dtxid IS
             *   NOT NULL 把它滤掉）—— 那才是缺陷。分开报。
             */
            bool readable = false;
            bool exists = false;

            pfree(sql.data);
            initStringInfo(&sql);
            appendStringInfo(&sql,
                             "SELECT (d.dtxid IS NOT NULL), "
                             "       EXISTS (SELECT 1 FROM partdist.dtx_decision dd "
                             "               WHERE dd.dtxid = d.dtxid) "
                             "FROM partdist.partwal_read_dtx_record(%u::oid, %lld) d",
                             (unsigned) local_oid, (long long) plsn);
            if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
            {
                bool isnull;

                readable = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
                                                      SPI_tuptable->tupdesc, 1, &isnull)) && !isnull;
                exists = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
                                                    SPI_tuptable->tupdesc, 2, &isnull)) && !isnull;
            }
            if (!readable)
                elog(WARNING,
                     "pg_raft: R-P4-13 组 %lld 的 DECISION 条目(plsn=%lld)在本节点字节里读不出"
                     "（local_oid=%u）—— 决议行未登记",
                     (long long) ctx->group_id, (long long) plsn, (unsigned) local_oid);
            else if (!exists)
                elog(WARNING,
                     "pg_raft: R-P4-13 组 %lld 的 DECISION 条目(plsn=%lld)读得出却插不进"
                     "（local_oid=%u）",
                     (long long) ctx->group_id, (long long) plsn, (unsigned) local_oid);
        }
        pfree(sql.data);
    }
}

/*
 * 数据组的"平凡 apply"：不 redo，只把 applied_part_lsn 推到该条目的
 * partition_lsn。这补上了 follower_partition_map.applied_part_lsn 长期
 * "有表无写入方"的缺口，切主安全线从此比的是真实进度而非占位 0。
 */
static bool
data_apply_advance(RaftGroupCtx *ctx, int64 plsn,
                   const DtxApplyItem *dtx_items, int ndtx)
{
    StringInfoData sql;
    bool           spi_owned;
    int64          local_oid;
    bool           ok;

    if (plsn <= 0)
        return true;            /* 无进度可推，视为已应用 */

    local_oid = group_local_partition(ctx);
    if (local_oid <= 0)
    {
        ctx->log->last_apply_fail = RAFT_APPLYFAIL_NO_PART;
        return false;           /* P0 映射还没建好，重试而不是跳过 */
    }

    if (!raft_persist_spi_begin(&spi_owned))
    {
        ctx->log->last_apply_fail = RAFT_APPLYFAIL_NO_SPI;
        return false;           /* 拿不到 SPI（如 BGW），下轮再来 */
    }

    /*
     * ★ 只有这条会与 prepared 事务撞锁，所以只跳过它（in_txn_replication）。
     *
     * 冲突链：prepare 路径在用户事务内触发复制 → apply → UPSERT
     * `follower_partition_map` 的进度行 → 事务进入 PREPARED，**行锁一直被持有**
     * → 协调者 dtx_decide 的复制再触发 apply 撞上同一行 → 永久阻塞。
     *
     * 初版是"用户事务内整个跳过 group_apply_pending"，太粗暴：写入负载下每次
     * propose 都在用户事务里，`last_applied` 永不推进，环容量检查
     * （last_log_index - last_applied）很快判满、拒收新条目 —— raft_17 实测
     * follower 卡死在 127（RAFT_LOG_CAPACITY=128）。
     *
     * 现在只跳过这条 SQL，**游标照常推进、DTX 决议索引照常维护**，
     * 环不会被撑满。代价：本节点这张表里的 applied_part_lsn 在纯 2PC 负载下
     * 会滞后（follower 侧不受影响——它们的 apply 跑在 pg_raft_append_entries
     * 这个顶层 SQL 调用里，不在任何 prepared 事务内）。该列服务于切主候选
     * 筛选，滞后只会让本节点显得"没追平"，是保守方向，不会误判为已追平。
     */
    if (in_txn_replication)
        ok = true;
    else
    {
        initStringInfo(&sql);
        appendStringInfo(&sql,
                         "SELECT partdist.follower_set_applied_part_lsn(%u::oid, %lld)",
                         (unsigned) local_oid, (long long) plsn);
        ok = (SPI_execute(sql.data, false, 1) == SPI_OK_SELECT);
        pfree(sql.data);
    }

    /*
     * ★ DTX DECISION/FORGET 登记必须**逐条**处理，不随批量合并吞掉
     * （#39 批量 apply 与 DTX §6.2/§9.7 的合并适配，2026-08-13）。
     * 游标推进合并成一次没问题 —— 中间值没有读者；但 DECISION(info=2)
     * 要把决议登记进本地 partdist.dtx_decision、FORGET(info=5) 要删掉
     * 对应行，每条都有独立副作用。批量扫描按日志序收集 (plsn, info)
     * 清单随批传入，这里按同一顺序落账；载荷由 partwal_read_dtx_record
     * 从**本节点已落盘的字节**解析，只需要 plsn，不需要日志条目本身。
     */
    if (ok)
    {
        int i;

        for (i = 0; i < ndtx; i++)
            data_apply_dtx_one(ctx, local_oid, dtx_items[i].plsn,
                               dtx_items[i].info);
    }

    raft_persist_spi_end(spi_owned);
    ctx->log->last_apply_fail = ok ? RAFT_APPLYFAIL_NONE : RAFT_APPLYFAIL_SPI_EXEC;
    return ok;
}

static bool
data_entry_apply(RaftGroupCtx *ctx, const RaftLogEntry *e)
{
    DtxApplyItem it;
    int          nit = 0;
    int64        plsn = entry_partition_lsn(e->payload);
    int          info = entry_record_info(e->payload);

    if ((entry_record_flags(e->payload) & PARTWAL_FLAG_DTX) != 0 &&
        (info == 2 || info == 5 || info == 6))
    {
        it.plsn = plsn;
        it.info = info;
        nit = 1;
    }
    return data_apply_advance(ctx, plsn, nit ? &it : NULL, nit);
}

/* Before discarding an uncommitted physical suffix, prove every retained
 * data record against the independent RDL and sync its exact bytes. SQL
 * raft_log rows are only a transactional projection. Snapshot-based data
 * recovery is still fenced, so the whole uncompacted prefix is available. */
static bool
data_group_verify_rdl_physical(RaftGroupCtx *ctx, int64 last_index,
                               int64 *max_plsn, int64 *physical_max_out)
{
    int64 idx;
    int64 previous_plsn = 0;
    int64 physical_max = 0;
    int64 base;
    int64 local_oid;
    StringInfoData sql;
    bool spi_owned;
    bool inventory_ok = false;

    SpinLockAcquire(&ctx->log->mutex);
    base = ctx->log->base_index;
    SpinLockRelease(&ctx->log->mutex);
    if (ctx->group_id <= RAFT_CONTROL_GROUP || base != 0 ||
        last_index < 0 || max_plsn == NULL)
        return false;
    for (idx = 1; idx <= last_index; idx++)
    {
        RaftLogEntry entry;
        char *hex = NULL;
        bool valid = raft_journal_read(ctx, idx, &entry, &hex);

        CHECK_FOR_INTERRUPTS();

        if (valid && strcmp(entry.op_type, RAFT_OP_PARWAL) == 0)
        {
            int64 plsn = entry_partition_lsn(entry.payload);

            valid = previous_plsn < PG_INT64_MAX &&
                    plsn == previous_plsn + 1 &&
                    hex != NULL &&
                    data_entry_verify_and_fence_on_error(ctx, entry.payload,
                                                        hex);
            if (valid)
                previous_plsn = plsn;
        }
        else if (valid && hex != NULL && hex[0] != '\0')
            valid = false;
        if (hex != NULL)
            pfree(hex);
        if (!valid)
        {
            raft_hardstate_fail(ctx);
            return false;
        }
    }
    /* Exact per-entry checks alone cannot detect a duplicate or orphan
     * physical record at an otherwise valid PLSN. The file inventory scans
     * every segment and proves that 1..previous_plsn occurs exactly once.
     * Physical records beyond the retained prefix are allowed here because
     * the staged conflict operation will discard that uncommitted suffix. */
    local_oid = group_local_partition(ctx);
    if (local_oid <= 0 || !raft_persist_spi_begin(&spi_owned))
    {
        raft_hardstate_fail(ctx);
        return false;
    }
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "WITH v AS MATERIALIZED (SELECT "
                     "partdist.partwal_verify_prefix_inventory(%u::oid,"
                     "%lld::bigint) AS x) "
                     "SELECT (x->>'prefix_count')::bigint,"
                     "(x->>'physical_max_plsn')::bigint FROM v",
                     (unsigned) local_oid, (long long) previous_plsn);
    PG_TRY();
    {
        if (SPI_execute(sql.data, false, 1) == SPI_OK_SELECT &&
            SPI_processed == 1)
        {
            bool null_count;
            bool null_max;
            int64 count = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
                SPI_tuptable->tupdesc, 1, &null_count));
            physical_max = DatumGetInt64(SPI_getbinval(
                SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &null_max));

            inventory_ok = !null_count && !null_max &&
                           count == previous_plsn &&
                           physical_max >= previous_plsn;
        }
    }
    PG_CATCH();
    {
        raft_hardstate_fail(ctx);
        PG_RE_THROW();
    }
    PG_END_TRY();
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);
    if (!inventory_ok)
    {
        raft_hardstate_fail(ctx);
        return false;
    }
    *max_plsn = previous_plsn;
    if (physical_max_out != NULL)
        *physical_max_out = physical_max;
    return true;
}

/* The partition writer persists an intent before lowering its checkpoint
 * and mutating physical segments. A crash before the RDL truncate therefore
 * restores old exact RDL bytes; a crash after it can abandon the uncommitted
 * suffix or finish the replacement. The caller holds the Raft transition
 * lock and has already checked the old RDL entry and committed cursors. */
static bool
data_group_stage_conflict(RaftGroupCtx *ctx, int64 conflict_index,
                          int64 keep_plsn, int64 old_term,
                          int64 replacement_term)
{
    StringInfoData sql;
    bool           spi_owned;
    int64          local_oid;
    int64          observed_plsn = -1;
    bool           ok = false;

    if (ctx->group_id <= RAFT_CONTROL_GROUP || conflict_index <= 0 ||
        keep_plsn < 0 || old_term <= 0 || replacement_term <= old_term ||
        !data_group_verify_rdl_physical(ctx, conflict_index - 1,
                                        &observed_plsn, NULL) ||
        observed_plsn != keep_plsn)
        return false;
    local_oid = group_local_partition(ctx);
    if (local_oid <= 0)
        return false;
    if (!raft_persist_spi_begin(&spi_owned))
        return false;
    /* An ERROR after the durable intent write leaves the operation pending.
     * Fence votes and local proposals before entering that failure window. */
    raft_physical_conflict_set(ctx, true);
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT (partdist.partwal_stage_conflict_truncate("
                     "%u::oid,%lld::bigint,%lld::bigint,%lld::bigint,"
                     "%lld::bigint,%lld::bigint)->>'phase')='pending'",
                     (unsigned) local_oid, (long long) ctx->group_id,
                     (long long) conflict_index, (long long) keep_plsn,
                     (long long) old_term, (long long) replacement_term);
    if (SPI_execute(sql.data, false, 1) == SPI_OK_SELECT && SPI_processed == 1)
    {
        bool isnull;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                                1, &isnull);
        ok = !isnull && DatumGetBool(d);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);
    return ok;
}

static bool
data_group_resolve_conflict(RaftGroupCtx *ctx, int64 conflict_index,
                            int64 old_term, int64 replacement_term,
                            const char *resolution, int64 final_plsn)
{
    StringInfoData sql;
    bool spi_owned;
    bool ok = false;
    int64 local_oid = group_local_partition(ctx);

    if (ctx->group_id <= RAFT_CONTROL_GROUP || local_oid <= 0 ||
        conflict_index <= 0 || old_term <= 0 ||
        replacement_term <= old_term || final_plsn < 0 ||
        (strcmp(resolution, "restore_old") != 0 &&
         strcmp(resolution, "commit_new") != 0) ||
        !raft_persist_spi_begin(&spi_owned))
        return false;
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT (s->>'phase')='resolved' AND "
                     "(s->>'resolution')=%s FROM (SELECT "
                     "partdist.partwal_resolve_conflict_truncate("
                     "%u::oid,%lld::bigint,%lld::bigint,%lld::bigint,"
                     "%lld::bigint,%s::text,%lld::bigint) s) x",
                     quote_literal_cstr(resolution), (unsigned) local_oid,
                     (long long) ctx->group_id, (long long) conflict_index,
                     (long long) old_term, (long long) replacement_term,
                     quote_literal_cstr(resolution), (long long) final_plsn);
    if (SPI_execute(sql.data, false, 1) == SPI_OK_SELECT && SPI_processed == 1)
    {
        bool isnull;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                                1, &isnull);
        ok = !isnull && DatumGetBool(d);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);
    return ok;
}

typedef struct DataConflictIntent
{
    bool pending;
    int64 group_id;
    int64 index;
    int64 keep_plsn;
    int64 old_term;
    int64 replacement_term;
} DataConflictIntent;

/* A pending physical intent is independent of the caller's SQL transaction.
 * Read it before publishing a restored ring or answering an AppendEntries
 * retry. The phase and exact tuple are checked against authoritative RDL
 * state by data_group_reconcile_pending_conflict below. */
static bool
data_group_conflict_intent(RaftGroupCtx *ctx, DataConflictIntent *out)
{
    StringInfoData sql;
    bool spi_owned;
    int64 local_oid = group_local_partition(ctx);
    bool valid = false;
    bool has_intent = false;
    char *phase = NULL;
    int field;
    int64 *dest[5];

    memset(out, 0, sizeof(*out));
    if (local_oid <= 0 || !raft_persist_spi_begin(&spi_owned))
        return false;
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT s->>'phase',(s->>'group_id')::bigint,"
                     "(s->>'conflict_index')::bigint,(s->>'keep_plsn')::bigint,"
                     "(s->>'old_term')::bigint,(s->>'replacement_term')::bigint "
                     "FROM (SELECT partdist.partwal_conflict_truncate_status(%u::oid) s) x",
                     (unsigned) local_oid);
    if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed == 1)
    {
        bool isnull;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0],
                                SPI_tuptable->tupdesc, 1, &isnull);

        if (!isnull)
            phase = TextDatumGetCString(d);
        if (phase != NULL && strcmp(phase, "none") == 0)
            valid = true;
        else if (phase != NULL &&
                 (strcmp(phase, "pending") == 0 ||
                  strcmp(phase, "resolved") == 0))
        {
            has_intent = true;
            dest[0] = &out->group_id;
            dest[1] = &out->index;
            dest[2] = &out->keep_plsn;
            dest[3] = &out->old_term;
            dest[4] = &out->replacement_term;
            valid = true;
            for (field = 0; field < 5; field++)
            {
                d = SPI_getbinval(SPI_tuptable->vals[0],
                                  SPI_tuptable->tupdesc, field + 2, &isnull);
                if (isnull)
                {
                    valid = false;
                    break;
                }
                *dest[field] = DatumGetInt64(d);
            }
            out->pending = valid && strcmp(phase, "pending") == 0;
        }
    }
    if (phase != NULL)
        pfree(phase);
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);
    return valid && (!has_intent ||
                     (out->group_id == ctx->group_id && out->index > 0 &&
                      out->keep_plsn >= 0 && out->old_term > 0 &&
                      out->replacement_term > out->old_term));
}

/* Called under the group transition lock after exact physical verification
 * of every RDL data entry. RDL still containing old_term means the old
 * suffix remains authoritative. A durable RDL cut with no replacement can
 * safely abandon that uncommitted change; future appends use RDL-first order.
 * Any other state remains fenced for explicit recovery. */
static bool
data_group_reconcile_pending_conflict(RaftGroupCtx *ctx, int64 last_index,
                                      int64 commit_index, int64 applied_index,
                                      int64 final_plsn)
{
    DataConflictIntent intent;
    RaftLogEntry entry;
    char *hex = NULL;
    bool present;
    bool valid;
    const char *resolution;

    if (!data_group_conflict_intent(ctx, &intent))
        goto corrupt;
    if (!intent.pending)
        return true;
    if (intent.index <= commit_index || intent.index <= applied_index ||
        intent.index - 1 > last_index || final_plsn < intent.keep_plsn)
        goto corrupt;

    present = intent.index <= last_index;
    if (present && !raft_journal_read(ctx, intent.index, &entry, &hex))
        goto corrupt;
    if (!present)
    {
        if (last_index != intent.index - 1 ||
            final_plsn != intent.keep_plsn)
            goto corrupt;
        resolution = "commit_new";
    }
    else if (entry.term == intent.old_term)
    {
        if (strcmp(entry.op_type, RAFT_OP_PARWAL) != 0 ||
            hex == NULL || entry_partition_lsn(entry.payload) <= intent.keep_plsn ||
            final_plsn <= intent.keep_plsn)
            goto corrupt;
        resolution = "restore_old";
    }
    else if (entry.term == intent.replacement_term)
    {
        if ((strcmp(entry.op_type, RAFT_OP_PARWAL) == 0 &&
             (hex == NULL || entry_partition_lsn(entry.payload) <= intent.keep_plsn ||
              final_plsn < entry_partition_lsn(entry.payload))) ||
            (strcmp(entry.op_type, RAFT_OP_PARWAL) != 0 &&
             hex != NULL && hex[0] != '\0'))
            goto corrupt;
        resolution = "commit_new";
    }
    else
        goto corrupt;
    if (hex != NULL)
    {
        pfree(hex);
        hex = NULL;
    }
    valid = data_group_resolve_conflict(ctx, intent.index, intent.old_term,
                                        intent.replacement_term, resolution,
                                        final_plsn);
    if (valid)
    {
        raft_physical_conflict_set(ctx, false);
        return true;
    }
corrupt:
    if (hex != NULL)
        pfree(hex);
    raft_hardstate_fail(ctx);
    return false;
}

static bool
data_group_conflict_ready(RaftGroupCtx *ctx)
{
    DataConflictIntent intent;
    int64 last, commit, applied, final_plsn;

    if (ctx->group_id <= RAFT_CONTROL_GROUP)
        return true;
    /* A learner awaiting its physical shard is not a recoverable voter yet.
     * Provisioning may add the mapping later, so leave this as retryable. */
    if (group_local_partition(ctx) <= 0)
        return false;
    if (!data_group_conflict_intent(ctx, &intent))
    {
        raft_hardstate_fail(ctx);
        return false;
    }
    if (!intent.pending)
    {
        raft_physical_conflict_set(ctx, false);
        return true;
    }
    SpinLockAcquire(&ctx->log->mutex);
    last = ctx->log->last_log_index;
    commit = ctx->log->commit_index;
    applied = ctx->log->last_applied;
    SpinLockRelease(&ctx->log->mutex);
    if (!data_group_verify_rdl_physical(ctx, last, &final_plsn, NULL))
        return false;
    return data_group_reconcile_pending_conflict(ctx, last, commit,
                                                  applied, final_plsn);
}

static void
hard_state_path(RaftGroupCtx *ctx, char *path, size_t pathlen)
{
    /* 控制面沿用原路径，保证组化前后的崩溃恢复（raft_09）语义不变 */
    if (ctx->group_id == RAFT_CONTROL_GROUP)
        snprintf(path, pathlen, "%s/pg_raft_hardstate", DataDir);
    else
        snprintf(path, pathlen, "%s/pg_raft_hardstate.%lld", DataDir,
                 (long long) ctx->group_id);
}

static void
data_initial_baseline_path(int64 gid, char path[MAXPGPATH])
{
    snprintf(path, MAXPGPATH, "%s/pg_raft_initial_baseline.%lld", DataDir,
             (long long) gid);
}

/* Return false on any missing, partial, substituted or foreign proof. Reading
 * also synchronizes the same inode and directory entry before it is used as
 * crash-recovery evidence after an earlier uncertain write outcome. */
static bool
data_initial_baseline_read(int64 gid, const RliIdentity *identity,
                           const RliRecord *replica,
                           RaftInitialBaselineFile *out)
{
    char path[MAXPGPATH];
    struct stat st, named;
    pg_crc32c crc;
    size_t off = 0;
    int fd;

    data_initial_baseline_path(gid, path);
    fd = open(path, O_RDONLY | O_NOFOLLOW);
    if (fd < 0)
        return false;
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_nlink != 1 ||
        st.st_size != (off_t) sizeof(*out))
        goto bad;
    memset(out, 0, sizeof(*out));
    while (off < sizeof(*out))
    {
        ssize_t n = read(fd, (char *) out + off, sizeof(*out) - off);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
            goto bad;
        off += (size_t) n;
    }
    INIT_CRC32C(crc);
    COMP_CRC32C(crc, out, offsetof(RaftInitialBaselineFile, checksum));
    FIN_CRC32C(crc);
    errno = 0;
    if (out->magic != RAFT_INITIAL_BASELINE_MAGIC || out->version != 1 ||
        !EQ_CRC32C(crc, out->checksum) ||
        out->system_identifier != identity->system_identifier ||
        out->node_id != identity->node_id ||
        memcmp(out->cluster_uuid, identity->cluster_uuid, 16) != 0 ||
        out->group_id != (uint64) gid ||
        out->group_generation != replica->group_generation ||
        out->local_incarnation != replica->local_incarnation ||
        out->allocation_index != replica->authorization_index ||
        out->allocation_term != replica->authorization_term ||
        out->local_oid == InvalidOid || out->relfilenode == InvalidOid ||
        memcmp(replica->request_id,
               replica->state == RLI_STATE_ACTIVE ?
               out->activation_request : out->allocation_request, 16) != 0 ||
        pg_fsync(fd) != 0 || lstat(path, &named) != 0 ||
        !S_ISREG(named.st_mode) || named.st_nlink != 1 ||
        named.st_dev != st.st_dev || named.st_ino != st.st_ino ||
        fsync_fname_ext(DataDir, true, false, WARNING) != 0)
        goto bad;
    if (close(fd) != 0)
        return false;
    return true;
bad:
    if (errno == 0)
        errno = EILSEQ;
    (void) close(fd);
    return false;
}

/* Caller holds the group transition lock and has proved STAGING, committed
 * allocation, and the physically empty shard. A partial new file is left as
 * evidence and cannot be overwritten by a retry. */
static bool
data_initial_baseline_create(int64 gid, const RliIdentity *identity,
                             const RliRecord *replica, Oid relid,
                             Oid relfilenode)
{
    RaftInitialBaselineFile proof;
    char path[MAXPGPATH];
    size_t off = 0;
    int fd;

    memset(&proof, 0, sizeof(proof));
    proof.magic = RAFT_INITIAL_BASELINE_MAGIC;
    proof.version = 1;
    proof.system_identifier = identity->system_identifier;
    proof.group_id = (uint64) gid;
    proof.group_generation = replica->group_generation;
    proof.local_incarnation = replica->local_incarnation;
    proof.allocation_index = replica->authorization_index;
    proof.allocation_term = replica->authorization_term;
    proof.node_id = identity->node_id;
    proof.local_oid = relid;
    proof.relfilenode = relfilenode;
    memcpy(proof.cluster_uuid, identity->cluster_uuid, 16);
    memcpy(proof.allocation_request, replica->request_id, 16);
    if (!pg_strong_random(proof.activation_request, 16))
        return false;
    if (memcmp(proof.activation_request, proof.allocation_request, 16) == 0)
        proof.activation_request[0] ^= 0x80;
    INIT_CRC32C(proof.checksum);
    COMP_CRC32C(proof.checksum, &proof,
                offsetof(RaftInitialBaselineFile, checksum));
    FIN_CRC32C(proof.checksum);
    data_initial_baseline_path(gid, path);
    fd = open(path, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (fd < 0)
        return false;
    while (off < sizeof(proof))
    {
        ssize_t n = write(fd, (char *) &proof + off, sizeof(proof) - off);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
        {
            if (n == 0)
                errno = EIO;
            (void) close(fd);
            return false;
        }
        off += (size_t) n;
    }
    if (pg_fsync(fd) != 0)
    {
        (void) close(fd);
        return false;
    }
    if (close(fd) != 0 ||
        fsync_fname_ext(DataDir, true, false, WARNING) != 0)
        return false;
    return true;
}

/* An unsolicited RPC may look up an established replica, but may not
 * complete a local bootstrap. The caller holds the group hardstate lock;
 * any missing/foreign identity or component leaves the group unpublished. */
static bool
data_group_local_active_files(int64 group_id)
{
    RliIdentity identity = {0};
    RliRecord replica;
    RaftInitialBaselineFile baseline;
    unsigned char cluster_uuid[16];
    uint64 generation;
    const char *suffixes[] = {
        "pg_raft_seen", "pg_raft_durable_log", "pg_raft_hardstate"
    };
    char path[MAXPGPATH];
    struct stat st;
    int i;

    if (group_id <= 0 || DataDir == NULL || pg_raft_node_id <= 0 ||
        pg_raft_node_id >= PG_UINT16_MAX ||
        !pg_raft_cluster_identity(cluster_uuid) ||
        !pg_raft_group_generation(group_id, &generation))
        return false;
    identity.system_identifier = GetSystemIdentifier();
    identity.node_id = (uint32) pg_raft_node_id;
    memcpy(identity.cluster_uuid, cluster_uuid, sizeof(cluster_uuid));
    if (rli_try_get(DataDir, &identity, (uint64) group_id, &replica) != 1 ||
        replica.state != RLI_STATE_ACTIVE ||
        replica.group_generation != generation ||
        replica.local_incarnation == 0 ||
        !data_initial_baseline_read(group_id, &identity, &replica, &baseline))
        return false;
    for (i = 0; i < lengthof(suffixes); i++)
    {
        snprintf(path, sizeof(path), "%s/%s.%lld", DataDir, suffixes[i],
                 (long long) group_id);
        if (lstat(path, &st) != 0 || !S_ISREG(st.st_mode) || st.st_nlink != 1)
            return false;
    }
    return true;
}

/* Caller holds the group-id hardstate LWLock.  The marker is deliberately
 * never removed by drop/reset/purge.  It prevents reinitialization after a
 * future hardstate-only loss, not loss that predates marker deployment. */
static bool
raft_seen_marker(RaftGroupCtx *ctx, bool allow_create, bool *was_present)
{
    char path[MAXPGPATH];
    RaftSeenFile expected;
    RaftSeenFile actual;
    struct stat st;
    struct stat named;
    size_t offset;
    int fd;
    bool ok = true;

    if (ctx->group_id == RAFT_CONTROL_GROUP)
        snprintf(path, sizeof(path), "%s/pg_raft_seen", DataDir);
    else
        snprintf(path, sizeof(path), "%s/pg_raft_seen.%lld", DataDir,
                 (long long) ctx->group_id);
    memset(&expected, 0, sizeof(expected));
    expected.magic = RAFT_SEEN_MAGIC;
    expected.version = RAFT_SEEN_VERSION;
    expected.system_identifier = GetSystemIdentifier();
    expected.group_id = ctx->group_id;
    INIT_CRC32C(expected.checksum);
    COMP_CRC32C(expected.checksum, &expected, offsetof(RaftSeenFile, checksum));
    FIN_CRC32C(expected.checksum);

    fd = open(path, O_RDONLY | O_NOFOLLOW, 0);
    if (fd >= 0)
    {
        *was_present = true;
        if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) ||
            st.st_nlink != 1 || st.st_size != (off_t) sizeof(actual))
            ok = false;
        offset = 0;
        while (ok && offset < sizeof(actual))
        {
            ssize_t n = read(fd, (char *) &actual + offset, sizeof(actual) - offset);
            if (n < 0 && errno == EINTR)
                continue;
            if (n <= 0)
            {
                ok = false;
                break;
            }
            offset += (size_t) n;
        }
        if (ok && memcmp(&actual, &expected, sizeof(actual)) != 0)
            ok = false;
        /* A previous process may have failed before syncing this complete
         * marker. At restore, sync the exact validated inode and its parent
         * before treating it as durable evidence. Ordinary persist already
         * follows a successful restore and only revalidates the bytes. */
        if (ok && allow_create && pg_fsync(fd) != 0)
            ok = false;
        if (ok && allow_create &&
            (lstat(path, &named) != 0 || !S_ISREG(named.st_mode) ||
             named.st_nlink != 1 || named.st_dev != st.st_dev ||
             named.st_ino != st.st_ino))
            ok = false;
        if (close(fd) != 0)
            ok = false;
        if (ok && allow_create && fsync_fname_ext(DataDir, true, false, WARNING) != 0)
            ok = false;
        if (ok && allow_create &&
            (lstat(path, &named) != 0 || !S_ISREG(named.st_mode) ||
             named.st_nlink != 1 || named.st_dev != st.st_dev ||
             named.st_ino != st.st_ino))
            ok = false;
        if (!ok)
            elog(WARNING, "pg_raft: seen marker 无效 \"%s\"", path);
        return ok;
    }
    if (errno != ENOENT || !allow_create)
    {
        elog(WARNING, "pg_raft: seen marker 不存在或不可读 \"%s\": %m", path);
        return false;
    }
    *was_present = false;
    fd = open(path, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (fd < 0)
    {
        elog(WARNING, "pg_raft: 无法创建 seen marker \"%s\": %m", path);
        return false;
    }
    offset = 0;
    while (offset < sizeof(expected))
    {
        ssize_t n = write(fd, (const char *) &expected + offset,
                          sizeof(expected) - offset);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
        {
            if (n == 0)
                errno = EIO;
            elog(WARNING, "pg_raft: 写 seen marker 失败 \"%s\": %m", path);
            (void) close(fd);
            return false;       /* retain partial marker as failure evidence */
        }
        offset += (size_t) n;
    }
    if (pg_fsync(fd) != 0)
    {
        elog(WARNING, "pg_raft: seen marker fsync 失败 \"%s\": %m", path);
        (void) close(fd);
        return false;
    }
    if (close(fd) != 0)
    {
        elog(WARNING, "pg_raft: 关闭 seen marker 失败 \"%s\": %m", path);
        return false;
    }
    if (fsync_fname_ext(DataDir, true, false, WARNING) != 0)
        return false;
    return true;
}

/* The durable marker is already present and the group-id lock is held.
 * A crash during this write leaves the marker in place: the next restore
 * refuses a missing or malformed file instead of bootstrapping twice. */
static bool
raft_initial_hardstate_create(RaftGroupCtx *ctx)
{
    RaftHardStateFile hs;
    char path[MAXPGPATH];
    bool pristine;
    size_t offset = 0;
    int fd;

    SpinLockAcquire(&ctx->cons->mutex);
    SpinLockAcquire(&ctx->log->mutex);
    pristine = ctx->cons->state == RAFT_FOLLOWER &&
        ctx->cons->current_term == 0 && ctx->cons->voted_for == 0 &&
        ctx->cons->leader_id == 0 && ctx->log->last_log_index == 0 &&
        ctx->log->commit_index == 0 && ctx->log->last_applied == 0 &&
        ctx->log->base_index == 0 && ctx->log->base_term == 0;
    SpinLockRelease(&ctx->log->mutex);
    SpinLockRelease(&ctx->cons->mutex);
    if (!pristine)
    {
        elog(WARNING, "pg_raft: 组 %lld 内存状态非初始状态，拒绝创建 hardstate",
             (long long) ctx->group_id);
        return false;
    }

    memset(&hs, 0, sizeof(hs));
    hs.magic = RAFT_HARDSTATE_MAGIC;
    hs.version = RAFT_HARDSTATE_VERSION;
    hard_state_path(ctx, path, sizeof(path));
    fd = open(path, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW, 0600);
    if (fd < 0)
    {
        elog(WARNING, "pg_raft: 无法排他初始化 hardstate \"%s\": %m", path);
        return false;
    }
    while (offset < sizeof(hs))
    {
        ssize_t n = write(fd, (const char *) &hs + offset, sizeof(hs) - offset);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
        {
            if (n == 0)
                errno = EIO;
            elog(WARNING, "pg_raft: 写入初始 hardstate 失败 \"%s\": %m", path);
            (void) close(fd);
            return false;
        }
        offset += (size_t) n;
    }
    if (pg_fsync(fd) != 0)
    {
        elog(WARNING, "pg_raft: 初始 hardstate fsync 失败 \"%s\": %m", path);
        (void) close(fd);
        return false;
    }
    if (close(fd) != 0)
    {
        elog(WARNING, "pg_raft: 关闭初始 hardstate 失败 \"%s\": %m", path);
        return false;
    }
    if (fsync_fname_ext(DataDir, true, false, WARNING) != 0)
        return false;
    memcpy(ctx->g->hs_disk_raw, &hs, sizeof(hs));
    ctx->g->hs_disk_len = sizeof(hs);
    ctx->g->hs_disk_expected = true;
    return true;
}

/* Caller holds the group-id hardstate LWLock and supplies one snapshot. */
static bool
persist_hard_state_values(RaftGroupCtx *ctx, const RaftHardStateFile *hs)
{
    char              path[MAXPGPATH];
    char              tmppath[MAXPGPATH];
    int               fd;
    size_t            offset = 0;

    hard_state_path(ctx, path, sizeof(path));

    /* A per-process temp name also prevents collisions with stale files. */
    snprintf(tmppath, sizeof(tmppath), "%s.tmp.%d", path, (int) MyProcPid);

    fd = open(tmppath, O_WRONLY | O_CREAT | O_TRUNC, 0600);
    if (fd < 0)
    {
        elog(WARNING, "pg_raft: 无法打开 hardstate 临时文件 \"%s\": %m", tmppath);
        return false;
    }

    while (offset < sizeof(*hs))
    {
        ssize_t written = write(fd, (const char *) hs + offset,
                                sizeof(*hs) - offset);
        if (written < 0 && errno == EINTR)
            continue;
        if (written <= 0)
        {
            if (written == 0)
                errno = EIO;
            elog(WARNING, "pg_raft: 写入 hardstate 失败 \"%s\": %m", tmppath);
            (void) close(fd);
            (void) unlink(tmppath);
            return false;
        }
        offset += (size_t) written;
    }

    if (pg_fsync(fd) != 0)
    {
        elog(WARNING, "pg_raft: fsync hardstate 失败 \"%s\": %m", tmppath);
        close(fd);
        unlink(tmppath);
        return false;
    }

    if (close(fd) != 0)
    {
        elog(WARNING, "pg_raft: 关闭 hardstate 临时文件失败 \"%s\": %m", tmppath);
        (void) unlink(tmppath);
        return false;
    }

    if (rename(tmppath, path) != 0)
    {
        elog(WARNING, "pg_raft: 重命名 hardstate 文件失败 \"%s\": %m", path);
        unlink(tmppath);
        return false;
    }

    /* A file fsync does not make the renamed directory entry durable. */
    if (fsync_fname_ext(DataDir, true, false, WARNING) != 0)
        return false;

    /* Defensive identity check; lifecycle changes also hold the same lock. */
    if (ctx->group_id != RAFT_CONTROL_GROUP)
    {
        bool live;

        SpinLockAcquire(&RaftGroups->mutex);
        live = ctx->g->in_use && ctx->g->group_id == ctx->group_id;
        SpinLockRelease(&RaftGroups->mutex);
        if (!live)
        {
            if (unlink(path) != 0 && errno != ENOENT)
                elog(WARNING, "pg_raft: 删除已拆组 %lld 的 hardstate 文件 \"%s\" 失败: %m",
                     (long long) ctx->group_id, path);
            return false;
        }
    }

    return true;
}

/*
 * ★ P7-N110：清掉写到一半的 hardstate 临时文件（pg_raft_hardstate*.tmp.<pid>）。
 * 写者在 rename 之前死掉（崩溃、kill -9）才会留下，正常失败时写者自己会删；
 * 这些文件从来不会被读取。只在建共享内存时（postmaster 启动、崩溃后重新初始化）调用 ——
 * 那时没有任何后端在写，删掉是安全的。
 *
 * 注意不按"内存里没有这个组"去删正式的 hardstate 文件：重启后组要等第一个能执行 SQL 的
 * 后端读注册表才建回内存，在那之前删掉就丢了任期和投票记录，正是这个文件要防的事。
 */
static void
raft_hardstate_tmp_cleanup(void)
{
    DIR           *dir;
    struct dirent *de;
    int            n = 0;
    char           path[MAXPGPATH];

    dir = opendir(DataDir);
    if (dir == NULL)
        return;
    while ((de = readdir(dir)) != NULL)
    {
        if (strncmp(de->d_name, "pg_raft_hardstate", 17) != 0 ||
            strstr(de->d_name, ".tmp.") == NULL)
            continue;
        snprintf(path, sizeof(path), "%s/%s", DataDir, de->d_name);
        if (unlink(path) == 0)
            n++;
    }
    closedir(dir);
    if (n > 0)
        elog(LOG, "pg_raft: 启动时清掉 %d 个写到一半的 hardstate 临时文件（P7-N110）", n);
}

/* A cache hit cannot stand in for a file that was removed or changed after
 * the earlier fsync.  This checks current bytes, not power-loss durability or
 * rollback of the file and all external identity evidence together. */
static bool
cached_hardstate_matches(RaftGroupCtx *ctx, const unsigned char *expected,
                         size_t expected_len)
{
    char path[MAXPGPATH];
    unsigned char actual[RAFT_HARDSTATE_RAW_MAX];
    struct stat st;
    size_t nread = 0;
    int fd;
    bool ok = true;

    hard_state_path(ctx, path, sizeof(path));
    fd = open(path, O_RDONLY | O_NOFOLLOW, 0);
    if (fd < 0)
    {
        elog(WARNING, "pg_raft: 无法核对已保存的 hardstate 文件 \"%s\": %m", path);
        return false;
    }
    if (expected_len == 0 || expected_len > sizeof(actual) ||
        fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) ||
        st.st_nlink != 1 || st.st_size != (off_t) expected_len)
        ok = false;
    while (ok && nread < expected_len)
    {
        ssize_t n = read(fd, (char *) actual + nread, expected_len - nread);
        if (n < 0 && errno == EINTR)
            continue;
        if (n <= 0)
        {
            ok = false;
            break;
        }
        nread += (size_t) n;
    }
    if (close(fd) != 0)
        ok = false;
    if (ok && memcmp(actual, expected, expected_len) != 0)
        ok = false;
    if (!ok)
        elog(WARNING, "pg_raft: 已保存的 hardstate 文件 \"%s\" 丢失、损坏或不一致", path);
    return ok;
}

static bool
persist_hard_state_unlocked(RaftGroupCtx *ctx)
{
    LWLock *lock = raft_hardstate_lock(ctx->group_id);
    volatile bool success = false;

    if (ctx->group_id == RAFT_CONTROL_GROUP &&
        !control_certificate_prechecked && !control_rli_ready)
        return false;

    /* Never sample before serialization: an older writer could otherwise
     * rename after a newer one and roll the durable term/vote backwards. */
    LWLockAcquire(lock, LW_EXCLUSIVE);
    PG_TRY();
    {
        RaftHardStateFile hs;
        bool live;
        bool unchanged;
        bool ok;
        bool marker_present = false;

        SpinLockAcquire(&RaftGroups->mutex);
        live = ctx->g->in_use && ctx->g->group_id == ctx->group_id;
        SpinLockRelease(&RaftGroups->mutex);
        if (live && !ctx->g->hs_loaded)
            restore_hard_state_under_lock(ctx);
        if (live && raft_hardstate_healthy(ctx) &&
            !pg_raft_history_check(ctx->group_id, false, true))
            raft_hardstate_fail(ctx);
        if (live && raft_hardstate_healthy(ctx) &&
            !raft_seen_marker(ctx, false, &marker_present))
            raft_hardstate_fail(ctx);
        if (live && raft_hardstate_healthy(ctx) && ctx->g->hs_disk_expected &&
            !cached_hardstate_matches(ctx, ctx->g->hs_disk_raw,
                                      ctx->g->hs_disk_len))
            raft_hardstate_fail(ctx);
        if (live && raft_hardstate_healthy(ctx))
        {
            memset(&hs, 0, sizeof(hs));
            hs.magic = RAFT_HARDSTATE_MAGIC;
            hs.version = RAFT_HARDSTATE_VERSION;
            /* Existing nested users take consensus before log. */
            SpinLockAcquire(&ctx->cons->mutex);
            SpinLockAcquire(&ctx->log->mutex);
            hs.current_term = ctx->cons->current_term;
            hs.voted_for = ctx->cons->voted_for;
            hs.commit_index = ctx->log->commit_index;
            hs.last_applied = ctx->log->last_applied;
            hs.base_index = ctx->log->base_index;
            hs.base_term = ctx->log->base_term;
            unchanged = ctx->g->hs_saved_valid &&
                ctx->g->hs_saved_term == hs.current_term &&
                ctx->g->hs_saved_vote == hs.voted_for &&
                ctx->g->hs_saved_commit == hs.commit_index &&
                ctx->g->hs_saved_applied == hs.last_applied &&
                ctx->g->hs_saved_base_index == hs.base_index &&
                ctx->g->hs_saved_base_term == hs.base_term;
            SpinLockRelease(&ctx->log->mutex);
            SpinLockRelease(&ctx->cons->mutex);
            if (!unchanged)
            {
                ok = persist_hard_state_values(ctx, &hs);
                SpinLockAcquire(&ctx->cons->mutex);
                ctx->g->hs_saved_valid = ok;
                if (ok)
                {
                    memcpy(ctx->g->hs_disk_raw, &hs, sizeof(hs));
                    ctx->g->hs_disk_len = sizeof(hs);
                    ctx->g->hs_disk_expected = true;
                    ctx->g->hs_saved_term = hs.current_term;
                    ctx->g->hs_saved_vote = hs.voted_for;
                    ctx->g->hs_saved_commit = hs.commit_index;
                    ctx->g->hs_saved_applied = hs.last_applied;
                    ctx->g->hs_saved_base_index = hs.base_index;
                    ctx->g->hs_saved_base_term = hs.base_term;
                }
                SpinLockRelease(&ctx->cons->mutex);
                if (!ok)
                    raft_hardstate_fail(ctx);
                success = ok;
            }
            else if (ctx->g->hs_disk_expected)
                success = true;
            else
                raft_hardstate_fail(ctx);
        }
    }
    PG_CATCH();
    {
        raft_hardstate_fail(ctx);
        LWLockRelease(lock);
        PG_RE_THROW();
    }
    PG_END_TRY();
    LWLockRelease(lock);
    return success;
}

static void
restore_hard_state_under_lock(RaftGroupCtx *ctx)
{
    char              path[MAXPGPATH];
    RaftHardStateFile hs;
    struct stat       st;
    struct stat       named;
    int               fd;
    size_t            nread = 0;

    if ((ctx->group_id == RAFT_CONTROL_GROUP &&
         !control_certificate_prechecked && !control_rli_ready) ||
        ctx->g->hs_loaded || !raft_hardstate_healthy(ctx))
        return;

    hard_state_path(ctx, path, sizeof(path));

    fd = open(path, O_RDONLY | O_NOFOLLOW, 0);
    if (fd < 0)
    {
        if (errno == ENOENT)
        {
            bool marker_present = false;

            if (!pg_raft_history_check(ctx->group_id, ctx->g->bootstrap_allowed, false))
            {
                raft_hardstate_fail(ctx);
                return;
            }

            /* Node history was durably extended before either per-group
             * file. Losing both no longer permits empty reinitialization. */
            if (!raft_seen_marker(ctx, true, &marker_present) || marker_present)
            {
                if (marker_present)
                    elog(WARNING, "pg_raft: 组 %lld 曾参与但 hardstate 缺失，拒绝重新初始化",
                         (long long) ctx->group_id);
                raft_hardstate_fail(ctx);
                return;
            }
            /* The descriptor journal is an independent durability domain.
             * Create it before the first hardstate: a later missing journal
             * on an established group must never mean an empty log. */
            if (!raft_journal_create_initial(ctx))
            {
                raft_hardstate_fail(ctx);
                return;
            }
            if (!raft_initial_hardstate_create(ctx))
            {
                raft_hardstate_fail(ctx);
                return;
            }
            ctx->g->hs_loaded = true;
            return;
        }
        elog(WARNING, "pg_raft: 无法读取 hardstate 文件 \"%s\": %m", path);
        raft_hardstate_fail(ctx);
        return;
    }

    if (!pg_raft_history_check(ctx->group_id, false, true))
    {
        (void) close(fd);
        raft_hardstate_fail(ctx);
        return;
    }
    memset(&hs, 0, sizeof(hs));
    if (fstat(fd, &st) != 0 || !S_ISREG(st.st_mode) || st.st_nlink != 1)
    {
        elog(WARNING, "pg_raft: 无法检查 hardstate 文件 \"%s\": %m", path);
        (void) close(fd);
        raft_hardstate_fail(ctx);
        return;
    }
    while (nread < sizeof(hs))
    {
        ssize_t n = read(fd, (char *) &hs + nread, sizeof(hs) - nread);
        if (n < 0 && errno == EINTR)
            continue;
        if (n < 0)
        {
            elog(WARNING, "pg_raft: 读取 hardstate 文件失败 \"%s\": %m", path);
            (void) close(fd);
            raft_hardstate_fail(ctx);
            return;
        }
        if (n == 0)
            break;
        nread += (size_t) n;
    }
    /*
     * v1 文件比 v2 短一个 int64，只能按 v1 的长度读到。先做长度/魔数/版本
     * 校验，通过之后再决定 last_applied 是否可信 —— 顺序反了就会读到未初始化
     * 内存。memset 保证 v1 情况下 last_applied 天然为 0。
     */
    if (nread < RAFT_HARDSTATE_V1_SIZE ||
        hs.magic != RAFT_HARDSTATE_MAGIC ||
        hs.version < RAFT_HARDSTATE_VERSION_MIN ||
        hs.version > RAFT_HARDSTATE_VERSION ||
        (hs.version == 1 && nread != RAFT_HARDSTATE_V1_SIZE) ||
        (hs.version == 2 && nread != RAFT_HARDSTATE_V2_SIZE) ||
        (hs.version == 3 && nread != sizeof(hs)) ||
        st.st_size != (off_t) nread ||
        hs.current_term < 0 || hs.voted_for < 0 ||
        hs.voted_for >= PG_UINT16_MAX || hs.commit_index < 0 ||
        hs.last_applied < 0 || hs.base_index < 0 || hs.base_term < 0 ||
        (hs.version >= 2 && hs.last_applied > hs.commit_index) ||
        (hs.version >= 3 &&
         (hs.base_index > hs.commit_index || hs.base_index > hs.last_applied ||
          (hs.base_index == 0) != (hs.base_term == 0) ||
          hs.base_term > hs.current_term)))
    {
        elog(WARNING, "pg_raft: hardstate 文件损坏，禁止该组继续参与共识 \"%s\"", path);
        (void) close(fd);
        raft_hardstate_fail(ctx);
        return;
    }

    /* An earlier process may have observed an fsync/close/dirsync failure
     * while leaving a complete file in cache.  Validate and synchronize the
     * same open inode, then its directory entry, before publishing state. */
    if (pg_fsync(fd) != 0 ||
        lstat(path, &named) != 0 || !S_ISREG(named.st_mode) ||
        named.st_nlink != 1 || named.st_dev != st.st_dev ||
        named.st_ino != st.st_ino)
    {
        elog(WARNING, "pg_raft: 无法同步或核对 hardstate 文件 \"%s\": %m", path);
        (void) close(fd);
        raft_hardstate_fail(ctx);
        return;
    }
    if (close(fd) != 0)
    {
        elog(WARNING, "pg_raft: 关闭 hardstate 文件失败 \"%s\": %m", path);
        raft_hardstate_fail(ctx);
        return;
    }
    if (fsync_fname_ext(DataDir, true, false, WARNING) != 0 ||
        lstat(path, &named) != 0 || !S_ISREG(named.st_mode) ||
        named.st_nlink != 1 || named.st_dev != st.st_dev ||
        named.st_ino != st.st_ino)
    {
        elog(WARNING, "pg_raft: 无法同步或核对 hardstate 目录项 \"%s\"", path);
        raft_hardstate_fail(ctx);
        return;
    }

    {
        bool marker_present = false;

        /* A legacy valid file can be enrolled, but only after its complete
         * format and semantic validation above. */
        if (!raft_seen_marker(ctx, true, &marker_present))
        {
            raft_hardstate_fail(ctx);
            return;
        }
    }

    /* Save bytes exactly as read before normalizing v1/v2; padding and length
     * can differ from a newly written v3 file. Protected by hardstate lock. */
    memcpy(ctx->g->hs_disk_raw, &hs, nread);
    ctx->g->hs_disk_len = nread;
    ctx->g->hs_disk_expected = true;

    if (hs.version < 2)
        hs.last_applied = 0;    /* v1 没有该字段，退化为"从 0 起重放" */
    if (hs.version < 3)
        hs.base_index = hs.base_term = 0;   /* v1/v2：从未压缩过 */

    SpinLockAcquire(&ctx->cons->mutex);
    if (hs.current_term > ctx->cons->current_term)
        ctx->cons->current_term = hs.current_term;
    ctx->cons->voted_for = hs.voted_for;
    SpinLockRelease(&ctx->cons->mutex);

    SpinLockAcquire(&ctx->log->mutex);
    if (hs.commit_index > ctx->log->commit_index)
        ctx->log->commit_index = hs.commit_index;
    if (hs.last_applied > ctx->log->last_applied)
        ctx->log->last_applied = hs.last_applied;
    if (ctx->log->last_applied > ctx->log->commit_index)
        ctx->log->last_applied = ctx->log->commit_index;
    if (hs.base_index > ctx->log->base_index)
    {
        ctx->log->base_index = hs.base_index;
        ctx->log->base_term = hs.base_term;
    }
    /*
     * 压缩基点之前的条目已经不存在了，三个游标都不能落在基点之下 ——
     * 否则 apply 会去取一条永远取不到的条目而永久卡住。
     */
    if (ctx->log->last_log_index < ctx->log->base_index)
        ctx->log->last_log_index = ctx->log->base_index;
    if (ctx->log->commit_index < ctx->log->base_index)
        ctx->log->commit_index = ctx->log->base_index;
    if (ctx->log->last_applied < ctx->log->base_index)
        ctx->log->last_applied = ctx->log->base_index;
    SpinLockRelease(&ctx->log->mutex);
    ctx->g->hs_loaded = true;
}

static void
restore_hard_state_if_needed(RaftGroupCtx *ctx)
{
    LWLock *lock = raft_hardstate_lock(ctx->group_id);
    bool live;

    LWLockAcquire(lock, LW_EXCLUSIVE);
    PG_TRY();
    {
        SpinLockAcquire(&RaftGroups->mutex);
        live = ctx->g->in_use && ctx->g->group_id == ctx->group_id;
        SpinLockRelease(&RaftGroups->mutex);
        if (live)
            restore_hard_state_under_lock(ctx);
    }
    PG_FINALLY();
    {
        LWLockRelease(lock);
    }
    PG_END_TRY();
}

static bool
raft_persist_spi_begin(bool *spi_owned)
{
    if (!pg_raft_spi_begin(spi_owned))
        return false;
    if (*spi_owned)
        PushActiveSnapshot(GetTransactionSnapshot());
    return true;
}

static void
raft_persist_spi_end(bool spi_owned)
{
    if (spi_owned)
    {
        PopActiveSnapshot();
        pg_raft_spi_end(true);
    }
}

/* partdist.raft_log 是否已带 group_id 列（组化后的形态） */
static bool
raft_log_table_ready(void)
{
    return (SPI_execute("SELECT 1 FROM information_schema.columns "
                        "WHERE table_schema = 'partdist' "
                        "AND table_name = 'raft_log' "
                        "AND column_name = 'group_id'",
                        true, 1) == SPI_OK_SELECT && SPI_processed > 0);
}

static void logtrack_note(int64 group_id, int64 index);   /* P7-N46，定义见下 */

static void
delete_log_entry_sql(RaftGroupCtx *ctx, int64 index)
{
    StringInfoData sql;
    bool           spi_owned;

    if (ctx->g->sql_marked_upto > index - 1)
        ctx->g->sql_marked_upto = index - 1;   /* P7-N41：水位随删行退回 */

    if (index <= 0 || !raft_persist_spi_begin(&spi_owned))
        return;

    if (!raft_log_table_ready())
    {
        raft_persist_spi_end(spi_owned);
        return;
    }

    logtrack_note(ctx->group_id, index);    /* P7-N46：删行回滚会让旧行复活 */
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "DELETE FROM partdist.raft_log "
                     "WHERE group_id = %lld AND log_index = %lld",
                     (long long) ctx->group_id, (long long) index);
    (void) SPI_execute(sql.data, false, 0);
    pfree(sql.data);

    raft_persist_spi_end(spi_owned);
}

/*
 * 冲突截断时把 SQL 日志里 index 之后的行一并删掉。
 *
 * 环内截断只改 last_log_index，SQL 行照旧留着 —— 在有了 log_get_entry_sql
 * 回读之后，这些被截断的行会被重新读出来当成"本节点持有的条目"，重启的
 * restore 也会把它们灌回环。必须与环的截断同时发生。
 */
static void
delete_log_entries_after_sql(RaftGroupCtx *ctx, int64 index)
{
    StringInfoData sql;
    bool           spi_owned;

    if (ctx->g->sql_marked_upto > index)
        ctx->g->sql_marked_upto = index;   /* P7-N41：水位随删行退回 */

    if (index < 0 || !raft_persist_spi_begin(&spi_owned))
        return;

    if (!raft_log_table_ready())
    {
        raft_persist_spi_end(spi_owned);
        return;
    }

    logtrack_note(ctx->group_id, index + 1);    /* P7-N46：删行回滚会让旧行复活 */
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "DELETE FROM partdist.raft_log "
                     "WHERE group_id = %lld AND log_index > %lld",
                     (long long) ctx->group_id, (long long) index);
    (void) SPI_execute(sql.data, false, 0);
    pfree(sql.data);

    raft_persist_spi_end(spi_owned);
}

static RaftLogEntry *
log_slot(RaftGroupCtx *ctx, int64 index)
{
    if (index <= 0)
        return NULL;
    return &ctx->log->ring[(index - 1) % RAFT_LOG_CAPACITY];
}

static bool
log_get_entry_locked(RaftGroupCtx *ctx, int64 index, RaftLogEntry *out)
{
    RaftLogEntry *e;

    if (index <= 0 || index > ctx->log->last_log_index)
        return false;
    e = log_slot(ctx, index);
    if (e->index != index)
        return false;
    *out = *e;
    return true;
}

/* Historical name retained for callers. The independently synced journal,
 * not transaction-visible SQL raft_log, is now the authoritative ring miss. */
static bool
log_get_entry_sql(RaftGroupCtx *ctx, int64 index, RaftLogEntry *out)
{
    return raft_journal_read(ctx, index, out, NULL);
}

/*
 * Two-level lookup: ring first, durable journal on a miss. The journal
 * accepts BGWorker callers and needs no SQL transaction.
 */
static bool
log_get_entry_ext(RaftGroupCtx *ctx, int64 index, RaftLogEntry *out)
{
    bool got;

    SpinLockAcquire(&ctx->log->mutex);
    got = log_get_entry_locked(ctx, index, out);
    SpinLockRelease(&ctx->log->mutex);

    if (got)
        return got;

    return log_get_entry_sql(ctx, index, out);
}

static void
current_last_log_info_locked(RaftGroupCtx *ctx, int64 *last_idx, int64 *last_term)
{
    RaftLogEntry entry;

    *last_idx = ctx->log->last_log_index;
    *last_term = 0;

    if (*last_idx <= 0)
        return;

    if (log_get_entry_locked(ctx, *last_idx, &entry))
        *last_term = entry.term;
    else if (*last_idx == ctx->log->base_index)
        *last_term = ctx->log->base_term;   /* 末尾恰好就是压缩基点 */
}

/*
 * 取 index 处的 term。压缩基点上的条目已被删除，只剩 base_term 可用 ——
 * prev 一致性检查与选举的日志新旧比较都必须认它，否则一压缩就没人能通过
 * 基点处的 prev 检查（也就没人能再当选或被复制）。
 *
 * 返回 false = 本节点无从判断（比基点还老，或是尚未持有的空洞）。
 * 调用方**不得**持有 log->mutex：SQL 那一级要走 SPI。
 */
static bool
log_term_at(RaftGroupCtx *ctx, int64 index, int64 *term)
{
    RaftLogEntry e;
    int64        base_idx;
    int64        base_term;

    if (index <= 0)
    {
        *term = 0;
        return true;
    }

    SpinLockAcquire(&ctx->log->mutex);
    base_idx = ctx->log->base_index;
    base_term = ctx->log->base_term;
    SpinLockRelease(&ctx->log->mutex);

    if (index == base_idx)
    {
        *term = base_term;
        return true;
    }

    if (log_get_entry_ext(ctx, index, &e))
    {
        *term = e.term;
        return true;
    }
    return false;
}

static bool
candidate_log_is_up_to_date_locked(RaftGroupCtx *ctx, int64 cand_last_idx,
                                   int64 cand_last_term)
{
    int64 local_last_idx;
    int64 local_last_term;

    current_last_log_info_locked(ctx, &local_last_idx, &local_last_term);

    if (cand_last_term != local_last_term)
        return cand_last_term > local_last_term;
    return cand_last_idx >= local_last_idx;
}

/*
 * wait_for_log_room — 环满时**阻塞等 apply 追上**，而不是直接丢弃提案（§13 约束 13）。
 *
 * 为什么必须是等而不是拒：数据面的提案一旦被拒，pg_partdist 侧的复制挂钩报错、
 * 事务中止 —— 可对 VACUUM 这类调用方，它的物理变更（尾部截断、页面冻结）**在
 * leader 上已经 durable 且不随事务回滚**。于是 leader 短了、follower 没短，
 * 而 discard 还会把 leader 段里那条也截掉，分叉从此无痕。
 * 把"拒绝"换成"背压"，写入侧慢下来，数据不丢。
 *
 * 等待是安全的，不会自锁 —— 实测（1 分片 3 副本，分批 INSERT + VACUUM FREEZE）
 * 环深度会瞬时冲到 86 但每次都回落到 0：**apply 是健康的，环满是突发流量的
 * 瞬时现象**。会让 apply 真正停住的曾是认领在 FATAL 上泄漏（#39，已由常驻
 * before_shmem_exit 回调归还）和 data_entry_apply 持续返回 false（超时兜底）。
 *
 * 每轮先 group_apply_pending 主动排空（本 backend 能推就自己推），推不动
 * （另一个 backend 正持有 apply 认领）才睡 1ms 再看。
 */
static bool
wait_for_log_room(RaftGroupCtx *ctx)
{
    TimestampTz start = GetCurrentTimestamp();
    bool        waited = false;

    for (;;)
    {
        bool has_room;

        group_apply_pending(ctx);

        SpinLockAcquire(&ctx->log->mutex);
        has_room = (ctx->log->last_log_index - ctx->log->last_applied
                    < RAFT_LOG_CAPACITY - 1);
        if (!has_room && !waited)
            ctx->log->ring_full_waits++;
        SpinLockRelease(&ctx->log->mutex);

        if (has_room)
            return true;

        waited = true;

        if (pg_raft_propose_wait_ms <= 0)
            return false;       /* 0 = 不等，保留旧行为（诊断用） */
        if (TimestampDifferenceExceeds(start, GetCurrentTimestamp(),
                                       pg_raft_propose_wait_ms))
            return false;

        CHECK_FOR_INTERRUPTS();     /* 用户取消 / 关库要能打断 */
        pg_usleep(1000L);
    }
}

static int64
log_append_locked(RaftGroupCtx *ctx, int64 term, const char *op_type,
                  const char *payload)
{
    int64         idx;
    RaftLogEntry *e;

    if (term <= 0 || ctx->log->last_log_index == PG_INT64_MAX ||
        op_type == NULL || payload == NULL || op_type[0] == '\0' ||
        strnlen(op_type, RAFT_OP_LEN) >= RAFT_OP_LEN ||
        strnlen(payload, RAFT_PAYLOAD_MAX) >= RAFT_PAYLOAD_MAX)
        return 0;               /* Never publish a truncated command. */

    if (ctx->log->last_log_index - ctx->log->last_applied >= RAFT_LOG_CAPACITY - 1)
    {
        elog(WARNING, "pg_raft: group %lld log ring full, cannot append",
             (long long) ctx->group_id);
        return 0;
    }

    idx = ctx->log->last_log_index + 1;
    e = log_slot(ctx, idx);
    e->index = idx;
    e->term = term;
    strlcpy(e->op_type, op_type, RAFT_OP_LEN);
    strlcpy(e->payload, payload, RAFT_PAYLOAD_MAX);
    ctx->log->last_log_index = idx;
    ctx->log->mutation_epoch++;
    return idx;
}

static bool
log_truncate_after_locked(RaftGroupCtx *ctx, int64 index)
{
    /* Committed/applied history is immutable. Never "repair" a conflict by
     * moving those watermarks backwards. Caller must handle refusal. */
    if (index < ctx->log->commit_index || index < ctx->log->last_applied ||
        index < ctx->log->base_index || index > ctx->log->last_log_index)
        return false;
    if (index < ctx->log->last_log_index)
    {
        ctx->log->last_log_index = index;
        ctx->log->mutation_epoch++;
    }
    return true;
}

/* Every voter stores the exact command and, for data entries, the raw
 * ParWAL record bytes. This file is independent of the caller's SQL/PG WAL
 * transaction. SQL raft_log is only a queryable projection of this history.
 * The 16-byte envelope is architecture-independent and versioned. */
#define RAFT_JOURNAL_ENTRY_HEADER 16
static void
raft_journal_put32(unsigned char *p, uint32 v)
{
    p[0] = v & 255; p[1] = (v >> 8) & 255;
    p[2] = (v >> 16) & 255; p[3] = (v >> 24) & 255;
}

static uint32
raft_journal_get32(const unsigned char *p)
{
    return (uint32) p[0] | ((uint32) p[1] << 8) |
           ((uint32) p[2] << 16) | ((uint32) p[3] << 24);
}

static bool
raft_journal_identity(RaftGroupCtx *ctx, RdlIdentity *identity)
{
    RliIdentity local;
    RliRecord replica;
    int found;

    memset(identity, 0, sizeof(*identity));
    errno = EILSEQ;
    identity->group = (uint64) ctx->group_id;
    if (!pg_raft_cluster_identity(identity->cluster_uuid) ||
        !pg_raft_group_generation(ctx->group_id, &identity->generation) ||
        identity->generation == 0)
        return false;
    if (ctx->group_id == RAFT_CONTROL_GROUP)
        return true;            /* v3 control journal and immutable genesis */

    /* Data journals use v4 and are bound to a validated local replica
     * incarnation. A removed replica's old file cannot become this group's
     * new history merely because the global group ID has been reused. This
     * identity check grants neither voting rights nor baseline provenance. */
    if (ctx->group_id < 0 || DataDir == NULL || pg_raft_node_id <= 0 ||
        pg_raft_node_id >= PG_UINT16_MAX)
    {
        errno = EINVAL;
        return false;
    }
    memset(&local, 0, sizeof(local));
    local.system_identifier = GetSystemIdentifier();
    local.node_id = (uint32) pg_raft_node_id;
    memcpy(local.cluster_uuid, identity->cluster_uuid,
           sizeof(local.cluster_uuid));
    found = rli_try_get(DataDir, &local, (uint64) ctx->group_id, &replica);
    if (found <= 0)
    {
        if (found == 0)
            errno = ENOENT;
        return false;
    }
    if (replica.group_generation != identity->generation ||
        replica.local_incarnation == 0 ||
        (replica.state != RLI_STATE_STAGING &&
         replica.state != RLI_STATE_ACTIVE))
    {
        errno = EILSEQ;
        return false;
    }
    identity->node_id = local.node_id;
    identity->local_incarnation = replica.local_incarnation;
    return true;
}

static void
raft_journal_path(RaftGroupCtx *ctx, char *path, size_t len)
{
    snprintf(path, len, "%s/pg_raft_durable_log.%lld", DataDir,
             (long long) ctx->group_id);
}

static LWLock *
raft_journal_lock(RaftGroupCtx *ctx)
{
    uint64 slot = (uint64) ctx->group_id % PG_RAFT_DURABLE_LOG_LOCK_PARTITIONS;

    return &GetNamedLWLockTranche("pg_raft_durable_log")[slot].lock;
}

/* A private session advisory lock participates in PostgreSQL's deadlock
 * detection and does not suppress interrupts while a follower waits on SPI.
 * Ordinary SQL advisory APIs use key-space tag 1 or 2; tag 0x5246 is reserved
 * here. The database field is zero because group state is shared by all
 * backends in this PostgreSQL instance. Lock order: transition -> journal ->
 * consensus spin -> log spin. */
static LOCKTAG
raft_group_advisory_lock(RaftGroupCtx *ctx, uint16 kind)
{
    LOCKTAG tag;
    uint64 gid = (uint64) ctx->group_id;

    SET_LOCKTAG_ADVISORY(tag, InvalidOid, (uint32) (gid >> 32),
                         (uint32) gid, kind);
    return tag;
}

static LOCKTAG
raft_transition_lock(RaftGroupCtx *ctx)
{
    return raft_group_advisory_lock(ctx, 0x5246);
}

static void
raft_transition_acquire(const LOCKTAG *tag)
{
    (void) LockAcquire(tag, ExclusiveLock, true, false);
}

static void
raft_transition_release(const LOCKTAG *tag)
{
    if (!LockRelease(tag, ExclusiveLock, true))
        elog(PANIC, "pg_raft: transition advisory lock ownership lost");
}

/* Internal RPCs may wait on PostgreSQL row/table locks while holding a
 * transition advisory lock. Bound that wait without overriding a stricter
 * caller-provided limit. LOCAL scope preserves the session after the RPC. */
static void
raft_rpc_bound_lock_wait(void)
{
    if (LockTimeout <= 0 || LockTimeout > 1000)
        (void) set_config_option("lock_timeout", "1000", PGC_USERSET,
                                 PGC_S_SESSION, GUC_ACTION_LOCAL, true, 0, false);
}

/* Called under the group hardstate lock during first bootstrap only. An
 * existing manifest is historical evidence and cannot be replaced. */
static bool
raft_journal_create_initial(RaftGroupCtx *ctx)
{
    char path[MAXPGPATH];
    RdlIdentity identity;
    RaftDurableLog *journal;
    LWLock *lock = raft_journal_lock(ctx);

    raft_journal_path(ctx, path, sizeof(path));
    if (!raft_journal_identity(ctx, &identity))
    {
        elog(WARNING, "pg_raft: no validated cluster/group identity for journal group %lld",
             (long long) ctx->group_id);
        return false;
    }
    LWLockAcquire(lock, LW_EXCLUSIVE);
    journal = rdl_create(path, &identity);
    if (journal != NULL)
        rdl_close(journal);
    else
        elog(WARNING, "pg_raft: cannot initialize durable journal for group %lld at %s: %m",
             (long long) ctx->group_id, path);
    LWLockRelease(lock);
    return journal != NULL;
}

/* Called only after committed allocation, durable first RLI STAGING, group
 * history/seen, and proof that hardstate is absent. It can finish interrupted
 * initial lock/header writes; normal restore and ACTIVE replicas never use it. */
static bool
raft_journal_prepare_staged_initial(RaftGroupCtx *ctx)
{
    char path[MAXPGPATH];
    RdlIdentity identity;
    RaftDurableLog *journal;
    LWLock *lock = raft_journal_lock(ctx);

    raft_journal_path(ctx, path, sizeof(path));
    if (!raft_journal_identity(ctx, &identity))
        return false;
    LWLockAcquire(lock, LW_EXCLUSIVE);
    journal = rdl_create_staged_resume(path, &identity);
    if (journal != NULL)
        rdl_close(journal);
    else
        elog(WARNING, "pg_raft: cannot resume staged empty journal for group %lld at %s: %m",
             (long long) ctx->group_id, path);
    LWLockRelease(lock);
    return journal != NULL;
}

typedef struct RaftJournalGuard
{
    LWLock *lock;
    RaftDurableLog *journal;
} RaftJournalGuard;

/* On any identity, integrity, or I/O failure, fence the group. The errno
 * may describe a partial write with unknown outcome; never reuse an index
 * until a subsequent validated recovery has resolved it. */
static bool
raft_journal_open(RaftGroupCtx *ctx, RaftJournalGuard *guard)
{
    char path[MAXPGPATH];
    RdlIdentity identity;
    int64 floor;

    memset(guard, 0, sizeof(*guard));
    if (!raft_journal_identity(ctx, &identity))
    {
        if (errno != EAGAIN)
            raft_hardstate_fail(ctx);
        return false;
    }
    guard->lock = raft_journal_lock(ctx);
    LWLockAcquire(guard->lock, LW_EXCLUSIVE);
    SpinLockAcquire(&ctx->log->mutex);
    floor = ctx->log->commit_index;
    SpinLockRelease(&ctx->log->mutex);
    raft_journal_path(ctx, path, sizeof(path));
    guard->journal = rdl_open(path, &identity, (uint64) floor);
    if (guard->journal == NULL)
    {
        elog(WARNING, "pg_raft: durable journal for group %lld unavailable at %s: %m",
             (long long) ctx->group_id, path);
        LWLockRelease(guard->lock);
        guard->lock = NULL;
        raft_hardstate_fail(ctx);
        return false;
    }
    return true;
}

static void
raft_journal_close(RaftJournalGuard *guard)
{
    if (guard->journal != NULL)
        rdl_close(guard->journal);
    if (guard->lock != NULL)
        LWLockRelease(guard->lock);
    guard->journal = NULL;
    guard->lock = NULL;
}

static unsigned char *
raft_journal_encode(const char *op, const char *payload, const char *hex,
                    size_t *outlen)
{
    size_t op_len = strlen(op);
    size_t payload_len = strlen(payload);
    size_t hex_len = hex != NULL ? strlen(hex) : 0;
    unsigned char *buf;

    if (op_len == 0 || op_len >= RAFT_OP_LEN ||
        payload_len >= RAFT_PAYLOAD_MAX || hex_len > UINT32_MAX ||
        op_len + payload_len + hex_len > 16 * 1024 * 1024 - RAFT_JOURNAL_ENTRY_HEADER)
        return NULL;
    *outlen = RAFT_JOURNAL_ENTRY_HEADER + op_len + payload_len + hex_len;
    buf = palloc(*outlen);
    memcpy(buf, "RLE1", 4);
    raft_journal_put32(buf + 4, (uint32) op_len);
    raft_journal_put32(buf + 8, (uint32) payload_len);
    raft_journal_put32(buf + 12, (uint32) hex_len);
    memcpy(buf + 16, op, op_len);
    memcpy(buf + 16 + op_len, payload, payload_len);
    if (hex_len)
        memcpy(buf + 16 + op_len + payload_len, hex, hex_len);
    return buf;
}

static bool
raft_journal_decode(uint64 index, uint64 term, const void *bytes, size_t len,
                    RaftLogEntry *entry, char **hex_out)
{
    const unsigned char *p = bytes;
    uint32 op_len, payload_len, hex_len;

    if (len < RAFT_JOURNAL_ENTRY_HEADER || memcmp(p, "RLE1", 4) != 0 ||
        index > PG_INT64_MAX || term == 0 || term > PG_INT64_MAX)
        return false;
    op_len = raft_journal_get32(p + 4);
    payload_len = raft_journal_get32(p + 8);
    hex_len = raft_journal_get32(p + 12);
    if (op_len == 0 || op_len >= RAFT_OP_LEN || payload_len >= RAFT_PAYLOAD_MAX ||
        len != RAFT_JOURNAL_ENTRY_HEADER + (size_t) op_len + payload_len + hex_len ||
        (hex_len % 2) != 0)
        return false;
    memset(entry, 0, sizeof(*entry));
    entry->index = (int64) index;
    entry->term = (int64) term;
    memcpy(entry->op_type, p + 16, op_len);
    memcpy(entry->payload, p + 16 + op_len, payload_len);
    if ((strcmp(entry->op_type, RAFT_OP_PARWAL) == 0) != (hex_len > 0))
        return false;
    if (hex_out != NULL)
    {
        *hex_out = palloc(hex_len + 1);
        memcpy(*hex_out, p + 16 + op_len + payload_len, hex_len);
        (*hex_out)[hex_len] = '\0';
    }
    return true;
}

typedef struct RaftAllocationRequest
{
    int64 group_id;
    int32 placement_node;
    char request_id[37];
} RaftAllocationRequest;

/* Parse without mutating a projection. Current placement status is checked
 * only for a new proposal; replayed committed entries remain valid if the
 * placement subsequently goes down. The independent journal, not this SQL
 * snapshot, is the authority for request/gid uniqueness. */
static bool
raft_allocation_parse(const char *payload, bool require_active,
                      RaftAllocationRequest *request)
{
    static const char *query =
        "WITH v AS (SELECT $1::jsonb AS j), p AS ("
        " SELECT j,j->>'group_id' AS gid,j->>'generation' AS gen,"
        " j->>'placement_node' AS node,j->>'cluster_uuid' AS cluster,"
        " j->>'change_id' AS request FROM v) "
        "SELECT gid::bigint,node::integer,request::uuid::text FROM p "
        "WHERE jsonb_typeof(j)='object' AND (SELECT count(*) FROM jsonb_object_keys(j))=5 "
        "AND gid ~ '^[1-9][0-9]*$' AND gen ~ '^[1-9][0-9]*$' "
        "AND node ~ '^[1-9][0-9]*$' AND cluster=partdist.pg_raft_cluster_uuid() "
        "AND gen::numeric=gid::numeric+1 AND node::numeric BETWEEN 1 AND 65534 "
        "AND request=request::uuid::text "
        "AND request::uuid <> '00000000-0000-0000-0000-000000000000'::uuid "
        "AND (NOT $2::boolean OR EXISTS (SELECT 1 FROM partdist.node_map "
        "WHERE node_id=node::integer AND status='active'))";
    Oid types[2] = {TEXTOID, BOOLOID};
    Datum args[2];
    bool owned, isnull, ok = false;
    int ret;
    char *id;

    if (payload == NULL || request == NULL || !raft_persist_spi_begin(&owned))
        return false;
    args[0] = CStringGetTextDatum(payload);
    args[1] = BoolGetDatum(require_active);
    ret = SPI_execute_with_args(query, 2, types, args, NULL, true, 1);
    if (ret == SPI_OK_SELECT && SPI_processed == 1)
    {
        request->group_id = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
                                            SPI_tuptable->tupdesc, 1, &isnull));
        if (!isnull)
        {
            request->placement_node = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[0],
                                                 SPI_tuptable->tupdesc, 2, &isnull));
            if (!isnull)
            {
                id = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3);
                if (id != NULL && strlen(id) == 36)
                {
                    strlcpy(request->request_id, id, sizeof(request->request_id));
                    ok = request->group_id > 0 && request->placement_node > 0;
                }
            }
        }
    }
    raft_persist_spi_end(owned);
    return ok;
}

/* Metadata preflight for a NEW allocation, after committed-RDL dedupe. The
 * control leader may be any MX node, so demand a locally synchronized Citus
 * catalog row naming the intended active worker by address and port. The
 * worker itself later proves the physical empty shard before RLI activation. */
static bool
raft_allocation_has_citus_placement(const RaftAllocationRequest *request)
{
    static const char *query =
        "SELECT count(*)=1 FROM pg_catalog.pg_dist_shard s "
        "JOIN pg_catalog.pg_dist_partition d ON d.logicalrelid=s.logicalrelid "
        "JOIN pg_catalog.pg_dist_placement p ON p.shardid=s.shardid "
        "JOIN pg_catalog.pg_dist_node n ON n.groupid=p.groupid "
        "JOIN partdist.node_map m ON m.node_id=$2 "
        "WHERE s.shardid=$1 AND d.partmethod='h' "
        "AND p.shardstate=1 AND n.noderole='primary' AND n.isactive "
        "AND m.status='active' AND n.nodeport=m.port "
        "AND (n.nodename=m.hostname OR "
        "     (n.nodename IN ('localhost','127.0.0.1') "
        "      AND m.hostname IN ('localhost','127.0.0.1')))";
    Oid types[2] = {INT8OID, INT4OID};
    Datum args[2] = {Int64GetDatum(request->group_id),
                     Int32GetDatum(request->placement_node)};
    bool owned, isnull, ok = false;
    Datum value;

    if (!raft_persist_spi_begin(&owned))
        return false;
    if (SPI_execute_with_args(query, 2, types, args, NULL, true, 1) == SPI_OK_SELECT &&
        SPI_processed == 1)
    {
        value = SPI_getbinval(SPI_tuptable->vals[0],
                              SPI_tuptable->tupdesc, 1, &isnull);
        ok = !isnull && DatumGetBool(value);
    }
    raft_persist_spi_end(owned);
    return ok;
}

/* Called with the control transition advisory lock held. Read bounded pages
 * under the journal LWLock, then release it before parsing JSON through SPI.
 * No committed allocation snapshot exists yet, so a compacted prefix cannot
 * prove request/gid uniqueness. A matching uncommitted entry is unknown, not
 * success; a committed identical request returns its original index. */
static int
raft_allocation_lookup(RaftGroupCtx *ctx, const RaftAllocationRequest *wanted,
                       int64 *existing_index)
{
    enum { PAGE_SIZE = 32 };
    RaftLogEntry *entries = palloc(sizeof(RaftLogEntry) * PAGE_SIZE);
    uint64 pos = 1, original_last = 0, original_commit = 0;
    bool first = true, found = false;
    int result = 0;

    *existing_index = 0;
    for (;;)
    {
        RaftJournalGuard guard;
        uint64 base, base_term, last, commit, term, end, idx;
        const void *bytes;
        size_t len;
        int count = 0, i;
        bool valid;

        if (!raft_journal_open(ctx, &guard))
        {
            result = -1;
            break;
        }
        valid = rdl_base_index(guard.journal, &base, &base_term) == 0 && base == 0 &&
                rdl_last_index(guard.journal, &last) == 0 && last <= PG_INT64_MAX &&
                rdl_commit_index(guard.journal, &commit) == 0 && commit <= last;
        if (valid && !first)
            valid = last == original_last && commit == original_commit;
        if (valid && first)
        {
            original_last = last;
            original_commit = commit;
            first = false;
        }
        end = valid && pos <= last ? Min(last, pos + PAGE_SIZE - 1) : 0;
        for (idx = pos; valid && end > 0 && idx <= end; idx++)
        {
            RaftLogEntry entry;

            if (rdl_get(guard.journal, idx, &term, &bytes, &len) != 0 ||
                !raft_journal_decode(idx, term, bytes, len, &entry, NULL))
                valid = false;
            else if (strcmp(entry.op_type, PG_RAFT_OP_GROUP_ALLOCATE) == 0)
                entries[count++] = entry;
        }
        raft_journal_close(&guard);
        if (!valid)
        {
            raft_hardstate_fail(ctx);
            result = -1;
            break;
        }
        for (i = 0; i < count; i++)
        {
            RaftAllocationRequest prior;
            bool same_id, same_group;
            volatile bool parsed = false;

            PG_TRY();
            {
                parsed = raft_allocation_parse(entries[i].payload, false, &prior);
            }
            PG_CATCH();
            {
                raft_hardstate_fail(ctx);
                PG_RE_THROW();
            }
            PG_END_TRY();
            if (!parsed)
            {
                raft_hardstate_fail(ctx);
                ereport(ERROR,
                        (errcode(ERRCODE_DATA_CORRUPTED),
                         errmsg("pg_raft: invalid durable allocation entry at index %lld",
                                (long long) entries[i].index)));
            }
            same_id = strcmp(prior.request_id, wanted->request_id) == 0;
            same_group = prior.group_id == wanted->group_id;
            if (same_id || same_group)
            {
                if (!same_id || !same_group || prior.placement_node != wanted->placement_node || found)
                    ereport(ERROR,
                            (errcode(ERRCODE_UNIQUE_VIOLATION),
                             errmsg("pg_raft: allocation request or group ID conflicts with durable history"),
                             errdetail("Request %s and group %lld cannot be reused with different allocation details.",
                                       wanted->request_id, (long long) wanted->group_id),
                             errhint("Use the original request ID and identical parameters to retry; never reuse a group ID.")));
                found = true;
                *existing_index = entries[i].index;
            }
        }
        if (end == 0 || end == original_last)
            break;
        pos = end + 1;
    }
    if (result == 0 && found)
        result = (uint64) *existing_index <= original_commit ? 1 : 2;
    pfree(entries);
    return result;
}

/* These previews are evaluated while holding log->mutex under the group
 * transition lock. The durable journal mutation happens before publishing
 * the preview. Enabling membership changes also requires the remaining
 * admission, physical baseline, replication and retirement protocols. */
static bool
membership_preview_locked(RaftGroupCtx *ctx, bool *active,
                          RaftMembershipMachine *preview, uint64 *epoch)
{
    *active = raft_membership_protocol_active(ctx->group_id);
    if (!*active)
        return true;
    if (!ctx->g->membership_replayed ||
        ctx->g->membership_replayed_epoch != ctx->log->mutation_epoch ||
        ctx->g->recovered_membership.log_commit_index != (uint64) ctx->log->commit_index ||
        ctx->log->mutation_epoch == UINT64_MAX)
        return false;
    *preview = ctx->g->recovered_membership;
    *epoch = ctx->log->mutation_epoch;
    return true;
}

static void
membership_publish_locked(RaftGroupCtx *ctx, const RaftMembershipMachine *preview)
{
    ctx->g->recovered_membership = *preview;
    ctx->g->membership_replayed_epoch = ctx->log->mutation_epoch;
}

/* Serializes index assignment with the file append. No shared-memory entry
 * becomes visible before the independent descriptor is fsynced. */
static int64
raft_journal_append_new(RaftGroupCtx *ctx, int64 expected, int64 term,
                        const char *op, const char *payload, const char *hex)
{
    RaftJournalGuard guard;
    unsigned char *encoded;
    size_t len;
    uint64 last = 0;
    int64 index = 0;
    bool eligible;
    bool membership_active = false;
    uint64 membership_epoch = 0;
    RaftMembershipMachine membership_preview;

    encoded = raft_journal_encode(op, payload, hex, &len);
    if (encoded == NULL ||
        (strcmp(op, RAFT_OP_PARWAL) == 0 &&
         !data_entry_size_matches_hex(payload, hex)))
    {
        if (encoded != NULL)
            pfree(encoded);
        return 0;
    }
    if (!raft_journal_open(ctx, &guard))
    {
        pfree(encoded);
        return 0;
    }
    SpinLockAcquire(&ctx->log->mutex);
    index = ctx->log->last_log_index == PG_INT64_MAX ? 0 :
            ctx->log->last_log_index + 1;
    eligible = (index > 0 && (!expected || expected == index) &&
                ctx->log->last_log_index - ctx->log->last_applied < RAFT_LOG_CAPACITY - 1);
    if (eligible)
    {
        eligible = membership_preview_locked(ctx, &membership_active,
                                              &membership_preview, &membership_epoch);
        if (eligible && membership_active && strcmp(op, RAFT_OP_CONFIG) == 0)
        {
            RaftMembershipConfig config;
            RaftMembershipEvent event;
            uint32 target;

            eligible = hex == NULL &&
                       raft_membership_record_decode(payload, (uint64) index, (uint64) term,
                                                     &event, &target, &config) == 0 &&
                       raft_membership_machine_append(&membership_preview, event,
                                                      target, &config) == 0;
        }
    }
    SpinLockRelease(&ctx->log->mutex);
    if (eligible && strcmp(op, "OP_NODE_IDENTITY") == 0)
        eligible = ctx->group_id == RAFT_CONTROL_GROUP && hex == NULL &&
                   rni_management_validate_append(guard.journal, &control_node_genesis,
                                              (uint64) index, (uint64) term, payload) == 0;
    if (!eligible || rdl_last_index(guard.journal, &last) != 0 ||
        last + 1 != (uint64) index)
        index = 0;
    else if (rdl_append(guard.journal, (uint64) index, (uint64) term,
                        encoded, len) != 0)
    {
        elog(WARNING, "pg_raft: durable append failed for group %lld index %lld: %m",
             (long long) ctx->group_id, (long long) index);
        raft_hardstate_fail(ctx);
        index = 0;
    }
    else
    {
        int64 published;

        SpinLockAcquire(&ctx->log->mutex);
        published = log_append_locked(ctx, term, op, payload);
        if (published == index && membership_active)
        {
            if (ctx->log->mutation_epoch == membership_epoch + 1)
                membership_publish_locked(ctx, &membership_preview);
            else
                published = 0; /* journal advanced; caller fences recovery */
        }
        SpinLockRelease(&ctx->log->mutex);
        if (published != index)
        {
            raft_hardstate_fail(ctx);
            index = 0;
        }
    }
    raft_journal_close(&guard);
    pfree(encoded);
    return index;
}

/* Leader append must remain in its captured term through durable write, just
 * as leader commit does. A stale proposal leaves its existing suffix for
 * normal Raft conflict resolution instead of appending after a newer term. */
static int64
raft_journal_append_as_leader(RaftGroupCtx *ctx, int64 expected, int64 term,
                              const char *op, const char *payload, const char *hex,
                              bool *already_committed)
{
    LOCKTAG lock = raft_transition_lock(ctx);
    volatile int64 index = 0;
    bool leader;

    if (already_committed != NULL)
        *already_committed = false;
    raft_transition_acquire(&lock);
    PG_TRY();
    {
        SpinLockAcquire(&ctx->cons->mutex);
        leader = ctx->cons->state == RAFT_LEADER && ctx->cons->current_term == term &&
                 !ctx->g->hs_failed && !ctx->g->physical_conflict_pending;
        SpinLockRelease(&ctx->cons->mutex);
        if (leader && ctx->group_id == RAFT_CONTROL_GROUP &&
            refresh_control_genesis() && group_membership_known(ctx) &&
            group_has_member(ctx, pg_raft_node_id))
        {
            if (strcmp(op, "OP_NODE_IDENTITY") == 0)
            {
                RaftJournalGuard guard;
                uint64 previous = 0;
                int lookup = -1;

                if (node_identity_api_active && raft_journal_open(ctx, &guard))
                {
                    lookup = rni_management_request_lookup(guard.journal, payload, &previous);
                    raft_journal_close(&guard);
                }
                if (lookup < 0)
                    ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                                    errmsg("pg_raft: node identity request conflicts with durable history")));
                if (lookup == 1)
                {
                    index = (int64) previous;
                    if (already_committed != NULL)
                        *already_committed = true;
                }
                else if (lookup == 2)
                    ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                                    errmsg("pg_raft: node identity request outcome is unknown"),
                                    errdetail("The same request exists in the durable uncommitted suffix at index %llu.",
                                              (unsigned long long) previous),
                                    errhint("Retain the request UUID and retry after quorum recovery.")));
                else
                {
                    RniNodeEvent event;
                    const char *why = "invalid node identity event";

                    if (rni_event_decode(payload, 1, term, &event) < 0 ||
                        (event.kind == RNI_ACTIVATE &&
                         !control_nonvoter_caught_up(ctx, &event, term, RNI_STAGING, &why)))
                        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                                        errmsg("pg_raft: node identity activation is not ready"),
                                        errdetail("%s", why),
                                        errhint("Restore target connectivity and control-prefix catch-up, then retry the same request UUID.")));
                    index = raft_journal_append_new(ctx, expected, term, op, payload, hex);
                    if (index == 0 && raft_hardstate_healthy(ctx))
                        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                                        errmsg("pg_raft: node identity transition cannot be appended"),
                                        errdetail("The complete durable prefix must match the identity, address, request UUID and current transition state.")));
                }
            }
            else if (strcmp(op, PG_RAFT_OP_GROUP_ALLOCATE) == 0)
            {
                RaftAllocationRequest request;
                int64 previous = 0;
                int lookup;

                if (!raft_allocation_parse(payload, false, &request))
                    ereport(ERROR,
                            (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                             errmsg("pg_raft: invalid group allocation request"),
                             errdetail("The group, generation, placement, cluster UUID and request UUID must be valid and complete.")));
                lookup = raft_allocation_lookup(ctx, &request, &previous);
                if (lookup == 1)
                {
                    if (refresh_control_genesis())
                    {
                        SpinLockAcquire(&ctx->cons->mutex);
                        leader = ctx->cons->state == RAFT_LEADER &&
                                 ctx->cons->current_term == term && !ctx->g->hs_failed &&
                                 !ctx->g->physical_conflict_pending;
                        SpinLockRelease(&ctx->cons->mutex);
                        if (leader)
                        {
                            index = previous;
                            if (already_committed != NULL)
                                *already_committed = true;
                        }
                    }
                }
                else if (lookup == 2)
                    ereport(ERROR,
                            (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                             errmsg("pg_raft: group allocation outcome is not yet known"),
                             errdetail("The same request is present in an uncommitted durable journal suffix."),
                             errhint("Retry the same request ID and parameters after Raft reconciliation.")));
                else if (lookup == 0)
                {
                    if (TransactionIdIsValid(GetTopTransactionIdIfAny()))
                        ereport(ERROR,
                                (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                                 errmsg("pg_raft: new group allocation cannot follow writes in the caller transaction"),
                                 errhint("Submit allocation in a separate transaction so placement validation uses committed metadata.")));
                    if (!raft_allocation_parse(payload, true, &request))
                        ereport(ERROR,
                                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                                 errmsg("pg_raft: allocation placement is not an active registered node"),
                                 errhint("Register and activate the placement node before allocating its group.")));
                    if (!raft_allocation_has_citus_placement(&request))
                        ereport(ERROR,
                                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                                 errmsg("pg_raft: group %lld has no exact active Citus placement on node %d",
                                        (long long) request.group_id,
                                        request.placement_node),
                                 errhint("Commit the empty distributed shard and synchronize pg_dist_shard, pg_dist_placement, pg_dist_node, and node_map before allocation.")));
                    if (refresh_control_genesis())
                    {
                        SpinLockAcquire(&ctx->cons->mutex);
                        leader = ctx->cons->state == RAFT_LEADER &&
                                 ctx->cons->current_term == term && !ctx->g->hs_failed &&
                                 !ctx->g->physical_conflict_pending;
                        SpinLockRelease(&ctx->cons->mutex);
                        if (leader)
                            index = raft_journal_append_new(ctx, expected, term, op, payload, hex);
                    }
                }
            }
            else if (strcmp(op, RAFT_OP_CONFIG) == 0)
            {
                int64 current_commit, current_pending;

                /* Recheck inside the append transition, even if the caller
                 * established a barrier before performing remote checks. */
                if (control_term_progress_locked(ctx, term, &current_commit,
                                                 &current_pending) && current_commit > 0)
                    index = raft_journal_append_new(ctx, expected, term, op, payload, hex);
            }
            else
                index = raft_journal_append_new(ctx, expected, term, op, payload, hex);
        }
    }
    PG_FINALLY();
    {
        raft_transition_release(&lock);
    }
    PG_END_TRY();
    return index;
}

static bool
raft_journal_truncate(RaftGroupCtx *ctx, int64 index)
{
    RaftJournalGuard guard;
    uint64 last = 0;
    uint64 membership_epoch = 0;
    int64 old_last;
    bool membership_active = false;
    RaftMembershipMachine membership_preview;
    bool ok = false;

    if (!raft_journal_open(ctx, &guard))
        return false;
    SpinLockAcquire(&ctx->log->mutex);
    old_last = ctx->log->last_log_index;
    ok = index >= ctx->log->commit_index && index >= ctx->log->last_applied &&
         index >= ctx->log->base_index && index <= ctx->log->last_log_index;
    if (ok)
        ok = membership_preview_locked(ctx, &membership_active,
                                       &membership_preview, &membership_epoch) &&
             (!membership_active ||
              raft_membership_machine_truncate(&membership_preview, (uint64) index) == 0);
    SpinLockRelease(&ctx->log->mutex);
    if (ok && rdl_last_index(guard.journal, &last) == 0 &&
        last >= (uint64) index && rdl_truncate(guard.journal, (uint64) index) == 0)
    {
        SpinLockAcquire(&ctx->log->mutex);
        ok = log_truncate_after_locked(ctx, index);
        if (ok && membership_active)
        {
            if (ctx->log->mutation_epoch == membership_epoch + (index < old_last ? 1 : 0))
                membership_publish_locked(ctx, &membership_preview);
            else
                ok = false;
        }
        SpinLockRelease(&ctx->log->mutex);
    }
    else
        ok = false;
    if (!ok)
        raft_hardstate_fail(ctx);
    raft_journal_close(&guard);
    return ok;
}

/* The journal COMMIT event is fsynced before the shared commit cursor moves.
 * Hardstate may lag, but restart takes the journal's monotone floor. */
static bool
raft_journal_commit(RaftGroupCtx *ctx, int64 index)
{
    RaftJournalGuard guard;
    uint64 last = 0;
    uint64 membership_epoch = 0;
    bool membership_active = false;
    RaftMembershipMachine membership_preview;
    bool ok = false;

    if (!raft_journal_open(ctx, &guard))
        return false;
    SpinLockAcquire(&ctx->log->mutex);
    ok = index >= ctx->log->commit_index && index <= ctx->log->last_log_index;
    if (ok)
        ok = membership_preview_locked(ctx, &membership_active,
                                       &membership_preview, &membership_epoch) &&
             (!membership_active ||
              raft_membership_machine_commit(&membership_preview, (uint64) index,
                                              (uint64) ctx->log->last_log_index) == 0);
    SpinLockRelease(&ctx->log->mutex);
    if (ok && rdl_last_index(guard.journal, &last) == 0 &&
        (uint64) index <= last && rdl_commit(guard.journal, (uint64) index) == 0)
    {
        SpinLockAcquire(&ctx->log->mutex);
        if (index > ctx->log->commit_index)
            ctx->log->commit_index = index;
        if (membership_active)
        {
            if (ctx->log->mutation_epoch == membership_epoch)
                membership_publish_locked(ctx, &membership_preview);
            else
                ok = false;
        }
        SpinLockRelease(&ctx->log->mutex);
    }
    else
        ok = false;
    if (!ok)
    {
        elog(WARNING, "pg_raft: durable commit failed for group %lld index %lld: %m",
             (long long) ctx->group_id, (long long) index);
        raft_hardstate_fail(ctx);
    }
    raft_journal_close(&guard);
    return ok;
}

/* Return 1 when this term still owns the commit boundary (whether the index
 * was newly advanced or already committed), 0 after leadership/term loss,
 * and -1 on an integrity or I/O failure. All live term/leader transitions
 * use the same per-group transition lock, so the check remains true through
 * the durable commit. Data-group leadership remains separately fenced. */
static int
raft_journal_commit_as_leader(RaftGroupCtx *ctx, int64 index, int64 term)
{
    RaftJournalGuard guard;
    LOCKTAG transition = raft_transition_lock(ctx);
    uint64 last, entry_term;
    const void *bytes;
    size_t len;
    int64 current_commit, current_last;
    bool leader, ok = true, eligible = true, membership_active = false;
    uint64 membership_epoch = 0;
    RaftMembershipMachine membership_preview;
    volatile int result = -1;

    raft_transition_acquire(&transition);
    PG_TRY();
    {
        if (!refresh_control_genesis())
            result = 0;
        else if (raft_journal_open(ctx, &guard))
        {
            SpinLockAcquire(&ctx->cons->mutex);
            leader = ctx->cons->state == RAFT_LEADER &&
                     ctx->cons->current_term == term && !ctx->g->hs_failed &&
                     !ctx->g->physical_conflict_pending;
            SpinLockRelease(&ctx->cons->mutex);
            if (!leader || ctx->group_id != RAFT_CONTROL_GROUP || !group_membership_known(ctx))
                result = 0;
            else
            {
                SpinLockAcquire(&ctx->log->mutex);
                current_commit = ctx->log->commit_index;
                current_last = ctx->log->last_log_index;
                if (index > current_commit && raft_membership_protocol_active(ctx->group_id))
                {
                    eligible = index <= current_last &&
                               compute_new_commit_index(ctx, term) >= index &&
                               membership_preview_locked(ctx, &membership_active,
                                                         &membership_preview, &membership_epoch) &&
                               membership_active &&
                               raft_membership_machine_commit(&membership_preview,
                                   (uint64) index, (uint64) current_last) == 0;
                }
                SpinLockRelease(&ctx->log->mutex);
                if (!eligible)
                    result = 0; /* config or quorum changed before commit */
                else if (index > current_commit)
                {
                    ok = index > 0 && index <= current_last &&
                         rdl_last_index(guard.journal, &last) == 0 &&
                         (uint64) index <= last &&
                         rdl_get(guard.journal, (uint64) index, &entry_term, &bytes, &len) == 0 &&
                         entry_term == (uint64) term &&
                         rdl_commit(guard.journal, (uint64) index) == 0;
                    if (ok)
                    {
                        SpinLockAcquire(&ctx->log->mutex);
                        if (membership_active && ctx->log->mutation_epoch != membership_epoch)
                            ok = false;
                        else
                        {
                            if (index > ctx->log->commit_index)
                                ctx->log->commit_index = index;
                            if (membership_active)
                                membership_publish_locked(ctx, &membership_preview);
                        }
                        SpinLockRelease(&ctx->log->mutex);
                    }
                }
                if (eligible && !ok)
                {
                    elog(WARNING, "pg_raft: leader commit failed for group %lld index %lld",
                         (long long) ctx->group_id, (long long) index);
                    raft_hardstate_fail(ctx);
                }
                if (eligible)
                    result = ok ? 1 : -1;
            }
            raft_journal_close(&guard);
        }
    }
    PG_FINALLY();
    {
        raft_transition_release(&transition);
    }
    PG_END_TRY();
    return result;
}

/* A delayed reply from a former leadership term must not be counted by a
 * later leader. Serialize the term check and progress update with both term
 * transitions and leader commit. */
static bool
raft_record_peer_match(RaftGroupCtx *ctx, int slot, int64 term, int64 match,
                       bool advance_next)
{
    LOCKTAG transition;
    volatile bool leader = false;

    if (slot < 0 || slot >= RAFT_MAX_PEERS || match < 0 ||
        (advance_next && match == PG_INT64_MAX))
        return false;
    transition = raft_transition_lock(ctx);
    raft_transition_acquire(&transition);
    PG_TRY();
    {
        SpinLockAcquire(&ctx->cons->mutex);
        leader = ctx->cons->state == RAFT_LEADER && ctx->cons->current_term == term &&
                 !ctx->g->hs_failed && !ctx->g->physical_conflict_pending;
        if (leader)
        {
            SpinLockAcquire(&ctx->log->mutex);
            if (match > ctx->log->last_log_index)
                leader = false;
            else
            {
                if (match > ctx->log->peer_match_index[slot])
                    ctx->log->peer_match_index[slot] = match;
                if (advance_next && match + 1 > ctx->log->peer_next_index[slot])
                    ctx->log->peer_next_index[slot] = match + 1;
                ctx->log->peer_durable_ack_at[slot] = GetCurrentTimestamp();
                ctx->log->peer_durable_ack_term[slot] = term;
            }
            SpinLockRelease(&ctx->log->mutex);
        }
        SpinLockRelease(&ctx->cons->mutex);
    }
    PG_FINALLY();
    {
        raft_transition_release(&transition);
    }
    PG_END_TRY();
    return leader;
}

static void
raft_record_peer_nack(RaftGroupCtx *ctx, int slot, int64 term, int64 prev)
{
    LOCKTAG transition;
    bool leader;

    if (slot < 0 || slot >= RAFT_MAX_PEERS || prev <= 0 || prev == PG_INT64_MAX)
        return;
    transition = raft_transition_lock(ctx);
    raft_transition_acquire(&transition);
    PG_TRY();
    {
        SpinLockAcquire(&ctx->cons->mutex);
        leader = ctx->cons->state == RAFT_LEADER && ctx->cons->current_term == term &&
                 !ctx->g->hs_failed;
        if (leader)
        {
            SpinLockAcquire(&ctx->log->mutex);
            /* An old negative reply must not undo newer successful progress. */
            if (ctx->log->peer_next_index[slot] == prev + 1 &&
                ctx->log->peer_next_index[slot] > 1)
                ctx->log->peer_next_index[slot]--;
            SpinLockRelease(&ctx->log->mutex);
        }
        SpinLockRelease(&ctx->cons->mutex);
    }
    PG_FINALLY();
    {
        raft_transition_release(&transition);
    }
    PG_END_TRY();
}

static bool
raft_journal_read(RaftGroupCtx *ctx, int64 index,
                  RaftLogEntry *out, char **hex_out)
{
    RaftJournalGuard guard;
    uint64 term;
    const void *payload;
    size_t len;
    bool ok;

    if (index <= 0 || !raft_journal_open(ctx, &guard))
        return false;
    PG_TRY();
    {
        ok = rdl_get(guard.journal, (uint64) index, &term, &payload, &len) == 0;
        if (ok)
        {
            ok = raft_journal_decode((uint64) index, term, payload, len,
                                     out, hex_out);
            if (!ok)
                errno = EILSEQ;
        }
        if (!ok && errno != ENOENT)
            raft_hardstate_fail(ctx);
    }
    PG_FINALLY();
    {
        raft_journal_close(&guard);
    }
    PG_END_TRY();
    return ok;
}

/* Copy a bounded diagnostic batch from one validated durable view. Opening
 * the journal verifies and syncs its recovery evidence; repeating that for
 * every row made maintenance perform 32 complete recoveries per pass. No
 * journal lock or file descriptor survives into SQL, which can wait on a
 * prepared transaction. This is not a cache or an acknowledgement source. */
#define RAFT_PROJECTION_BATCH 32
static bool
raft_journal_projection_batch(RaftGroupCtx *ctx, int64 lo, int64 hi,
                              RaftLogEntry *entries, int *count, int64 *commit)
{
    RaftJournalGuard guard;
    uint64 last, committed, idx, term;
    const void *bytes;
    size_t len;
    bool ok;

    *count = 0;
    if (lo <= 0 || hi < lo || hi - lo >= RAFT_PROJECTION_BATCH ||
        !raft_journal_open(ctx, &guard))
        return false;
    PG_TRY();
    {
        ok = rdl_last_index(guard.journal, &last) == 0 && last <= PG_INT64_MAX &&
             rdl_commit_index(guard.journal, &committed) == 0 && committed <= last;
        for (idx = (uint64) lo; ok && idx <= (uint64) hi && idx <= last; idx++)
        {
            ok = rdl_get(guard.journal, idx, &term, &bytes, &len) == 0 &&
                 raft_journal_decode(idx, term, bytes, len, &entries[*count], NULL);
            if (ok)
                (*count)++;
        }
        if (ok)
            *commit = (int64) committed;
        else
            raft_hardstate_fail(ctx);
    }
    PG_FINALLY();
    {
        raft_journal_close(&guard);
    }
    PG_END_TRY();
    return ok;
}

/* This is an evidence query only: it does not create a group or authorize a
 * vote. In particular, it cannot prove a local baseline, slot incarnation,
 * snapshot contents or absence of a newer committed tombstone. */
Datum
pg_raft_verify_group_allocation(PG_FUNCTION_ARGS)
{
    int64 gid = PG_GETARG_INT64(0);
    int64 index, term;
    uint64 committed, record_term;
    const void *bytes;
    size_t len;
    bool spi_owned, isnull, ok = false;
    RaftGroupCtx control;
    RaftJournalGuard guard;
    RaftLogEntry entry;
    Datum args[4];
    Oid types[4] = {INT8OID, INT8OID, INT8OID, TEXTOID};

    if (!superuser() || gid <= 0 || !pg_raft_raft_enabled || RaftGroups == NULL)
        PG_RETURN_BOOL(false);
    parse_peers();
    if (!raft_control_ctx(&control) || !group_membership_known(&control))
        PG_RETURN_BOOL(false);
    restore_hard_state_if_needed(&control);
    if (!raft_hardstate_healthy(&control) || !raft_persist_spi_begin(&spi_owned))
        PG_RETURN_BOOL(false);

    args[0] = Int64GetDatum(gid);
    if (SPI_execute_with_args(
            "SELECT control_index,control_term FROM partdist.raft_group_genesis "
            "WHERE group_id=$1 AND state='allocated'",
            1, types, args, NULL, true, 1) != SPI_OK_SELECT || SPI_processed != 1)
        goto done;
    index = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
    if (isnull || index <= 0)
        goto done;
    term = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull));
    if (isnull || term <= 0 || !raft_journal_open(&control, &guard))
        goto done;
    /* Holding one journal lock makes the commit cursor and entry one
     * consistent durable observation. A compacted/missing entry is rejected. */
    ok = rdl_commit_index(guard.journal, &committed) == 0 &&
         committed >= (uint64) index &&
         rdl_get(guard.journal, (uint64) index, &record_term, &bytes, &len) == 0 &&
         record_term == (uint64) term &&
         raft_journal_decode((uint64) index, record_term, bytes, len, &entry, NULL) &&
         strcmp(entry.op_type, "OP_GROUP_ALLOCATE") == 0;
    raft_journal_close(&guard);
    if (!ok)
        goto done;

    /* Recheck all identity fields against the actual committed entry, not
     * merely against an SQL row or a claimed index. No journal lock is held
     * during SPI. The durable entry is immutable at a committed index. */
    args[1] = Int64GetDatum(index);
    args[2] = Int64GetDatum(term);
    args[3] = CStringGetTextDatum(entry.payload);
    ok = SPI_execute_with_args(
        "SELECT 1 FROM partdist.raft_group_genesis g "
        "WHERE g.group_id=$1 AND g.control_index=$2 AND g.control_term=$3 "
        "AND g.state='allocated' AND g.cluster_uuid::text=partdist.pg_raft_cluster_uuid() "
        "AND ($4::jsonb->>'group_id')=g.group_id::text "
        "AND ($4::jsonb->>'cluster_uuid')=g.cluster_uuid::text "
        "AND ($4::jsonb->>'generation')=g.generation::text "
        "AND ($4::jsonb->>'placement_node')=g.placement_node::text "
        "AND ($4::jsonb->>'change_id')=g.change_id::text",
        4, types, args, NULL, true, 1) == SPI_OK_SELECT && SPI_processed == 1;
done:
    raft_persist_spi_end(spi_owned);
    PG_RETURN_BOOL(ok);
}

/* Revisit the entire committed journal cyclically. A scan cursor is only a
 * work hint: it is not a durable applied cursor and advancing it cannot
 * establish that the invoking PG transaction committed. A dedicated local
 * autocommit maintenance connection must invoke this periodically. */
Datum
pg_raft_reconcile_group_allocations(PG_FUNCTION_ARGS)
{
    static uint64 next_index = 1;
    static uint64 sweep_end = 0;
    int limit = PG_GETARG_INT32(0);
    uint64 base, base_term, committed, index, start, finish, term;
    const void *bytes;
    size_t len;
    RaftGroupCtx control;
    RaftJournalGuard guard;
    RaftLogEntry *entries;
    int count = 0, i, applied = 0;
    bool valid = true, corrupted = false;

    if (!superuser() || !pg_raft_raft_enabled || RaftGroups == NULL)
        PG_RETURN_INT32(0);
    if (limit < 1 || limit > 128)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("pg_raft: reconciliation limit must be 1..128")));
    parse_peers();
    if (!raft_control_ctx(&control) || !group_membership_known(&control))
        PG_RETURN_INT32(0);
    restore_hard_state_if_needed(&control);
    if (!raft_hardstate_healthy(&control))
        PG_RETURN_INT32(0);
    entries = palloc(sizeof(RaftLogEntry) * limit);
    if (!raft_journal_open(&control, &guard))
    {
        pfree(entries);
        PG_RETURN_INT32(0);
    }
    valid = rdl_base_index(guard.journal, &base, &base_term) == 0 &&
            rdl_commit_index(guard.journal, &committed) == 0;
    /* RSN2 allocation state is not integrated. A compacted prefix cannot be
     * skipped without proving its allocation/tombstone snapshot contents. */
    if (valid && base != 0)
        valid = false;
    if (valid && sweep_end > 0 && committed < sweep_end)
    {
        valid = false;
        corrupted = true;
    }
    if (valid && committed > 0)
    {
        /* Freeze each pass's high-water mark. If commits are arriving faster
         * than the bounded scan, an always-moving end would prevent the scan
         * from ever wrapping back to an old rolled-back projection. */
        if (sweep_end == 0)
        {
            next_index = 1;
            sweep_end = committed;
        }
        if (committed < sweep_end || next_index == 0 || next_index > sweep_end)
        {
            valid = false;
            corrupted = true;
            start = finish = 0;
        }
        else
        {
            start = next_index;
            finish = Min(sweep_end, start + (uint64) limit - 1);
            for (index = start; index <= finish; index++)
            {
                RaftLogEntry entry;

                if (rdl_get(guard.journal, index, &term, &bytes, &len) != 0 ||
                    !raft_journal_decode(index, term, bytes, len, &entry, NULL))
                {
                    valid = false;
                    corrupted = true;
                    break;
                }
                if (strcmp(entry.op_type, PG_RAFT_OP_GROUP_ALLOCATE) == 0)
                    entries[count++] = entry;
            }
        }
    }
    else
        start = finish = 0;
    raft_journal_close(&guard);
    if (!valid)
    {
        pfree(entries);
        if (corrupted)
            raft_hardstate_fail(&control);
        ereport(ERROR,
                (errcode(ERRCODE_DATA_CORRUPTED),
                 errmsg("pg_raft: cannot reconcile allocation from the complete committed control journal"),
                 errdetail("The journal is invalid or its committed prefix was compacted without a verified allocation snapshot.")));
    }
    for (i = 0; i < count; i++)
    {
        if (!pg_raft_apply_payload_sql_at(entries[i].op_type, entries[i].payload,
                                          entries[i].index, entries[i].term))
        {
            pfree(entries);
            ereport(ERROR, (errcode(ERRCODE_DATA_EXCEPTION),
                            errmsg("pg_raft: could not reconcile a committed allocation projection")));
        }
        applied++;
    }
    if (finish > 0)
    {
        if (finish == sweep_end)
        {
            next_index = 1;
            sweep_end = 0;
        }
        else
            next_index = finish + 1;
    }
    pfree(entries);
    PG_RETURN_INT32(applied);
}

static char *
raft_journal_data_hex(RaftGroupCtx *ctx, const RaftLogEntry *expected)
{
    RaftLogEntry recorded;
    char *hex = NULL;

    if (!raft_journal_read(ctx, expected->index, &recorded, &hex))
        return NULL;
    if (recorded.term != expected->term ||
        strcmp(recorded.op_type, expected->op_type) != 0 ||
        strcmp(recorded.payload, expected->payload) != 0)
    {
        if (hex != NULL) pfree(hex);
        raft_hardstate_fail(ctx);
        return NULL;
    }
    return hex;
}

/*
 * 应用一条已提交条目。
 * 控制面（group 0）走 partdist 元数据表；数据组的 apply 在 P2 落地（平凡 apply：
 * 只落盘段文件 + 推进 applied_part_lsn），P1 阶段仅推进 last_applied 游标。
 */
/* ★ P7-N34：本后端正在跑控制面 apply（见 replicate_claim 的等待上限） */
static bool raft_in_control_apply = false;

static bool
apply_one_entry(RaftGroupCtx *ctx, const RaftLogEntry *e)
{
    if (ctx->group_id == RAFT_CONTROL_GROUP && strcmp(e->op_type, RAFT_OP_CONFIG) == 0)
    {
        RaftMembershipConfig config;
        RaftMembershipEvent event;
        RaftMembershipMachine machine;
        uint32 target;
        bool verified;

        if (!raft_membership_protocol_active(ctx->group_id) ||
            raft_membership_record_decode(e->payload, e->index, e->term,
                                           &event, &target, &config) < 0)
            return false;
        SpinLockAcquire(&ctx->log->mutex);
        verified = group_membership_machine_locked(ctx, &machine) &&
                   machine.log_commit_index >= (uint64) e->index &&
                   machine.committed.config_index >= (uint64) e->index;
        SpinLockRelease(&ctx->log->mutex);
        /* CONFIG authority is the independently synced/replayed RDL machine.
         * No SQL metadata row may confer or override its voting membership. */
        return verified;
    }
    if (ctx->group_id == RAFT_CONTROL_GROUP)
    {
        bool save_in_apply = raft_in_control_apply;

        /* A false result is an application failure. Roll back any partial
         * work in apply_one_entry_guarded's subtransaction and retain the
         * cursor. An unavailable state machine cannot silently skip history. */
        /*
         * ★ P7-N34：标出"正在跑控制面 apply" —— 这段里握着 partition_map 的行锁，
         * 交接广播要等该分片的复制认领位；等不到时必须**快速放手**（回滚重做），
         * 不能握着行锁等满 60 s 把写入一起拖死。标记只影响 replicate_claim 的等待上限。
         */
        raft_in_control_apply = true;
        PG_TRY();
        {
            if (!pg_raft_apply_payload_sql_at(e->op_type, e->payload,
                                              e->index, e->term))
                elog(ERROR, "pg_raft: 控制面条目 %s 应用失败，保留位置等待重试",
                     e->op_type);
        }
        PG_FINALLY();
        {
            raft_in_control_apply = save_in_apply;
        }
        PG_END_TRY();
        return true;
    }
    if (strcmp(e->op_type, RAFT_OP_PARWAL) == 0)
        return data_entry_apply(ctx, e);
    if (strcmp(e->op_type, RAFT_OP_CONFIG) == 0)
        return raft_membership_protocol_active(ctx->group_id) ? true :
               raft_config_persist(ctx, e->payload);
    return true;        /* 组内的非数据条目（如 OP_TEST）无副作用 */
}

/*
 * T7.20（P7-R1）：已提交的成员集落进注册表 `partdist.raft_group.members`。
 *
 * 为什么要落：shmem 里的成员集活不过一次重启，而**重启后恢复出错误的成员集
 * 就是两套多数派定义** —— 本节点按旧集算、别人按新集算。注册表本来就是重启
 * 恢复成员集的来源（restore_groups_if_needed 读它），把它写对即可，
 * 不引入第二份持久结构。
 *
 * 只在 apply（= 该条目已提交）时调：未提交的变更不该留下持久痕迹，
 * 它随时可能被截断回滚。
 */
static bool
raft_config_persist(RaftGroupCtx *ctx, const char *payload)
{
    int            members[RAFT_MAX_PEERS];
    int            n;
    int            i;
    StringInfoData sql;
    bool           spi_owned;

    n = raft_config_parse(payload, members);
    if (n <= 0)
        return true;            /* 解不出来就别写坏值；上游已发过 WARNING */

    if (!raft_persist_spi_begin(&spi_owned))
        return false;           /* 拿不到 SPI：数据组会重试 apply */

    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "INSERT INTO partdist.raft_group (group_id, members) "
                     "VALUES (%lld, ARRAY[", (long long) ctx->group_id);
    for (i = 0; i < n; i++)
        appendStringInfo(&sql, "%s%d", i ? "," : "", members[i]);
    appendStringInfoString(&sql,
                     "]::integer[]) ON CONFLICT (group_id) DO UPDATE "
                     "SET members = EXCLUDED.members");
    (void) SPI_execute(sql.data, false, 0);
    pfree(sql.data);

    raft_persist_spi_end(spi_owned);
    return true;
}

/*
 * ★ P7-N46 根因：本后端当前事务里动过哪些组的 raft_log 行（组 → 最小 / 最大 index）。
 * 事务 / 子事务回滚时交给共享内存的 repersist_from；提交时清空；
 * PREPARE 时交给共享内存的 prep_* 登记（P7-N115，结局由追平通道去看）。
 */
#define RAFT_LOGTRACK_MAX 16
static int64 logtrack_gid[RAFT_LOGTRACK_MAX];
static int64 logtrack_min[RAFT_LOGTRACK_MAX];
static int64 logtrack_max[RAFT_LOGTRACK_MAX];
static int   logtrack_n = 0;
static bool  logtrack_overflow = false;
static bool  logtrack_cb_registered = false;
static TransactionId logtrack_prep_xid = InvalidTransactionId;  /* PRE_PREPARE 时记下的本事务号 */

/*
 * ★ P7-N116：当前是不是在后台追平通道（pg_raft_catchup）里。只有这里才从其他成员补本节点日志的洞：
 * 它是自己的一个短事务，补进来的行随它提交；用户事务里的复制路径不做（回滚会把补的行一起撤掉）。
 */
static bool catchup_channel_active = false;

/* 把 [lo, hi] 并进组 g 的"槽位记满"范围。调用方持 g->log.mutex */
static void
prep_ovf_merge_locked(RaftGroupState *g, int64 lo, int64 hi)
{
    if (g->prep_ovf_lo == 0 || lo < g->prep_ovf_lo)
        g->prep_ovf_lo = lo;
    if (hi > g->prep_ovf_hi)
        g->prep_ovf_hi = hi;
}

/*
 * ★ P7-N115：事务 PREPARE 了 —— 它写的 raft_log 行要等 COMMIT / ROLLBACK PREPARED 才见分晓，
 * 而那多半在别的会话里执行。把（事务号, index 范围）登记到共享内存，由追平通道去看结局。
 */
static void
logtrack_flush_prepared(TransactionId xid)
{
    int i;
    int k;
    int s;

    if (RaftGroups == NULL)
        return;
    SpinLockAcquire(&RaftGroups->mutex);
    for (k = 0; k < RAFT_MAX_GROUPS; k++)
    {
        RaftGroupState *g = &RaftGroups->groups[k];
        int64           lo = 0;
        int64           hi = 0;
        bool            stored = false;

        if (!raft_group_slot_visible(g))
            continue;
        SpinLockAcquire(&g->log.mutex);
        if (logtrack_overflow)
        {
            /* 记不下是哪几个组了：环里还在的那段全算上 */
            hi = g->log.last_log_index;
            lo = Max(hi - RAFT_LOG_CAPACITY + 1, 1);
        }
        else
            for (i = 0; i < logtrack_n; i++)
                if (logtrack_gid[i] == g->group_id)
                {
                    lo = logtrack_min[i];
                    hi = logtrack_max[i];
                }
        if (lo > 0 && hi >= lo)
        {
            if (TransactionIdIsValid(xid))
                for (s = 0; s < RAFT_PREP_TRACK && !stored; s++)
                    if (!TransactionIdIsValid(g->prep_xid[s]))
                    {
                        g->prep_xid[s] = xid;
                        g->prep_lo[s] = lo;
                        g->prep_hi[s] = hi;
                        stored = true;
                    }
            if (!stored)
                prep_ovf_merge_locked(g, lo, hi);
        }
        SpinLockRelease(&g->log.mutex);
    }
    SpinLockRelease(&RaftGroups->mutex);
}

static void
logtrack_flush_to_shmem(void)
{
    int i;
    int k;

    if (RaftGroups == NULL)
        return;
    SpinLockAcquire(&RaftGroups->mutex);
    for (k = 0; k < RAFT_MAX_GROUPS; k++)
    {
        RaftGroupState *g = &RaftGroups->groups[k];
        int64           from = 0;

        if (!raft_group_slot_visible(g))
            continue;
        if (logtrack_overflow)
            from = 1;           /* 记不下了：整组按环重写（只重写环里还在的那段） */
        else
            for (i = 0; i < logtrack_n; i++)
                if (logtrack_gid[i] == g->group_id &&
                    (from == 0 || logtrack_min[i] < from))
                    from = logtrack_min[i];
        if (from <= 0)
            continue;
        SpinLockAcquire(&g->log.mutex);
        if (g->repersist_from == 0 || from < g->repersist_from)
            g->repersist_from = from;
        if (g->sql_marked_upto > from - 1)
            g->sql_marked_upto = from - 1;  /* committed 标记也一起撤销了 */
        SpinLockRelease(&g->log.mutex);
    }
    SpinLockRelease(&RaftGroups->mutex);
}

static void
logtrack_xact_cb(XactEvent event, void *arg)
{
    if (event == XACT_EVENT_PRE_PREPARE)
    {
        logtrack_prep_xid = GetTopTransactionIdIfAny();
        return;
    }
    if (logtrack_n == 0 && !logtrack_overflow)
        return;
    if (event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT)
        logtrack_flush_to_shmem();
    if (event == XACT_EVENT_PREPARE)
        logtrack_flush_prepared(logtrack_prep_xid);
    if (event == XACT_EVENT_ABORT || event == XACT_EVENT_PARALLEL_ABORT ||
        event == XACT_EVENT_COMMIT || event == XACT_EVENT_PARALLEL_COMMIT ||
        event == XACT_EVENT_PREPARE)
    {
        logtrack_n = 0;
        logtrack_overflow = false;
        logtrack_prep_xid = InvalidTransactionId;
    }
}

static void
logtrack_subxact_cb(SubXactEvent event, SubTransactionId mySubid,
                    SubTransactionId parentSubid, void *arg)
{
    /* 子事务回滚同样撤销其中写的行。不区分是哪一层写的：多重写一段是无害的 */
    if (event == SUBXACT_EVENT_ABORT_SUB && (logtrack_n > 0 || logtrack_overflow))
        logtrack_flush_to_shmem();
}

static void
logtrack_note_range(int64 group_id, int64 lo, int64 hi)
{
    int i;

    if (!logtrack_cb_registered)
    {
        RegisterXactCallback(logtrack_xact_cb, NULL);
        RegisterSubXactCallback(logtrack_subxact_cb, NULL);
        logtrack_cb_registered = true;
    }
    if (lo <= 0)
        lo = 1;
    if (hi < lo)
        hi = lo;
    for (i = 0; i < logtrack_n; i++)
        if (logtrack_gid[i] == group_id)
        {
            if (lo < logtrack_min[i])
                logtrack_min[i] = lo;
            if (hi > logtrack_max[i])
                logtrack_max[i] = hi;
            return;
        }
    if (logtrack_n >= RAFT_LOGTRACK_MAX)
    {
        logtrack_overflow = true;
        return;
    }
    logtrack_gid[logtrack_n] = group_id;
    logtrack_min[logtrack_n] = lo;
    logtrack_max[logtrack_n] = hi;
    logtrack_n++;
}

static void
logtrack_note(int64 group_id, int64 index)
{
    logtrack_note_range(group_id, index, index);
}

/*
 * 从独立 journal 把 [repersist_from, last_log_index] 投影回 raft_log，
 * 并删掉被 SQL 回滚"复活"的旧行。环窗口以外也有完整历史。
 * 调用方已持 SPI。
 */
static void
repersist_from_ring(RaftGroupCtx *ctx)
{
    int64          from;
    int64          last;
    int64          base;
    int64          commit;
    int64          idx;
    int64          orig;
    int            n = 0;
    StringInfoData sql;

    SpinLockAcquire(&ctx->log->mutex);
    from = ctx->g->repersist_from;
    last = ctx->log->last_log_index;
    commit = ctx->log->commit_index;
    base = ctx->log->base_index;
    SpinLockRelease(&ctx->log->mutex);
    if (from <= 0)
        return;
    orig = from;
    if (from <= base)
        from = base + 1;

    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "DELETE FROM partdist.raft_log WHERE group_id = %lld AND log_index > %lld",
                     (long long) ctx->group_id, (long long) last);
    (void) SPI_execute(sql.data, false, 0);

    for (idx = from; idx <= last; idx++)
    {
        RaftLogEntry e;
        if (!raft_journal_read(ctx, idx, &e, NULL))
            continue;
        resetStringInfo(&sql);
        appendStringInfo(&sql,
                         "INSERT INTO partdist.raft_log "
                         "(group_id, log_index, term, op_type, payload, committed) "
                         "VALUES (%lld, %lld, %lld, %s, %s::jsonb, %s) "
                         "ON CONFLICT (group_id, log_index) DO UPDATE SET "
                         "term = EXCLUDED.term, op_type = EXCLUDED.op_type, "
                         "payload = EXCLUDED.payload, committed = EXCLUDED.committed",
                         (long long) ctx->group_id, (long long) idx, (long long) e.term,
                         quote_literal_cstr(e.op_type), quote_literal_cstr(e.payload),
                         idx <= commit ? "true" : "false");
        (void) SPI_execute(sql.data, false, 0);
        n++;
    }
    pfree(sql.data);

    /* 本次补写自己也可能回滚 —— 先登记，回滚时回调会把标记重新立起来 */
    logtrack_note_range(ctx->group_id, from, last);
    SpinLockAcquire(&ctx->log->mutex);
    if (ctx->g->repersist_from == orig)
        ctx->g->repersist_from = 0;     /* 期间又有更早的标记立起来就留着，下次再补 */
    SpinLockRelease(&ctx->log->mutex);
    elog(LOG, "pg_raft: group %lld SQL 日志按 journal 对账 %lld..%lld 共 %d 条（此前承载它们的事务回滚）",
         (long long) ctx->group_id, (long long) from, (long long) last, n);
}

/*
 * 从 journal 把 [lo, hi] 的 SQL 日志缺行或不一致行补回去。
 * 在独立子事务里做、lock_timeout 500 ms：区间里可能夹着别的事务还没提交的行，
 * 唯一索引检查会等它 —— 等不到就整段作罢，下一轮再来。返回 false = 下一轮重试。
 * journal 不受环窗口限制。调用方须在 SPI 可用语境。
 */
static bool
sql_log_heal_range(RaftGroupCtx *ctx, int64 lo, int64 hi)
{
    MemoryContext oldcxt = CurrentMemoryContext;
    ResourceOwner oldowner = CurrentResourceOwner;
    int64         last;
    int64         commit;
    int64         base;
    int           n = 0;
    bool          ok = true;

    SpinLockAcquire(&ctx->log->mutex);
    last = ctx->log->last_log_index;
    commit = ctx->log->commit_index;
    base = ctx->log->base_index;
    SpinLockRelease(&ctx->log->mutex);
    if (lo <= base)
        lo = base + 1;
    if (hi > last)
        hi = last;
    if (lo > hi)
        return true;

    BeginInternalSubTransaction(NULL);
    PG_TRY();
    {
        bool           spi_owned;
        StringInfoData sql;
        int64          idx;

        if (raft_persist_spi_begin(&spi_owned))
        {
            RaftLogEntry *entries = palloc(sizeof(*entries) * RAFT_PROJECTION_BATCH);

            (void) SPI_execute("SELECT pg_catalog.set_config('lock_timeout', '500ms', true)", false, 0);
            initStringInfo(&sql);
            for (idx = lo; idx <= hi;)
            {
                int count, item;
                int64 end = idx + Min(hi - idx, RAFT_PROJECTION_BATCH - 1);

                CHECK_FOR_INTERRUPTS();
                if (!raft_journal_projection_batch(ctx, idx, end, entries, &count, &commit))
                {
                    ok = false;
                    break;
                }
                for (item = 0; item < count; item++)
                {
                    RaftLogEntry *e = &entries[item];

                    resetStringInfo(&sql);
                    appendStringInfo(&sql,
                                 "INSERT INTO partdist.raft_log "
                                 "(group_id, log_index, term, op_type, payload, committed) "
                                 "VALUES (%lld, %lld, %lld, %s, %s::jsonb, %s) "
                                 "ON CONFLICT (group_id, log_index) DO UPDATE SET "
                                 "term = EXCLUDED.term, op_type = EXCLUDED.op_type, "
                                 "payload = EXCLUDED.payload, committed = EXCLUDED.committed "
                                 "WHERE (partdist.raft_log.term, partdist.raft_log.op_type, "
                                 "partdist.raft_log.payload, partdist.raft_log.committed) "
                                 "IS DISTINCT FROM (EXCLUDED.term, EXCLUDED.op_type, "
                                 "EXCLUDED.payload, EXCLUDED.committed)",
                                     (long long) ctx->group_id, (long long) e->index, (long long) e->term,
                                     quote_literal_cstr(e->op_type), quote_literal_cstr(e->payload),
                                     e->index <= commit ? "true" : "false");
                    if (SPI_execute(sql.data, false, 0) == SPI_OK_INSERT)
                        n += (int) SPI_processed;
                }
                if (end == hi)
                    break;              /* no signed overflow at INT64_MAX */
                idx = end + 1;
            }
            pfree(entries);
            pfree(sql.data);
            raft_persist_spi_end(spi_owned);
        }
        else
            ok = false;
        ReleaseCurrentSubTransaction();     /* lock_timeout 随子事务一起退回原值 */
        MemoryContextSwitchTo(oldcxt);
        CurrentResourceOwner = oldowner;
    }
    PG_CATCH();
    {
        ErrorData *edata;

        MemoryContextSwitchTo(oldcxt);
        edata = CopyErrorData();
        FlushErrorState();
        RollbackAndReleaseCurrentSubTransaction();
        MemoryContextSwitchTo(oldcxt);
        CurrentResourceOwner = oldowner;
        if (edata->sqlerrcode == ERRCODE_QUERY_CANCELED)
            ReThrowError(edata);         /* do not consume the statement deadline */
        if (edata->sqlerrcode != ERRCODE_LOCK_NOT_AVAILABLE)
            elog(LOG, "pg_raft: group %lld 按环补回 SQL 日志 %lld..%lld 没做成，下一轮再试：%s",
                 (long long) ctx->group_id, (long long) lo, (long long) hi, edata->message);
        FreeErrorData(edata);
        ok = false;
        n = 0;
    }
    PG_END_TRY();

    if (n > 0)
        elog(LOG, "pg_raft: group %lld SQL 日志按 journal 对账 %lld..%lld，补入或修正 %d 条",
             (long long) ctx->group_id, (long long) lo, (long long) hi, n);
    return ok;
}

/* SQL raft_log is a diagnostic projection. A prepared transaction can remove
 * its rows after the backend which tracked it has exited. Cycle through the
 * authoritative journal in bounded batches, including after restart, so a
 * missing or contradictory SQL row is repaired without relying on shmem
 * rollback callbacks or treating SQL visibility as a quorum proof. */
static void
journal_projection_reconcile(RaftGroupCtx *ctx)
{
    int64 base, last, from, to;

    SpinLockAcquire(&ctx->log->mutex);
    base = ctx->log->base_index;
    last = ctx->log->last_log_index;
    from = ctx->g->projection_next;
    if (from <= base || from > last)
        from = base + 1;
    to = from + Min(last - from, RAFT_PROJECTION_BATCH - 1);
    SpinLockRelease(&ctx->log->mutex);
    if (from > to || !sql_log_heal_range(ctx, from, to))
        return;
    SpinLockAcquire(&ctx->log->mutex);
    if (ctx->g->projection_next <= from || ctx->g->projection_next > last)
        ctx->g->projection_next = to < last ? to + 1 : base + 1;
    SpinLockRelease(&ctx->log->mutex);
}

/* Remove SQL-only suffixes left by a rolled-back conflict truncation. The
 * transition lock fixes the journal boundary while the bounded DELETE runs;
 * the journal LWLock itself is released before any SQL can block. */
static void
journal_projection_trim_suffix(RaftGroupCtx *ctx)
{
    LOCKTAG lock = raft_transition_lock(ctx);
    MemoryContext oldcxt = CurrentMemoryContext;
    ResourceOwner oldowner = CurrentResourceOwner;
    RaftJournalGuard guard;
    uint64 last = 0;

    raft_transition_acquire(&lock);
    PG_TRY();
    {
        bool have_last = false;

        if (raft_journal_open(ctx, &guard))
        {
            have_last = rdl_last_index(guard.journal, &last) == 0 && last <= PG_INT64_MAX;
            raft_journal_close(&guard);
        }
        if (have_last)
        {
            BeginInternalSubTransaction(NULL);
            PG_TRY(1);
            {
                bool spi_owned;

                if (raft_persist_spi_begin(&spi_owned))
                {
                    Oid types[2] = {INT8OID, INT8OID};
                    Datum values[2] = {Int64GetDatum(ctx->group_id), Int64GetDatum((int64) last)};

                    (void) SPI_execute("SELECT pg_catalog.set_config('lock_timeout', '500ms', true)", false, 0);
                    (void) SPI_execute_with_args(
                        "DELETE FROM partdist.raft_log WHERE ctid IN "
                        "(SELECT ctid FROM partdist.raft_log WHERE group_id = $1 "
                        "AND log_index > $2 ORDER BY log_index LIMIT 32)",
                        2, types, values, NULL, false, 0);
                    raft_persist_spi_end(spi_owned);
                }
                ReleaseCurrentSubTransaction();
                MemoryContextSwitchTo(oldcxt);
                CurrentResourceOwner = oldowner;
            }
            PG_CATCH(1);
            {
                ErrorData *edata;

                MemoryContextSwitchTo(oldcxt);
                edata = CopyErrorData();
                FlushErrorState();
                RollbackAndReleaseCurrentSubTransaction();
                MemoryContextSwitchTo(oldcxt);
                CurrentResourceOwner = oldowner;
                if (edata->sqlerrcode == ERRCODE_QUERY_CANCELED)
                    ReThrowError(edata); /* outer FINALLY releases transition */
                if (edata->sqlerrcode != ERRCODE_LOCK_NOT_AVAILABLE)
                    elog(LOG, "pg_raft: diagnostic log suffix cleanup will retry: %s", edata->message);
                FreeErrorData(edata);
            }
            PG_END_TRY(1);
        }
    }
    PG_FINALLY();
    {
        raft_transition_release(&lock);
    }
    PG_END_TRY();
}

/*
 * ★ P7-N115：看一遍各组登记的 prepared 事务结局（追平通道每次先调一下；纯 shmem + clog 读，
 * 只有真回滚了的才动 SQL）。提交了 / 太老看不了的清掉；回滚了的按环补写，补成了才清。
 */
static void
prep_markers_resolve(void)
{
    int  k;
    int  s;
    int  nprepared = -1;          /* 本机 prepared 事务数，用到时才查 */

    if (RaftGroups == NULL)
        return;
    for (k = 0; k < RAFT_MAX_GROUPS; k++)
    {
        RaftGroupState *g = &RaftGroups->groups[k];
        RaftGroupCtx    ctx;
        int64           ovf_lo;
        int64           ovf_hi;

        if (!raft_group_ctx_slot((int) (g - RaftGroups->groups), &ctx))
            continue;

        for (s = 0; s < RAFT_PREP_TRACK; s++)
        {
            TransactionId xid;
            int64         lo;
            int64         hi;
            bool          done;

            SpinLockAcquire(&g->log.mutex);
            xid = g->prep_xid[s];
            lo = g->prep_lo[s];
            hi = g->prep_hi[s];
            SpinLockRelease(&g->log.mutex);
            if (!TransactionIdIsValid(xid) || TransactionIdIsInProgress(xid))
                continue;           /* 空槽，或者还 prepared 着 */
            if (TransactionIdPrecedes(xid, ShmemVariableCache->oldestClogXid) ||
                TransactionIdDidCommit(xid))
                done = true;        /* 行都在 */
            else
                done = sql_log_heal_range(&ctx, lo, hi);
            if (!done)
                continue;
            SpinLockAcquire(&g->log.mutex);
            if (g->prep_xid[s] == xid)
                g->prep_xid[s] = InvalidTransactionId;
            SpinLockRelease(&g->log.mutex);
        }

        SpinLockAcquire(&g->log.mutex);
        ovf_lo = g->prep_ovf_lo;
        ovf_hi = g->prep_ovf_hi;
        SpinLockRelease(&g->log.mutex);
        if (ovf_lo <= 0)
            continue;
        /* 槽位记满时合并进来的：不知道是哪些事务，等本机一个 prepared 事务都没有了再补 */
        if (nprepared < 0)
        {
            bool spi_owned;

            nprepared = 1;
            if (raft_persist_spi_begin(&spi_owned))
            {
                if (SPI_execute("SELECT count(*) FROM pg_catalog.pg_prepared_xacts", true, 1) == SPI_OK_SELECT &&
                    SPI_processed == 1)
                {
                    bool isnull;

                    nprepared = (int) DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0],
                                                                  SPI_tuptable->tupdesc, 1, &isnull));
                }
                raft_persist_spi_end(spi_owned);
            }
        }
        if (nprepared == 0 && sql_log_heal_range(&ctx, ovf_lo, ovf_hi))
        {
            SpinLockAcquire(&g->log.mutex);
            if (g->prep_ovf_lo == ovf_lo && g->prep_ovf_hi == ovf_hi)
                g->prep_ovf_lo = g->prep_ovf_hi = 0;
            SpinLockRelease(&g->log.mutex);
        }
    }
}

/* 本节点有没有登记着、还没看结局的 prepared 事务（纯 shmem 读，BGW 可调） */
static bool
prep_markers_pending_local(void)
{
    int k;
    int s;

    if (RaftGroups == NULL)
        return false;
    for (k = 0; k < RAFT_MAX_GROUPS; k++)
    {
        RaftGroupState *g = &RaftGroups->groups[k];
        RaftGroupCtx pinctx;
        bool            any = false;

        if (!raft_group_ctx_slot((int) (g - RaftGroups->groups), &pinctx))
            continue;
        SpinLockAcquire(&g->log.mutex);
        any = (g->prep_ovf_lo > 0);
        for (s = 0; s < RAFT_PREP_TRACK && !any; s++)
            any = TransactionIdIsValid(g->prep_xid[s]);
        SpinLockRelease(&g->log.mutex);
        if (any)
            return true;
    }
    return false;
}

static void
persist_log_entry_sql(RaftGroupCtx *ctx, int64 index, int64 term,
                      const char *op_type, const char *payload, bool committed)
{
    StringInfoData sql;
    bool           spi_owned;
    int            result;

    if (!raft_persist_spi_begin(&spi_owned))
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: cannot write group %lld log index %lld: SPI unavailable",
                        (long long) ctx->group_id, (long long) index)));

    if (!raft_log_table_ready())
    {
        raft_persist_spi_end(spi_owned);
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: cannot write group %lld log index %lld: raft_log is not ready",
                        (long long) ctx->group_id, (long long) index)));
    }

    if (ctx->g->repersist_from > 0)
        repersist_from_ring(ctx);
    logtrack_note(ctx->group_id, index);

    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "INSERT INTO partdist.raft_log "
                     "(group_id, log_index, term, op_type, payload, committed) "
                     "VALUES (%lld, %lld, %lld, %s, %s::jsonb, %s) "
                     "ON CONFLICT (group_id, log_index) DO UPDATE SET "
                     "term = EXCLUDED.term, op_type = EXCLUDED.op_type, "
                     "payload = EXCLUDED.payload, committed = partdist.raft_log.committed OR EXCLUDED.committed",
                     (long long) ctx->group_id,
                     (long long) index,
                     (long long) term,
                     quote_literal_cstr(op_type),
                     quote_literal_cstr(payload),
                     committed ? "true" : "false");
    result = SPI_execute(sql.data, false, 0);
    pfree(sql.data);
    if (result != SPI_OK_INSERT || SPI_processed != 1)
        ereport(ERROR,
                (errcode(ERRCODE_DATA_EXCEPTION),
                 errmsg("pg_raft: log write for group %lld index %lld did not insert or update one row",
                        (long long) ctx->group_id, (long long) index),
                 errdetail("SPI result %d, affected rows %llu.", result,
                           (unsigned long long) SPI_processed)));

    raft_persist_spi_end(spi_owned);
}

static void
mark_log_committed_sql(RaftGroupCtx *ctx, int64 upto_index)
{
    StringInfoData sql;
    bool           spi_owned;

    if (upto_index <= 0 || upto_index <= ctx->g->sql_marked_upto ||
        !raft_persist_spi_begin(&spi_owned))
        return;

    if (!raft_log_table_ready())
    {
        raft_persist_spi_end(spi_owned);
        return;
    }

    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "UPDATE partdist.raft_log SET committed = true "
                     "WHERE group_id = %lld AND log_index <= %lld AND committed = false",
                     (long long) ctx->group_id, (long long) upto_index);
    if (SPI_execute(sql.data, false, 0) == SPI_OK_UPDATE &&
        upto_index > ctx->g->sql_marked_upto)
        ctx->g->sql_marked_upto = upto_index;
    pfree(sql.data);

    raft_persist_spi_end(spi_owned);
}

/* Rediscover already prepared local replicas from durable incarnation
 * history. SQL raft_group/partition_map, filenames and unsolicited messages
 * are not an inventory of authorized replicas. This publishes only a local
 * slot; configuration replay and physical admission remain separate. */
static void
restore_groups_if_needed(void)
{
    static bool restoring = false;
    static TimestampTz last_scan = 0;
    RliIdentity identity = {0};
    RliRecord *records = NULL;
    size_t count = 0, i;
    TimestampTz now = GetCurrentTimestamp();
    bool complete = true;

    if (RaftGroups == NULL || restoring || !IsTransactionState() || !superuser() ||
        IsTransactionBlock() || TransactionIdIsValid(GetTopTransactionIdIfAny()) ||
        (groups_restored && last_scan != 0 &&
         !TimestampDifferenceExceeds(last_scan, now, 5000)))
        return;
    if (!refresh_control_genesis() || control_local_identity_state != RNI_ACTIVE)
        return;
    identity.system_identifier = GetSystemIdentifier();
    identity.node_id = (uint32) pg_raft_node_id;
    memcpy(identity.cluster_uuid, control_cluster_uuid, sizeof(identity.cluster_uuid));
    if (rli_list(DataDir, &identity, &records, &count) < 0)
    {
        if (errno != EAGAIN)
            elog(WARNING, "pg_raft: cannot rediscover replicas from local incarnation history: %m");
        return;
    }
    restoring = true;
    PG_TRY();
    {
        for (i = 0; i < count; i++)
        {
            RaftGroupCtx ctx = {0};
            RaftInitialBaselineFile baseline;
            const RliRecord *record = &records[i];
            LOCKTAG transition;

            CHECK_FOR_INTERRUPTS();
            if (record->state != RLI_STATE_ACTIVE)
                continue;
            if (record->group_id == 0 || record->group_id > PG_INT64_MAX)
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                                errmsg("pg_raft: local incarnation contains invalid group ID")));
            if (raft_group_ctx((int64) record->group_id, &ctx))
                continue;
            ctx.group_id = (int64) record->group_id;
            transition = raft_transition_lock(&ctx);
            raft_transition_acquire(&transition);
            PG_TRY(_rediscover);
            {
                RliRecord current;
                int64 index, term;
                unsigned char request[16];
                Oid relid, relfilenode;

                /* Re-read under the transition lock; the list is a snapshot,
                 * not a lifetime pin or permission to revive a retired slot. */
                if (rli_try_get(DataDir, &identity, record->group_id, &current) != 1)
                {
                    int saved_errno = errno;
                    ereport(ERROR, (errcode(saved_errno == EAGAIN ? ERRCODE_LOCK_NOT_AVAILABLE :
                                    saved_errno == EILSEQ ? ERRCODE_DATA_CORRUPTED : ERRCODE_IO_ERROR),
                                    errmsg("pg_raft: replica identity is unavailable during recovery: %m")));
                }
                if (current.state == RLI_STATE_ACTIVE &&
                    current.sequence == record->sequence &&
                    current.authorization_group_id == 0 &&
                    current.local_incarnation == 1)
                {
                    relid = data_bootstrap_preflight(ctx.group_id, current.group_generation,
                                                     false, &index, &term, request, &relfilenode);
                    if (current.authorization_index != (uint64) index ||
                        current.authorization_term != (uint64) term ||
                        !data_initial_baseline_read(ctx.group_id, &identity, &current, &baseline) ||
                        baseline.local_oid != relid || baseline.relfilenode != relfilenode ||
                        memcmp(baseline.allocation_request, request, 16) != 0)
                        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                                        errmsg("pg_raft: group %lld baseline and committed allocation disagree",
                                               (long long) ctx.group_id)));
                    if (!raft_group_ensure(ctx.group_id, NULL, 0, &ctx, true))
                    {
                        complete = false;
                        elog(WARNING, "pg_raft: group %lld local recovery awaits intact history files or an available slot",
                             (long long) ctx.group_id);
                    }
                }
                else if (current.state == RLI_STATE_ACTIVE)
                {
                    complete = false;
                    elog(WARNING, "pg_raft: group %lld requires a verified rejoin baseline before local recovery",
                         (long long) ctx.group_id);
                }
            }
            PG_FINALLY(_rediscover);
            {
                raft_transition_release(&transition);
            }
            PG_END_TRY(_rediscover);
        }
        groups_restored = complete;
        last_scan = now;
    }
    PG_FINALLY();
    {
        free(records);
        restoring = false;
    }
    PG_END_TRY();
}

Datum
pg_raft_restore_local_replicas(PG_FUNCTION_ARGS)
{
    int i, count = 0;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("pg_raft: local replica recovery requires superuser")));
    if (IsTransactionBlock() || TransactionIdIsValid(GetTopTransactionIdIfAny()))
        ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                        errmsg("pg_raft: local replica recovery requires a standalone statement")));
    parse_peers();
    restore_groups_if_needed();
    if (RaftGroups != NULL)
    {
        SpinLockAcquire(&RaftGroups->mutex);
        for (i = 0; i < RAFT_MAX_GROUPS; i++)
            if (RaftGroups->groups[i].in_use && RaftGroups->groups[i].group_id > 0)
                count++;
        SpinLockRelease(&RaftGroups->mutex);
    }
    PG_RETURN_INT32(count);      /* discovered slots, never a readiness claim */
}

/* Derive the initial placement-only configuration from an allocation whose
 * exact entry and committed index/term were checked against control RDL.
 * This establishes replay provenance only; physical baseline and local
 * incarnation admission are separate mandatory prerequisites for voting. */
static bool
data_group_replay_genesis(RaftGroupCtx *ctx, RaftMembershipConfig *genesis)
{
    Oid types[1] = {INT8OID};
    Datum values[1];
    bool spi_owned, isnull, valid = false;
    uint64 generation;
    int32 placement;

    if (ctx->group_id <= 0 || !superuser() ||
        !DatumGetBool(DirectFunctionCall1(pg_raft_verify_group_allocation,
                                          Int64GetDatum(ctx->group_id))) ||
        !raft_persist_spi_begin(&spi_owned))
        return false;
    values[0] = Int64GetDatum(ctx->group_id);
    if (SPI_execute_with_args("SELECT placement_node FROM partdist.raft_group_genesis "
                              "WHERE group_id=$1 AND state='allocated'",
                              1, types, values, NULL, true, 1) == SPI_OK_SELECT &&
        SPI_processed == 1)
    {
        placement = DatumGetInt32(SPI_getbinval(SPI_tuptable->vals[0],
                                                SPI_tuptable->tupdesc, 1, &isnull));
        if (!isnull && placement > 0 && placement < PG_UINT16_MAX &&
            pg_raft_group_generation(ctx->group_id, &generation) &&
            pg_raft_cluster_identity(genesis->identity.cluster_uuid))
        {
            genesis->identity.group_id = (uint64) ctx->group_id;
            genesis->identity.group_generation = generation;
            genesis->phase = RAFT_MEMBERSHIP_STABLE;
            genesis->old_count = 1;
            genesis->old_voters[0] = (uint32) placement;
            valid = raft_membership_config_validate(genesis) == 0;
        }
    }
    raft_persist_spi_end(spi_owned);
    return valid;
}

/*
 * Load durable log state into shared memory after postmaster restart.
 * This is intentionally called only from SQL/client backend paths, not from
 * the Raft BGWorker, because restoring requires SPI and Citus hooks.
 */
static bool
restore_persistent_log_under_lock(RaftGroupCtx *ctx)
{
    uint64 base_u = 0, base_term_u = 0, last_u = 0, commit_u = 0;
    uint64 expected_base_u, expected_base_term_u;
    uint64 expected_last_u, expected_commit_u;
    int64 base, base_term, last, commit, applied;
    uint64 idx;
    bool changed;
    bool valid = true;
    int64 recovered_plsn = 0;
    RaftLogEntry *staged;
    RaftJournalGuard guard;
    RaftMembershipConfig genesis = {0};
    RaftMembershipReplay replay;
    RaftMembershipMachine recovered;
    bool replay_data = ctx->group_id > RAFT_CONTROL_GROUP;
    bool replay_control = ctx->group_id == RAFT_CONTROL_GROUP &&
                          raft_membership_protocol_active(ctx->group_id);
    bool replay_membership = replay_data || replay_control;

    SpinLockAcquire(&ctx->log->mutex);
    if (ctx->g->log_restored)
    {
        SpinLockRelease(&ctx->log->mutex);
        return true;
    }
    base = ctx->log->base_index;
    base_term = ctx->log->base_term;
    last = ctx->log->last_log_index;
    commit = ctx->log->commit_index;
    applied = ctx->log->last_applied;
    SpinLockRelease(&ctx->log->mutex);

    /* A caller's uncommitted SQL rows cannot establish voter history. */
    if (TransactionIdIsValid(GetTopTransactionIdIfAny()))
        return false;
    if (replay_data && !data_group_replay_genesis(ctx, &genesis))
        return false;           /* missing proof may be rebuilt and retried */
    if (replay_control)
    {
        int i;

        if (!refresh_control_genesis())
            return false;
        memcpy(genesis.identity.cluster_uuid, control_cluster_uuid, sizeof(genesis.identity.cluster_uuid));
        genesis.identity.group_id = RAFT_CONTROL_GROUP;
        genesis.identity.group_generation = 1;
        genesis.phase = RAFT_MEMBERSHIP_STABLE;
        genesis.old_count = (uint16) control_genesis_count;
        for (i = 0; i < control_genesis_count; i++)
            genesis.old_voters[i] = (uint32) control_genesis[i];
    }
    staged = palloc0(sizeof(RaftLogEntry) * RAFT_LOG_CAPACITY);
    if (!raft_journal_open(ctx, &guard))
    {
        pfree(staged);
        return false;
    }
    changed = rdl_base_index(guard.journal, &base_u, &base_term_u) != 0 ||
              rdl_last_index(guard.journal, &last_u) != 0 ||
              rdl_commit_index(guard.journal, &commit_u) != 0 ||
              base_u > PG_INT64_MAX || base_term_u > PG_INT64_MAX ||
              last_u > PG_INT64_MAX || commit_u > PG_INT64_MAX ||
              base_u != (uint64) base || base_term_u != (uint64) base_term ||
              commit_u < (uint64) commit || last_u < commit_u ||
              (uint64) applied > commit_u;
    if (changed)
    {
        raft_journal_close(&guard);
        elog(WARNING, "pg_raft: group %lld journal/hardstate cursor mismatch "
             "(hardstate base=%lld commit=%lld applied=%lld; journal base=%llu last=%llu commit=%llu)",
             (long long) ctx->group_id, (long long) base, (long long) commit,
             (long long) applied, (unsigned long long) base_u,
             (unsigned long long) last_u, (unsigned long long) commit_u);
        raft_hardstate_fail(ctx);
        pfree(staged);
        return false;
    }
    expected_base_u = base_u;
    expected_base_term_u = base_term_u;
    expected_last_u = last_u;
    expected_commit_u = commit_u;
    if (replay_membership && base_u > 0)
    {
        /* A compacted group needs verified snapshot-config recovery; data
         * groups additionally require a physical baseline proof. */
        raft_journal_close(&guard);
        raft_hardstate_fail(ctx);
        pfree(staged);
        return false;
    }
    if (replay_membership &&
        (replay_data ? raft_membership_replay_begin(&replay, &genesis, last_u, commit_u) :
                       raft_membership_replay_begin_control(&replay, &genesis, last_u, commit_u)) < 0)
    {
        raft_journal_close(&guard);
        raft_hardstate_fail(ctx);
        pfree(staged);
        return false;
    }
    PG_TRY();
    {
        for (idx = (uint64) base + 1; idx <= last_u; idx++)
        {
            RaftLogEntry e;
            uint64 entry_term;
            const void *entry_bytes;
            size_t entry_len;
            char *rdl_hex = NULL;

            if (rdl_get(guard.journal, idx, &entry_term, &entry_bytes,
                        &entry_len) != 0 ||
                !raft_journal_decode(idx, entry_term, entry_bytes,
                                     entry_len, &e, &rdl_hex))
            {
                valid = false;
                break;
            }
            if (replay_membership &&
                raft_membership_replay_entry(&replay, idx, entry_term,
                    strcmp(e.op_type, RAFT_OP_CONFIG) == 0 ? e.payload : NULL) < 0)
            {
                /* Legacy/noncanonical CONFIG, a gap, term regression, or an
                 * invalid membership transition cannot establish authority. */
                elog(WARNING, "pg_raft: group %lld invalid membership history at journal index %llu",
                     (long long) ctx->group_id, (unsigned long long) idx);
                valid = false;
            }
            else if (!replay_membership && strcmp(e.op_type, RAFT_OP_CONFIG) == 0)
                valid = false; /* control reconfiguration remains unsupported */
            else if (strcmp(e.op_type, RAFT_OP_PARWAL) == 0)
            {
                int64 plsn = entry_partition_lsn(e.payload);

                /* The RDL handle owns a group LWLock. Copy the exact entry,
                 * then release that lock before any SPI or physical file
                 * sync. The outer transition lock serializes append/truncate
                 * and commit while recovery is in flight. Reopen and verify
                 * the same identity and cursors before publishing the ring. */
                raft_journal_close(&guard);
                valid = ctx->group_id > RAFT_CONTROL_GROUP &&
                        recovered_plsn < PG_INT64_MAX && plsn == recovered_plsn + 1 &&
                        rdl_hex != NULL &&
                        data_entry_verify_and_fence_on_error(ctx, e.payload,
                                                             rdl_hex);
                if (valid)
                    recovered_plsn = plsn;
                if (!valid || !raft_journal_open(ctx, &guard))
                {
                    valid = false;
                    pfree(rdl_hex);
                    break;
                }
            }
            if (rdl_hex != NULL)
                pfree(rdl_hex);
            if (!valid)
                break;
            staged[(idx - 1) % RAFT_LOG_CAPACITY] = e;
        }
    }
    PG_FINALLY();
    {
        raft_journal_close(&guard);
    }
    PG_END_TRY();
    if (valid && replay_membership && raft_membership_replay_finish(&replay, &recovered) < 0)
        valid = false;
    if (valid && replay_data)
    {
        DataConflictIntent intent;
        int64 checked_plsn = -1;
        int64 physical_max = -1;

        valid = data_group_verify_rdl_physical(ctx, (int64) last_u,
                                               &checked_plsn, &physical_max) &&
                checked_plsn == recovered_plsn &&
                data_group_conflict_intent(ctx, &intent);
        /* Without a staged conflict, a physical record beyond the exact
         * RDL prefix has no authoritative descriptor. It may have reached
         * heap replay before a crash, so refuse voter recovery rather than
         * silently treating that byte as a future Raft entry. */
        if (valid && !intent.pending && physical_max != recovered_plsn)
            valid = false;
    }
    if (valid && replay_data &&
        !data_group_reconcile_pending_conflict(ctx, (int64) last_u,
                                                (int64) commit_u, applied,
                                                recovered_plsn))
        valid = false;
    if (!valid)
    {
        raft_hardstate_fail(ctx);
        pfree(staged);
        return false;
    }

    /* No published recovery after a concurrent or externally changed RDL.
     * Cooperative writers are held by the transition lock; this also checks
     * each reopen after copying ParWAL bytes out of the journal lock. */
    if (!raft_journal_open(ctx, &guard))
    {
        pfree(staged);
        return false;
    }
    changed = rdl_base_index(guard.journal, &base_u, &base_term_u) != 0 ||
              rdl_last_index(guard.journal, &last_u) != 0 ||
              rdl_commit_index(guard.journal, &commit_u) != 0 ||
              base_u != expected_base_u ||
              base_term_u != expected_base_term_u ||
              last_u != expected_last_u || commit_u != expected_commit_u;
    raft_journal_close(&guard);
    if (changed)
    {
        raft_hardstate_fail(ctx);
        pfree(staged);
        return false;
    }

    /* Do not overwrite a concurrent publication. */
    SpinLockAcquire(&ctx->log->mutex);
    changed = ctx->g->log_restored ||
              ctx->log->base_index != base || ctx->log->base_term != base_term ||
              ctx->log->last_log_index != last || ctx->log->commit_index != commit ||
              ctx->log->last_applied != applied;
    if (!changed)
    {
        memcpy(ctx->log->ring, staged, sizeof(RaftLogEntry) * RAFT_LOG_CAPACITY);
        ctx->log->mutation_epoch++;
        ctx->log->last_log_index = (int64) last_u;
        ctx->log->commit_index = (int64) commit_u;
        ctx->log->last_applied = Max(Min(applied, ctx->log->commit_index), base);
        if (replay_membership)
        {
            ctx->g->recovered_membership = recovered;
            ctx->g->membership_replayed_epoch = ctx->log->mutation_epoch;
            ctx->g->membership_replayed = true;
        }
        ctx->g->log_restored = true;
    }
    SpinLockRelease(&ctx->log->mutex);
    pfree(staged);
    return !changed;
}

/* A backend can reenter through SPI hooks; do not wait on its own LWLock. */
static bool raft_log_restore_active = false;

static bool
raft_log_is_restored(RaftGroupCtx *ctx)
{
    bool restored;

    SpinLockAcquire(&ctx->log->mutex);
    restored = ctx->g->log_restored;
    SpinLockRelease(&ctx->log->mutex);
    return restored;
}

static bool
restore_persistent_log_if_needed(RaftGroupCtx *ctx)
{
    LOCKTAG lock;
    LOCKTAG transition;
    volatile bool restored = false;
    volatile bool restore_lock_held = false;
    bool live;

    if (ctx->group_id == RAFT_CONTROL_GROUP && !control_rli_ready)
        return false;
    if (raft_log_is_restored(ctx))
        return true;
    if (raft_log_restore_active)
        return false;
    /* All journal mutations take this lock before the journal LWLock. It
     * lets restore release the journal LWLock during ParWAL SPI and fsync
     * without racing a new suffix or conflicting truncation. */
    transition = raft_transition_lock(ctx);
    raft_transition_acquire(&transition);
    lock = raft_group_advisory_lock(ctx, 0x5247);
    PG_TRY();
    {
        raft_transition_acquire(&lock);
        restore_lock_held = true;
        raft_log_restore_active = true;
        SpinLockAcquire(&RaftGroups->mutex);
        live = ctx->g->in_use && ctx->g->group_id == ctx->group_id;
        SpinLockRelease(&RaftGroups->mutex);
        if (live)
            restored = restore_persistent_log_under_lock(ctx);
    }
    PG_FINALLY();
    {
        raft_log_restore_active = false;
        if (restore_lock_held)
            raft_transition_release(&lock);
        raft_transition_release(&transition);
    }
    PG_END_TRY();
    return restored;
}

/*
 * 把一条 apply 包进子事务里执行（2026-08-05 修）。
 *
 * 起因：apply 体里任何一条 SQL 抛错（实测是一条 payload 违反
 * node_map_status_check 的"毒丸"条目）都会直接从 apply_one_entry 里
 * ereport 出去，而 apply_in_progress 是在它**之前**置上、之后才清的 ——
 * 于是这面旗永久留在 true，本节点此后每次 group_apply_pending 都在
 * "另一个 backend 正在 apply" 这一分支立即返回：**apply 游标从此永久冻结、
 * 无任何告警**。实测九个节点全部卡在同一个 index 上，而 commit_index 照常
 * 前进；有了日志压缩之后更糟——压缩点也跟着不动，节点既追不上也压不了。
 *
 * 失败时回滚本次应用的子事务，保留游标并释放认领，下一轮重试。
 * 控制面登记同样不能丢失，超时不再把失败转为已应用。
 */
static bool
apply_one_entry_guarded(RaftGroupCtx *ctx, const RaftLogEntry *e)
{
    MemoryContext oldcxt = CurrentMemoryContext;
    ResourceOwner oldowner = CurrentResourceOwner;
    bool          ok;

    /* Do not let the control-group retry timeout skip an unsupported CONFIG,
     * and do not persist one for data groups. A pre-existing unapplied entry
     * needs an explicit recovery procedure; later entries must wait. */
    if (strcmp(e->op_type, RAFT_OP_CONFIG) == 0 &&
        !raft_membership_protocol_active(ctx->group_id))
    {
        elog(WARNING, "pg_raft: group %lld has an unapplied membership change; reconfiguration is disabled",
             (long long) ctx->group_id);
        return false;
    }

    BeginInternalSubTransaction(NULL);
    PG_TRY();
    {
        ok = apply_one_entry(ctx, e);
        /* P7-N37：这条终于过去了，清掉重试账本（比较也放锁内，别在锁外读 int64） */
        if (ok && ctx->group_id == RAFT_CONTROL_GROUP)
        {
            SpinLockAcquire(&ctx->log->mutex);
            if (ctx->log->ctrl_fail_index == e->index)
            {
                ctx->log->ctrl_fail_index = 0;
                ctx->log->ctrl_fail_count = 0;
                ctx->log->ctrl_fail_since = 0;
            }
            SpinLockRelease(&ctx->log->mutex);
        }
        ReleaseCurrentSubTransaction();
        MemoryContextSwitchTo(oldcxt);
        CurrentResourceOwner = oldowner;
    }
    PG_CATCH();
    {
        ErrorData *edata;

        MemoryContextSwitchTo(oldcxt);
        edata = CopyErrorData();
        FlushErrorState();
        RollbackAndReleaseCurrentSubTransaction();
        MemoryContextSwitchTo(oldcxt);
        CurrentResourceOwner = oldowner;

        /* Count repeated failures for diagnosis; elapsed time is never
         * evidence that the state-machine operation succeeded. */
        if (ctx->group_id == RAFT_CONTROL_GROUP)
        {
            TimestampTz now = GetCurrentTimestamp();
            int         tries;
            long        secs;
            int         usecs;

            SpinLockAcquire(&ctx->log->mutex);
            if (ctx->log->ctrl_fail_index != e->index)
            {
                ctx->log->ctrl_fail_index = e->index;
                ctx->log->ctrl_fail_count = 0;
                ctx->log->ctrl_fail_since = now;
            }
            tries = ++ctx->log->ctrl_fail_count;
            TimestampDifference(ctx->log->ctrl_fail_since, now, &secs, &usecs);
            SpinLockRelease(&ctx->log->mutex);

            ok = false;
            elog(WARNING,
                 "pg_raft: group 0 的条目 %lld(%s) apply 抛错：%s —— 保留游标，下轮重试"
                 "（第 %d 次，已持续 %ld s，P7-N37）",
                 (long long) e->index, e->op_type, edata->message,
                 tries, secs);
        }
        else
        {
            ok = false;
            elog(WARNING,
                 "pg_raft: group %lld 的条目 %lld(%s) apply 抛错：%s —— "
                 "数据面保留游标，下轮重试",
                 (long long) ctx->group_id, (long long) e->index, e->op_type,
                 edata->message);
        }
        FreeErrorData(edata);
    }
    PG_END_TRY();

    return ok;
}

/*
 * raft_apply_claim_release_on_exit — 本进程退出时归还它还持有的 apply 认领。
 *
 * 常驻 before_shmem_exit 回调，每 backend 首次进入 group_apply_pending 时注册
 * 一次。它覆盖的正是 bool 版泄漏的那条路：FATAL（proc_exit 跑该回调，但既不走
 * PG_CATCH、postmaster 也不重置 shmem）。正常路径下认领早已归还，这里空转。
 *
 * 只清 owner == MyProcPid 的组 —— 别人的认领一个不碰。
 * 不许在这里 ereport(ERROR)：退出路径上抛错会递归。
 */
static void
raft_apply_claim_release_on_exit(int code, Datum arg)
{
    int i;

    if (RaftGroups == NULL)
        return;
    SpinLockAcquire(&RaftGroups->mutex);

    for (i = 0; i < RAFT_MAX_GROUPS; i++)
    {
        RaftGroupState *g = &RaftGroups->groups[i];

        if (!raft_group_slot_visible(g))
            continue;
        SpinLockAcquire(&g->log.mutex);
        if (g->log.apply_owner_pid == MyProcPid)
            g->log.apply_owner_pid = 0;
        SpinLockRelease(&g->log.mutex);
    }
    SpinLockRelease(&RaftGroups->mutex);
}

static bool apply_exit_cb_registered = false;

/* Control SQL effects belong to the surrounding PG transaction. Keep one
 * apply claim until that transaction commits, aborts or prepares; publish
 * the cursor only after COMMIT. A prepared transaction has no final outcome,
 * so release the claim without advancing and replay idempotently later. */
static int64 ctrl_xact_applied_from = -1;
static int64 ctrl_xact_applied_upto = -1;
static int64 ctrl_pending_base_idx = -1;    /* P7-N59：本事务里做了压缩、待提交后推进的基点 */
static int64 ctrl_pending_base_term = 0;
static int   ctrl_xact_nest_level = 0;
static bool  ctrl_xact_cb_registered = false;
static bool  ctrl_autocommit_apply = false;

static void
ctrl_apply_finish(bool committed)
{
    RaftGroupCtx ctx;
    int64        from = ctrl_xact_applied_from;
    int64        upto = ctrl_xact_applied_upto;
    bool         advanced = false;
    bool         invalid = false;
    volatile bool wal_durable = true;
    volatile bool admission = true;

    ctrl_xact_applied_from = -1;
    ctrl_xact_applied_upto = -1;
    if (from < 0 || RaftGroups == NULL || !raft_group_ctx(RAFT_CONTROL_GROUP, &ctx))
        return;

    if (committed)
    {
        /* The ordinary COMMIT may use synchronous_commit=off. Flush the PG
         * commit record before making a cursor visible to any other backend
         * or independent hardstate writer. RecordTransactionCommit has set
         * XactLastCommitEnd before XACT_EVENT_COMMIT. A read-only apply may
         * have no new record; its previous commit end (if any) is harmless.
         * GetXLogInsertRecPtr is a NEXT-record address: at a page boundary it
         * skips the next page header, beyond all completed WAL records. */
        PG_TRY();
        {
            admission = refresh_control_genesis();
            if (admission && !XLogRecPtrIsInvalid(XactLastCommitEnd))
                XLogFlush(XactLastCommitEnd);
        }
        PG_CATCH();
        {
            FlushErrorState();
            wal_durable = false;
        }
        PG_END_TRY();
        if (!admission)
            committed = false;
        if (!wal_durable)
        {
            committed = false;
            invalid = true;
        }
    }
    SpinLockAcquire(&ctx.log->mutex);
    if (ctx.log->apply_owner_pid != MyProcPid || upto != from + 1 ||
        ctx.log->last_applied != from || ctx.log->commit_index < upto)
        invalid = invalid || committed;
    else if (committed)
    {
        ctx.log->last_applied = upto;
        advanced = true;
    }
    if (ctx.log->apply_owner_pid == MyProcPid)
        ctx.log->apply_owner_pid = 0;
    SpinLockRelease(&ctx.log->mutex);

    if (invalid)
    {
        if (!wal_durable)
            elog(WARNING, "pg_raft: control SQL commit WAL could not be flushed; apply cursor retained, group fenced");
        else
            elog(WARNING, "pg_raft: committed control apply lost its ownership or cursor boundary; fencing");
        raft_hardstate_fail(&ctx);
    }
    else if (advanced)
    {
        /* SQL COMMIT has already occurred. Never rethrow an I/O/error from a
         * post-commit callback; fence the group and replay after recovery. */
        PG_TRY();
        {
            (void) persist_hard_state_unlocked(&ctx);
        }
        PG_CATCH();
        {
            FlushErrorState();
            raft_hardstate_fail(&ctx);
            elog(WARNING, "pg_raft: could not persist committed control apply cursor; group fenced");
        }
        PG_END_TRY();
    }
}

static void
ctrl_apply_xact_cb(XactEvent event, void *arg)
{
    (void) arg;
    switch (event)
    {
        case XACT_EVENT_ABORT:
        case XACT_EVENT_PARALLEL_ABORT:
            ctrl_apply_finish(false);
            ctrl_pending_base_idx = -1;     /* P7-N59：快照行与删行都回滚了，基点不动 */
            break;
        case XACT_EVENT_COMMIT:
        case XACT_EVENT_PARALLEL_COMMIT:
            ctrl_apply_finish(true);
            if (ctrl_pending_base_idx > 0 && RaftGroups != NULL)
            {
                RaftGroupCtx bctx;

                if (raft_group_ctx(RAFT_CONTROL_GROUP, &bctx))
                {
                    SpinLockAcquire(&bctx.log->mutex);
                    if (ctrl_pending_base_idx > bctx.log->base_index)
                    {
                        bctx.log->base_index = ctrl_pending_base_idx;
                        bctx.log->base_term = ctrl_pending_base_term;
                        bctx.log->mutation_epoch++;
                    }
                    SpinLockRelease(&bctx.log->mutex);
                    persist_hard_state_unlocked(&bctx);
                }
            }
            ctrl_pending_base_idx = -1;
            break;
        case XACT_EVENT_PREPARE:
            /* The prepared transaction has no final SQL outcome yet. Release
             * the claim without publishing; a later autocommit replay waits
             * for its row locks, then replays after COMMIT/ROLLBACK PREPARED. */
            ctrl_apply_finish(false);
            ctrl_pending_base_idx = -1;
            break;
        default:
            break;
    }
}

static void
ctrl_apply_subxact_cb(SubXactEvent event, SubTransactionId mySubid,
                      SubTransactionId parentSubid, void *arg)
{
    (void) mySubid;
    (void) parentSubid;
    (void) arg;
    if (ctrl_xact_applied_from < 0)
        return;
    if (event == SUBXACT_EVENT_ABORT_SUB &&
        GetCurrentTransactionNestLevel() <= ctrl_xact_nest_level)
        ctrl_apply_finish(false);
    else if (event == SUBXACT_EVENT_COMMIT_SUB &&
             GetCurrentTransactionNestLevel() == ctrl_xact_nest_level)
        ctrl_xact_nest_level--;     /* 效果并入父事务，从此跟父事务走 */
}

static void
group_apply_pending_inner(RaftGroupCtx *ctx)
{
    RaftLogEntry e;

    if (!raft_hardstate_healthy(ctx))
        return;

    /*
     * 注册要在**取任何自旋锁之前**做：before_shmem_exit 在回调表满时会
     * ereport(ERROR)，在锁下抛错 = 锁永不归还。每 backend 只注册一次。
     */
    if (!apply_exit_cb_registered)
    {
        before_shmem_exit(raft_apply_claim_release_on_exit, (Datum) 0);
        apply_exit_cb_registered = true;
    }
    if (!ctrl_xact_cb_registered)
    {
        RegisterXactCallback(ctrl_apply_xact_cb, NULL);
        RegisterSubXactCallback(ctrl_apply_subxact_cb, NULL);
        ctrl_xact_cb_registered = true;
    }

    /* Control apply effects must participate in a PostgreSQL transaction;
     * its shared cursor is published only by that transaction's COMMIT callback. */
    if (ctx->group_id == RAFT_CONTROL_GROUP &&
        (!IsTransactionState() || !ctrl_autocommit_apply))
        return;

    for (;;)
    {
        int64 idx;
        int64 batch_end;
        int64 batch_plsn;
        DtxApplyItem dtx_items[RAFT_LOG_CAPACITY];
        int   ndtx;
        bool  applied_ok;
        bool  deferred_control = false;
        bool  invalid_control = false;

        if (!raft_hardstate_healthy(ctx))
            break;
        SpinLockAcquire(&ctx->log->mutex);
        if (ctx->log->last_applied >= ctx->log->commit_index)
        {
            SpinLockRelease(&ctx->log->mutex);
            break;
        }
        if (ctx->log->apply_owner_pid != 0)
        {
            /* 另一个 backend 正在 apply 本组，交给它按序做完。
             * 刻意**不做** owner == MyProcPid 的例外：本函数不可重入，
             * 加了例外反而把不可重入悄悄改成可重入（上次因此回退）。 */
            SpinLockRelease(&ctx->log->mutex);
            break;
        }
        idx = ctx->log->last_applied + 1;
        if (!log_get_entry_locked(ctx, idx, &e))
        {
            uint64 epoch = ctx->log->mutation_epoch;
            bool got;

            /* An entry leaving the ring is not evidence that it was applied.
             * Read the actual descriptor outside the spinlock, and recheck
             * the cursor/claim before using it. A missing row remains a gap. */
            SpinLockRelease(&ctx->log->mutex);
            got = log_get_entry_sql(ctx, idx, &e);
            if (!got)
            {
                elog(WARNING, "pg_raft: group %lld cannot apply missing log index %lld",
                     (long long) ctx->group_id, (long long) idx);
                break;
            }
            SpinLockAcquire(&ctx->log->mutex);
            if (ctx->log->mutation_epoch != epoch ||
                ctx->log->last_applied + 1 != idx ||
                ctx->log->commit_index < idx || ctx->log->apply_owner_pid != 0)
            {
                SpinLockRelease(&ctx->log->mutex);
                continue;
            }
        }

        /* Data-group apply is batched and bypasses apply_one_entry_guarded. */
        if (ctx->group_id != RAFT_CONTROL_GROUP &&
            strcmp(e.op_type, RAFT_OP_CONFIG) == 0 &&
            !raft_membership_protocol_active(ctx->group_id))
        {
            SpinLockRelease(&ctx->log->mutex);
            elog(WARNING,
                 "pg_raft: group %lld apply paused at unsupported membership change %lld",
                 (long long) ctx->group_id, (long long) idx);
            break;
        }
        ctx->log->apply_owner_pid = MyProcPid;

        /*
         * ★ 数据组把 [idx, commit_index] 的连续段**合并成一次游标推进**。
         *
         * 数据条目的 apply = follower_set_applied_part_lsn 单调推进游标，
         * 逐条推与只推到最后一条**语义等价** —— 中间值没有任何读者。
         * 而逐条推的代价是每条一次 SPI(UPDATE + WAL)：实测 FPI 洪水下
         * apply 只有 ~13 条/秒，128 槽的环持续饱和，总有提案等满
         * propose_wait_ms 被丢弃(m 轮 6 次丢弃全部由此而来，每次丢弃 =
         * 副本永久分叉)。合并后一批一次 SPI，apply 成本除以批长。
         *
         * 只认环里**连续**存在的条目(log_get_entry_locked 失败即止)；
         * plsn 取批内最大值 —— 重复 propose 同一 plsn 时序上乱不了
         * (follower_set_applied 本就单调)。控制面不合并：它的 apply
         * 写的是各不相同的元数据表，逐条语义必须保留。
         * entry_partition_lsn 是纯字符串扫描(无 palloc/elog)，锁下可用；
         * 至多 CAPACITY 次，几十微秒。
         */
        batch_end  = idx;
        batch_plsn = 0;
        ndtx       = 0;
        if (ctx->group_id != RAFT_CONTROL_GROUP)
        {
            RaftLogEntry be;
            int64        p;
            int64        pl;

            /*
             * DTX DECISION/FORGET 逐条语义的保留：扫描时按日志序收集
             * (plsn, info)，随批传给 data_apply_advance 逐条落账。
             * entry_record_flags/info 与 entry_partition_lsn 同为纯字符串
             * 扫描（strstr/sscanf，无 palloc/elog），锁下可用。
             */
            if (strcmp(e.op_type, RAFT_OP_PARWAL) == 0)
            {
                batch_plsn = entry_partition_lsn(e.payload);
                if ((entry_record_flags(e.payload) & PARTWAL_FLAG_DTX) != 0)
                {
                    int inf = entry_record_info(e.payload);

                    if (inf == 2 || inf == 5 || inf == 6)
                    {
                        dtx_items[ndtx].plsn = batch_plsn;
                        dtx_items[ndtx].info = inf;
                        ndtx++;
                    }
                }
            }
            for (p = idx + 1; p <= ctx->log->commit_index; p++)
            {
                if (!log_get_entry_locked(ctx, p, &be))
                    break;
                if (strcmp(be.op_type, RAFT_OP_CONFIG) == 0 &&
                    !raft_membership_protocol_active(ctx->group_id))
                    break;
                if (strcmp(be.op_type, RAFT_OP_PARWAL) == 0)
                {
                    pl = entry_partition_lsn(be.payload);
                    if (pl > batch_plsn)
                        batch_plsn = pl;
                    if ((entry_record_flags(be.payload) & PARTWAL_FLAG_DTX) != 0)
                    {
                        int inf = entry_record_info(be.payload);

                        if ((inf == 2 || inf == 5 || inf == 6) && ndtx < RAFT_LOG_CAPACITY)
                        {
                            dtx_items[ndtx].plsn = pl;
                            dtx_items[ndtx].info = inf;
                            ndtx++;
                        }
                    }
                }
                batch_end = p;
            }
        }
        SpinLockRelease(&ctx->log->mutex);

        /*
         * **游标只在 apply 成功之后才推进**。原先是先推进再 apply，一旦
         * apply 抛错或进程在两者之间死掉，这条就被永久标记为已应用却从未
         * 生效；物理回放下这等于静默丢一条 redo。
         */
        /*
         * ★★ apply 认领必须在抛错路径上归还。控制面走 apply_one_entry_guarded
         * （子事务内接 ERROR，正常返回 bool），但数据面的 data_apply_advance
         * 走 SPI（follower_set_applied_part_lsn），任何一次 ERROR 都是
         * longjmp —— 后面的 SpinLockAcquire 根本不会执行。
         *
         * PG_CATCH 只接 ERROR；FATAL 由常驻 before_shmem_exit 回调归还
         * （raft_apply_claim_release_on_exit），kill -9 由 postmaster 的节点
         * 重置清零 —— 三条死亡路径各有各的归还机制。修此缺陷前实测：
         *     last_log=2767 commit=2767 applied=2640（差恰好 127）
         *     apply 最近一次失败原因：无
         * 即条目全都提交了、apply 也没报错，纯粹是没人能拿到认领。
         */
        PG_TRY();
        {
            if (ctx->group_id == RAFT_CONTROL_GROUP)
                applied_ok = apply_one_entry_guarded(ctx, &e);
            else if (batch_plsn > 0 || ndtx > 0)
                applied_ok = data_apply_advance(ctx, batch_plsn,
                                                dtx_items, ndtx);
            else
                applied_ok = true;      /* 批内没有带 plsn 的数据条目 */
        }
        PG_CATCH();
        {
            SpinLockAcquire(&ctx->log->mutex);
            if (ctx->log->apply_owner_pid == MyProcPid)
                ctx->log->apply_owner_pid = 0;
            SpinLockRelease(&ctx->log->mutex);
            PG_RE_THROW();
        }
        PG_END_TRY();

        SpinLockAcquire(&ctx->log->mutex);
        if (ctx->group_id == RAFT_CONTROL_GROUP && applied_ok)
        {
            if (ctx->log->apply_owner_pid != MyProcPid ||
                ctrl_xact_applied_from >= 0 || batch_end != ctx->log->last_applied + 1)
                invalid_control = true;
            else
            {
                ctrl_xact_applied_from = ctx->log->last_applied;
                ctrl_xact_applied_upto = batch_end;
                ctrl_xact_nest_level = GetCurrentTransactionNestLevel();
                deferred_control = true;
            }
        }
        else if (applied_ok && ctx->log->last_applied < batch_end)
            ctx->log->last_applied = batch_end;
        if (!deferred_control && ctx->log->apply_owner_pid == MyProcPid)
            ctx->log->apply_owner_pid = 0;
        SpinLockRelease(&ctx->log->mutex);

        if (invalid_control)
        {
            raft_hardstate_fail(ctx);
            break;
        }
        if (deferred_control)
            break;  /* owner and cursor are finalized by the xact callback */
        if (!applied_ok)
            break;      /* 下一轮 tick 重试同一条 */

        if (!persist_hard_state_unlocked(ctx))
            break;
    }

    control_maybe_compact(ctx);
}

/* Data apply and staged physical conflict must not overlap. The advisory
 * lock is session-reentrant when called from the AppendEntries transition;
 * PG_FINALLY releases it on cancellation or any SQL error. Control apply has
 * its own transaction/commit publication protocol. */
static void
group_apply_pending(RaftGroupCtx *ctx)
{
    LOCKTAG transition;

    if (ctx->group_id == RAFT_CONTROL_GROUP)
    {
        group_apply_pending_inner(ctx);
        return;
    }
    transition = raft_transition_lock(ctx);
    raft_transition_acquire(&transition);
    PG_TRY();
    {
        if (raft_admission_healthy(ctx))
            group_apply_pending_inner(ctx);
    }
    PG_FINALLY();
    {
        raft_transition_release(&transition);
    }
    PG_END_TRY();
}

/*
 * 控制面日志压缩（计划文档 §4 阶段 1 的第二个 ❌）。
 *
 * partdist.raft_log 此前只增不删：一轮回归就 240+ 行，重启时
 * restore_persistent_log_if_needed 还要全表读回。压缩把 last_applied 之前的
 * 行删掉，并把基点 (base_index, base_term) 记进 hardstate —— 删掉的那一段之后
 * 只能靠 InstallSnapshot 传输，这正是快照与压缩必须同期落地的原因。
 *
 * 只做控制面：它的状态机是 partdist 的两张元数据表，`partdist.raft_snapshot`
 * 在每次 apply 时已经把整张表存下来了，压缩点上的状态天然可得。数据组的状态机
 * 在 P3 之前就是 parwal 字节流本身，压缩它的正解是日志外部化（§11.5.2 #2），
 * 不是在这里删行。
 *
 * 触发点选在 apply 之后：此时一定在 SPI 可用的语境里（控制面 apply 本身就要
 * 写元数据表），且 last_applied 刚刚推进过。
 */
static void
control_maybe_compact(RaftGroupCtx *ctx)
{
    StringInfoData sql;
    bool           spi_owned;
    int64          applied;
    int64          base_idx;
    int64          keep_term = 0;

    /* The legacy SQL snapshot has no voter configuration or independent
     * journal event. Advancing the base would make recovered quorum history
     * unverifiable. Retain the full durable suffix until the RSN1 snapshot
     * protocol is wired to committed membership and tested. */
    return;

    if (ctx->group_id != RAFT_CONTROL_GROUP)
        return;
    if (pg_raft_compact_threshold <= 0)
        return;

    SpinLockAcquire(&ctx->log->mutex);
    applied = ctx->log->last_applied;
    base_idx = ctx->log->base_index;
    SpinLockRelease(&ctx->log->mutex);

    if (applied - base_idx < pg_raft_compact_threshold)
        return;

    /*
     * 基点那一条的 term 必须先拿到：压缩之后它就没了，而 prev 一致性检查与
     * 选举的日志新旧比较都还要用它。取不到就**不压缩**（宁可日志长一点）。
     */
    if (!log_term_at(ctx, applied, &keep_term) || keep_term <= 0)
        return;

    if (!raft_persist_spi_begin(&spi_owned))
        return;
    if (!raft_log_table_ready())
    {
        raft_persist_spi_end(spi_owned);
        return;
    }

    /*
     * 快照必须**先于**删行落库：反过来一旦中间崩溃，日志没了、快照也没有，
     * 落后成员就再也追不上了。raft_snapshot 是 upsert，重复执行无害。
     */
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "INSERT INTO partdist.raft_snapshot "
                     "(singleton, last_included_index, last_included_term, node_map, partition_map, updated_at) "
                     "SELECT 1, %lld, %lld, "
                     "COALESCE((SELECT jsonb_agg(to_jsonb(n) ORDER BY n.node_id) FROM partdist.node_map n), '[]'::jsonb), "
                     "COALESCE((SELECT jsonb_agg(to_jsonb(p) ORDER BY p.partition_id) FROM partdist.partition_map p), '[]'::jsonb), "
                     "now() "
                     "ON CONFLICT (singleton) DO UPDATE SET "
                     "last_included_index = EXCLUDED.last_included_index, "
                     "last_included_term = EXCLUDED.last_included_term, "
                     "node_map = EXCLUDED.node_map, "
                     "partition_map = EXCLUDED.partition_map, updated_at = now() "
                     "WHERE partdist.raft_snapshot.last_included_index <= EXCLUDED.last_included_index",
                     (long long) applied, (long long) keep_term);
    if (SPI_execute(sql.data, false, 0) < 0)
    {
        pfree(sql.data);
        raft_persist_spi_end(spi_owned);
        return;
    }
    resetStringInfo(&sql);

    appendStringInfo(&sql,
                     "DELETE FROM partdist.raft_log "
                     "WHERE group_id = 0 AND log_index <= %lld",
                     (long long) applied);
    (void) SPI_execute(sql.data, false, 0);
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    /*
     * ★ P7-N59（2026-10-04）：基点等**本事务提交**之后再推进（ctrl_apply_xact_cb）。
     * 原来这里立刻改共享内存并落 hardstate；而写快照、删日志行都在调用方事务里 ——
     * 那个事务后来回滚（N29 的场景），快照行与删行一起撤销，基点却已越过去：
     * 实测 leader 基点 6149、快照表停在 4001，落后成员既读不到日志（环外、已当作删掉）
     * 也装不上快照，master 与 :5435 的控制面永远停在 5129。
     */
    ctrl_pending_base_idx = applied;
    ctrl_pending_base_term = keep_term;

    elog(LOG, "pg_raft: 组 0 日志已压缩到 index=%lld term=%lld（%lld 条已由快照取代）",
         (long long) applied, (long long) keep_term,
         (long long) (applied - base_idx));
}

bool
pg_raft_consensus_apply_pending(void)
{
    RaftGroupCtx ctx;
    bool pending;

    if (!raft_control_ctx(&ctx))
        return false;
    /* client backend 路径：重启后先把文件/SQL 日志里的状态恢复进 shmem 再 apply */
    restore_hard_state_if_needed(&ctx);
    if (!restore_persistent_log_if_needed(&ctx) || !raft_hardstate_healthy(&ctx))
        return false;
    /* Apply and commit one real state-machine entry before spending this
     * statement's deadline on diagnostic repair. A prepared diagnostic row
     * must not repeatedly roll back an otherwise successful control apply.
     * The next maintenance pass repairs SQL after the apply gap is drained. */
    SpinLockAcquire(&ctx.log->mutex);
    pending = ctx.log->last_applied < ctx.log->commit_index;
    SpinLockRelease(&ctx.log->mutex);
    if (pending)
    {
        group_apply_pending(&ctx);
        return true;
    }
    /* Every admitted replica repairs the projection after catching up. */
    journal_projection_reconcile(&ctx);
    journal_projection_trim_suffix(&ctx);
    return true;
}

static void
init_leader_replication(RaftGroupCtx *ctx)
{
    int64 last;
    int   i;

    SpinLockAcquire(&ctx->log->mutex);
    last = ctx->log->last_log_index + 1;
    for (i = 0; i < RAFT_MAX_PEERS; i++)
    {
        ctx->log->peer_next_index[i] = last;
        ctx->log->peer_match_index[i] = 0;
    }
    ctx->log->repl_inited = true;
    SpinLockRelease(&ctx->log->mutex);
}

/* ---- peers ---- */

/*
 * 把 'id@host:port,...' 解析进 out[]；格式错、编号重复、超上限返回 false 并给出原因。
 * parse_peers 与 GUC 检查钩子共用（P7-N102）。
 */
static bool
raft_parse_peer_list(const char *src, RaftPeer *out, int *n_out, char *why, int why_len)
{
    char *buf;
    char *tok;
    char *saveptr = NULL;
    int   n = 0;
    bool  ok = true;

    *n_out = 0;
    if (src == NULL || src[0] == '\0')
        return true;

    buf = pstrdup(src);
    for (tok = strtok_r(buf, ",", &saveptr);
         tok != NULL;
         tok = strtok_r(NULL, ",", &saveptr))
    {
        int  id = 0;
        int  port = 0;
        char host[256];
        int  j;

        if (sscanf(tok, " %d@%255[^:]:%d", &id, host, &port) != 3 || id <= 0 || port <= 0)
        {
            snprintf(why, why_len, "条目 \"%s\" 不是 id@host:port", tok);
            ok = false;
            break;
        }
        if (n >= RAFT_MAX_PEERS)
        {
            snprintf(why, why_len, "节点数超过上限 %d", RAFT_MAX_PEERS);
            ok = false;
            break;
        }
        for (j = 0; j < n; j++)
            if (out[j].node_id == id)
                break;
        if (j < n)
        {
            snprintf(why, why_len, "节点号 %d 出现了两次", id);
            ok = false;
            break;
        }
        out[n].node_id = id;
        strlcpy(out[n].host, host, sizeof(out[n].host));
        out[n].port = port;
        n++;
    }
    pfree(buf);
    *n_out = ok ? n : 0;
    return ok;
}

/*
 * 新列表是不是旧列表"末尾追加"：前 n_old 个条目逐个相同（编号、地址、端口、顺序都不变）。
 * 复制游标、对端连接、退避窗口都按槽位下标存，已有节点换了位置就全乱了。
 */
static bool
raft_peers_append_only(const RaftPeer *old, int n_old, const RaftPeer *nw, int n_new,
                       char *why, int why_len)
{
    int i;

    if (n_new < n_old)
    {
        snprintf(why, why_len, "只允许在末尾追加节点，不能删除（原有 %d 个，新值 %d 个）", n_old, n_new);
        return false;
    }
    for (i = 0; i < n_old; i++)
        if (old[i].node_id != nw[i].node_id || old[i].port != nw[i].port ||
            strcmp(old[i].host, nw[i].host) != 0)
        {
            snprintf(why, why_len, "第 %d 项由 %d@%s:%d 变成了 %d@%s:%d；只允许在末尾追加节点",
                     i + 1, old[i].node_id, old[i].host, old[i].port,
                     nw[i].node_id, nw[i].host, nw[i].port);
            return false;
        }
    return true;
}

/*
 * ★ P7-N102：pg_raft.peers 改为 SIGHUP 级，只允许在末尾追加节点（加节点不再整簇重启）。
 *
 * 为什么只许追加：① 复制游标（peer_next_index / peer_match_index）、对端连接、退避窗口都按
 * peers[] 的槽位下标存，已有节点的位置一变就对不上。peers 只是地址簿；控制组初始投票集由
 * 持久 genesis manifest 确定，追加地址不改变多数派，也不能代替成员变更协议。
 * 一次加多个、删节点、改地址都拒绝（保留旧值，日志里说明原因）。
 */
bool
pg_raft_peers_check_hook(char **newval, void **extra, GucSource source)
{
    RaftPeer *nw;
    RaftPeer *old;
    int       n_new = 0;
    int       n_old = 0;
    char      why[256];
    bool      ok;

    (void) extra;
    (void) source;
    nw = palloc(sizeof(RaftPeer) * RAFT_MAX_PEERS);
    old = palloc(sizeof(RaftPeer) * RAFT_MAX_PEERS);
    why[0] = '\0';
    ok = raft_parse_peer_list(*newval, nw, &n_new, why, sizeof(why));
    if (ok && pg_raft_peers != NULL && pg_raft_peers[0] != '\0' &&
        strcmp(pg_raft_peers, *newval ? *newval : "") != 0)
    {
        if (raft_parse_peer_list(pg_raft_peers, old, &n_old, why, sizeof(why)))
        {
            ok = raft_peers_append_only(old, n_old, nw, n_new, why, sizeof(why));
            if (ok && n_new > n_old + 1)
            {
                snprintf(why, sizeof(why), "一次只能加一个节点（原有 %d 个，新值 %d 个）", n_old, n_new);
                ok = false;
            }
        }
        else
            ok = true;          /* 旧值本身就不合法（不该发生）：不拿它挡新值 */
    }
    pfree(nw);
    pfree(old);
    if (!ok)
        GUC_check_errdetail("pg_raft.peers: %s", why);
    return ok;
}

/* Load common node identity and the complete committed control identity
 * ledger before any voter/peer admission. SQL projection is not consulted.
 * Identity-changing operations remain fenced until their complete protocol
 * and epoch synchronization are implemented. */
static bool
refresh_control_node_identity(void)
{
    RniGenesis certificate;
    RniNodeLedger *candidate;
    RniNodeIdentity local, persisted_local;
    unsigned char local_cluster[16];
    RdlIdentity journal_identity;
    RaftGroupCtx ctx;
    uint32 voters[RAFT_MAX_PEERS];
    unsigned char encoded[RNI_CERT_MAX_BYTES];
    size_t encoded_len;
    uint64 commit, last, floor;
    int i, state, result, saved;
    bool bootstrap_id_changed = false;
    char hardstate[MAXPGPATH], journal[MAXPGPATH];
    struct stat st;

    control_local_identity_state = 0;
    memset(&control_local_identity, 0, sizeof(control_local_identity));
    if (RaftGroups == NULL || !raft_control_ctx(&ctx))
    {
        errno = EAGAIN;
        return false;
    }
    if (rni_genesis_read_file(DataDir, &certificate) < 0)
        return false;
    /* Never adopt a log-supplied incarnation solely because its node number
     * and PostgreSQL system identifier match. The local pre-join credential
     * survives restart independently, and is never reconstructed at boot. */
    if (rni_local_read_file(DataDir, local_cluster, &persisted_local) < 0)
        return false;
    if (memcmp(local_cluster, control_cluster_uuid, 16) ||
        persisted_local.node_id != (uint32) pg_raft_node_id ||
        persisted_local.system_identifier != GetSystemIdentifier())
    {
        errno = EILSEQ;
        return false;
    }

    for (i = 0; i < control_genesis_count; i++)
        voters[i] = (uint32) control_genesis[i];
    if (rni_genesis_check_bootstrap(&certificate, control_cluster_uuid,
                                    voters, (size_t) control_genesis_count) < 0 ||
        rni_genesis_encode(&certificate, encoded, sizeof(encoded), &encoded_len) < 0)
        return false;
    if (control_node_cert_len != 0 &&
        (control_node_cert_len != encoded_len || memcmp(control_node_cert, encoded, encoded_len)))
    {
        errno = EILSEQ;
        return false;
    }
    for (i = 0; i < (int) certificate.count; i++)
        if (certificate.voters[i].node_id == (uint32) pg_raft_node_id &&
            certificate.voters[i].system_identifier != GetSystemIdentifier())
            bootstrap_id_changed = true;
    /* A fresh PGDATA with a reused genesis voter ID may not create empty
     * group-zero history. A controlled rejoin must first supply independently
     * verified existing history/authorization; it cannot bootstrap as old. */
    if (bootstrap_id_changed)
    {
        hard_state_path(&ctx, hardstate, sizeof(hardstate));
        raft_journal_path(&ctx, journal, sizeof(journal));
        if (lstat(hardstate, &st) != 0 || !S_ISREG(st.st_mode) ||
            lstat(journal, &st) != 0 || !S_ISREG(st.st_mode))
        {
            elog(WARNING, "pg_raft: node ID %d belongs to a different PostgreSQL system identifier; existing control hardstate and journal are required for authorized rejoin",
                 pg_raft_node_id);
            errno = EILSEQ;
            return false;
        }
    }
    control_certificate_prechecked = true;
    PG_TRY();
    {
        restore_hard_state_if_needed(&ctx);
    }
    PG_FINALLY();
    {
        control_certificate_prechecked = false;
    }
    PG_END_TRY();
    if (!raft_hardstate_healthy(&ctx))
    {
        errno = EILSEQ;
        return false;
    }
    SpinLockAcquire(&ctx.log->mutex);
    floor = (uint64) ctx.log->commit_index;
    SpinLockRelease(&ctx.log->mutex);
    memset(&journal_identity, 0, sizeof(journal_identity));
    memcpy(journal_identity.cluster_uuid, control_cluster_uuid, 16);
    journal_identity.group = RAFT_CONTROL_GROUP;
    journal_identity.generation = 1;
    raft_journal_path(&ctx, journal, sizeof(journal));
    candidate = malloc(sizeof(*candidate));
    if (candidate == NULL)
        return false;
    LWLockAcquire(raft_journal_lock(&ctx), LW_EXCLUSIVE);
    result = rni_ledger_recover_all(journal, &journal_identity, &certificate,
                                    voters, (size_t) control_genesis_count,
                                    floor, candidate, &commit, &last);
    saved = errno;
    LWLockRelease(raft_journal_lock(&ctx));
    errno = saved;
    if (result < 0)
    {
        free(candidate);
        return false;
    }
    state = rni_ledger_lookup(candidate, (uint32) pg_raft_node_id, &local);
    if (state < 0 || (state != 0 &&
        (local.system_identifier != persisted_local.system_identifier ||
         memcmp(local.incarnation, persisted_local.incarnation, 16))))
    {
        free(candidate);
        elog(WARNING, "pg_raft: node ID %d does not match the PostgreSQL system identifier in the committed identity ledger",
             pg_raft_node_id);
        errno = EILSEQ;
        return false;
    }
    if (control_node_ledger == NULL)
        control_node_ledger = malloc(sizeof(*control_node_ledger));
    if (control_node_ledger == NULL)
    {
        free(candidate);
        return false;
    }
    *control_node_ledger = *candidate;
    free(candidate);
    control_node_genesis = certificate;
    memcpy(control_node_cert, encoded, encoded_len);
    control_node_cert_len = encoded_len;
    control_local_identity = persisted_local;
    control_local_identity_state = state;
    return true;
}

/* The persisted genesis is loaded outside spinlocks. Once observed in this
 * backend, a mismatch or I/O failure is sticky; use a restart and explicit
 * recovery rather than changing quorum mid-election. Dynamic configurations
 * are still fenced and must later replace this bootstrap-only path. */
static bool
refresh_control_genesis(void)
{
    unsigned char uuid[16];
    int voters[RCI_MAX_BOOTSTRAP_VOTERS], n=0, i;
    RliIdentity local_identity;

    control_rli_ready = false;
    control_certificate_prechecked = false;
    if (control_genesis_failed)
        return false;
    if (!pg_raft_cluster_bootstrap(uuid,voters,&n) || n<=0 || n>RAFT_MAX_PEERS)
        goto failed;
    if (control_genesis_loaded)
    {
        if (n!=control_genesis_count || memcmp(uuid,control_cluster_uuid,sizeof(uuid)))
            goto failed;
        for (i=0;i<n;i++) if(voters[i]!=control_genesis[i]) goto failed;
    }
    else
    {
        memcpy(control_cluster_uuid,uuid,sizeof(uuid));
        memcpy(control_genesis,voters,n*sizeof(voters[0]));
        control_genesis_count=n;
        control_genesis_loaded=true;
    }
    if (DataDir == NULL || pg_raft_node_id <= 0 || pg_raft_node_id >= PG_UINT16_MAX)
        goto failed;
    memset(&local_identity, 0, sizeof(local_identity));
    local_identity.system_identifier = GetSystemIdentifier();
    local_identity.node_id = (uint32) pg_raft_node_id;
    memcpy(local_identity.cluster_uuid, uuid, sizeof(local_identity.cluster_uuid));
    if (rli_validate_store(DataDir, &local_identity) != 0)
    {
        /* F_SETLK contention is temporary unavailability, not corruption.
         * Missing, invalid or unreadable local history remains sticky. */
        if (errno == EAGAIN)
            return false;
        elog(WARNING, "pg_raft: local incarnation store is untrusted; fencing control admission: %m");
        goto failed;
    }
    if (!refresh_control_node_identity())
    {
        control_certificate_prechecked = false;
        if (errno == EAGAIN || errno == ENOMEM)
            return false;
        elog(WARNING, "pg_raft: control node identity certificate or committed ledger is untrusted: %m");
        goto failed;
    }
    control_rli_ready = true;
    return true;
failed:
    control_genesis_failed=true;
    return false;
}

/* Called under the shared registry mutex. Validate into a stack candidate
 * before publishing, so conflict/capacity failures preserve every live slot.
 * A stale backend may omit newer entries; it still receives the full binding.
 * No I/O, allocation or error reporting is allowed while the mutex is held. */
static bool
raft_peer_book_merge(RaftPeer *book, int *count, const RaftPeer *incoming, int n)
{
    RaftPeer candidate[RAFT_MAX_PEERS];
    int size = *count, i, j;

    if (size < 0 || size > RAFT_MAX_PEERS || n < 0 || n > RAFT_MAX_PEERS)
        return false;
    memcpy(candidate, book, sizeof(RaftPeer) * size);
    for (i = 0; i < n; i++)
    {
        bool found = false;
        for (j = 0; j < size; j++)
        {
            if (candidate[j].node_id == incoming[i].node_id)
            {
                if (candidate[j].port != incoming[i].port ||
                    strcmp(candidate[j].host, incoming[i].host))
                    return false;
                found = true;
            }
            else if (candidate[j].port == incoming[i].port &&
                     !strcmp(candidate[j].host, incoming[i].host))
                return false;
        }
        if (!found)
        {
            if (size == RAFT_MAX_PEERS)
                return false;
            candidate[size++] = incoming[i];
        }
    }
    memcpy(book, candidate, sizeof(RaftPeer) * size);
    *count = size;
    return true;
}

static void
parse_peers(void)
{
    const char *src = (pg_raft_peers != NULL) ? pg_raft_peers : "";
    RaftPeer   *nw;
    int         n_new = 0;
    bool        valid;
    char        why[256];

    (void) refresh_control_genesis();
    nw = palloc(sizeof(RaftPeer) * RAFT_MAX_PEERS);
    valid = raft_parse_peer_list(src, nw, &n_new, why, sizeof(why));
    /* The immutable configured addresses seed discovery. New addresses come
     * only from committed, identity-bound control records; none grants votes.
     * Preserve existing process-local slots when requests commit in an order
     * different from STAGING, because in-flight ACKs refer to those slots. */
    if (valid && control_rli_ready && control_node_ledger != NULL)
    {
        uint32 j;
        for (j = 0; valid && j < control_node_ledger->node_count; j++)
        {
            const RniNodeLedgerEntry *node = &control_node_ledger->nodes[j];
            int k;
            bool found = false;
            if (!node->port)
                continue;
            for (k = 0; k < n_new; k++)
            {
                if (nw[k].node_id == (int) node->identity.node_id)
                {
                    found = true;
                    if (nw[k].port != (int) node->port || strcmp(nw[k].host, node->hostname))
                        valid = false;
                }
                else if (nw[k].port == (int) node->port && !strcmp(nw[k].host, node->hostname))
                    valid = false;
            }
            if (!found && valid)
            {
                if (n_new == RAFT_MAX_PEERS)
                    valid = false;
                else
                {
                    nw[n_new].node_id = (int) node->identity.node_id;
                    nw[n_new].port = (int) node->port;
                    strlcpy(nw[n_new].host, node->hostname, sizeof(nw[n_new].host));
                    n_new++;
                }
            }
        }
        if (!valid)
            strlcpy(why, "committed address conflicts with configured identity/endpoint or capacity", sizeof(why));
    }
    if (valid && RaftGroups != NULL)
    {
        SpinLockAcquire(&RaftGroups->mutex);
        valid = raft_peer_book_merge(RaftGroups->addresses, &RaftGroups->address_count,
                                     nw, n_new);
        if (valid)
        {
            n_new = RaftGroups->address_count;
            memcpy(nw, RaftGroups->addresses, sizeof(RaftPeer) * n_new);
        }
        SpinLockRelease(&RaftGroups->mutex);
        if (!valid)
            strlcpy(why, "address conflicts with a live shared peer slot or capacity", sizeof(why));
    }
    if (!valid)
    {
        /* Never use an ambiguous endpoint/slot as quorum evidence. */
        control_genesis_failed = true;
        control_rli_ready = false;
        if (!peers_parsed)
            n_peers = 0;
        elog(LOG, "pg_raft: 忽略新的 pg_raft.peers（%s），沿用原有 %d 个节点", why, n_peers);
    }
    else
    {
        if (peers_parsed && n_new > n_peers)
            elog(LOG, "pg_raft: peer address book appended %d nodes (%d -> %d); control voters unchanged",
                 n_new - n_peers, n_peers, n_new);
        memcpy(peers, nw, sizeof(RaftPeer) * n_new);
        n_peers = n_new;
    }
    pfree(nw);

    if (peers_parsed_src != NULL)
        pfree(peers_parsed_src);
    peers_parsed_src = MemoryContextStrdup(TopMemoryContext, src);
    peers_parsed = true;
}

/* Peer hello is bound to this PostgreSQL backend, never to shared memory or a
 * user transaction. Connections use shared superuser credentials today: this
 * rejects accidental cross-cluster/genesis misrouting and source-ID mixups,
 * but does not authenticate a malicious peer that can impersonate postgres. */
static bool raft_peer_verified = false;
static int raft_peer_sender = 0;
static int raft_peer_target = 0;
static Oid raft_peer_role = InvalidOid;
static unsigned char raft_peer_cluster_uuid[16];
static int raft_peer_genesis[RAFT_MAX_PEERS];
static int raft_peer_genesis_count = 0;
static RniNodeIdentity raft_peer_identity;
static unsigned char raft_peer_node_cert[RNI_CERT_MAX_BYTES];
static size_t raft_peer_node_cert_len = 0;

static bool
raft_peer_sender_is_configured(int sender)
{
    int i, matches=0;
    if(sender<=0 || sender>=PG_UINT16_MAX || sender==pg_raft_node_id)
        return false;
    parse_peers();
    for(i=0;i<n_peers;i++) if(peers[i].node_id==sender) matches++;
    return matches==1;
}

/* Called before a remotely supplied term, leader or group is inspected by
 * consensus. Re-read and compare the immutable local bootstrap certificate;
 * backend verification is invalidated if role, node ID or genesis changed. */
static bool
raft_peer_allowed(int claimed_sender)
{
    if(!raft_peer_verified || !superuser() || GetUserId()!=raft_peer_role ||
       claimed_sender!=raft_peer_sender || raft_peer_target!=pg_raft_node_id)
        goto reject;
    if (!refresh_control_genesis())
        return false;
    if (control_local_identity_state == RNI_RETIRED ||
        !raft_peer_sender_is_configured(claimed_sender) || !control_rli_ready ||
        control_node_ledger == NULL || control_node_cert_len != raft_peer_node_cert_len ||
        memcmp(control_node_cert, raft_peer_node_cert, control_node_cert_len) ||
        rni_ledger_state(control_node_ledger, &raft_peer_identity) != RNI_ACTIVE)
        goto reject;
    return true;
reject:
    raft_peer_verified=false;
    raft_peer_sender=0;
    raft_peer_node_cert_len=0;
    return false;
}

/* Administrative read of exact, independently persisted identities. The
 * absent state is expected for a newly prepared node. It may passively receive
 * a prefix from a verified active sender, but cannot vote or send consensus
 * RPCs. No SQL projection supplies identity. */
Datum
pg_raft_node_identity_status(PG_FUNCTION_ARGS)
{
    StringInfoData out;
    char cluster[37], incarnation[37];
    int i;
    const char *state;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("pg_raft: node identity status requires superuser")));
    if (!refresh_control_genesis())
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_raft: persisted node identity or control history is unavailable"),
                        errhint("Check node identity, common certificate, local history and control journal; do not regenerate missing history.")));
    state = control_local_identity_state == RNI_ACTIVE ? "active" :
            control_local_identity_state == RNI_STAGING ? "staging" :
            control_local_identity_state == RNI_RETIRED ? "retired" : "not_admitted";
    rci_format_uuid(control_cluster_uuid, cluster);
    rci_format_uuid(control_local_identity.incarnation, incarnation);
    initStringInfo(&out);
    appendStringInfo(&out, "{\"cluster_uuid\":\"%s\",\"node_id\":%u,"
                     "\"system_identifier\":\"%llu\",\"incarnation\":\"%s\","
                     "\"state\":\"%s\",\"genesis\":[", cluster,
                     control_local_identity.node_id,
                     (unsigned long long) control_local_identity.system_identifier,
                     incarnation, state);
    for (i = 0; i < (int) control_node_genesis.count; i++)
    {
        const RniNodeIdentity *node = &control_node_genesis.voters[i];
        rci_format_uuid(node->incarnation, incarnation);
        appendStringInfo(&out, "%s{\"node_id\":%u,\"system_identifier\":\"%llu\","
                         "\"incarnation\":\"%s\"}", i ? "," : "", node->node_id,
                         (unsigned long long) node->system_identifier, incarnation);
    }
    appendStringInfoString(&out, "]}");
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(out.data)));
}

Datum
pg_raft_peer_hello(PG_FUNCTION_ARGS)
{
    raft_peer_verified=false;
    raft_peer_sender=raft_peer_target=raft_peer_genesis_count=0;
    raft_peer_node_cert_len=0;
    raft_peer_role=InvalidOid;
    PG_RETURN_BOOL(false); /* legacy hello cannot prove a node incarnation */
}

Datum
pg_raft_peer_hello_v2(PG_FUNCTION_ARGS)
{
    int n_in=0, i, sender, target, state;
    ArrayType *input;
    bytea *uuid, *certificate, *incarnation;
    Datum *items;
    bool *nulls;
    char *sid_text, *end, local_incarnation[37], response[128];
    unsigned long long sid;
    RniNodeIdentity identity;

    /* Null or failed hello revokes any earlier grant on this backend. */
    raft_peer_verified=false;
    raft_peer_sender=raft_peer_target=raft_peer_genesis_count=0;
    raft_peer_node_cert_len=0;
    raft_peer_role=InvalidOid;
    if(!superuser() || PG_NARGS()!=7)
        PG_RETURN_NULL();
    for(i=0;i<7;i++) if(PG_ARGISNULL(i)) PG_RETURN_NULL();
    uuid=PG_GETARG_BYTEA_PP(0); input=PG_GETARG_ARRAYTYPE_P(1);
    sender=PG_GETARG_INT32(2); target=PG_GETARG_INT32(3);
    certificate=PG_GETARG_BYTEA_PP(4); sid_text=text_to_cstring(PG_GETARG_TEXT_PP(5));
    incarnation=PG_GETARG_BYTEA_PP(6);
    if(!*sid_text || (*sid_text=='0' && sid_text[1])) PG_RETURN_NULL();
    for(end=sid_text;*end;end++) if(*end<'0' || *end>'9') PG_RETURN_NULL();
    errno=0;sid=strtoull(sid_text,&end,10);
    if(errno || *end || !sid || target!=pg_raft_node_id ||
       VARSIZE_ANY_EXHDR(uuid)!=16 || VARSIZE_ANY_EXHDR(incarnation)!=16 ||
       ARR_NDIM(input)!=1 || ARR_LBOUND(input)[0]!=1 || ARR_ELEMTYPE(input)!=INT4OID ||
       !refresh_control_genesis() || control_local_identity_state==RNI_RETIRED ||
       !raft_peer_sender_is_configured(sender) || !control_rli_ready ||
       control_node_ledger==NULL || VARSIZE_ANY_EXHDR(certificate)!=control_node_cert_len ||
       memcmp(VARDATA_ANY(uuid),control_cluster_uuid,16) ||
       memcmp(VARDATA_ANY(certificate),control_node_cert,control_node_cert_len))
        PG_RETURN_NULL();
    deconstruct_array(input,INT4OID,4,true,TYPALIGN_INT,&items,&nulls,&n_in);
    if(n_in!=control_genesis_count) PG_RETURN_NULL();
    for(i=0;i<n_in;i++)
        if(nulls[i] || DatumGetInt32(items[i])!=control_genesis[i]) PG_RETURN_NULL();
    state=rni_ledger_lookup(control_node_ledger,(uint32)sender,&identity);
    if(state!=RNI_ACTIVE || identity.system_identifier!=(uint64)sid ||
       memcmp(identity.incarnation,VARDATA_ANY(incarnation),16))
        PG_RETURN_NULL();
    memcpy(raft_peer_cluster_uuid,control_cluster_uuid,16);
    memcpy(raft_peer_genesis,control_genesis,control_genesis_count*sizeof(control_genesis[0]));
    memcpy(raft_peer_node_cert,control_node_cert,control_node_cert_len);
    raft_peer_node_cert_len=control_node_cert_len;
    raft_peer_identity=identity;
    raft_peer_genesis_count=control_genesis_count;raft_peer_sender=sender;raft_peer_target=target;
    raft_peer_role=GetUserId();raft_peer_verified=true;
    rci_format_uuid(control_local_identity.incarnation,local_incarnation);
    snprintf(response,sizeof(response),"%d:%llu:%s",pg_raft_node_id,
             (unsigned long long)control_local_identity.system_identifier,local_incarnation);
    PG_RETURN_TEXT_P(cstring_to_text(response));
}

/*
 * 该 peer 槽位是否参与本组复制（非本节点，且属于本组成员集）。
 *
 * ★ T7.20：成员变更未提交期间，**旧成员集里的节点也要继续收**（Raft 论文
 *   §4.2.2 的建议）。被移除的那个节点如果收不到"把它移除"的那条 CONFIG，
 *   它会一直以为自己还在组里 —— 于是继续按本组的选举超时发起竞选，反复打扰
 *   一个它已经不属于的组。让它收到那条记录，它自己就退出了。
 *   注意这**不影响多数派计算** —— 多数派只看当前成员集（group_cluster_size），
 *   这里放宽的只是"发给谁"。
 */
static bool
peer_in_group(RaftGroupCtx *ctx, int slot)
{
    int i;

    if (peers[slot].node_id == pg_raft_node_id)
        return false;
    if (group_has_member(ctx, peers[slot].node_id))
        return true;

    if (ctx->g->pending_cfg_index > 0)
        for (i = 0; i < ctx->g->n_committed_members; i++)
            if (ctx->g->committed_members[i] == peers[slot].node_id)
                return true;
    return false;
}

static bool
membership_config_has_replica(const RaftMembershipConfig *config, uint32 node)
{
    int i;

    if (raft_membership_config_validate(config) < 0)
        return false;
    if (raft_membership_is_voter(config, node) == 1)
        return true;
    for (i = 0; i < config->learner_count; i++)
        if (config->learners[i] == node)
            return true;
    return false;
}

/* Replication destinations include learners, which do not enter vote/ACK
 * quorums. During a pending transition also reach prior committed members so
 * they can receive the removal/final record. After final commit, local replica
 * retirement still needs a separate durable protocol. Call without log mutex. */
static bool
peer_replication_target(RaftGroupCtx *ctx, int slot)
{
    RaftMembershipMachine machine;
    bool known, target;
    uint32 node = (uint32) peers[slot].node_id;

    if (peers[slot].node_id == pg_raft_node_id)
        return false;
    if (ctx->group_id == RAFT_CONTROL_GROUP)
    {
        RniNodeIdentity identity;
        int state = control_node_ledger == NULL ? 0 :
                    rni_ledger_lookup(control_node_ledger, node, &identity);
        return state == RNI_STAGING || state == RNI_ACTIVE;
        /* Identity alone allows delivery, never a vote. Keep former voters
         * receiving FINAL and subsequent control state until retirement. */
    }
    if (!raft_membership_protocol_active(ctx->group_id))
        return peer_in_group(ctx, slot);
    SpinLockAcquire(&ctx->log->mutex);
    known = group_membership_machine_locked(ctx, &machine);
    SpinLockRelease(&ctx->log->mutex);
    target = known &&
             (membership_config_has_replica(&machine.effective, node) ||
              membership_config_has_replica(&machine.committed, node));
    return target;
}

static void
reset_election_deadline_locked(RaftGroupCtx *ctx)
{
    long base = pg_raft_election_timeout_ms;
    long lo = base;          /* 缺省窗口 [base, 2*base) */
    long span = base;
    long jitter;

    /*
     * 控制面 leader 优先落在协调节点(master)：给它一个与其他节点完全不相交的
     * 更短选举窗口 [2b/3, b)，其他节点仍是 [b, 2b)——协调节点在世时总是先超时、
     * 先集齐多数派；它宕机时其他节点照常接管。这是偏好不是保证：worker 接任后
     * 心跳会不断刷新协调节点的 deadline，领导权不会自动抢回，直到下一次改选。
     * 下限 2b/3（缺省 1000ms）仍是心跳间隔(400ms)的 2.5 倍，不会误触发选举。
     */
    if (ctx->group_id == RAFT_CONTROL_GROUP &&
        pg_raft_coordinator_node_id > 0 &&
        pg_raft_node_id == pg_raft_coordinator_node_id)
    {
        lo = (base * 2) / 3;
        span = base - lo;
    }
    jitter = (span > 0) ? (random() % span) : 0;

    ctx->cons->election_deadline =
        GetCurrentTimestamp() + (lo + jitter) * 1000L;
}

/* ---- libpq RPC ---- */

static bool
parse_resp2(const char *val, int64 *term, int *flag)
{
    return (val != NULL &&
            sscanf(val, "%ld %d", (long *) term, flag) == 2);
}

/*
 * 对端不可达时的退避窗口（每进程）。
 *
 * 组化后一次 tick 要为 N 个组各发一轮 RPC；若某对端宕机，每个组都要各自吃一次
 * connect_timeout（~1s），组一多就会把 tick 拖垮，导致控制面心跳发不出去、
 * 引发无谓改选（§11.6「选举风暴」）。这里按**对端**而非按组记录失败：一个组
 * 撞到不可达对端后，同一退避窗口内其余组直接跳过该对端。
 */
static TimestampTz peer_backoff_until[RAFT_MAX_PEERS];

/*
 * ★ P7-N114：批量复制里"凑够多数派后还没回执"的成员（每进程），到这个时刻之前
 * 提交后的尽力推送（flush_replication）跳过它 —— 否则提交方又陪它等一整个 RPC 超时，
 * 先提交白做了。只管这一处：心跳、选举、下一批复制照常发给它。
 */
static TimestampTz peer_straggle_until[RAFT_MAX_PEERS];

static int
peer_slot_of(RaftPeer *p)
{
    return (int) (p - peers);
}

static bool
peer_in_backoff(RaftPeer *p)
{
    int slot = peer_slot_of(p);

    if (slot < 0 || slot >= RAFT_MAX_PEERS)
        return false;
    return (peer_backoff_until[slot] != 0 &&
            GetCurrentTimestamp() < peer_backoff_until[slot]);
}

static void
peer_mark_result(RaftPeer *p, bool reachable)
{
    int slot = peer_slot_of(p);

    if (slot < 0 || slot >= RAFT_MAX_PEERS)
        return;

    if (reachable)
        peer_backoff_until[slot] = 0;
    else
        peer_backoff_until[slot] =
            GetCurrentTimestamp() + (int64) pg_raft_heartbeat_ms * 1000L;
}

/*
 * 按对端缓存的 libpq 连接（每进程）。
 *
 * 组化前每 tick 只有一组、每对端一次 PQconnectdb 尚可忍受；N 个组之后，每轮
 * tick 的建连次数是 组数 × 对端数，握手开销会把 tick 周期撑爆，进而拖慢控制面
 * 心跳、让依赖时序的回归偶发失败。这里把连接按对端复用（§11.6 #2「心跳按对端
 * 合并」的第一步：合并的是连接，报文仍按组发），连接坏掉时丢弃重建。
 */
static PGconn *peer_conn[RAFT_MAX_PEERS];
static RniNodeIdentity peer_conn_identity[RAFT_MAX_PEERS];
static PGresult *pq_exec_params_bounded(PGconn *conn, const char *sql, int nparams,
                                        const char *const *values);

static void
peer_conn_reset(int slot)
{
    if (slot < 0 || slot >= RAFT_MAX_PEERS)
        return;
    if (peer_conn[slot] != NULL)
    {
        PQfinish(peer_conn[slot]);
        peer_conn[slot] = NULL;
    }
    memset(&peer_conn_identity[slot], 0, sizeof(peer_conn_identity[slot]));
}

static bool
control_identity_equal(const RniNodeIdentity *a, const RniNodeIdentity *b)
{
    return a->node_id == b->node_id && a->system_identifier == b->system_identifier &&
           memcmp(a->incarnation, b->incarnation, 16) == 0;
}

static bool
control_identity_replication_target(int node, RniNodeIdentity *identity)
{
    int state;
    if (control_node_ledger == NULL || node <= 0 || node >= PG_UINT16_MAX)
        return false;
    state = rni_ledger_lookup(control_node_ledger, (uint32) node, identity);
    return state == RNI_ACTIVE || state == RNI_STAGING;
}

static PGconn *
peer_conn_get(RaftPeer *p)
{
    int   slot = peer_slot_of(p);
    char  conninfo[512];
    char  cluster_hex[33], sender[16], target[16], sid[32], incarnation_hex[33];
    char  certificate_hex[2 * RNI_CERT_MAX_BYTES + 1], expected[128], target_incarnation[37];
    unsigned char cluster[16];
    int   voters[RCI_MAX_BOOTSTRAP_VOTERS], n=0, i;
    StringInfoData genesis;
    const char *values[7];
    PGresult *res;
    bool  verified;
    RniNodeIdentity expected_target, refreshed_target;

    if (slot < 0 || slot >= RAFT_MAX_PEERS)
        return NULL;

    /* The local immutable identity must still be valid even when the
     * remote session was authenticated before it changed or disappeared. */
    if (!refresh_control_genesis() || control_local_identity_state != RNI_ACTIVE ||
        control_node_ledger == NULL ||
        !control_identity_replication_target(p->node_id, &expected_target))
    {
        peer_conn_reset(slot);
        return NULL;
    }

    if (peer_conn[slot] != NULL)
    {
        if (PQstatus(peer_conn[slot]) == CONNECTION_OK &&
            control_identity_equal(&peer_conn_identity[slot], &expected_target))
            return peer_conn[slot];
        peer_conn_reset(slot);
    }

    snprintf(conninfo, sizeof(conninfo),
             "host=%s port=%d dbname=postgres user=postgres "
             "connect_timeout=1 application_name=pg_raft_rpc "
             "options='-c synchronous_commit=on'",
             p->host, p->port);

    peer_conn[slot] = PQconnectdb(conninfo);
    if (PQstatus(peer_conn[slot]) != CONNECTION_OK)
    {
        peer_conn_reset(slot);
        return NULL;
    }
    /* Bind a newly established connection to the complete cluster genesis.
     * An old endpoint without hello support is rejected, not silently trusted.
     * Identity and peer-number comparisons are not cryptographic peer auth. */
    n=control_genesis_count;
    memcpy(cluster,control_cluster_uuid,sizeof(cluster));
    memcpy(voters,control_genesis,n*sizeof(voters[0]));
    (void) hex_encode((const char *)cluster, sizeof(cluster), cluster_hex);
    cluster_hex[32]='\0';
    (void) hex_encode((const char *)control_node_cert, control_node_cert_len, certificate_hex);
    certificate_hex[control_node_cert_len * 2]='\0';
    (void) hex_encode((const char *)control_local_identity.incarnation, 16, incarnation_hex);
    incarnation_hex[32]='\0';
    initStringInfo(&genesis);
    appendStringInfoChar(&genesis,'{');
    for(i=0;i<n;i++) appendStringInfo(&genesis,"%s%d",i ? "," : "",voters[i]);
    appendStringInfoChar(&genesis,'}');
    snprintf(sender,sizeof(sender),"%d",pg_raft_node_id);
    snprintf(target,sizeof(target),"%d",p->node_id);
    snprintf(sid,sizeof(sid),"%llu",(unsigned long long)control_local_identity.system_identifier);
    rci_format_uuid(expected_target.incarnation,target_incarnation);
    snprintf(expected,sizeof(expected),"%u:%llu:%s",expected_target.node_id,
             (unsigned long long)expected_target.system_identifier,target_incarnation);
    values[0]=cluster_hex; values[1]=genesis.data; values[2]=sender; values[3]=target;
    values[4]=certificate_hex;values[5]=sid;values[6]=incarnation_hex;
    res=pq_exec_params_bounded(peer_conn[slot],
         "SELECT partdist.pg_raft_peer_hello_v2(decode($1,'hex'),$2::integer[],$3::integer,$4::integer,"
         "decode($5,'hex'),$6::text,decode($7,'hex'))",
         7,values);
    pfree(genesis.data);
    verified=res!=NULL && PQresultStatus(res)==PGRES_TUPLES_OK && PQntuples(res)==1 &&
             !PQgetisnull(res,0,0) && strcmp(PQgetvalue(res,0,0),expected)==0;
    if(res) PQclear(res);
    if (verified)
        verified = refresh_control_genesis() && control_local_identity_state == RNI_ACTIVE &&
                   control_identity_replication_target(p->node_id, &refreshed_target) &&
                   control_identity_equal(&expected_target, &refreshed_target);
    if(!verified)
    {
        peer_conn_reset(slot);
        return NULL;
    }
    peer_conn_identity[slot] = expected_target;
    return peer_conn[slot];
}

/*
 * R-P4-7（2026-08-14 解冻批次 #2）：有界 RPC 执行。
 *
 * PQexec 对"活着但不应答"的对端（半死、恢复中假接受、网络黑洞）可阻塞
 * 到分钟级；持有复制认领位的 backend 卡在这里，整组 prepare/决议随之窒息
 * （崩溃矩阵行 1 实测：两笔"等待复制认领位超过 60000 ms"）。异步发送 +
 * 100ms 粒度轮询截止：超时返回 NULL，调用方按 RPC 失败处置并**重置缓存
 * 连接**（连接上还挂着在途查询，绝不可复用）。CHECK_FOR_INTERRUPTS 保持
 * 可打断——从 ERROR 出去时调用链的 PG_FINALLY 会归还认领位。
 */
#define RAFT_RPC_EXEC_TIMEOUT_MS 5000

static bool
pq_wait_ready_bounded(PGconn *conn, TimestampTz start, int timeout_ms)
{
    while (PQisBusy(conn))
    {
        int         sock = PQsocket(conn);
        fd_set      rf;
        struct timeval tv;

        if (sock < 0)
            return false;
        /*
         * ★ P7-N114：判超时之前先把 socket 里已经到了的读进来。几个对端共用一个起点、
         * 按顺序逐个等时，前面那个慢的会把时限耗光；轮到后面这个，它的回执其实早到了，
         * 只是还躺在 socket 里没读 —— 原来不读就判超时，按"没确认"处理
         * （lab 实测：worker1 盘忙收一批要 7 s，worker3 的确认也被丢掉，整组凑不够多数派）。
         */
        if (!PQconsumeInput(conn))
            return false;
        if (!PQisBusy(conn))
            break;
        if (TimestampDifferenceExceeds(start, GetCurrentTimestamp(), timeout_ms))
            return false;
        FD_ZERO(&rf);
        FD_SET(sock, &rf);
        tv.tv_sec = 0;
        tv.tv_usec = 100 * 1000;
        (void) select(sock + 1, &rf, NULL, NULL, &tv);
        CHECK_FOR_INTERRUPTS();
        if (!PQconsumeInput(conn))
            return false;
    }
    return true;
}

static PGresult *
pq_result_bounded(PGconn *conn, TimestampTz start, int timeout_ms)
{
    PGresult   *first;
    PGresult   *r;
    ExecStatusType status;

    if (!pq_wait_ready_bounded(conn, start, timeout_ms))
        return NULL;
    first = PQgetResult(conn);
    if (first == NULL)
        return NULL;

    /* Every caller sends exactly one SELECT on a private autocommit RPC
     * connection. COPY and pipeline states require a different protocol;
     * trying to drain them as ordinary query results can hang or leave the
     * connection unusable. Preserve a single ordinary error for diagnostics. */
    status = PQresultStatus(first);
    if (status != PGRES_TUPLES_OK && status != PGRES_FATAL_ERROR)
    {
        PQclear(first);
        return NULL;
    }

    /* Wait for ReadyForQuery, not just the first successful SELECT result.
     * Another result can contain a later failure (including at commit); it is
     * never safe to return the first result as a successful Raft RPC. NULL
     * tells every caller to discard this connection. */
    if (!pq_wait_ready_bounded(conn, start, timeout_ms))
    {
        PQclear(first);
        return NULL;
    }
    r = PQgetResult(conn);
    if (r != NULL)
    {
        PQclear(r);
        PQclear(first);
        return NULL;
    }
    if (PQstatus(conn) != CONNECTION_OK ||
        PQtransactionStatus(conn) != PQTRANS_IDLE)
    {
        PQclear(first);
        return NULL;
    }
    return first;
}

static PGresult *
pq_exec_bounded(PGconn *conn, const char *sql)
{
    if (!PQsendQuery(conn, sql))
        return NULL;
    return pq_result_bounded(conn, GetCurrentTimestamp(),
                             RAFT_RPC_EXEC_TIMEOUT_MS);
}

static PGresult *
pq_exec_params_bounded(PGconn *conn, const char *sql, int nparams,
                       const char *const *values)
{
    if (!PQsendQueryParams(conn, sql, nparams, NULL, values, NULL, NULL, 0))
        return NULL;
    return pq_result_bounded(conn, GetCurrentTimestamp(),
                             RAFT_RPC_EXEC_TIMEOUT_MS);
}

static bool
send_sql_rpc(RaftPeer *p, const char *sql, bool honor_backoff,
             int64 *resp_term, int *resp_flag)
{
    PGconn     *conn;
    PGresult   *res;
    bool        ok = false;

    /*
     * 退避只对心跳/复制生效。选举必须逐个真问一遍：候选人少收一票就可能选不出
     * leader，把无谓的等待放大成控制面的长时间无主。
     */
    if (honor_backoff && peer_in_backoff(p))
        return false;

    conn = peer_conn_get(p);
    if (conn == NULL)
    {
        peer_mark_result(p, false);
        return false;
    }

    res = pq_exec_bounded(conn, sql);
    if (res == NULL)
    {
        /* 超时/坏连接：在途查询挂在连接上，必须弃用重连 */
        peer_conn_reset(peer_slot_of(p));
        peer_mark_result(p, false);
        return false;
    }
    if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1)
        ok = parse_resp2(PQgetvalue(res, 0, 0), resp_term, resp_flag);
    else if (PQstatus(conn) != CONNECTION_OK)
    {
        /* 对端重启/断链：丢弃缓存连接，下次重连 */
        PQclear(res);
        peer_conn_reset(peer_slot_of(p));
        peer_mark_result(p, false);
        return false;
    }

    PQclear(res);
    peer_mark_result(p, true);
    return ok;
}

/*
 * 追平提示：直接问对端「你这一组的 last_log_index 是多少」。
 *
 * 为什么需要：本实现的 AppendEntries 响应里没有 conflict hint，`next_index` 只能
 * 一次退一格。而新当选的 leader 会把所有 peer 的 next_index 初始化成 last+1，
 * 于是一个落后 N 条的成员要先花 N 个 RPC 才探回到它真正持有的位置 —— 落后几百条
 * 时，一次追平还没探完就可能被下一次选举打断，重来一遍，看起来像永远追不上。
 *
 * 只用于后台追平通道，且**只作起点提示**：AE 的 prev 一致性检查照旧，对端若在
 * 该位置上持有不同的条目仍会拒绝，leader 继续按老办法逐格回退。因此这里读到
 * 陈旧或错误的值都不影响正确性，只影响快慢。
 */
static int64
peer_last_log_index(RaftGroupCtx *ctx, RaftPeer *p)
{
    PGconn   *conn;
    PGresult *res;
    char      sql[192];
    int64     val = -1;

    if (peer_in_backoff(p))
        return -1;

    conn = peer_conn_get(p);
    if (conn == NULL)
    {
        peer_mark_result(p, false);
        return -1;
    }

    snprintf(sql, sizeof(sql),
             "SELECT last_log_index FROM partdist.pg_raft_group_status() "
             "WHERE group_id = %lld",
             (long long) ctx->group_id);

    res = pq_exec_bounded(conn, sql);
    if (res == NULL)
    {
        peer_conn_reset(peer_slot_of(p));
        peer_mark_result(p, false);
        return -1;
    }
    if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1 &&
        !PQgetisnull(res, 0, 0))
        val = strtoll(PQgetvalue(res, 0, 0), NULL, 10);
    else if (PQstatus(conn) != CONNECTION_OK)
    {
        PQclear(res);
        peer_conn_reset(peer_slot_of(p));
        peer_mark_result(p, false);
        return -1;
    }
    PQclear(res);
    peer_mark_result(p, true);
    return val;
}

/*
 * InstallSnapshot 的发送侧（计划文档 §4 阶段 1 / §12.4 #7）。
 *
 * 只服务**控制面（组 0）**：它的状态机就是 partdist.node_map + partition_map，
 * 有紧凑表示，日志压缩掉的那一段只能靠它传输。数据组的状态机在 P3（物理回放）
 * 之前就是 parwal 字节流本身，"快照内容"与"日志内容"是同一份东西，装快照等于
 * 重放日志 —— 那样的快照只会是个假机制，所以这里不做。
 *
 * 载荷从 partdist.raft_snapshot 读（apply 时一直在写），因此**必须有 SPI**；
 * 调用方保证在 client backend 语境里（追平通道 / propose 路径）。
 * 用 PQexecParams 传参而不是拼串：node_map/partition_map 是任意长 JSON。
 */
static bool
send_install_snapshot(RaftGroupCtx *ctx, RaftPeer *p, int64 term, int64 base_idx, bool fresh)
{
    StringInfoData sql;
    PGconn        *conn;
    PGresult      *res;
    bool           spi_owned;
    bool           isnull;
    char          *snap_idx = NULL;
    char          *snap_term = NULL;
    char          *node_map = NULL;
    char          *partition_map = NULL;
    char           s_term[32];
    char           s_leader[16];
    const char    *params[6];
    int64          rt = 0;
    int            ok_flag = 0;
    bool           sent = false;
    MemoryContext  oldctx;

    if (ctx->group_id != RAFT_CONTROL_GROUP)
        return false;
    if (peer_in_backoff(p))
        return false;
    if (!raft_persist_spi_begin(&spi_owned))
        return false;

    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT last_included_index::text, last_included_term::text, "
                     "       node_map::text, partition_map::text "
                     "  FROM partdist.raft_snapshot WHERE singleton = 1 "
                     "   AND last_included_index >= %lld",
                     (long long) (fresh ? PG_INT64_MAX : base_idx));   /* fresh：跳过旧快照，下面现做 */
    if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
    {
        HeapTuple tup = SPI_tuptable->vals[0];
        TupleDesc desc = SPI_tuptable->tupdesc;

        oldctx = MemoryContextSwitchTo(TopTransactionContext);
        snap_idx = TextDatumGetCString(SPI_getbinval(tup, desc, 1, &isnull));
        snap_term = TextDatumGetCString(SPI_getbinval(tup, desc, 2, &isnull));
        node_map = TextDatumGetCString(SPI_getbinval(tup, desc, 3, &isnull));
        partition_map = TextDatumGetCString(SPI_getbinval(tup, desc, 4, &isnull));
        MemoryContextSwitchTo(oldctx);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    if (snap_idx == NULL || node_map == NULL || partition_map == NULL)
    {
        /*
         * P7-N59 兜底：快照表落后于基点（压缩时的事务回滚过）。用本节点当前的控制面状态
         * （已 apply 到 last_applied 的 node_map / partition_map）现做一份快照再发 ——
         * 控制面快照本来就只是这两张表在某个已 apply 位点上的样子。
         */
        int64 applied;
        int64 aterm = 0;

        SpinLockAcquire(&ctx->log->mutex);
        applied = ctx->log->last_applied;
        SpinLockRelease(&ctx->log->mutex);
        if (applied >= base_idx && log_term_at(ctx, applied, &aterm) && aterm > 0 &&
            raft_persist_spi_begin(&spi_owned))
        {
            initStringInfo(&sql);
            appendStringInfo(&sql,
                             "INSERT INTO partdist.raft_snapshot "
                             "(singleton, last_included_index, last_included_term, node_map, partition_map, updated_at) "
                             "SELECT 1, %lld, %lld, "
                             "COALESCE((SELECT jsonb_agg(to_jsonb(n) ORDER BY n.node_id) FROM partdist.node_map n), '[]'::jsonb), "
                             "COALESCE((SELECT jsonb_agg(to_jsonb(p) ORDER BY p.partition_id) FROM partdist.partition_map p), '[]'::jsonb), "
                             "now() "
                             "ON CONFLICT (singleton) DO UPDATE SET "
                             "last_included_index = EXCLUDED.last_included_index, "
                             "last_included_term = EXCLUDED.last_included_term, "
                             "node_map = EXCLUDED.node_map, "
                             "partition_map = EXCLUDED.partition_map, updated_at = now() "
                             "RETURNING last_included_index::text, last_included_term::text, node_map::text, partition_map::text",
                             (long long) applied, (long long) aterm);
            if (SPI_execute(sql.data, false, 0) == SPI_OK_INSERT_RETURNING && SPI_processed > 0)
            {
                HeapTuple tup = SPI_tuptable->vals[0];
                TupleDesc desc = SPI_tuptable->tupdesc;

                oldctx = MemoryContextSwitchTo(TopTransactionContext);
                snap_idx = TextDatumGetCString(SPI_getbinval(tup, desc, 1, &isnull));
                snap_term = TextDatumGetCString(SPI_getbinval(tup, desc, 2, &isnull));
                node_map = TextDatumGetCString(SPI_getbinval(tup, desc, 3, &isnull));
                partition_map = TextDatumGetCString(SPI_getbinval(tup, desc, 4, &isnull));
                MemoryContextSwitchTo(oldctx);
                elog(LOG, "pg_raft: 组 0 快照表落后于基点 %lld，按当前已 apply 位点 %lld 现做一份快照发给落后成员",
                     (long long) base_idx, (long long) applied);
            }
            pfree(sql.data);
            raft_persist_spi_end(spi_owned);
        }
    }
    if (snap_idx == NULL || node_map == NULL || partition_map == NULL)
    {
        elog(WARNING,
             "pg_raft: 组 0 已压缩到 %lld，但快照表里没有可用载荷，无法为落后成员装快照",
             (long long) base_idx);
        return false;
    }

    conn = peer_conn_get(p);
    if (conn == NULL)
    {
        peer_mark_result(p, false);
        return false;
    }

    snprintf(s_term, sizeof(s_term), "%lld", (long long) term);
    snprintf(s_leader, sizeof(s_leader), "%d", pg_raft_node_id);
    params[0] = s_term;
    params[1] = s_leader;
    params[2] = snap_idx;
    params[3] = snap_term;
    params[4] = node_map;
    params[5] = partition_map;

    res = pq_exec_params_bounded(conn,
                       "SELECT partdist.pg_raft_install_snapshot("
                       "$1::bigint, $2::int, $3::bigint, $4::bigint, $5::text, $6::text)",
                       6, params);
    if (res == NULL)
    {
        peer_conn_reset(peer_slot_of(p));
        peer_mark_result(p, false);
        return false;
    }
    if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1)
        sent = parse_resp2(PQgetvalue(res, 0, 0), &rt, &ok_flag);
    else if (PQstatus(conn) != CONNECTION_OK)
    {
        PQclear(res);
        peer_conn_reset(peer_slot_of(p));
        peer_mark_result(p, false);
        return false;
    }
    else
        elog(WARNING, "pg_raft: InstallSnapshot 到 node %d 失败: %s",
             p->node_id, PQerrorMessage(conn));
    PQclear(res);
    peer_mark_result(p, true);

    if (!sent)
        return false;

    if (rt > term)
    {
        step_down_if_higher(ctx, rt);
        return true;            /* 已降级，本轮到此为止 */
    }

    if (ok_flag && rt == term)
    {
        int   slot = peer_slot_of(p);
        int64 installed;

        /*
         * 游标要按**快照行里的 index** 记，不能按调用方传进来的 base_idx。
         * 取载荷的 WHERE 是 `last_included_index >= base_idx`：两者之间又压缩了
         * 一轮的话，对端装到的是更新的那个点。此时若按 base_idx 记 match/next，
         * leader 下一轮会去补 base_idx+1 —— 那条在对端已随压缩删掉，prev 检查
         * 取不到 term 只能拒绝，白白退一轮 nextIndex 才重新触发快照。
         */
        installed = strtoll(snap_idx, NULL, 10);
        if (installed < base_idx)
            installed = base_idx;

        if (!raft_record_peer_match(ctx, slot, term, installed, true))
            return false;
        elog(LOG, "pg_raft: 已向 node %d 安装组 0 快照（last_included_index=%lld）",
             p->node_id, (long long) installed);
        return true;
    }
    return false;
}

static bool
send_rpc_msg(RaftPeer *p, const char *msg, int64 *resp_term, int *resp_flag)
{
    char sql[256];

    snprintf(sql, sizeof(sql), "SELECT partdist.pg_raft_rpc('%s')", msg);
    return send_sql_rpc(p, sql, false, resp_term, resp_flag);
}

static bool
send_append_entries_rpc(RaftGroupCtx *ctx, RaftPeer *p, int64 term, int leader_id,
                        int64 prev_idx, int64 prev_term, int64 leader_commit,
                        int64 entry_idx, int64 entry_term,
                        const char *entry_op, const char *entry_payload,
                        const char *entry_data_hex,
                        int64 *resp_term, int *resp_flag)
{
    StringInfoData sql;
    bool           ok;

    initStringInfo(&sql);
    if (entry_idx > 0 && entry_op != NULL && entry_payload != NULL)
    {
        appendStringInfo(&sql,
                         "SELECT partdist.pg_raft_append_entries("
                         "%lld::bigint, %d, %lld::bigint, %lld::bigint, %lld::bigint, "
                         "%lld::bigint, %lld::bigint, %s, %s, %lld::bigint, ",
                         (long long) term, leader_id,
                         (long long) prev_idx, (long long) prev_term,
                         (long long) leader_commit,
                         (long long) entry_idx, (long long) entry_term,
                         quote_literal_cstr(entry_op),
                         quote_literal_cstr(entry_payload),
                         (long long) ctx->group_id);
        if (entry_data_hex != NULL)
            appendStringInfo(&sql, "decode(%s, 'hex'))",
                             quote_literal_cstr(entry_data_hex));
        else
            appendStringInfoString(&sql, "NULL)");
    }
    else
    {
        appendStringInfo(&sql,
                         "SELECT partdist.pg_raft_append_entries("
                         "%lld::bigint, %d, %lld::bigint, %lld::bigint, %lld::bigint, "
                         "NULL, NULL, NULL, NULL, %lld::bigint, NULL)",
                         (long long) term, leader_id,
                         (long long) prev_idx, (long long) prev_term,
                         (long long) leader_commit,
                         (long long) ctx->group_id);
    }

    ok = send_sql_rpc(p, sql.data, true, resp_term, resp_flag);
    pfree(sql.data);
    return ok;
}

static void
step_down_if_higher(RaftGroupCtx *ctx, int64 their_term)
{
    volatile bool need_persist = false;
    LOCKTAG outer_lock = raft_transition_lock(ctx);

    raft_transition_acquire(&outer_lock);
    PG_TRY();
    {
        SpinLockAcquire(&ctx->cons->mutex);
        if (their_term > ctx->cons->current_term)
        {
            ctx->cons->current_term = their_term;
            ctx->cons->state = RAFT_FOLLOWER;
            ctx->cons->voted_for = 0;
            ctx->cons->leader_id = 0;
            SpinLockAcquire(&ctx->log->mutex);
            ctx->log->repl_inited = false;
            SpinLockRelease(&ctx->log->mutex);
            reset_election_deadline_locked(ctx);
            need_persist = true;
        }
        SpinLockRelease(&ctx->cons->mutex);
        /* A same-term RPC must not observe a term before hardstate fsync. */
        if (need_persist)
            (void) persist_hard_state_unlocked(ctx);
    }
    PG_FINALLY();
    {
        raft_transition_release(&outer_lock);
    }
    PG_END_TRY();
}

/*
 * P7-N14（2026-09-17）：本节点当选却**不可升主**（升主前置返回 -1：没有本地副本 /
 * 快路径分叉 / 带陈旧数据回归的旧主），主动让位。
 *
 * 不让位的后果实测过：旧主 :5433 丢主后再次赢得选举，升主前置每轮 -1、永不登记，
 * 而它照发心跳，其余成员选不上 —— partition_map 仍指向前任、写入全被写栅栏拒，
 * 该分片无主直到选举碰巧抖到别人（term 5→6→7，120 s 内未登记）。设计原话
 * "只排除这一个节点，同组其余成员照常可当选"要成立，被排除的节点必须退出。
 *
 * 做法：降为 follower、清 leader_id、复制游标作废，选举截止期推远
 * RAFT_UNPROMOTABLE_BACKOFF 个选举周期 —— 其余成员先超时先竞选，本节点期间只投票。
 * term 不动（不是被更高 term 压下去的），HardState 里 term/voted_for 没变，不必持久化。
 * 多数派保证至少还有一个成员持有全部已提交条目，它当选后本节点照常跟随。
 * 若本节点重做基线后重新具备资格，退避到期照常参选。
 */
#define RAFT_UNPROMOTABLE_BACKOFF   5

/*
 * ★ P7-N17（2026-09-17，N12 复现 run 4）：退避 5 个周期不够。2 vCPU 饱和时同步 RPC 把
 * tick 拖到 6 s 以上，新主的心跳断档 ⇒ 让位的旧主一到退避期满就再次赢选举
 * （它的日志最长）⇒ 升主前置再 -1 ⇒ 再让位 …… 每一轮都把真正的新主打回 follower、
 * 其在途升主前置作废重来，180 s 内登记不上。
 *
 * 升主前置返回 -1 的三种情形（没有本地副本 / 快路径分叉 / 收了 WAL 却没有回放槽位）
 * 都不会自己好起来，只有重做物理基线（provision_shard_replica ⇒ 回放槽位重新 armed）
 * 才能恢复资格。所以：让位后记一个 BGW 本地标记，选举截止期到了先查槽位
 * （一条 SPI，只在"曾让位 + 截止期已到"时才跑），没 armed 就只推后一个周期、只投票；
 * armed 了清标记照常参选。5 个周期的退避仍保留，作为查询失败时的最小静默。
 */
/*
 * ★ P7-N17 修正（2026-09-18）：撤掉"让位后查回放槽位再决定是否参选"的 SPI 检查。
 *
 * 原实现 unpromotable_still() 在 **BGW tick 里直接 SPI**（partdist.replay_status），
 * 而 tick 没有活动事务：raft_persist_spi_begin → GetTransactionSnapshot() 在无事务
 * 上下文里解引用事务状态，段错误，pg_raft 后台 worker 反复 signal 11（实测切主抖动期
 * 每分钟崩一次）。而且它是**冗余**的 —— raft_abdicate_unpromotable 已经把 election_deadline
 * 推远 5 个选举周期，退避期内根本不会走到 start_election，SPI 检查从不改变结果、只添崩溃面。
 * 现回到 N14 纯时间退避：让位即推远截止期，到期照常参选；仍不可升主就再让位再退避。
 */
static void
raft_abdicate_unpromotable(RaftGroupCtx *ctx)
{
    volatile bool was_leader = false;
    LOCKTAG outer_lock = raft_transition_lock(ctx);

    ctx->g->no_local_shard = true;     /* P7-N57：让位之后也别再自己竞选，等供副本 */

    raft_transition_acquire(&outer_lock);
    PG_TRY();
    {
        SpinLockAcquire(&ctx->cons->mutex);
        was_leader = (ctx->cons->state == RAFT_LEADER);
        if (was_leader)
        {
            ctx->cons->state = RAFT_FOLLOWER;
            ctx->cons->leader_id = 0;
            SpinLockAcquire(&ctx->log->mutex);
            ctx->log->repl_inited = false;
            SpinLockRelease(&ctx->log->mutex);
            ctx->cons->election_deadline =
                GetCurrentTimestamp() +
                (long) pg_raft_election_timeout_ms * RAFT_UNPROMOTABLE_BACKOFF * 1000L;
        }
        SpinLockRelease(&ctx->cons->mutex);
    }
    PG_FINALLY();
    {
        raft_transition_release(&outer_lock);
    }
    PG_END_TRY();

    if (was_leader)
    {
        ctx->g->report_pending = false;
        elog(LOG,
             "pg_raft: 组 %lld 本节点不可升主（升主前置返回 -1），主动让位并退避 %d ms，"
             "让其余有副本的成员当选",
             (long long) ctx->group_id,
             pg_raft_election_timeout_ms * RAFT_UNPROMOTABLE_BACKOFF);
    }
}

/* Caller holds log->mutex. Configuration authority requires the exact
 * replay epoch and commit floor. Data replay alone cannot grant admission:
 * its physical baseline and local incarnation must be verified separately. */
static bool
group_membership_machine_locked(RaftGroupCtx *ctx, RaftMembershipMachine *machine)
{
    RaftMembershipConfig cfg;
    int i;

    if (!group_membership_known(ctx) || ctx->log->commit_index < 0)
        return false;
    if (raft_membership_protocol_active(ctx->group_id))
    {
        if (!ctx->g->membership_replayed ||
            ctx->g->membership_replayed_epoch != ctx->log->mutation_epoch ||
            ctx->g->recovered_membership.log_commit_index != (uint64) ctx->log->commit_index)
            return false;
        *machine = ctx->g->recovered_membership;
        return true;
    }
    if (ctx->group_id != RAFT_CONTROL_GROUP)
        return false;
    memset(&cfg, 0, sizeof(cfg));
    memcpy(cfg.identity.cluster_uuid, control_cluster_uuid, sizeof(cfg.identity.cluster_uuid));
    cfg.identity.group_id = RAFT_CONTROL_GROUP;
    cfg.identity.group_generation = 1;
    cfg.phase = RAFT_MEMBERSHIP_STABLE;
    cfg.old_count = (uint16) control_genesis_count;
    for (i = 0; i < control_genesis_count; i++)
        cfg.old_voters[i] = (uint32) control_genesis[i];
    return raft_membership_machine_init(machine, &cfg, (uint64) ctx->log->commit_index) == 0;
}

static bool
group_membership_quorum(const RaftMembershipMachine *machine,
                          const uint32 *nodes, int n)
{
    uint32 sorted[RAFT_MAX_PEERS];
    int i, j;

    if (n < 0 || n > RAFT_MAX_PEERS || (n > 0 && nodes == NULL))
        return false;
    for (i = 0; i < n; i++)
        sorted[i] = nodes[i];
    for (i = 0; i < n; i++)
        for (j = i + 1; j < n; j++)
            if (sorted[j] < sorted[i])
            {
                uint32 tmp = sorted[i]; sorted[i] = sorted[j]; sorted[j] = tmp;
            }
    return raft_membership_machine_quorum(machine, sorted, (size_t) n) == 1;
}

/* The vote RPCs may take time. Before recording the self vote or publishing
 * a win, ensure the currently effective durable config still matches the
 * exact config whose voters we queried. Caller holds log->mutex and the
 * group transition lock, so concurrent config publication cannot race it. */
static bool
group_membership_matches_locked(RaftGroupCtx *ctx, const RaftMembershipMachine *before)
{
    RaftMembershipMachine now;
    unsigned char a[RAFT_MEMBERSHIP_MAX_BLOB], b[RAFT_MEMBERSHIP_MAX_BLOB];
    size_t na, nb;

    return group_membership_machine_locked(ctx, &now) &&
           raft_membership_encode_snapshot(&before->effective, a, sizeof(a), &na) == 0 &&
           raft_membership_encode_snapshot(&now.effective, b, sizeof(b), &nb) == 0 &&
           na == nb && memcmp(a, b, na) == 0;
}

/* 根据已持久确认的 match_index 计算可提交的最大 index。 */
static int64
compute_new_commit_index(RaftGroupCtx *ctx, int64 current_term)
{
    RaftMembershipProgress progress[RAFT_MAX_PEERS];
    RaftMembershipMachine machine;
    uint64 candidate;
    int   n = 0;
    int   i;
    int64 idx;
    RaftLogEntry e;

    if (!group_membership_machine_locked(ctx, &machine))
        return ctx->log->commit_index;

    if (raft_membership_is_voter(&machine.effective, (uint32) pg_raft_node_id) == 1)
    {
        if (ctx->log->last_log_index < 0)
            return ctx->log->commit_index;
        progress[n].node_id = (uint32) pg_raft_node_id;
        progress[n++].match_index = (uint64) ctx->log->last_log_index;
    }
    for (i = 0; i < n_peers; i++)
    {
        if (peers[i].node_id == pg_raft_node_id ||
            raft_membership_is_voter(&machine.effective, (uint32) peers[i].node_id) != 1)
            continue;
        if (n >= RAFT_MAX_PEERS || ctx->log->peer_match_index[i] < 0)
            return ctx->log->commit_index;
        progress[n].node_id = (uint32) peers[i].node_id;
        progress[n++].match_index = (uint64) ctx->log->peer_match_index[i];
    }

    /* The durable ACK helper requires a strictly sorted, unique node list.
     * Unreachable voters are missing and therefore contribute index zero. */
    for (i = 0; i < n - 1; i++)
    {
        int j;
        for (j = i + 1; j < n; j++)
        {
            if (progress[j].node_id < progress[i].node_id)
            {
                RaftMembershipProgress tmp = progress[i];
                progress[i] = progress[j];
                progress[j] = tmp;
            }
        }
    }
    if (raft_membership_commit_candidate(&machine.effective, progress, (size_t) n,
                                         &candidate) < 0 || candidate > PG_INT64_MAX)
        return ctx->log->commit_index;
    idx = (int64) candidate;
    if (idx <= ctx->log->commit_index)
        return ctx->log->commit_index;

    if (log_get_entry_locked(ctx, idx, &e) && e.term == current_term)
        return idx;
    return ctx->log->commit_index;
}


/*
 * ───────────── P7-N41（2026-10-03）：心跳按对端合并 ─────────────
 *
 * 128 分片组 × 副本因子 3 的演示环境里（每台 worker ~96 个组、其中 ~32 个当 leader），
 * 一次 tick 要串行发「leader 组数 × 对端数」≈ 64 条同步 RPC，再加上每条心跳在对端
 * fsync 一次 hardstate 文件 —— 2 vCPU 上实测 tick 6–13 s（选举超时 6 s），
 * 控制面 group 0 一小时改选上千次（term 1026），数据组 leader 不停漂移，
 * 供副本因"本节点不是主"失败，128 组建了 40 分钟没建完。
 *
 * 做法（§11.6 #2「心跳按对端合并」的第二步：连接早已合并，这里合并报文）：
 *   · BGW tick 期间打开收集模式；replicate_to_peer 走到"只发心跳"那一支时不立刻发，
 *     把 (组, term, prev_idx, prev_term, commit) 记进该对端的批次；
 *     要带条目的（控制面条目 / CONFIG / NOOP）照旧单发，语义不变；
 *   · 全部组推进完后，对每个对端**一条** RPC（pg_raft_heartbeat_multi），
 *     各对端**并发**发出、统一等回；
 *   · 回执逐组按 replicate_to_peer 原来的规则处置（rt>term 让位 / ok 推 match / 拒则 next--），
 *     只对"发出时的 term 仍是本组当前 term 且仍是 leader"的组生效。
 * RPC 数从 组数×对端数 降到 对端数；接收端在一个 backend 里逐组处理，每组一个子事务隔离。
 */
typedef struct HbItem
{
    int     gidx;           /* RaftGroups->groups 下标 */
    uint64  slot_generation;
    int64   group_id;
    int64   term;
    int64   prev_idx;
    int64   prev_term;
    int64   commit;
} HbItem;

static bool    hb_collecting = false;
static bool    raft_in_hb_multi = false;    /* 本后端正在处理一条合并心跳（接收端） */
static HbItem *hb_items[RAFT_MAX_PEERS];
static int     hb_n[RAFT_MAX_PEERS];
static int     hb_cap = 0;
/* 对端执行合并心跳报错（老版本没有这个函数等）后，这段时间内对它退回逐组单发 */
static TimestampTz hb_unsupported_until[RAFT_MAX_PEERS];

/* 收集模式下把一条纯心跳记进对端批次；返回 false = 没在收集（调用方照旧单发） */
static bool
hb_defer(RaftGroupCtx *ctx, int peer_slot, int64 term, int64 prev_idx,
         int64 prev_term, int64 leader_commit)
{
    HbItem *it;

    if (!hb_collecting || peer_slot < 0 || peer_slot >= RAFT_MAX_PEERS)
        return false;
    if (hb_unsupported_until[peer_slot] != 0 &&
        GetCurrentTimestamp() < hb_unsupported_until[peer_slot])
        return false;
    if (hb_n[peer_slot] >= hb_cap)
        return false;           /* 满了（不应发生：容量 = max_groups）就退回单发 */
    it = &hb_items[peer_slot][hb_n[peer_slot]++];
    it->gidx = (int) (ctx->g - RaftGroups->groups);
    it->slot_generation = ctx->slot_generation;
    it->group_id = ctx->group_id;
    it->term = term;
    it->prev_idx = prev_idx;
    it->prev_term = prev_term;
    it->commit = leader_commit;
    return true;
}
/* P7-W6：记下对端最近一次应答 / 失败的时刻（多数派存活探测的原始数据） */
static void
peer_stamp(RaftGroupCtx *ctx, int peer_slot, bool responded)
{
    TimestampTz now = GetCurrentTimestamp();

    if (peer_slot < 0 || peer_slot >= RAFT_MAX_PEERS)
        return;
    SpinLockAcquire(&ctx->log->mutex);
    if (responded)
        ctx->log->peer_last_ack[peer_slot] = now;
    else
        ctx->log->peer_last_fail[peer_slot] = now;
    SpinLockRelease(&ctx->log->mutex);
}

static void
replicate_to_peer(RaftGroupCtx *ctx, int peer_slot)
{
    int64 term;
    int   leader_id = pg_raft_node_id;
    int64 prev_idx;
    int64 prev_term = 0;
    int64 next_idx;
    int64 last_idx;
    int64 base_idx;
    int64 leader_commit;
    RaftLogEntry entry;
    int64 rt;
    int   ok_flag;
    bool  has_entry;
    bool  prev_known = false;
    bool  repl_ready;
    bool  keepalive = false;
    char *data_hex = NULL;

    SpinLockAcquire(&ctx->cons->mutex);
    if (ctx->cons->state != RAFT_LEADER || ctx->g->hs_failed ||
        ctx->g->physical_conflict_pending)
    {
        SpinLockRelease(&ctx->cons->mutex);
        return;
    }
    term = ctx->cons->current_term;
    SpinLockRelease(&ctx->cons->mutex);

    SpinLockAcquire(&ctx->log->mutex);
    if (!ctx->log->repl_inited)
    {
        int64 last = ctx->log->last_log_index + 1;
        int   j;

        for (j = 0; j < RAFT_MAX_PEERS; j++)
        {
            ctx->log->peer_next_index[j] = last;
            ctx->log->peer_match_index[j] = 0;
        }
        ctx->log->repl_inited = true;
    }
    repl_ready = ctx->log->repl_inited;
    leader_commit = ctx->log->commit_index;
    prev_idx = ctx->log->peer_next_index[peer_slot] - 1;
    if (prev_idx > 0)
    {
        RaftLogEntry *pe = log_slot(ctx, prev_idx);
        if (pe->index == prev_idx)
        {
            prev_term = pe->term;
            prev_known = true;
        }
    }
    else
        prev_known = true;
    next_idx = ctx->log->peer_next_index[peer_slot];
    last_idx = ctx->log->last_log_index;
    base_idx = ctx->log->base_index;
    if (prev_idx > 0 && prev_idx == base_idx)
    {
        prev_term = ctx->log->base_term;    /* prev 恰好是压缩基点 */
        prev_known = true;
    }
    has_entry = (next_idx <= last_idx &&
                 log_get_entry_locked(ctx, next_idx, &entry));
    SpinLockRelease(&ctx->log->mutex);

    if (!repl_ready)
        return;

    /*
     * 对端需要的条目已被压缩掉（next_index 落在基点或更早）：日志里没有了，
     * 只能装快照。需要 SPI 读快照载荷，因此只在 client backend 语境下做；
     * BGW tick 里就先跳过，等追平通道那一轮。
     */
    if (base_idx > 0 && next_idx <= base_idx && raft_spi_ctx)
    {
        if (send_install_snapshot(ctx, &peers[peer_slot], term, base_idx, false))
            return;
    }

    /* Ring misses are read from the independently synced journal. A missing
     * committed descriptor cannot be healed by importing transaction-visible
     * SQL rows from a peer; that would change local quorum history without
     * a validated recovery protocol. */
    {
        RaftLogEntry old;

        if (!prev_known && prev_idx > base_idx &&
            log_get_entry_sql(ctx, prev_idx, &old))
        {
            prev_term = old.term;
            prev_known = true;
        }
        if (!has_entry && next_idx <= last_idx &&
            log_get_entry_sql(ctx, next_idx, &entry))
            has_entry = true;
        if ((!has_entry && next_idx <= leader_commit) ||
            (!prev_known && prev_idx <= leader_commit))
        {
            elog(WARNING, "pg_raft: group %lld durable committed descriptor is unavailable during catchup",
                 (long long) ctx->group_id);
            raft_hardstate_fail(ctx);
            return;
        }
    }

    /*
     * prev 无从取证时不能硬发：prev_term 会当成 0 送出去，对端必拒，
     * 白白把 next_index 往下推。不发条目、只发心跳（保持对端选举计时器）。
     *
     * ★ P7-N45（2026-10-03）：上面这段注释说"不往下推"，代码却照样推了 —— 心跳仍带着
     * prev_idx / prev_term=0 发出去，对端必拒，下面的失败分支 next_index--。BGW 每个 tick
     * 一次，落后到环外的 follower 被越推越远；追平通道每 5 s 补几条，两边对冲，
     * 永远追不上（实测 :5435 的控制面日志停在 2184、leader 已到 2198，next_index 被推到 2004；
     * 它因此没 apply 到"本节点当选"那条登记，读闸门一直不开）。
     * 现在改发**纯保活**：prev=0/0、leader_commit=0 —— 对端不做一致性检查、也推不动提交点
     * （见 handle_append_entries 的提交上限），只刷新选举计时器；回执不碰 next/match。
     */
    if (!prev_known)
    {
        has_entry = false;
        keepalive = true;
        prev_idx = 0;
        prev_term = 0;
        leader_commit = 0;
    }

    /*
     * 数据组的条目必须带上真实 parwal 字节；取字节要 SPI，BGW tick 里拿不到，
     * 此时降级为心跳（不推进 next_index），等下一次 propose 再追平。
     */
    /* No synchronous catch-up in the heartbeat worker, including fetching
     * ParWAL bytes. A probe of the preceding prefix can only acknowledge that
     * prefix; missing suffix entries are sent by maintenance. */
    if (hb_collecting)
        has_entry = false;
    if (has_entry && strcmp(entry.op_type, RAFT_OP_PARWAL) == 0)
    {
        data_hex = raft_journal_data_hex(ctx, &entry);
        if (data_hex == NULL)
            has_entry = false;
    }

    if (has_entry)
    {
        if (!send_append_entries_rpc(ctx, &peers[peer_slot], term, leader_id,
                                     prev_idx, prev_term, leader_commit,
                                     entry.index, entry.term,
                                     entry.op_type, entry.payload, data_hex,
                                     &rt, &ok_flag))
        {
            peer_stamp(ctx, peer_slot, false);
            return;
        }
    }
    else
    {
        /* P7-N41：tick 里的纯心跳并进对端批次，tick 末尾一条 RPC 发完 */
        if (hb_defer(ctx, peer_slot, term, prev_idx, prev_term, leader_commit))
            return;
        if (!send_append_entries_rpc(ctx, &peers[peer_slot], term, leader_id,
                                     prev_idx, prev_term, leader_commit,
                                     0, 0, NULL, NULL, NULL, &rt, &ok_flag))
        {
            peer_stamp(ctx, peer_slot, false);
            return;
        }
    }
    peer_stamp(ctx, peer_slot, true);   /* P7-W6：RPC 有回应（接受或拒绝）= 对端活着 */

    if (rt > term)
    {
        step_down_if_higher(ctx, rt);
        return;
    }

    if (keepalive)
        return;                 /* P7-N45：保活心跳的回执不说明对端日志在哪 */

    if (ok_flag && rt == term)
    {
        if (has_entry)
            (void) raft_record_peer_match(ctx, peer_slot, term, entry.index, true);
        else
            (void) raft_record_peer_match(ctx, peer_slot, term, prev_idx, false);
    }
    else if (rt == term)
        raft_record_peer_nack(ctx, peer_slot, term, prev_idx);
}

/* FINAL can exclude the current leader. Keep its already appended FINAL
 * progressing while pending, but stop leadership once the new config is
 * durable. Survivors reconcile the commit cursor in their next term even if
 * this node exits before its final commit notification reaches them. */
static void
control_step_down_removed(RaftGroupCtx *ctx)
{
    LOCKTAG transition;
    RaftMembershipMachine machine;
    bool removed;

    if (ctx->group_id != RAFT_CONTROL_GROUP || !raft_membership_protocol_active(0))
        return;
    transition = raft_transition_lock(ctx);
    raft_transition_acquire(&transition);
    PG_TRY();
    {
        SpinLockAcquire(&ctx->log->mutex);
        removed = group_membership_machine_locked(ctx, &machine) && !machine.has_pending &&
                  machine.committed.phase == RAFT_MEMBERSHIP_STABLE &&
                  raft_membership_is_voter(&machine.committed, pg_raft_node_id) == 0;
        SpinLockRelease(&ctx->log->mutex);
        if (removed)
        {
            SpinLockAcquire(&ctx->cons->mutex);
            if (ctx->cons->state != RAFT_FOLLOWER)
            {
                ctx->cons->state = RAFT_FOLLOWER;
                ctx->cons->leader_id = 0;
            }
            ctx->cons->campaign_pending = false;
            SpinLockRelease(&ctx->cons->mutex);
        }
    }
    PG_FINALLY();
    {
        raft_transition_release(&transition);
    }
    PG_END_TRY();
}

static void
leader_replicate_and_commit(RaftGroupCtx *ctx)
{
    int   i;
    int64 new_commit;
    int64 term;
    bool  ready;

    SpinLockAcquire(&ctx->log->mutex);
    ready = ctx->log->repl_inited;
    SpinLockRelease(&ctx->log->mutex);

    if (!ready)
        init_leader_replication(ctx);

    for (i = 0; i < n_peers; i++)
    {
        if (!peer_replication_target(ctx, i))
            continue;
        /* Nonvoters have no election deadline to refresh. Their catch-up
         * remains on the independent maintenance path, including commit
         * notification; a blocked learner cannot hold up voter heartbeats. */
        if (hb_collecting && !group_has_member(ctx, peers[i].node_id))
            continue;
        replicate_to_peer(ctx, i);
    }

    SpinLockAcquire(&ctx->cons->mutex);
    term = ctx->cons->current_term;
    SpinLockRelease(&ctx->cons->mutex);

    SpinLockAcquire(&ctx->log->mutex);
    new_commit = compute_new_commit_index(ctx, term);
    ready = new_commit > ctx->log->commit_index;
    SpinLockRelease(&ctx->log->mutex);
    if (ready)
        (void) raft_journal_commit_as_leader(ctx, new_commit, term);
    control_step_down_removed(ctx);
}

static void
send_heartbeats(RaftGroupCtx *ctx)
{
    leader_replicate_and_commit(ctx);
}

/* P7-N41：打开收集模式（BGW tick 开头调；容量按 max_groups 一次性分配） */
static void
hb_begin(void)
{
    int i;

    if (hb_cap < RAFT_MAX_GROUPS)
    {
        for (i = 0; i < RAFT_MAX_PEERS; i++)
        {
            if (hb_items[i] != NULL)
                pfree(hb_items[i]);
            hb_items[i] = (HbItem *) MemoryContextAllocZero(TopMemoryContext,
                                                            sizeof(HbItem) * RAFT_MAX_GROUPS);
        }
        hb_cap = RAFT_MAX_GROUPS;
    }
    for (i = 0; i < RAFT_MAX_PEERS; i++)
        hb_n[i] = 0;
    hb_collecting = true;
}

/* 一条回执落到本组：规则与 replicate_to_peer 的纯心跳分支一致 */
static void
hb_apply_one(int slot, const HbItem *it, bool responded, int64 rt, int ok)
{
    RaftGroupState *g;
    RaftGroupCtx    ctx;

    if (it->gidx < 0 || it->gidx >= RAFT_MAX_GROUPS)
        return;
    g = &RaftGroups->groups[it->gidx];
    if (!raft_group_ctx_slot((int) (g - RaftGroups->groups), &ctx) ||
        ctx.group_id != it->group_id || ctx.slot_generation != it->slot_generation)
        return;

    peer_stamp(&ctx, slot, responded);
    if (!responded)
        return;
    if (rt > it->term)
    {
        step_down_if_higher(&ctx, rt);
        return;
    }

    if (ok && rt == it->term)
        (void) raft_record_peer_match(&ctx, slot, it->term, it->prev_idx, false);
    else if (rt == it->term)
        raft_record_peer_nack(&ctx, slot, it->term, it->prev_idx);
}

/*
 * P7-N41：关掉收集模式，把各对端批次各用一条 RPC **并发**发出、统一收回执。
 * 回执格式：每组一行 "group_id term ok"，换行分隔。
 */
static void
hb_flush(void)
{
    PGconn        *conns[RAFT_MAX_PEERS];
    bool           sent[RAFT_MAX_PEERS];
    TimestampTz    start;
    int            s;
    int            k;
    int            timeout_ms = Max(50, Min(RAFT_RPC_EXEC_TIMEOUT_MS,
                                            pg_raft_election_timeout_ms / 4));

    hb_collecting = false;
    start = GetCurrentTimestamp();

    for (s = 0; s < n_peers && s < RAFT_MAX_PEERS; s++)
    {
        StringInfoData sql;

        conns[s] = NULL;
        sent[s] = false;
        if (hb_n[s] == 0)
            continue;
        if (peer_in_backoff(&peers[s]) ||
            (conns[s] = peer_conn_get(&peers[s])) == NULL)
        {
            if (conns[s] == NULL && !peer_in_backoff(&peers[s]))
                peer_mark_result(&peers[s], false);
            for (k = 0; k < hb_n[s]; k++)
                hb_apply_one(s, &hb_items[s][k], false, 0, 0);
            continue;
        }

        initStringInfo(&sql);
        appendStringInfo(&sql, "SELECT partdist.pg_raft_heartbeat_multi(%d, '", pg_raft_node_id);
        for (k = 0; k < hb_n[s]; k++)
        {
            HbItem *it = &hb_items[s][k];

            appendStringInfo(&sql, "%s%lld %lld %lld %lld %lld", k ? ";" : "",
                             (long long) it->group_id, (long long) it->term,
                             (long long) it->prev_idx, (long long) it->prev_term,
                             (long long) it->commit);
        }
        appendStringInfoString(&sql, "')");
        sent[s] = (PQsendQuery(conns[s], sql.data) == 1);
        pfree(sql.data);
        if (!sent[s])
        {
            peer_conn_reset(s);
            peer_mark_result(&peers[s], false);
            for (k = 0; k < hb_n[s]; k++)
                hb_apply_one(s, &hb_items[s][k], false, 0, 0);
        }
    }

    for (s = 0; s < n_peers && s < RAFT_MAX_PEERS; s++)
    {
        PGresult   *res;
        bool        got = false;

        if (!sent[s])
            continue;
        res = pq_result_bounded(conns[s], start, timeout_ms);
        if (res != NULL && PQresultStatus(res) == PGRES_TUPLES_OK &&
            PQntuples(res) == 1 && !PQgetisnull(res, 0, 0))
        {
            char   *p = PQgetvalue(res, 0, 0);

            got = true;
            peer_mark_result(&peers[s], true);
            /* 回执与请求同序，但按 group_id 对位更稳：逐行找回对应的请求项 */
            while (*p)
            {
                long long gid, rt;
                int       ok, used = 0;

                if (sscanf(p, "%lld %lld %d%n", &gid, &rt, &ok, &used) != 3 || used == 0)
                    break;
                for (k = 0; k < hb_n[s]; k++)
                    if (hb_items[s][k].group_id == gid)
                    {
                        hb_apply_one(s, &hb_items[s][k], true, (int64) rt, ok);
                        break;
                    }
                p += used;
                while (*p == '\n' || *p == ' ')
                    p++;
            }
        }
        else if (res != NULL &&
                 PQresultStatus(res) == PGRES_FATAL_ERROR)
        {
            char    errmsg_buf[256];

            /*
             * 对端老版本（没有这个函数）或执行出错：对端活着。本批心跳当场逐组补发，
             * 之后 60 s 内对它退回逐组单发 —— 绝不能让心跳因为合并通道坏了而整批丢掉。
             */
            static TimestampTz last_warn = 0;

            got = true;
            peer_mark_result(&peers[s], true);
            hb_unsupported_until[s] = GetCurrentTimestamp() + (int64) 60000 * 1000;
            strlcpy(errmsg_buf, PQresultErrorMessage(res), sizeof(errmsg_buf));
            PQclear(res);
            res = NULL;
            for (k = 0; k < hb_n[s]; k++)
            {
                HbItem         *it = &hb_items[s][k];
                RaftGroupState *g;
                RaftGroupCtx    gctx;
                int64           rt = 0;
                int             ok = 0;
                bool            sent_ok;

                if (it->gidx < 0 || it->gidx >= RAFT_MAX_GROUPS)
                    continue;
                g = &RaftGroups->groups[it->gidx];
                if (!raft_group_ctx_slot((int) (g - RaftGroups->groups), &gctx) ||
                    gctx.group_id != it->group_id || gctx.slot_generation != it->slot_generation)
                    continue;
                sent_ok = send_append_entries_rpc(&gctx, &peers[s], it->term, pg_raft_node_id,
                                                  it->prev_idx, it->prev_term, it->commit,
                                                  0, 0, NULL, NULL, NULL, &rt, &ok);
                hb_apply_one(s, it, sent_ok, rt, ok);
            }
            if (last_warn == 0 || TimestampDifferenceExceeds(last_warn, GetCurrentTimestamp(), 30000))
            {
                last_warn = GetCurrentTimestamp();
                elog(WARNING, "pg_raft: 合并心跳发往节点 %d 失败（60 s 内对它逐组单发）：%s",
                     peers[s].node_id, errmsg_buf);
            }
        }
        if (res != NULL)
            PQclear(res);
        if (!got)
        {
            peer_conn_reset(s);
            peer_mark_result(&peers[s], false);
            for (k = 0; k < hb_n[s]; k++)
                hb_apply_one(s, &hb_items[s][k], false, 0, 0);
        }
    }

    /* 回执可能推进了 match：本节点为 leader 的组重算一次提交点 */
    for (s = 0; s < RAFT_MAX_GROUPS; s++)
    {
        RaftGroupState *g = &RaftGroups->groups[s];
        RaftGroupCtx    ctx;
        int64           term;
        int64           nc;
        bool            leader;

        if (!raft_group_ctx_slot((int) (g - RaftGroups->groups), &ctx))
            continue;
        SpinLockAcquire(&ctx.cons->mutex);
        leader = (ctx.cons->state == RAFT_LEADER);
        term = ctx.cons->current_term;
        SpinLockRelease(&ctx.cons->mutex);
        if (!leader)
            continue;
        SpinLockAcquire(&ctx.log->mutex);
        if (ctx.log->repl_inited)
            nc = compute_new_commit_index(&ctx, term);
        else
            nc = ctx.log->commit_index;
        leader = nc > ctx.log->commit_index;
        SpinLockRelease(&ctx.log->mutex);
        if (leader)
            (void) raft_journal_commit_as_leader(&ctx, nc, term);
    }
}

/* ---- 选举 ---- */

/*
 * ───────────── P7-R5（2026-09-15）→ P7-N4（2026-09-17）：升主前置与登记不许阻塞 tick ─────────────
 *
 * 数据组新 leader 在 tick 里要做两件慢事：自连本节点跑升主前置（追平、推进 WAL 位点、闭合
 * in-doubt、修分叉、认领），再向 group0 leader 登记（一次同步复制到全体节点的 group0 提案 +
 * 协调者 apply）。
 *
 * P7-R5 的做法是"异步发送 + 等待期间每 heartbeat_ms 发一轮心跳 + 上界（升主前置 slice+8000 ms、
 * 登记 30 s），超时即 PQfinish、下个 tick 重来"。2026-09-17 跨组事务并发试跑证明这在长流上
 * 会**活锁**：
 *   ① 升主前置实测 69 s/次，远超 10 s 上界 —— 服务端每次都真的跑完了，结果却被丢掉，
 *      下一轮从头再来，永远登记不上，路由一直指着旧主；
 *   ② 超时路径直接 return，**不走截止期判断**，60 s 兜底永不触发；
 *   ③ 超时只 PQfinish 不 PQcancel，服务端会话照跑，同组升主前置实测堆到 6 个，互相拖慢；
 *   ④ 下一轮 PQconnectdb **阻塞**重连（新 backend 要加载 Citus/partdist/raft），堆满会话的
 *      节点上要好几秒，期间一个心跳都不发 —— 本节点领导的其他组随之被推翻，连锁漂主。
 *
 * 现在改成**跨 tick 的非阻塞状态机**，tick 里对这两件事只做"看一眼、推一步"：
 *   · 建连用 PQconnectStart/PQconnectPoll，套接字没就绪就留到下个 tick；
 *   · 语句发出去后每个 tick 只 PQconsumeInput + PQisBusy，**结果一定被收下**，
 *     不论它跑多久（有 5 分钟硬上界防服务端真的卡死，超了才 PQcancel 重来）；
 *   · 在途操作绑定 (组, term)；每个 tick 先扫一遍，组不在了 / 不再是该 term 的 leader
 *     ⇒ PQcancel 取消（别让一个已下台的节点把"认领分片"做完）；
 *   · 同一 (组, term) 升主前置返回 1 之后记为"已准备"，登记没成功只重发登记，不再重跑前置；
 *   · 截止期按 (组, term) 从首次发出算起，在每次拿到"还没追平"时判；
 *     pg_raft.promote_catchup_deadline_ms = 0 表示**永不兜底**（原实现是立即放行，与 GUC
 *     描述相反，P7-N6）；兜底改为调 pg_raft_promote_prepare_ex(..., force=true)：
 *     仍尽力追一片，但不再以追平为前提，**其余升主步骤照做**（原兜底一步都没做）。
 * 每条连接一次只挂一条在途语句，多个组要升主时自然轮流；tick 不再为它们等待，
 * 心跳按正常 tick 节奏发。
 */
#define RAFT_PROMOTE_INFLIGHT_MAX_MS   300000   /* 单次升主前置硬上界：防服务端真卡死 */
#define RAFT_REPORT_EXEC_TIMEOUT_MS     30000   /* 单次登记上界 */
#define RAFT_ACONN_CONNECT_TIMEOUT_MS   30000   /* 非阻塞建连上界 */

typedef enum
{
    RAFT_ACONN_IDLE = 0,        /* 无连接 */
    RAFT_ACONN_CONNECTING,      /* PQconnectStart 之后、握手未完 */
    RAFT_ACONN_READY,           /* 已连上、无在途语句 */
    RAFT_ACONN_BUSY             /* 有在途语句 */
} RaftAconnState;

typedef enum
{
    RAFT_ACONN_PENDING = 0,
    RAFT_ACONN_DONE,
    RAFT_ACONN_BROKEN
} RaftAconnPoll;

typedef struct RaftAsyncConn
{
    const char *tag;                    /* 日志用 */
    PGconn     *conn;
    RaftAconnState state;
    PostgresPollingStatusType poll;
    TimestampTz started;                /* CONNECTING：发起建连；BUSY：发出语句 */
    int         target_node;            /* 连到哪个节点（登记连接随 group0 leader 变） */
    int64       owner_group;            /* BUSY 时：语句属于哪个组 */
    int64       owner_term;             /* BUSY 时：发出时该组的 term */
    uint64      owner_slot_generation;
    PGresult   *first_res;              /* 已收到、尚未交给调用方的首个结果 */
} RaftAsyncConn;

/*
 * ★ P7-N54（2026-10-03）：升主前置与登记各用一个**小连接池**，不再全节点只有一条。
 * 原来一个节点同一时间只有一条在途的升主前置（和一条登记）：一台 worker 一口气当选几十个组
 * （建 128 组、或别的节点宕机后接手）时，其余组排队等几分钟才登记上路由；期间供副本被拒
 * （"本节点不是分片的主 / 控制面登记的主=未登记"），任期还可能再变一轮。
 * 每条连接仍然一次只挂一条在途语句、绑定 (组, term)；池子大小 RAFT_ACONN_POOL。
 */
#define RAFT_ACONN_POOL 4
static RaftAsyncConn promote_pool[RAFT_ACONN_POOL] = {{"升主前置"}, {"升主前置"}, {"升主前置"}, {"升主前置"}};
static RaftAsyncConn report_pool[RAFT_ACONN_POOL] = {{"登记"}, {"登记"}, {"登记"}, {"登记"}};
/* ★ P7-N39：控制面新 leader 补提"本任期空条目"用的连接（tick 里不能做 SPI，走本机 libpq） */
static RaftAsyncConn ctrl_noop_aconn = {"控制面空条目"};
/* Bootstrap recovery does not depend on an already elected leader. */
static RaftAsyncConn restore_aconn = {"日志恢复"};

static void
aconn_reset(RaftAsyncConn *ac, bool cancel)
{
    if (ac->conn != NULL)
    {
        if (cancel && ac->state == RAFT_ACONN_BUSY)
        {
            PGcancel *cn = PQgetCancel(ac->conn);
            char      errbuf[256];

            if (cn != NULL)
            {
                (void) PQcancel(cn, errbuf, sizeof(errbuf));
                PQfreeCancel(cn);
            }
        }
        PQfinish(ac->conn);
    }
    if (ac->first_res != NULL)
        PQclear(ac->first_res);
    ac->conn = NULL;
    ac->state = RAFT_ACONN_IDLE;
    ac->target_node = 0;
    ac->owner_group = 0;
    ac->owner_term = 0;
    ac->owner_slot_generation = 0;
    ac->first_res = NULL;
}

/*
 * 推进建连。返回 1 = 可以发语句；0 = 还在握手（下个 tick 再推）；-1 = 失败（已重置）。
 * 调用方保证当前不是 BUSY。绝不阻塞：只在套接字已就绪时调 PQconnectPoll。
 */
static int
aconn_ensure(RaftAsyncConn *ac, const char *host, int port, int target_node)
{
    if (ac->state == RAFT_ACONN_READY)
    {
        if (ac->target_node == target_node && PQstatus(ac->conn) == CONNECTION_OK)
            return 1;
        aconn_reset(ac, false);
    }
    else if (ac->state == RAFT_ACONN_CONNECTING && ac->target_node != target_node)
        aconn_reset(ac, false);     /* 握手途中目标换了（如 group0 换主）：重连新目标 */

    if (ac->state == RAFT_ACONN_IDLE)
    {
        char conninfo[512];

        pg_raft_format_conninfo(host, port, conninfo, sizeof(conninfo));
        ac->conn = PQconnectStart(conninfo);
        if (ac->conn == NULL || PQstatus(ac->conn) == CONNECTION_BAD)
        {
            elog(WARNING, "pg_raft: %s专用连接 %s:%d 发起失败: %s", ac->tag, host, port,
                 ac->conn ? PQerrorMessage(ac->conn) : "PQconnectStart 返回 NULL");
            aconn_reset(ac, false);
            return -1;
        }
        ac->state = RAFT_ACONN_CONNECTING;
        ac->poll = PGRES_POLLING_WRITING;
        ac->started = GetCurrentTimestamp();
        ac->target_node = target_node;
    }

    for (;;)
    {
        int            sock;
        fd_set         rf, wf;
        struct timeval tv;

        if (ac->poll == PGRES_POLLING_OK)
        {
            ac->state = RAFT_ACONN_READY;
            return 1;
        }
        sock = PQsocket(ac->conn);
        if (ac->poll == PGRES_POLLING_FAILED || sock < 0)
        {
            elog(WARNING, "pg_raft: %s专用连接 %s:%d 失败: %s", ac->tag, host, port,
                 PQerrorMessage(ac->conn));
            aconn_reset(ac, false);
            return -1;
        }
        FD_ZERO(&rf);
        FD_ZERO(&wf);
        if (ac->poll == PGRES_POLLING_READING)
            FD_SET(sock, &rf);
        else
            FD_SET(sock, &wf);
        tv.tv_sec = 0;
        tv.tv_usec = 0;
        if (select(sock + 1, &rf, &wf, NULL, &tv) <= 0)
            break;              /* 没就绪：留到下个 tick */
        ac->poll = PQconnectPoll(ac->conn);
    }

    if (TimestampDifferenceExceeds(ac->started, GetCurrentTimestamp(),
                                   RAFT_ACONN_CONNECT_TIMEOUT_MS))
    {
        elog(WARNING, "pg_raft: %s专用连接 %s:%d 握手超过 %d ms，放弃重连",
             ac->tag, host, port, RAFT_ACONN_CONNECT_TIMEOUT_MS);
        aconn_reset(ac, false);
        return -1;
    }
    return 0;
}

static bool
aconn_send(RaftAsyncConn *ac, const char *sql, int64 group_id, int64 term)
{
    RaftGroupCtx ctx;

    if (!raft_group_ctx(group_id, &ctx))
        return false;
    if (!PQsendQuery(ac->conn, sql))
    {
        elog(WARNING, "pg_raft: %s发送失败(组 %lld): %s", ac->tag,
             (long long) group_id, PQerrorMessage(ac->conn));
        aconn_reset(ac, false);
        return false;
    }
    ac->state = RAFT_ACONN_BUSY;
    ac->started = GetCurrentTimestamp();
    ac->owner_group = group_id;
    ac->owner_term = term;
    ac->owner_slot_generation = ctx.slot_generation;
    return true;
}

/*
 * 非阻塞收结果。DONE 时 *out 为首个结果（可能是错误结果；也可能为 NULL = 没有结果），
 * 调用方负责 PQclear；连接回到 READY。BROKEN 时连接已不可用，调用方须 aconn_reset。
 */
static RaftAconnPoll
aconn_poll(RaftAsyncConn *ac, PGresult **out)
{
    *out = NULL;
    if (!PQconsumeInput(ac->conn))
        return RAFT_ACONN_BROKEN;
    while (!PQisBusy(ac->conn))
    {
        PGresult *r = PQgetResult(ac->conn);

        if (r == NULL)
        {
            *out = ac->first_res;
            ac->first_res = NULL;
            ac->state = RAFT_ACONN_READY;
            ac->owner_group = 0;
            ac->owner_term = 0;
            ac->owner_slot_generation = 0;
            return RAFT_ACONN_DONE;
        }
        if (ac->first_res == NULL)
            ac->first_res = r;
        else
            PQclear(r);
    }
    return RAFT_ACONN_PENDING;
}

/*
 * The election worker cannot use SPI and must not campaign with an empty
 * log.  Ask a separate local SQL backend to restore the registry and logs,
 * independently of any leader or catchup worker. Authentication/schema
 * failures leave the group unavailable; retries never bypass recovery.
 */
static void
restore_async_tick(void)
{
    static TimestampTz last_try = 0;
    static bool bootstrapped = false;
    TimestampTz now = GetCurrentTimestamp();
    bool needed = !bootstrapped;
    int i;

    if (restore_aconn.state == RAFT_ACONN_BUSY)
    {
        PGresult *res = NULL;
        RaftAconnPoll poll = aconn_poll(&restore_aconn, &res);

        if (poll == RAFT_ACONN_PENDING)
        {
            if (TimestampDifferenceExceeds(restore_aconn.started, now, 30000))
            {
                elog(WARNING, "pg_raft: local log recovery timed out; retrying");
                aconn_reset(&restore_aconn, true);
            }
            return;
        }
        if (poll == RAFT_ACONN_BROKEN)
        {
            elog(WARNING, "pg_raft: local log recovery connection failed: %s",
                 PQerrorMessage(restore_aconn.conn));
            aconn_reset(&restore_aconn, false);
            return;
        }
        if (res != NULL && PQresultStatus(res) == PGRES_TUPLES_OK)
            bootstrapped = true;
        else
            elog(WARNING, "pg_raft: local log recovery query failed: %s",
                 res != NULL ? PQresultErrorMessage(res) : "no result");
        if (res != NULL)
            PQclear(res);
    }

    for (i = 0; i < RAFT_MAX_GROUPS && !needed; i++)
    {
        RaftGroupState *g = &RaftGroups->groups[i];
        RaftGroupCtx pinctx;
        bool restored;

        if (!raft_group_ctx_slot((int) (g - RaftGroups->groups), &pinctx))
            continue;
        SpinLockAcquire(&g->log.mutex);
        restored = g->log_restored;
        SpinLockRelease(&g->log.mutex);
        if (!restored)
            needed = true;
    }
    if (!needed)
        return;
    if (restore_aconn.state != RAFT_ACONN_CONNECTING && last_try != 0 &&
        !TimestampDifferenceExceeds(last_try, now, 5000))
        return;
    if (restore_aconn.state != RAFT_ACONN_CONNECTING)
        last_try = now;
    if (aconn_ensure(&restore_aconn, "127.0.0.1", PostPortNumber,
                     pg_raft_node_id) == 1)
        (void) aconn_send(&restore_aconn,
                          "SELECT count(*) FROM partdist.pg_raft_group_status()",
                          RAFT_CONTROL_GROUP, 0);
}

/* 在途语句所属的组若已不在、或不再是发出时那个 term 的 leader ⇒ 取消 */
static void
aconn_sweep_one(RaftAsyncConn *ac)
{
    RaftGroupCtx ctx;
    int          state;
    int64        term;

    if (ac->state != RAFT_ACONN_BUSY)
        return;
    if (!raft_group_ctx(ac->owner_group, &ctx) ||
        ctx.slot_generation != ac->owner_slot_generation)
    {
        elog(LOG, "pg_raft: 组 %lld 已不存在，取消在途%s", (long long) ac->owner_group, ac->tag);
        aconn_reset(ac, true);
        return;
    }
    SpinLockAcquire(&ctx.cons->mutex);
    state = ctx.cons->state;
    term = ctx.cons->current_term;
    SpinLockRelease(&ctx.cons->mutex);
    if (state != RAFT_LEADER || term != ac->owner_term)
    {
        elog(LOG, "pg_raft: 组 %lld 已不再是 term %lld 的 leader（现 term %lld），取消在途%s",
             (long long) ac->owner_group, (long long) ac->owner_term, (long long) term, ac->tag);
        aconn_reset(ac, true);
    }
}

static void report_sweep_orphan(int k);     /* P7-N71，定义在批量登记处 */

static void
promote_async_sweep(void)
{
    int i;

    for (i = 0; i < RAFT_ACONN_POOL; i++)
    {
        aconn_sweep_one(&promote_pool[i]);
        aconn_sweep_one(&report_pool[i]);
        report_sweep_orphan(i);     /* P7-N71 */
    }
    aconn_sweep_one(&ctrl_noop_aconn);
}

/*
 * P7-N54：从池里给 (组, term) 挑一条连接：它自己在途的那条优先；否则挑空闲的
 * （已连上 > 正在握手 > 没连），都被别的组占着就返回 NULL（排队）。
 */
static RaftAsyncConn *
aconn_pick(RaftAsyncConn *pool, int64 group, int64 term)
{
    RaftAsyncConn *best = NULL;
    int            best_rank = -1;
    int            i;
    RaftGroupCtx ctx;

    if (!raft_group_ctx(group, &ctx))
        return NULL;

    for (i = 0; i < RAFT_ACONN_POOL; i++)
    {
        int rank;

        if (pool[i].state == RAFT_ACONN_BUSY)
        {
            if (pool[i].owner_group == group && pool[i].owner_term == term &&
                pool[i].owner_slot_generation == ctx.slot_generation)
                return &pool[i];
            continue;
        }
        rank = (pool[i].state == RAFT_ACONN_READY) ? 3 :
               (pool[i].state == RAFT_ACONN_CONNECTING) ? 2 : 1;
        if (rank > best_rank)
        {
            best = &pool[i];
            best_rank = rank;
        }
    }
    return best;
}

/*
 * 每个 (组, term) 的升主进度，BGW 进程本地（单进程、条数不超过 max_groups，
 * 不值得动共享内存）。进程重启即重新计时，语义上等价于重新开始追平。
 */
typedef struct PromoteSlot
{
    int64       group_id;       /* 0 = 空 */
    int64       term;
    uint64      slot_generation;
    TimestampTz first_try;      /* 本 term 首次发出升主前置；0 = 尚未发出 */
    bool        prepared;       /* 本 term 升主前置已返回 1，只差登记 */
    bool        force;          /* 已过截止期，下一轮走兜底 */
    bool        queued_logged;  /* "连接被别的组占着"只报一次 */
} PromoteSlot;

static PromoteSlot *promote_slots = NULL;
static int          promote_nslots = 0;

static PromoteSlot *
promote_slot_get(int64 group_id, int64 term)
{
    int          i;
    PromoteSlot *free_slot = NULL;
    RaftGroupCtx current;

    if (!raft_group_ctx(group_id, &current))
        return NULL;

    if (promote_slots == NULL)
    {
        promote_nslots = RAFT_MAX_GROUPS;
        promote_slots = (PromoteSlot *)
            MemoryContextAllocZero(TopMemoryContext,
                                   sizeof(PromoteSlot) * (Size) promote_nslots);
    }
    for (i = 0; i < promote_nslots; i++)
    {
        PromoteSlot *ps = &promote_slots[i];

        if (ps->group_id == group_id)
        {
            if (ps->term != term || ps->slot_generation != current.slot_generation)
            {
                memset(ps, 0, sizeof(PromoteSlot));
                ps->group_id = group_id;
                ps->term = term;
                ps->slot_generation = current.slot_generation;
            }
            return ps;
        }
        if (free_slot == NULL && ps->group_id == 0)
            free_slot = ps;
    }
    /*
     * 没有空槽：回收"组已不在、或本节点已不是该 term 的 leader"的槽。
     * 正常路径里槽在登记成功 / 丢领导权时就清了；漏网的是"当选后、登记前组被删"
     * —— 测试会反复建删组，不回收的话积满 max_groups 条之后升主就再也发不出去。
     */
    for (i = 0; free_slot == NULL && i < promote_nslots; i++)
    {
        PromoteSlot *ps = &promote_slots[i];
        RaftGroupCtx gctx;
        bool         stale = true;

        if (raft_group_ctx(ps->group_id, &gctx))
        {
            SpinLockAcquire(&gctx.cons->mutex);
            stale = !(gctx.cons->state == RAFT_LEADER && gctx.cons->current_term == ps->term &&
                      gctx.slot_generation == ps->slot_generation);
            SpinLockRelease(&gctx.cons->mutex);
        }
        if (stale)
        {
            memset(ps, 0, sizeof(PromoteSlot));
            free_slot = ps;
        }
    }
    if (free_slot != NULL)
    {
        free_slot->group_id = group_id;
        free_slot->term = term;
        free_slot->slot_generation = current.slot_generation;
    }
    return free_slot;
}

static void
promote_slot_clear(int64 group_id)
{
    int i;

    for (i = 0; promote_slots != NULL && i < promote_nslots; i++)
        if (promote_slots[i].group_id == group_id)
            memset(&promote_slots[i], 0, sizeof(PromoteSlot));
}

/*
 * data_group_promote_prepare — 上报前把本节点该分片"准备成主"（非阻塞）。
 *
 * 做的事在 partdist.pg_raft_promote_prepare_ex（见 pg_raft--1.0.sql）：把惰性回放追平到 Raft
 * 已提交位点、推进本地 WAL 位点、闭合 in-doubt 分布式事务、修分叉、认领无主 RUNNING。
 * 本函数只管"发出去、收回来、判截止期"。
 *
 * 返回 1 = 本 term 已准备好（可以登记）；0 = 还没好（在途 / 排队 / 没追平）；
 * -1 = 永不放行（没有本地副本 / 快路径分叉 / 收了 WAL 却没有回放槽位）。
 */
static int
data_group_promote_prepare(RaftGroupCtx *ctx, int64 term)
{
    PromoteSlot *ps = promote_slot_get(ctx->group_id, term);
    TimestampTz  now = GetCurrentTimestamp();
    char         sql[256];
    int          verdict = 0;

    RaftAsyncConn *pa;

    if (ps == NULL)
        return 0;               /* 按 max_groups 分配，不会满；防御 */
    if (ps->prepared)
        return 1;

    pa = aconn_pick(promote_pool, ctx->group_id, term);
    if (pa == NULL)
    {
        /* 池子里的连接全被别的组占着：排队，报一次 */
        if (!ps->queued_logged)
        {
            ps->queued_logged = true;
            elog(LOG, "pg_raft: 组 %lld term %lld 升主前置排队：%d 条连接都被别的组占用",
                 (long long) ctx->group_id, (long long) term, RAFT_ACONN_POOL);
        }
        return 0;
    }

    if (pa->state == RAFT_ACONN_BUSY)
    {
        PGresult     *res = NULL;
        RaftAconnPoll pr;

        if (pa->owner_group != ctx->group_id || pa->owner_term != term ||
            pa->owner_slot_generation != ctx->slot_generation)
        {
            /* 连接被别的组占着：排队。run 4 里这条静默路径让人查了半天，报一次 */
            if (!ps->queued_logged)
            {
                ps->queued_logged = true;
                elog(LOG, "pg_raft: 组 %lld term %lld 升主前置排队：连接被组 %lld term %lld 占用",
                     (long long) ctx->group_id, (long long) term,
                     (long long) pa->owner_group, (long long) pa->owner_term);
            }
            return 0;
        }

        pr = aconn_poll(pa, &res);
        if (pr == RAFT_ACONN_PENDING)
        {
            if (TimestampDifferenceExceeds(pa->started, now,
                                           RAFT_PROMOTE_INFLIGHT_MAX_MS))
            {
                elog(WARNING,
                     "pg_raft: 组 %lld 单次升主前置已运行超过 %d ms，取消后重来",
                     (long long) ctx->group_id, RAFT_PROMOTE_INFLIGHT_MAX_MS);
                aconn_reset(pa, true);
            }
            return 0;
        }
        if (pr == RAFT_ACONN_BROKEN)
        {
            elog(WARNING, "pg_raft: 升主前置连接失效(组 %lld): %s，下个 tick 重来",
                 (long long) ctx->group_id, PQerrorMessage(pa->conn));
            aconn_reset(pa, false);
            return 0;
        }

        if (res != NULL && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1)
        {
            verdict = atoi(PQgetvalue(res, 0, 0));
            elog(LOG, "pg_raft: 组 %lld term %lld 升主前置返回 %d（本次 %ld ms，本 term 首发至今 %ld ms）",
                 (long long) ctx->group_id, (long long) term, verdict,
                 (long) ((now - pa->started) / 1000),
                 ps->first_try ? (long) ((now - ps->first_try) / 1000) : 0L);
        }
        else
            elog(WARNING, "pg_raft: 升主前置执行失败(组 %lld): %s",
                 (long long) ctx->group_id,
                 res != NULL ? PQresultErrorMessage(res) : "无结果");
        if (res != NULL)
            PQclear(res);

        /*
         * ★ verdict < 0 = 永不放行（DTX_2PC_DESIGN.md §9.5 第 6 步 b / R-P4-15 / R-P7-1）。
         * 与"还没追平"不是一回事：追不平是暂时状态，可以兜底；分叉/无副本是已知事实，
         * 放行等于让一个已知有问题的副本当主。清掉计时，交给重做基线后再参选。
         */
        if (verdict < 0)
        {
            ps->first_try = 0;
            ps->force = false;
            return -1;
        }
        if (verdict == 1)
        {
            /* P7-N70：兜底轮也只有真正追平才返回 1（追不平不放行），这里不再是"跳过追平" */
            if (ps->force)
                elog(LOG,
                     "pg_raft: 组 %lld 升主前置超过截止期 %d ms 后追平完成，上报登记（P7-N70）",
                     (long long) ctx->group_id, pg_raft_promote_catchup_deadline_ms);
            ps->prepared = true;
            return 1;
        }

        /* verdict == 0：这一片没追平 */
        if (!ps->force && pg_raft_promote_catchup_deadline_ms > 0 &&
            ps->first_try != 0 &&
            TimestampDifferenceExceeds(ps->first_try, now,
                                       pg_raft_promote_catchup_deadline_ms))
        {
            ps->force = true;
            elog(WARNING,
                 "pg_raft: 组 %lld 升主前置超过 %d ms 仍未追平，转入兜底：继续追平，追平毫无进展则让位（P7-N70：追不平不放行）",
                 (long long) ctx->group_id, pg_raft_promote_catchup_deadline_ms);
        }
        /* 连接已回到 READY，本 tick 直接发下一轮 */
    }

    if (pa->state == RAFT_ACONN_BUSY)
        return 0;
    if (aconn_ensure(pa, "127.0.0.1", PostPortNumber, pg_raft_node_id) != 1)
        return 0;

    snprintf(sql, sizeof(sql),
             "SELECT partdist.pg_raft_promote_prepare_ex(%lld, %d, %s)",
             (long long) ctx->group_id, pg_raft_promote_catchup_slice_ms,
             ps->force ? "true" : "false");
    if (aconn_send(pa, sql, ctx->group_id, term))
    {
        if (ps->first_try == 0)
            ps->first_try = now;
        elog(LOG, "pg_raft: 组 %lld term %lld 升主前置已发出%s",
             (long long) ctx->group_id, (long long) term, ps->force ? "（兜底 force）" : "");
    }
    return 0;
}

/*
 * ★ P7-N58：收集本节点上"升主前置已完成、仍待登记、仍是同一任期 leader"的其他组，
 * 拼成批量登记的项（不含 self）。最多 RAFT_REPORT_PIGGYBACK_MAX 个 —— 批条目要装进
 * 768 字节的环条目。返回收集到的个数；items 总是初始化过，由调用方 pfree。
 */
#define RAFT_REPORT_PIGGYBACK_MAX 12

/*
 * 每条登记连接上在途批次捎带了哪些组（不含连接的 owner 组本身）。只在该连接仍 BUSY
 * 且 owner 与记录一致时有效 —— 连接被重置 / 复用后记录自然作废，不用到处挂钩清理。
 */
static int64 batch_owner_gid[RAFT_ACONN_POOL];
static int64 batch_owner_term[RAFT_ACONN_POOL];
static uint64 batch_owner_generation[RAFT_ACONN_POOL];
static uint64 batch_generation[RAFT_ACONN_POOL][RAFT_REPORT_PIGGYBACK_MAX];
static int   batch_n[RAFT_ACONN_POOL];
static int64 batch_gid[RAFT_ACONN_POOL][RAFT_REPORT_PIGGYBACK_MAX];
static int64 batch_term[RAFT_ACONN_POOL][RAFT_REPORT_PIGGYBACK_MAX];

static bool
batch_slot_valid(int k)
{
    /*
     * ★ P7-N71：在途超过两倍登记超时的批次不再算数 —— 正常情况下主人的 tick 30 s 就会
     * 取消重来；超过这个时长只能是没人来收结果了，别让被捎带的组为它干等。
     */
    return batch_n[k] > 0 &&
        report_pool[k].state == RAFT_ACONN_BUSY &&
        report_pool[k].owner_group == batch_owner_gid[k] &&
        report_pool[k].owner_term == batch_owner_term[k] &&
        report_pool[k].owner_slot_generation == batch_owner_generation[k] &&
        !TimestampDifferenceExceeds(report_pool[k].started, GetCurrentTimestamp(),
                                    2 * RAFT_REPORT_EXEC_TIMEOUT_MS);
}

/* 该组（该任期）自己是不是某条登记连接上在途语句的主人 */
static bool
group_owns_inflight_report(int64 gid, int64 term)
{
    int k;
    RaftGroupCtx ctx;
    if (!raft_group_ctx(gid, &ctx))
        return false;

    for (k = 0; k < RAFT_ACONN_POOL; k++)
        if (report_pool[k].state == RAFT_ACONN_BUSY &&
            report_pool[k].owner_group == gid && report_pool[k].owner_term == term &&
            report_pool[k].owner_slot_generation == ctx.slot_generation)
            return true;
    return false;
}

/*
 * ★ P7-N71（2026-10-05）：登记连接上的在途语句，主人已经不需要登记了（被别的批次捎带着
 * 登记完、report_pending 已清）⇒ 主人的 tick 再也不会来收这条连接的结果，连接永远 BUSY，
 * 上面记着的批次也永远"有效"，被它捎带的组一直以为"正被在途批次带着"而不自己报 ——
 * 实测组 107661 因此 15 分钟以上登记不上，读写全被闸门挡住。
 * 取消这条连接、作废批次记录；被捎带的组保持待登记，自己重报（重复提案由任期栅栏挡掉）。
 */
static void
report_sweep_orphan(int k)
{
    RaftAsyncConn *ra = &report_pool[k];
    RaftGroupCtx   c;

    if (ra->state != RAFT_ACONN_BUSY)
        return;
    if (raft_group_ctx(ra->owner_group, &c) &&
        c.slot_generation == ra->owner_slot_generation && c.g->report_pending)
        return;                 /* 主人还在等结果，交给它自己收 */
    elog(LOG, "pg_raft: 组 %lld 已登记完成，取消它挂在登记连接上的在途语句（被捎带的 %d 个组改为自己重报，P7-N71）",
         (long long) ra->owner_group, batch_n[k]);
    batch_n[k] = 0;
    aconn_reset(ra, true);
}

/* 该组（该任期）是否正被别的在途批次捎带着 */
static bool
group_in_inflight_batch(int64 gid, int64 term)
{
    int k;
    int j;
    RaftGroupCtx ctx;
    if (!raft_group_ctx(gid, &ctx))
        return false;

    for (k = 0; k < RAFT_ACONN_POOL; k++)
    {
        if (!batch_slot_valid(k))
            continue;
        for (j = 0; j < batch_n[k]; j++)
            if (batch_gid[k][j] == gid && batch_term[k][j] == term &&
                batch_generation[k][j] == ctx.slot_generation)
                return true;
    }
    return false;
}

/* 批次已提交：被捎带的组若仍在同一任期当 leader，就地清掉待登记 */
static void
batch_mark_registered(int k)
{
    int j;

    for (j = 0; j < batch_n[k]; j++)
    {
        RaftGroupCtx c;
        int          st;
        int64        t;

        if (!raft_group_ctx(batch_gid[k][j], &c) ||
            c.slot_generation != batch_generation[k][j])
            continue;
        SpinLockAcquire(&c.cons->mutex);
        st = c.cons->state;
        t = c.cons->current_term;
        SpinLockRelease(&c.cons->mutex);
        if (st == RAFT_LEADER && t == batch_term[k][j] && c.g->report_pending)
        {
            c.g->report_pending = false;
            promote_slot_clear(batch_gid[k][j]);
        }
    }
    batch_n[k] = 0;
}

static int
report_collect_piggyback(int64 self_gid, StringInfo items, int64 *gids, int64 *terms, uint64 *generations)
{
    int i;
    int n = 0;

    initStringInfo(items);
    for (i = 0; promote_slots != NULL && i < promote_nslots &&
                n < RAFT_REPORT_PIGGYBACK_MAX; i++)
    {
        PromoteSlot *ps = &promote_slots[i];
        RaftGroupCtx c;
        int          st;
        int64        t;
        int          k;
        int          m = 0;

        if (ps->group_id == 0 || ps->group_id == self_gid || !ps->prepared)
            continue;
        if (group_in_inflight_batch(ps->group_id, ps->term))
            continue;           /* 已经被别的在途批次带着 */
        if (group_owns_inflight_report(ps->group_id, ps->term))
            continue;           /* P7-N71：它自己有在途登记，结果得由它自己来收 */
        if (!raft_group_ctx(ps->group_id, &c) ||
            c.slot_generation != ps->slot_generation || !c.g->report_pending)
            continue;
        SpinLockAcquire(&c.cons->mutex);
        st = c.cons->state;
        t = c.cons->current_term;
        SpinLockRelease(&c.cons->mutex);
        if (st != RAFT_LEADER || t != ps->term)
            continue;
        if (c.g->n_members <= 0)
            continue;           /* 成员集未知的走单条入口（退化规则在那边） */

        appendStringInfo(items, "%s[%lld,%d,%lld,[", n ? "," : "",
                         (long long) ps->group_id, pg_raft_node_id, (long long) t);
        for (k = 0; k < c.g->n_members; k++)
            if (c.g->members[k] != pg_raft_node_id)
                appendStringInfo(items, "%s%d", m++ ? "," : "", c.g->members[k]);
        appendStringInfoString(items, "]]");
        gids[n] = ps->group_id;
        terms[n] = t;
        generations[n] = c.slot_generation;
        n++;
    }
    return n;
}

/*
 * 数据组新任 leader 向控制面登记（切主重构的上报半程，非阻塞）。
 *
 * BGW tick 上下文无 SPI，投递走 libpq：向 group 0 当前 leader（常态是 master）
 * 调 partdist.pg_raft_report_data_leader(gid, self, term, secondaries)。返回
 * >0（已登记）或 -1（无需登记）时清除 report_pending；0 或投递失败则保留标志，
 * 下个 tick 重试——控制面短暂无主/换主/网络抖动都天然容错。任期栅栏保证重复
 * 投递与迟到投递无害。
 */
static void
data_group_try_report(RaftGroupCtx *ctx)
{
    RaftAsyncConn *ra;
    RaftGroupCtx ctx0;
    int          leader0;
    int64        term;
    int          state;
    int          sec[RAFT_MAX_PEERS];
    int          n_sec = 0;
    int          i;
    int          slot = -1;
    char         arrbuf[192];
    char         sql[1024];
    int64        pb_gid[RAFT_REPORT_PIGGYBACK_MAX];
    int64        pb_term[RAFT_REPORT_PIGGYBACK_MAX];
    uint64       pb_generation[RAFT_REPORT_PIGGYBACK_MAX];
    int          n_pb = 0;
    int          off;
    PGresult    *res = NULL;
    RaftAconnPoll pr;
    int          cr;

    SpinLockAcquire(&ctx->cons->mutex);
    state = ctx->cons->state;
    term = ctx->cons->current_term;
    SpinLockRelease(&ctx->cons->mutex);
    if (state != RAFT_LEADER)
    {
        ctx->g->report_pending = false;
        promote_slot_clear(ctx->group_id);
        return;
    }

    if (!raft_group_ctx(RAFT_CONTROL_GROUP, &ctx0))
        return;
    SpinLockAcquire(&ctx0.cons->mutex);
    leader0 = ctx0.cons->leader_id;
    SpinLockRelease(&ctx0.cons->mutex);
    if (leader0 <= 0)
        return;                 /* 控制面暂无主，下个 tick 重试 */

    /*
     * ★ 与惰性回放 promotion 路径合流（DTX_2PC_DESIGN.md §0.0 第 6 步 a）。
     *
     * 上报**之前**先把本节点该分片的物理回放追平到 Raft 已提交位点，并闭合
     * in-doubt 分布式事务。没做完就不上报 —— 控制面 apply 是"登记 partition_map
     * → 翻 pg_dist_placement"一气呵成的，不上报就等于不翻路由，
     * "追不平不对外服务"这条承诺由此天然成立，且完全不阻塞 group 0。
     */
    {
        int pr = data_group_promote_prepare(ctx, term);

        if (pr < 0)
        {
            /* P7-N14：不可升主就别占着 leader 位 */
            raft_abdicate_unpromotable(ctx);
            promote_slot_clear(ctx->group_id);
            return;
        }
        if (pr != 1)
            return;             /* 还没好，保留 report_pending 下个 tick 继续 */
    }

    /* P7-N58：本组正被别的在途批次捎带着 ⇒ 等那一批的结果，别再自己另提一遍 */
    if (group_in_inflight_batch(ctx->group_id, term))
        return;

    /* P7-N54：从登记连接池挑一条；全被别的组占着就排队 */
    ra = aconn_pick(report_pool, ctx->group_id, term);
    if (ra == NULL)
        return;

    /* 登记连接上若挂着本组本 term 的在途登记：只收结果 */
    if (ra->state == RAFT_ACONN_BUSY)
    {
        if (ra->owner_group != ctx->group_id || ra->owner_term != term ||
            ra->owner_slot_generation != ctx->slot_generation)
            return;             /* 别的组在登记：排队 */

        for (i = 0; i < n_peers; i++)
            if (peers[i].node_id == ra->target_node)
            {
                slot = i;
                break;
            }

        pr = aconn_poll(ra, &res);
        if (pr == RAFT_ACONN_PENDING)
        {
            if (TimestampDifferenceExceeds(ra->started, GetCurrentTimestamp(),
                                           RAFT_REPORT_EXEC_TIMEOUT_MS))
            {
                elog(WARNING,
                     "pg_raft: group %lld 向控制面(node %d)登记超过 %d ms 未返回，取消后重来",
                     (long long) ctx->group_id, ra->target_node,
                     RAFT_REPORT_EXEC_TIMEOUT_MS);
                aconn_reset(ra, true);
                if (slot >= 0)
                    peer_mark_result(&peers[slot], false);
            }
            return;
        }
        if (pr == RAFT_ACONN_BROKEN)
        {
            elog(WARNING, "pg_raft: group %lld 登记连接失效: %s，下个 tick 重试",
                 (long long) ctx->group_id, PQerrorMessage(ra->conn));
            aconn_reset(ra, false);
            if (slot >= 0)
                peer_mark_result(&peers[slot], false);
            return;
        }
        if (res != NULL && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1)
        {
            long long v = atoll(PQgetvalue(res, 0, 0));

            if (v != 0)
            {
                int bk = (int) (ra - report_pool);

                /* P7-N58：批次已提交（或全部无需登记）⇒ 被捎带的组一并清掉待登记 */
                if (bk >= 0 && bk < RAFT_ACONN_POOL && batch_n[bk] > 0 &&
                    batch_owner_gid[bk] == ctx->group_id &&
                    batch_owner_term[bk] == term &&
                    batch_owner_generation[bk] == ctx->slot_generation)
                    batch_mark_registered(bk);
                ctx->g->report_pending = false;
                promote_slot_clear(ctx->group_id);
                elog(LOG,
                     "pg_raft: group %lld leader node %d term %lld 已向控制面(node %d)登记 (ret=%lld)",
                     (long long) ctx->group_id, pg_raft_node_id,
                     (long long) term, ra->target_node, v);
            }
            if (slot >= 0)
                peer_mark_result(&peers[slot], true);
        }
        else
        {
            elog(WARNING, "pg_raft: group %lld 登记执行失败: %s",
                 (long long) ctx->group_id,
                 res != NULL ? PQresultErrorMessage(res) : "无结果");
            if (slot >= 0)
                peer_mark_result(&peers[slot], false);
        }
        if (res != NULL)
            PQclear(res);
        return;
    }

    /*
     * secondaries = 本组成员集去掉自己。成员集未知（hearsay 自动建组，members
     * 为空）时退化为"全体 peers 去掉自己与协调节点"——协调节点永不作数据副本。
     */
    if (ctx->g->n_members > 0)
    {
        for (i = 0; i < ctx->g->n_members && n_sec < RAFT_MAX_PEERS; i++)
            if (ctx->g->members[i] != pg_raft_node_id)
                sec[n_sec++] = ctx->g->members[i];
    }
    else
    {
        for (i = 0; i < n_peers && n_sec < RAFT_MAX_PEERS; i++)
            if (peers[i].node_id != pg_raft_node_id &&
                peers[i].node_id != pg_raft_coordinator_node_id)
                sec[n_sec++] = peers[i].node_id;
    }

    off = snprintf(arrbuf, sizeof(arrbuf), "ARRAY[");
    for (i = 0; i < n_sec && off < (int) sizeof(arrbuf) - 16; i++)
        off += snprintf(arrbuf + off, sizeof(arrbuf) - off, "%s%d",
                        i ? "," : "", sec[i]);
    snprintf(arrbuf + off, sizeof(arrbuf) - off, "]::int[]");

    snprintf(sql, sizeof(sql),
             "SELECT partdist.pg_raft_report_data_leader(%lld, %d, %lld, %s)",
             (long long) ctx->group_id, pg_raft_node_id, (long long) term, arrbuf);

    /*
     * ★ P7-N58：捎带。本节点上还有别的组升主前置已完成、只差登记 ⇒ 合成一次批量登记
     * （master 侧合成一条控制面条目）。被捎带的组照样留着 report_pending，下个 tick
     * 自己再报一次时 master 按任期栅栏直接回 -1（一次 SPI 查询，不进日志）。
     */
    {
        StringInfoData items;
        int            extra;

        extra = report_collect_piggyback(ctx->group_id, &items, pb_gid, pb_term, pb_generation);
        n_pb = extra;

        if (extra > 0)
        {
            char one[256];
            int  k;

            /* 本组放第一项（批条目装不下时先保本组） */
            snprintf(one, sizeof(one), "[%lld,%d,%lld,[", (long long) ctx->group_id,
                     pg_raft_node_id, (long long) term);
            for (k = 0; k < n_sec; k++)
                snprintf(one + strlen(one), sizeof(one) - strlen(one), "%s%d",
                         k ? "," : "", sec[k]);
            strlcat(one, "]]", sizeof(one));
            snprintf(sql, sizeof(sql),
                     "SELECT partdist.pg_raft_report_data_leader_batch('[%s,%s]')",
                     one, items.data);
        }
        pfree(items.data);
    }

    for (i = 0; i < n_peers; i++)
        if (peers[i].node_id == leader0)
        {
            slot = i;
            break;
        }
    if (slot < 0)
        return;

    if (peer_in_backoff(&peers[slot]))
        return;

    cr = aconn_ensure(ra, peers[slot].host, peers[slot].port, leader0);
    if (cr < 0)
    {
        peer_mark_result(&peers[slot], false);
        return;
    }
    if (cr == 0)
        return;                 /* 握手未完，下个 tick 再推 */
    batch_n[(int) (ra - report_pool)] = 0;     /* 这条连接上的旧批次记录作废 */
    if (aconn_send(ra, sql, ctx->group_id, term) && n_pb > 0)
    {
        int bk = (int) (ra - report_pool);

        batch_owner_gid[bk] = ctx->group_id;
        batch_owner_term[bk] = term;
        batch_owner_generation[bk] = ctx->slot_generation;
        memcpy(batch_generation[bk], pb_generation, sizeof(uint64) * n_pb);
        memcpy(batch_gid[bk], pb_gid, sizeof(int64) * n_pb);
        memcpy(batch_term[bk], pb_term, sizeof(int64) * n_pb);
        batch_n[bk] = n_pb;
        elog(LOG, "pg_raft: group %lld 登记捎带本节点另外 %d 个待登记的组（P7-N58）",
             (long long) ctx->group_id, n_pb);
    }
}


/*
 * ★ P7-N26（2026-09-18）：当选即把本组的复制增量下界抬到**日志里最后一条数据条目**。
 *
 * last_data_plsn 是运行期游标，只在"本节点当 leader、propose 成功"时推进；它**不随
 * 丢主清零**。于是一个当过主、又当回主的节点，拿着上一任期的旧值开写：
 * replicate_group_upto 从 旧值+1 起把**前任主写的整段尾巴**（本节点早已作为 follower
 * 收进日志）逐条重新 propose，每条一次同步往返，全程持着复制认领位 —— 此间所有写入
 * 排队等认领位，超 60 s 即 `等待组 N 的复制认领位超过 60000 ms，prepare 失败`。
 * 实测（N25 回归 [5]，组 102768）：A 在 term 3 把 B 在 term 2 写的 plsn 140–216 共 77 条
 * 原样重提，fileset 交接广播卡了 110 s，协调者那笔 INSERT 失败。
 *
 * 那段尾巴已在本节点日志里，新 leader 的常规 AppendEntries（init_leader_replication 设好
 * next_index）自会把它复制齐，不需要也不应该作为新条目再提一遍。只抬不降：环里找不到
 * 数据条目（全被挤出窗口）时维持原值，退回修前行为（多提几条，正确性无损）。
 * BGW 可调：纯共享内存，环内读取不走 SPI（与 replicate_group_upto 的回推同一写法）。
 */
static void
data_group_refresh_last_plsn(RaftGroupCtx *ctx)
{
    int64   p;
    int64   last = 0;

    SpinLockAcquire(&ctx->log->mutex);
    for (p = ctx->log->last_log_index; p > 0 &&
         p > ctx->log->last_log_index - RAFT_LOG_CAPACITY; p--)
    {
        RaftLogEntry e;

        if (log_get_entry_locked(ctx, p, &e) &&
            strcmp(e.op_type, RAFT_OP_PARWAL) == 0)
        {
            last = entry_partition_lsn(e.payload);
            break;
        }
    }
    SpinLockRelease(&ctx->log->mutex);

    if (last > ctx->g->last_data_plsn)
    {
        elog(LOG, "pg_raft: 组 %lld 当选后把复制下界从 plsn %lld 抬到 %lld"
             "（前任写的尾巴已在本节点日志里，由常规 AppendEntries 复制，不再逐条重提）",
             (long long) ctx->group_id, (long long) ctx->g->last_data_plsn,
             (long long) last);
        ctx->g->last_data_plsn = last;
    }
}

static void
start_election(RaftGroupCtx *ctx, bool forced)
{
    volatile int64 term = 0;
    int64 prevote_term = -1;
    int64 last_log_idx = 0;
    int64 last_log_term = 0;
    int   votes = 1;
    int   majority = cluster_majority(ctx);
    uint32 vote_nodes[RAFT_MAX_PEERS];
    RaftMembershipMachine machine;
    LOCKTAG outer_lock = raft_transition_lock(ctx);
    char  msg[160];
    int   i;
    volatile bool won = false;
    volatile bool election_allowed = false;

    if (!raft_admission_healthy(ctx) ||
        !group_has_member(ctx, pg_raft_node_id) || majority <= 0)
        return;
    SpinLockAcquire(&ctx->log->mutex);
    won = group_membership_machine_locked(ctx, &machine);
    SpinLockRelease(&ctx->log->mutex);
    if (!won || raft_membership_is_voter(&machine.effective,
                                          (uint32) pg_raft_node_id) != 1)
        return;
    won = false;
    vote_nodes[0] = (uint32) pg_raft_node_id;

    /*
     * ★ P7-N50（2026-10-03）：PreVote（Raft 论文第 9.6 节）。
     *
     * 演示二实测：断电的 w2 拉起来后，自动归队的批量重供把各节点 CPU 吃满，w2 19 s 没收到心跳，
     * 超时竞选、把任期加一 —— 现任 leader 一收到更高任期就下台，w2 以 3/3 票拿走 32 个组的主，
     * 刚恢复的集群又是一轮全面切主、重供。Raft 原文管这叫 disruptive server。
     *
     * 做法：真选举之前先**预选**：带"假如我竞选的任期 term+1"问一圈，**谁都不改状态**；
     * 对方在一个选举超时之内收到过现任 leader 的心跳（或自己就是 leader）就不支持。
     * 预选凑不齐多数派就不竞选、任期不动，等现任 leader 的心跳把自己拉回来。
     * 受控切主（pg_raft_group_campaign ⇒ forced）照旧直接选，不走预选。
     */
    if (!forced)
    {
        int64 cur_term;
        int   pre = 1;
        uint32 pre_nodes[RAFT_MAX_PEERS];

        pre_nodes[0] = (uint32) pg_raft_node_id;

        SpinLockAcquire(&ctx->log->mutex);
        current_last_log_info_locked(ctx, &last_log_idx, &last_log_term);
        SpinLockRelease(&ctx->log->mutex);
        SpinLockAcquire(&ctx->cons->mutex);
        cur_term = ctx->cons->current_term;
        SpinLockRelease(&ctx->cons->mutex);
        if (cur_term < 0 || cur_term == PG_INT64_MAX)
            return;
        prevote_term = cur_term;

        snprintf(msg, sizeof(msg), "PV %lld %d %lld %lld %lld",
                 (long long) (cur_term + 1), pg_raft_node_id,
                 (long long) last_log_idx, (long long) last_log_term,
                 (long long) ctx->group_id);
        for (i = 0; i < n_peers; i++)
        {
            int64 rt = 0;
            int   granted = 0;

            if (peers[i].node_id == pg_raft_node_id ||
                raft_membership_is_voter(&machine.effective,
                                         (uint32) peers[i].node_id) != 1)
                continue;
            if (!send_rpc_msg(&peers[i], msg, &rt, &granted))
                continue;
            if (rt > cur_term + 1)
            {
                step_down_if_higher(ctx, rt);
                return;
            }
            if (granted && rt >= 0 && rt <= cur_term)
            {
                if (pre >= RAFT_MAX_PEERS)
                    return;
                pre_nodes[pre++] = (uint32) peers[i].node_id;
            }
        }
        if (!group_membership_quorum(&machine, pre_nodes, pre))
        {
            SpinLockAcquire(&ctx->cons->mutex);
            reset_election_deadline_locked(ctx);
            SpinLockRelease(&ctx->cons->mutex);
            elog(DEBUG1, "pg_raft: group %lld node %d 预选只得 %d/%d 票（现任 leader 仍在），不竞选",
                 (long long) ctx->group_id, pg_raft_node_id, pre, majority);
            return;
        }
    }

    SpinLockAcquire(&ctx->log->mutex);
    ctx->log->repl_inited = false;
    current_last_log_info_locked(ctx, &last_log_idx, &last_log_term);
    SpinLockRelease(&ctx->log->mutex);

    raft_transition_acquire(&outer_lock);
    PG_TRY();
    {
        bool admission = refresh_control_genesis();
        bool same_config;

        SpinLockAcquire(&ctx->log->mutex);
        same_config = group_membership_matches_locked(ctx, &machine);
        SpinLockRelease(&ctx->log->mutex);
        SpinLockAcquire(&ctx->cons->mutex);
        election_allowed = admission && same_config && !ctx->g->hs_failed &&
            !ctx->g->physical_conflict_pending && group_has_member(ctx, pg_raft_node_id) &&
            ctx->cons->current_term >= 0 && ctx->cons->current_term < PG_INT64_MAX &&
            (forced || (ctx->cons->current_term == prevote_term &&
                        ctx->cons->state != RAFT_LEADER &&
                        (ctx->cons->leader_id == 0 || ctx->cons->last_leader_contact == 0 ||
                         TimestampDifferenceExceeds(ctx->cons->last_leader_contact,
                                                    GetCurrentTimestamp(),
                                                    pg_raft_election_timeout_ms))));
        if (election_allowed)
        {
            ctx->cons->current_term += 1;
            ctx->cons->state = RAFT_CANDIDATE;
            ctx->cons->voted_for = pg_raft_node_id;
            ctx->cons->leader_id = 0;
            term = ctx->cons->current_term;
            reset_election_deadline_locked(ctx);
        }
        SpinLockRelease(&ctx->cons->mutex);
        if (election_allowed && !persist_hard_state_unlocked(ctx))
            election_allowed = false;
    }
    PG_FINALLY();
    {
        raft_transition_release(&outer_lock);
    }
    PG_END_TRY();
    if (!election_allowed)
        return;

    elog(LOG, "pg_raft: group %lld node %d 发起选举 term=%ld (需 %d 票)",
         (long long) ctx->group_id, pg_raft_node_id, (long) term, majority);

    snprintf(msg, sizeof(msg), "RV %lld %d %lld %lld %lld",
             (long long) term, pg_raft_node_id,
             (long long) last_log_idx, (long long) last_log_term,
             (long long) ctx->group_id);

    for (i = 0; i < n_peers; i++)
    {
        int64 rt = 0;
        int   granted = 0;

        if (peers[i].node_id == pg_raft_node_id ||
            raft_membership_is_voter(&machine.effective,
                                     (uint32) peers[i].node_id) != 1)
            continue;

        if (!send_rpc_msg(&peers[i], msg, &rt, &granted))
            continue;

        if (rt > term)
        {
            step_down_if_higher(ctx, rt);
            return;
        }
        if (granted && rt == term)
        {
            if (votes >= RAFT_MAX_PEERS)
                return;
            vote_nodes[votes++] = (uint32) peers[i].node_id;
        }
    }

    if (group_membership_quorum(&machine, vote_nodes, votes))
    {
        raft_transition_acquire(&outer_lock);
        PG_TRY();
        {
            bool admission = refresh_control_genesis();
            bool same_config;

            SpinLockAcquire(&ctx->log->mutex);
            same_config = group_membership_matches_locked(ctx, &machine);
            SpinLockRelease(&ctx->log->mutex);
            SpinLockAcquire(&ctx->cons->mutex);
            if (admission && same_config && !ctx->g->hs_failed &&
                !ctx->g->physical_conflict_pending && group_has_member(ctx, pg_raft_node_id) &&
                ctx->cons->state == RAFT_CANDIDATE &&
                ctx->cons->current_term == term)
            {
                ctx->cons->state = RAFT_LEADER;
                ctx->cons->leader_id = pg_raft_node_id;
                won = true;
            }
            SpinLockRelease(&ctx->cons->mutex);
        }
        PG_FINALLY();
        {
            raft_transition_release(&outer_lock);
        }
        PG_END_TRY();
    }

    if (won)
    {
        elog(LOG, "pg_raft: group %lld node %d 当选 LEADER term=%ld (%d/%d 票)",
             (long long) ctx->group_id, pg_raft_node_id, (long) term,
             votes, group_cluster_size(ctx));
        if (!persist_hard_state_unlocked(ctx))
            return;
        init_leader_replication(ctx);
        if (ctx->group_id != RAFT_CONTROL_GROUP)
            data_group_refresh_last_plsn(ctx);
        send_heartbeats(ctx);

        /*
         * 切主重构：数据组自治选出新 leader 后须向控制面登记（分区副本/节点信息
         * 上报 master，master 落到路由层）。BGW tick 无 SPI，登记走 libpq 投递，
         * 这里只置标志，由 group_tick 重试直到送达。
         */
        if (ctx->group_id != RAFT_CONTROL_GROUP)
            ctx->g->report_pending = true;
    }
}

/* Establish a current-term committed prefix after every control election,
 * including an entirely committed old-term log. The SQL endpoint validates
 * the expected term and reuses durable current-term work, so connection loss
 * does not cause a fresh NOOP on each retry. This BGW has no SQL transaction;
 * its memory read is only a scheduling hint, never a durability proof. */
static void
ctrl_commit_tail_noop(RaftGroupCtx *ctx)
{
    static TimestampTz last_try = 0;
    TimestampTz now = GetCurrentTimestamp();
    int64 term, commit_idx;
    bool current;
    RaftLogEntry entry;
    char query[160];

    if (ctrl_noop_aconn.state == RAFT_ACONN_BUSY)
    {
        PGresult *res = NULL;
        RaftAconnPoll pr = aconn_poll(&ctrl_noop_aconn, &res);

        if (pr == RAFT_ACONN_PENDING)
        {
            if (TimestampDifferenceExceeds(ctrl_noop_aconn.started, now,
                                           RAFT_PROMOTE_INFLIGHT_MAX_MS))
            {
                elog(WARNING, "pg_raft: control term barrier response timed out; outcome unknown");
                aconn_reset(&ctrl_noop_aconn, true);
            }
            return;
        }
        if (pr == RAFT_ACONN_BROKEN)
        {
            elog(WARNING, "pg_raft: control term barrier connection lost; outcome unknown");
            aconn_reset(&ctrl_noop_aconn, false);
            return;
        }
        if (res != NULL && PQresultStatus(res) == PGRES_TUPLES_OK &&
            PQntuples(res) == 1 && !PQgetisnull(res, 0, 0) &&
            atoll(PQgetvalue(res, 0, 0)) > 0)
            elog(LOG, "pg_raft: control term barrier committed at index %s",
                 PQgetvalue(res, 0, 0));
        else
            elog(LOG, "pg_raft: control term barrier unconfirmed; retry after leader/quorum recovery");
        if (res != NULL)
            PQclear(res);
        return;
    }

    SpinLockAcquire(&ctx->cons->mutex);
    term = ctx->cons->current_term;
    SpinLockRelease(&ctx->cons->mutex);
    SpinLockAcquire(&ctx->log->mutex);
    commit_idx = ctx->log->commit_index;
    current = commit_idx > 0 && log_get_entry_locked(ctx, commit_idx, &entry) &&
              entry.term == term;
    SpinLockRelease(&ctx->log->mutex);
    if (current || term <= 0)
        return;
    if (last_try != 0 && !TimestampDifferenceExceeds(last_try, now, RAFT_CTRL_NOOP_RETRY_MS))
        return;
    last_try = now;
    if (aconn_ensure(&ctrl_noop_aconn, "127.0.0.1", PostPortNumber, pg_raft_node_id) != 1)
        return;
    snprintf(query, sizeof(query),
             "SELECT partdist.pg_raft_control_term_barrier(%lld)::text", (long long) term);
    (void) aconn_send(&ctrl_noop_aconn, query, RAFT_CONTROL_GROUP, term);
}

/* 单组的一次状态机推进 */
static void
group_tick(RaftGroupCtx *ctx)
{
    int         state;
    TimestampTz deadline;
    TimestampTz now;
    bool        campaign;

    /* A removed leader may finish only its already appended FINAL, in the
     * original term. It cannot campaign or append subsequent user work. */
    if (!group_has_member(ctx, pg_raft_node_id))
    {
        RaftMembershipMachine machine;
        bool finishing = false;
        int64 term;
        SpinLockAcquire(&ctx->cons->mutex);
        state = ctx->cons->state;
        term = ctx->cons->current_term;
        SpinLockRelease(&ctx->cons->mutex);
        if (state == RAFT_LEADER && ctx->group_id == RAFT_CONTROL_GROUP &&
            raft_membership_protocol_active(0))
        {
            SpinLockAcquire(&ctx->log->mutex);
            finishing = group_membership_machine_locked(ctx, &machine) &&
                        raft_control_outgoing_leader_pending(&machine, pg_raft_node_id, term);
            SpinLockRelease(&ctx->log->mutex);
        }
        if (!finishing)
        {
            control_step_down_removed(ctx);
            return;
        }
    }

    /*
     * 先从文件恢复 HardState（只读文件、无 SPI，BGW 可做）。否则重启后 BGW
     * 可能在任何 SQL 路径触发恢复之前就发起选举，把全零的 term/commit/
     * last_applied 持久化回文件，抹掉真实历史。
     */
    restore_hard_state_if_needed(ctx);
    /* The BGW has no SQL transaction for restoration; an unrestored log
     * cannot safely be used for campaigning or heartbeats. */
    if (!raft_hardstate_healthy(ctx) || !raft_log_is_restored(ctx))
        return;

    now = GetCurrentTimestamp();

    SpinLockAcquire(&ctx->cons->mutex);
    state = ctx->cons->state;
    deadline = ctx->cons->election_deadline;
    if (deadline == 0)
    {
        reset_election_deadline_locked(ctx);
        deadline = ctx->cons->election_deadline;
    }
    campaign = ctx->cons->campaign_pending;
    ctx->cons->campaign_pending = false;
    SpinLockRelease(&ctx->cons->mutex);

    if (state == RAFT_LEADER)
    {
        ctx->g->leader_seen_at = now;   /* P7-N62 */
        send_heartbeats(ctx);
        if (ctx->group_id != RAFT_CONTROL_GROUP && ctx->g->report_pending)
            data_group_try_report(ctx);
        else if (ctx->group_id == RAFT_CONTROL_GROUP)
            ctrl_commit_tail_noop(ctx);     /* P7-N39 */
        return;
    }

    /* P7-N57：已知没有本地分片的成员不主动竞选（受控切主 campaign 照旧） */
    if (!campaign && now >= deadline && ctx->group_id != RAFT_CONTROL_GROUP &&
        ctx->g->no_local_shard)
    {
        SpinLockAcquire(&ctx->cons->mutex);
        reset_election_deadline_locked(ctx);
        SpinLockRelease(&ctx->cons->mutex);
        return;
    }

    if (campaign || now >= deadline)
        start_election(ctx, campaign);
}

/*
 * BGW 的一次 tick：多路复用全部活跃组。
 * 控制面（group 0）永远第一个推进，保证其行为与组化前一致。
 */
static void
pg_raft_consensus_tick_pinned(void)
{
    int i;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        return;

    parse_peers();
    /* Recovery also runs when no peer is currently reachable/configured. */
    restore_async_tick();
    if (n_peers == 0)
        return;

    /* P7-N4：先清掉已失主 / 已换 term 的组留下的在途升主前置与登记 */
    promote_async_sweep();

    {
        /*
         * ★ P7-N17 仪表：一次 tick 串行推进全部组，任何一个组的同步 RPC 被慢 peer
         * 拖住，本节点作为 leader 的**所有组**心跳都断档。run 4 里 group 0 每 15 s
         * 改选一次、数据组新主登记不上，日志里却没有任何一行能说明"tick 卡了多久"。
         * 超过选举超时的一半就 WARNING（10 s 限流），并点名最慢的组。
         */
        TimestampTz t0 = GetCurrentTimestamp();
        TimestampTz t_prev = t0;
        long        slowest_ms = 0;
        int64       slowest_gid = 0;
        static TimestampTz last_stall_warn = 0;
        long        total_ms;
        long        flush_ms = 0;

        hb_begin();             /* P7-N41：纯心跳先收集，循环后按对端合并发送 */
        for (i = 0; i < RAFT_MAX_GROUPS; i++)
        {
            RaftGroupState *g = &RaftGroups->groups[i];
            RaftGroupCtx    ctx;
            TimestampTz     t_now;
            long            ms;

            if (!raft_group_ctx_slot((int) (g - RaftGroups->groups), &ctx))
                continue;

            group_tick(&ctx);

            t_now = GetCurrentTimestamp();
            ms = (long) ((t_now - t_prev) / 1000);
            if (ms > slowest_ms)
            {
                slowest_ms = ms;
                slowest_gid = g->group_id;
            }
            t_prev = t_now;
        }
        {
            TimestampTz tf = GetCurrentTimestamp();

            hb_flush();
            t_prev = GetCurrentTimestamp();
            flush_ms = (long) ((t_prev - tf) / 1000);
        }
        total_ms = (long) ((t_prev - t0) / 1000);
        if (total_ms > pg_raft_election_timeout_ms / 2 &&
            (last_stall_warn == 0 || TimestampDifferenceExceeds(last_stall_warn, t_prev, 10000)))
        {
            last_stall_warn = t_prev;
            elog(WARNING,
                 "pg_raft: 共识 tick 耗时 %ld ms（选举超时 %d ms）：最慢的组 %lld 占 %ld ms，合并心跳往返 %ld ms；"
                 "期间本节点作为 leader 的各组心跳断档，follower 可能超时改选（P7-N17：同步 RPC 被慢 peer 拖住 / CPU 饱和）",
                 total_ms, pg_raft_election_timeout_ms, (long long) slowest_gid, slowest_ms, flush_ms);
        }
    }
}

void
pg_raft_consensus_tick(void)
{
    raft_pins_scope_begin();
    PG_TRY();
    {
        pg_raft_consensus_tick_pinned();
    }
    PG_FINALLY();
    {
        raft_pins_scope_end();
    }
    PG_END_TRY();
}

/*
 * pg_raft_consensus_apply_all_data — 遍历全部数据组做一次 apply drain。
 * 专供 topology monitor 的心跳 tick 调用（外层已包好事务）；与
 * group_apply_pending 的认领机制天然互斥，和 RPC backend 并发安全。
 */
void
pg_raft_consensus_apply_all_data(void)
{
    int i;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        return;

    for (i = 0; i < RAFT_MAX_GROUPS; i++)
    {
        RaftGroupState *g = &RaftGroups->groups[i];
        RaftGroupCtx    ctx;

        if (!raft_group_ctx_slot((int) (g - RaftGroups->groups), &ctx) ||
            ctx.group_id == RAFT_CONTROL_GROUP)
            continue;
        group_apply_pending(&ctx);
    }
}

/* ---- Propose（Leader client backend 调用） ---- */

/* 同步复制单条日志；返回收到确认的节点数（含 Leader 自身） */
static int
sync_replicate_index(RaftGroupCtx *ctx, int64 idx, int64 term)
{
    RaftLogEntry entry;
    int64        prev_idx;
    int64        prev_term = 0;
    int64        leader_commit;
    int          acks = group_has_member(ctx, pg_raft_node_id) ? 1 : 0;
    int          i;
    char        *data_hex = NULL;

    SpinLockAcquire(&ctx->log->mutex);
    if (!log_get_entry_locked(ctx, idx, &entry))
    {
        SpinLockRelease(&ctx->log->mutex);
        return 0;
    }
    prev_idx = idx - 1;
    if (prev_idx > 0)
    {
        RaftLogEntry *pe = log_slot(ctx, prev_idx);
        if (pe->index == prev_idx)
            prev_term = pe->term;
    }
    leader_commit = ctx->log->commit_index;
    if (!ctx->log->repl_inited)
    {
        int64 last = ctx->log->last_log_index + 1;
        int   j;

        for (j = 0; j < RAFT_MAX_PEERS; j++)
        {
            ctx->log->peer_next_index[j] = last;
            ctx->log->peer_match_index[j] = 0;
        }
        ctx->log->repl_inited = true;
    }
    SpinLockRelease(&ctx->log->mutex);

    /* 只有 parwal 数据条目才需要随行字节；组内的其它条目按普通描述符复制 */
    if (strcmp(entry.op_type, RAFT_OP_PARWAL) == 0)
    {
        data_hex = raft_journal_data_hex(ctx, &entry);
        if (data_hex == NULL)
        {
            elog(WARNING,
                 "pg_raft: group %lld 无法读取 idx=%lld 对应的 parwal 记录，放弃复制",
                 (long long) ctx->group_id, (long long) idx);
            return 0;
        }
    }

    for (i = 0; i < n_peers; i++)
    {
        int64 rt = 0;
        int   ok = 0;

        if (!peer_replication_target(ctx, i) || !group_has_member(ctx, peers[i].node_id))
            continue;

        if (!send_append_entries_rpc(ctx, &peers[i], term, pg_raft_node_id,
                                     prev_idx, prev_term, leader_commit,
                                     entry.index, entry.term,
                                     entry.op_type, entry.payload, data_hex,
                                     &rt, &ok))
            continue;

        if (rt > term)
        {
            step_down_if_higher(ctx, rt);
            break;
        }
        if (ok && rt == term)
        {
            if (!raft_record_peer_match(ctx, i, term, idx, true))
                break;
            /* An outgoing member may still receive the entry for catch-up,
             * but its ACK is not a vote in the current configuration. */
            if (group_has_member(ctx, peers[i].node_id))
                acks++;
            if (raft_membership_protocol_active(ctx->group_id))
            {
                int64 candidate;

                SpinLockAcquire(&ctx->log->mutex);
                candidate = compute_new_commit_index(ctx, term);
                SpinLockRelease(&ctx->log->mutex);
                if (candidate >= idx)
                    break;      /* both sides, when the effective config is JOINT */
            }
        }
    }
    if (data_hex != NULL)
        pfree(data_hex);
    return acks;
}

/*
 * 提交后尽力推送到所有可达 Follower（不仅多数派）。
 * 控制面元数据应在各存活节点最终一致，便于任意节点当选 Leader 后接管。
 */
static void
flush_replication(RaftGroupCtx *ctx, int64 idx, int64 term)
{
    int round;
    int i;

    /* At most one voter catch-up pass after commit. Background replication
     * drains every target; a learner is not part of a client's completion
     * barrier. Ten synchronous rounds could turn a committed result into a
     * caller timeout solely because a nonvoter's diagnostic SQL was locked. */
    for (round = 0; round < 1; round++)
    {
        bool pending = false;

        for (i = 0; i < n_peers; i++)
        {
            int64 match;

            if (!peer_replication_target(ctx, i) || !group_has_member(ctx, peers[i].node_id))
                continue;
            /* P7-N114：刚在批量复制里掉队的成员不陪着等，交给后台追平 */
            if (i < RAFT_MAX_PEERS && peer_straggle_until[i] != 0 &&
                GetCurrentTimestamp() < peer_straggle_until[i])
                continue;

            SpinLockAcquire(&ctx->log->mutex);
            match = ctx->log->peer_match_index[i];
            if (match < idx)
            {
                if (ctx->log->peer_next_index[i] > idx)
                    ctx->log->peer_next_index[i] = idx;
                pending = true;
            }
            SpinLockRelease(&ctx->log->mutex);

            if (match < idx)
                replicate_to_peer(ctx, i);
        }

        if (!pending)
            break;
    }
}

/* A failed/late RPC is an unknown outcome, not authority to reuse an index.
 * Keep the local suffix until a legitimate higher-term leader reconciles it.
 * Retention consumes ring capacity and can cause backpressure during quorum
 * loss; dropping it here violated Leader Append-Only and reused (term,index).
 */
static void
note_unconfirmed_entry(RaftGroupCtx *ctx, int64 idx)
{
    elog(LOG, "pg_raft: group %lld retains unconfirmed log index %lld; outcome unknown",
         (long long) ctx->group_id, (long long) idx);
}

static int64
group_propose(RaftGroupCtx *ctx, const char *op_type, const char *payload)
{
    int64 idx;
    int64 term;
    int64 committed_upto;
    int64 candidate_commit;
    int   acks;
    int   majority;
    bool  is_leader;
    bool  already_committed = false;
    char *record_hex = NULL;

    /* Defense in depth: never append an unsafe membership change, including
     * callers other than the SQL wrapper. */
    if (strcmp(op_type, RAFT_OP_CONFIG) == 0)
        return 0;
    /* Node identity changes need their own pre-append validation and exact
     * committed-record projection. Until that path exists, even internal
     * callers cannot place an arbitrary payload into the control journal. */
    if ((strcmp(op_type, "OP_NODE_IDENTITY") == 0 && !node_identity_api_active) ||
        (strcmp(op_type, PG_RAFT_OP_GROUP_ALLOCATE) == 0 &&
         !allocation_request_api_active))
        return 0;

    SpinLockAcquire(&ctx->cons->mutex);
    is_leader = (ctx->cons->state == RAFT_LEADER && !ctx->g->hs_failed &&
                 !ctx->g->physical_conflict_pending);
    SpinLockRelease(&ctx->cons->mutex);
    if (!is_leader)
        return 0;

    if (!restore_persistent_log_if_needed(ctx) || !raft_admission_healthy(ctx) ||
        !group_has_member(ctx, pg_raft_node_id))
        return 0;
    parse_peers();
    majority = cluster_majority(ctx);

    /*
     * 先把已提交的积压 apply 掉再 append：重启后恢复出的 last_applied 可能
     * 远低于环窗口，此时容量检查(last_log_index - last_applied)会误判环满、
     * 拒绝一切新提案；group_apply_pending 里的控制面快进会先把游标追平。
     *
     * 环仍然满就**阻塞等**（背压），不再直接丢提案 —— 见 wait_for_log_room。
     */
    if (!wait_for_log_room(ctx))
    {
        int64       waits, drops, last_idx, commit_idx, applied;
        int         failr;
        int         owner;
        const char *failtxt;

        SpinLockAcquire(&ctx->log->mutex);
        ctx->log->ring_full_drops++;
        waits      = ctx->log->ring_full_waits;
        drops      = ctx->log->ring_full_drops;
        last_idx   = ctx->log->last_log_index;
        commit_idx = ctx->log->commit_index;
        applied    = ctx->log->last_applied;
        failr      = ctx->log->last_apply_fail;
        owner      = ctx->log->apply_owner_pid;
        SpinLockRelease(&ctx->log->mutex);

        switch (failr)
        {
            case RAFT_APPLYFAIL_NO_PART:  failtxt = "本节点没有该组对应的分片（P0 映射）"; break;
            case RAFT_APPLYFAIL_NO_SPI:   failtxt = "拿不到 SPI"; break;
            case RAFT_APPLYFAIL_SPI_EXEC: failtxt = "follower_set_applied_part_lsn 执行失败"; break;
            default:                      failtxt = "无（apply 未报失败，可能是被其他 backend 长时间占着）"; break;
        }

        ereport(WARNING,
                (errmsg("pg_raft: group %lld 日志环等待 %d ms 仍无空位，提案被丢弃"
                        "（累计 等待=%lld 丢弃=%lld）",
                        (long long) ctx->group_id, pg_raft_propose_wait_ms,
                        (long long) waits, (long long) drops),
                 errdetail("last_log=%lld commit=%lld applied=%lld；认领持有者 pid=%d；"
                           "apply 最近一次失败原因：%s",
                           (long long) last_idx, (long long) commit_idx,
                           (long long) applied, owner, failtxt),
                 errhint("数据组丢提案会让副本与 leader 分叉风险上升（字节留作孤儿等重推），"
                         "请查 partdist.pg_raft_group_flow_stats()。")));
        return 0;
    }

    if (!raft_hardstate_healthy(ctx))
        return 0;

    SpinLockAcquire(&ctx->cons->mutex);
    term = ctx->cons->current_term;
    SpinLockRelease(&ctx->cons->mutex);

    if (strcmp(op_type, RAFT_OP_PARWAL) == 0)
    {
        record_hex = data_entry_fetch_hex(ctx, entry_partition_lsn(payload));
        if (record_hex == NULL)
            return 0;
    }
    idx = raft_journal_append_as_leader(ctx, 0, term, op_type, payload,
                                        record_hex, &already_committed);
    if (record_hex != NULL)
        pfree(record_hex);

    if (idx <= 0)
        return 0;
    if (already_committed)
        return idx; /* exact request: durable journal already proves outcome */

    /*
     * T7.20：CONFIG 条目在 **append 那一刻**生效，并且**必须重算多数派** ——
     * 上面那个 majority 是按旧成员集算的，而提交这条 CONFIG 本身要用的就是
     * 新成员集（Raft 的 append-time 规则）。沿用旧值会出现"按旧集算够了票、
     * 按新集其实不够"的提交，正是论文里反复强调的不安全点。
     */
    if (strcmp(op_type, RAFT_OP_CONFIG) == 0 &&
        !raft_membership_protocol_active(ctx->group_id))
    {
        raft_config_apply(ctx, idx, payload);
        majority = cluster_majority(ctx);
    }

    persist_log_entry_sql(ctx, idx, term, op_type, payload, false);
    if (!raft_hardstate_healthy(ctx))
        return 0;
    raft_spi_ctx = true;
    acks = sync_replicate_index(ctx, idx, term);
    if (!raft_hardstate_healthy(ctx))
    {
        raft_spi_ctx = false;
        return 0;
    }

    SpinLockAcquire(&ctx->log->mutex);
    candidate_commit = compute_new_commit_index(ctx, term);
    committed_upto = ctx->log->commit_index;
    SpinLockRelease(&ctx->log->mutex);
    if (raft_journal_commit_as_leader(ctx, candidate_commit, term) != 1)
    {
        raft_spi_ctx = false;
        note_unconfirmed_entry(ctx, idx);
        return 0;
    }
    SpinLockAcquire(&ctx->log->mutex);
    committed_upto = ctx->log->commit_index;
    SpinLockRelease(&ctx->log->mutex);
    if (!persist_hard_state_unlocked(ctx))
    {
        raft_spi_ctx = false;
        return 0;
    }

    /* T7.20：提交点越过那条 CONFIG ⇒ 成员变更定案 */
    if (!raft_membership_protocol_active(ctx->group_id))
        raft_config_note_commit(ctx, committed_upto);

    if (committed_upto < idx)
    {
        elog(LOG,
             "pg_raft: group %lld reject propose idx=%lld term=%lld because quorum ack is insufficient (%d/%d)",
             (long long) ctx->group_id,
             (long long) idx,
             (long long) term,
             acks,
             majority);
        raft_spi_ctx = false;
        note_unconfirmed_entry(ctx, idx);
        return 0;
    }

    /* 多数派提交后，继续推送到所有 Follower 再 apply（控制面需全节点一致） */
    mark_log_committed_sql(ctx, committed_upto);
    flush_replication(ctx, idx, term);
    raft_spi_ctx = false;
    group_apply_pending(ctx);
    if (!raft_hardstate_healthy(ctx))
        return 0;
    return idx;
}

/*
 * pg_raft_group_committed_plsn(group_id) → bigint
 *
 * ★ P7-N35（2026-09-20）：本节点 raft 日志里**已提交**的最大数据位点（OP_PARWAL 的 partition_lsn）。
 *
 * 升主追平的上界原本只取 follower_partition_map.applied_part_lsn —— 那是"本节点已经 apply 到哪"，
 * 它由本节点自己的 apply 推进，CPU 忙、事务内复制跳过推进、或 apply 卡在某个锁上时都会落后。
 * 落后的那一截里若有**提交标记**，升主就不回放它，随后认领把那个分片 xid 判成 ABORTED ——
 * 已确认的提交消失。已提交的条目按定义是多数派持久化过的，回放它们不违反"不碰未提交条目"。
 */
PG_FUNCTION_INFO_V1(pg_raft_group_committed_plsn);
Datum
pg_raft_group_committed_plsn(PG_FUNCTION_ARGS)
{
    int64        group_id = PG_GETARG_INT64(0);
    RaftGroupCtx ctx;
    int64        idx;
    int64        commit_idx;
    int64        floor_idx;
    int64        plsn = 0;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        PG_RETURN_INT64(0);

    parse_peers();
    restore_groups_if_needed();
    if (!raft_group_ctx(group_id, &ctx))
        PG_RETURN_INT64(0);

    SpinLockAcquire(&ctx.log->mutex);
    commit_idx = ctx.log->commit_index;
    floor_idx = ctx.log->last_log_index - RAFT_LOG_CAPACITY + 1;
    if (floor_idx < 1)
        floor_idx = 1;
    for (idx = commit_idx; idx >= floor_idx; idx--)
    {
        RaftLogEntry e;

        if (log_get_entry_locked(&ctx, idx, &e) &&
            strcmp(e.op_type, RAFT_OP_PARWAL) == 0)
        {
            plsn = entry_partition_lsn(e.payload);
            break;
        }
    }
    SpinLockRelease(&ctx.log->mutex);

    PG_RETURN_INT64(plsn);
}

int64
pg_raft_consensus_propose(const char *op_type, const char *payload)
{
    RaftGroupCtx ctx;

    if (!pg_raft_raft_enabled || !raft_control_ctx(&ctx))
        return 0;

    return group_propose(&ctx, op_type, payload);
}

/* ---- 观测（控制面语义，供既有调用方使用） ---- */

bool
pg_raft_consensus_is_leader(void)
{
    RaftGroupCtx ctx;
    bool         r;

    if (!refresh_control_genesis() || !raft_control_ctx(&ctx) ||
        !group_membership_known(&ctx) || !raft_log_is_restored(&ctx))
        return false;

    SpinLockAcquire(&ctx.cons->mutex);
    r = (ctx.cons->state == RAFT_LEADER && !ctx.g->hs_failed);
    SpinLockRelease(&ctx.cons->mutex);
    return r;
}

int
pg_raft_consensus_leader_id(void)
{
    RaftGroupCtx ctx;
    int          id;

    if (!refresh_control_genesis() || !raft_control_ctx(&ctx) ||
        !group_membership_known(&ctx) || !raft_log_is_restored(&ctx))
        return 0;

    SpinLockAcquire(&ctx.cons->mutex);
    id = ctx.g->hs_failed ? 0 : ((ctx.cons->state == RAFT_LEADER)
        ? pg_raft_node_id : ctx.cons->leader_id);
    SpinLockRelease(&ctx.cons->mutex);
    return id;
}

int64
pg_raft_consensus_term(void)
{
    RaftGroupCtx ctx;
    int64        t;

    if (!raft_control_ctx(&ctx))
        return 0;

    SpinLockAcquire(&ctx.cons->mutex);
    t = ctx.cons->current_term;
    SpinLockRelease(&ctx.cons->mutex);
    return t;
}

int64
pg_raft_consensus_commit_index(void)
{
    RaftGroupCtx ctx;
    int64        c;

    if (!raft_control_ctx(&ctx))
        return 0;

    SpinLockAcquire(&ctx.log->mutex);
    c = ctx.log->commit_index;
    SpinLockRelease(&ctx.log->mutex);
    return c;
}

int64
pg_raft_consensus_last_applied(void)
{
    RaftGroupCtx ctx;
    int64        a;

    if (!raft_control_ctx(&ctx))
        return 0;

    SpinLockAcquire(&ctx.log->mutex);
    a = ctx.log->last_applied;
    SpinLockRelease(&ctx.log->mutex);
    return a;
}

/* ---- AppendEntries 接收方 ---- */

/* Must be called without a spinlock: JSONB parsing may allocate or ERROR.
 * Whitespace inside a JSON string is data, unlike formatting whitespace.
 */
static bool
payload_json_equal(const char *a, const char *b)
{
    Datum left = DirectFunctionCall1(jsonb_in, CStringGetDatum(a));
    Datum right = DirectFunctionCall1(jsonb_in, CStringGetDatum(b));
    bool equal = DatumGetBool(DirectFunctionCall2(jsonb_eq, left, right));

    pfree(DatumGetPointer(left));
    pfree(DatumGetPointer(right));
    return equal;
}

/*
 * The independent RDL, not partdist.raft_log, certifies a follower's prefix.
 * SQL rows are a transactional projection: PREPARE/ROLLBACK PREPARED can make
 * them visible, invisible, or stale without changing the Raft journal. The
 * caller holds the group transition lock while this check runs.
 */
static bool
append_prefix_durable(RaftGroupCtx *ctx, int64 prev_idx, int64 prev_term)
{
    int64 base, base_term, shared_last;
    uint64 file_base = 0, file_base_term = 0, file_last = 0;
    uint64 idx;
    int64 last_term;
    bool valid = true;
    bool corrupt = false;
    RaftJournalGuard guard;

    if (!enableFsync)
        return false;
    if (prev_idx == 0)
        return true;
    SpinLockAcquire(&ctx->log->mutex);
    base = ctx->log->base_index;
    base_term = ctx->log->base_term;
    shared_last = ctx->log->last_log_index;
    SpinLockRelease(&ctx->log->mutex);
    if (prev_idx < base || (prev_idx == base && prev_term != base_term))
        return false;
    /* Snapshot state and data baseline recovery are still fenced. A base
     * index alone does not prove that the state machine is installed. */
    if (base > 0)
        return false;
    if (!raft_journal_open(ctx, &guard))
        return false;
    PG_TRY();
    {
        valid = rdl_base_index(guard.journal, &file_base,
                               &file_base_term) == 0 &&
                rdl_last_index(guard.journal, &file_last) == 0;
        corrupt = !valid || file_base != (uint64) base ||
                  file_base_term != (uint64) base_term ||
                  file_last != (uint64) shared_last;
        valid = valid && !corrupt && (uint64) prev_idx <= file_last;
        last_term = base_term;
        for (idx = (uint64) base + 1; valid && idx <= (uint64) prev_idx; idx++)
        {
            uint64 term;
            const void *bytes;
            size_t len;
            RaftLogEntry entry;

            valid = rdl_get(guard.journal, idx, &term, &bytes, &len) == 0 &&
                    raft_journal_decode(idx, term, bytes, len, &entry, NULL) &&
                    entry.term >= last_term;
            if (!valid)
                corrupt = true;
            if (valid)
                last_term = entry.term;
        }
        valid = valid && last_term == prev_term;
    }
    PG_FINALLY();
    {
        raft_journal_close(&guard);
    }
    PG_END_TRY();
    if (corrupt)
        raft_hardstate_fail(ctx);
    if (!valid)
        return false;
    SpinLockAcquire(&ctx->log->mutex);
    valid = ctx->log->base_index == base &&
            ctx->log->base_term == base_term;
    SpinLockRelease(&ctx->log->mutex);
    return valid;
}

static bool
handle_append_entries_inner(RaftGroupCtx *ctx, int64 in_term, int leader_id,
                      int64 prev_idx, int64 prev_term,
                      int64 leader_commit,
                      int64 entry_idx, int64 entry_term,
                      const char *entry_op, const char *entry_payload,
                      const char *entry_data_hex,
                      int64 *out_term, int *success)
{
    bool         has_entry = (entry_idx > 0 && entry_op != NULL && entry_payload != NULL);
    bool         entry_requested = (entry_idx != 0 || entry_term != 0 || entry_op != NULL ||
                                    entry_payload != NULL || entry_data_hex != NULL);
    int64        commit_to_mark;
    int64        cfg_commit = 0;         /* T7.20：提交点快照，用于成员变更定案 */
    bool         term_changed = false;
    int64        conflict_plsn = -1;
    int64        staged_keep_plsn = -1;
    int64        staged_old_term = 0;
    bool         staged_conflict = false;
    char        *durable_hex = NULL;

    *success = 0;
    *out_term = 0;
    /* A freshly started dynamic member must recover its durable effective
     * configuration before checking the sender. This only reads/restores
     * local history; the outer transition lock still protects every term
     * and log mutation, and a learner never grants a vote here. */
    if (raft_membership_protocol_active(ctx->group_id))
    {
        restore_hard_state_if_needed(ctx);
        if (!raft_hardstate_healthy(ctx) || !restore_persistent_log_if_needed(ctx))
            return true;
    }
    if (!known_voters_allow_leader(ctx, leader_id) &&
        !control_outgoing_append_allowed(ctx, leader_id, in_term, prev_idx,
                                         prev_term, leader_commit, entry_idx,
                                         entry_term, entry_op, entry_payload,
                                         entry_data_hex))
        return true;
    restore_hard_state_if_needed(ctx);
    if (!raft_hardstate_healthy(ctx))
    {
        SpinLockAcquire(&ctx->cons->mutex);
        *out_term = ctx->cons->current_term;
        SpinLockRelease(&ctx->cons->mutex);
        return true;
    }

    /* No term, log or membership mutation for a disabled CONFIG, even if an
     * old peer or an internal/batch path sends it directly. */
    if (has_entry &&
        ((strcmp(entry_op, RAFT_OP_CONFIG) == 0 &&
          !raft_membership_protocol_active(ctx->group_id)) ||
         (strcmp(entry_op, "OP_NODE_IDENTITY") == 0 && ctx->group_id != RAFT_CONTROL_GROUP)))
    {
        SpinLockAcquire(&ctx->cons->mutex);
        *out_term = ctx->cons->current_term;
        SpinLockRelease(&ctx->cons->mutex);
        return true;
    }
    if (!restore_persistent_log_if_needed(ctx))
    {
        SpinLockAcquire(&ctx->cons->mutex);
        *out_term = ctx->cons->current_term;
        SpinLockRelease(&ctx->cons->mutex);
        return true;
    }
    /* A pending physical truncation is not a follower ACK. Reconcile its
     * durable RDL outcome, including exact ParWAL bytes, before accepting a
     * later heartbeat, term change, replacement, or commit cursor. */
    if (!data_group_conflict_ready(ctx))
    {
        SpinLockAcquire(&ctx->cons->mutex);
        *out_term = ctx->cons->current_term;
        SpinLockRelease(&ctx->cons->mutex);
        return true;
    }

    /* A single-entry message must extend exactly the prefix it proves.
     * Reject malformed positions before changing term/leader or any log. */
    if (in_term < 0 || prev_idx < 0 || prev_term < 0 || leader_commit < 0 ||
        (prev_idx == 0) != (prev_term == 0) || prev_term > in_term ||
        (entry_requested && !has_entry) ||
        (has_entry && (entry_op[0] == '\0' ||
                       strnlen(entry_op, RAFT_OP_LEN) >= RAFT_OP_LEN ||
                       strnlen(entry_payload, RAFT_PAYLOAD_MAX) >= RAFT_PAYLOAD_MAX)) ||
        (has_entry && (prev_idx == PG_INT64_MAX || entry_idx != prev_idx + 1 ||
                       entry_term <= 0 || entry_term > in_term)))
    {
        SpinLockAcquire(&ctx->cons->mutex);
        *out_term = ctx->cons->current_term;
        SpinLockRelease(&ctx->cons->mutex);
        return true;
    }

    SpinLockAcquire(&ctx->cons->mutex);
    if (ctx->g->hs_failed)
    {
        *out_term = ctx->cons->current_term;
        SpinLockRelease(&ctx->cons->mutex);
        return true;
    }
    if (in_term > ctx->cons->current_term)
    {
        ctx->cons->current_term = in_term;
        ctx->cons->state = RAFT_FOLLOWER;
        ctx->cons->voted_for = 0;
        ctx->cons->leader_id = 0;
        term_changed = true;
    }
    *out_term = ctx->cons->current_term;

    if (in_term < ctx->cons->current_term)
    {
        SpinLockRelease(&ctx->cons->mutex);
        return true;
    }

    ctx->cons->state = RAFT_FOLLOWER;
    ctx->cons->leader_id = leader_id;
    ctx->cons->last_leader_contact = GetCurrentTimestamp();   /* P7-N50：PreVote 依据 */
    reset_election_deadline_locked(ctx);
    SpinLockRelease(&ctx->cons->mutex);

    /* Even a negative reply on log mismatch reports the new term; persist it
     * before any early return, not only on the successful append path. */
    if (term_changed && !persist_hard_state_unlocked(ctx))
        return true;

    /*
     * prev 一致性检查也要能看到环外条目（对端正在追平我这个落后很远的节点时，
     * prev 必然已滑出我的环窗口）。log_get_entry_ext 内部自己取/放锁，
     * 因此必须在进入下面的临界区之前做完。RPC 处理跑在真正的 client backend
     * 里，SPI 天然可用 —— 这一侧不受 BGW 无 SPI 的限制。
     */
    if (prev_idx > 0)
    {
        int64 my_prev_term;
        bool  prev_ok;

        raft_spi_ctx = true;
        prev_ok = (log_term_at(ctx, prev_idx, &my_prev_term) &&
                   my_prev_term == prev_term);
        raft_spi_ctx = false;

        if (!prev_ok)
            return true;
    }

    if (!append_prefix_durable(ctx, prev_idx, prev_term))
        return true;

    /*
     * ★ P7-N42（2026-10-03，128 组建组实测）：本节点还没有这个分片（副本尚未供给）时，
     * 数据条目**连日志都不许进**。
     *
     * 原来先 append 进日志、再落字节，落不下就不 ack —— 但条目已经留在本节点日志里了。
     * 旧 leader 实现曾因凑不齐多数派删除自己的尾条，于是
     * **唯一有数据的 placement 日志最短**（0 条），两个还没供副本的成员各有 1 条：
     * 选举里 placement 永远拿不到票（日志不够新），没数据的成员当选后升主前置 -1、
     * 让位、退避后再当选…… 实测组 103985 卡到任期 23 仍无主，供副本永远发不出去。
     * 拒在 append 之前：没数据的成员日志保持与 leader 一致，placement 照常当选。
     */
    if (has_entry && strcmp(entry_op, RAFT_OP_PARWAL) == 0)
        ctx->g->no_local_shard = (group_local_partition(ctx) <= 0);   /* P7-N57 */
    if (has_entry && strcmp(entry_op, RAFT_OP_PARWAL) == 0 && ctx->g->no_local_shard)
    {
        static TimestampTz last_note = 0;

        if (last_note == 0 || TimestampDifferenceExceeds(last_note, GetCurrentTimestamp(), 10000))
        {
            last_note = GetCurrentTimestamp();
            elog(LOG, "pg_raft: group %lld 在本节点还没有分片副本，数据条目 idx=%lld 不进日志、不 ack（等 provision_shard_replica）",
                 (long long) ctx->group_id, (long long) entry_idx);
        }
        return true;
    }

    /* A byte-less retransmission is admissible only when this exact index
     * already exists in our independent RDL and its full byte copy can be
     * verified below. For a new index, a matching ParWAL header cannot prove
     * that our payload equals the leader's payload. */

    /*
     * 2026-10-12：带字节的数据条目，若落盘会在本地流里留空洞（编号 > 本地末尾 + 1），
     * **拒在 append 之前**（干净地回 ok=0），而不是让 partwal_follower_append 抛 ERROR。
     * ERROR 会让整条 RPC 失败，leader 当成"对端不通"原地重发同一条、永不回退；
     * 干净的拒绝才会让 leader 按 Raft 回退 next_index，把空洞那几条（连字节）补发过来。
     * 实测（演示二 P059）：w1/w4 日志里有 31..35、流里字节只到 29，此后每条新数据都"出现空洞"，
     * 两个副本永远 ack 不了，新主连重供基线都提交不了。
     */
    if (has_entry && strcmp(entry_op, RAFT_OP_PARWAL) == 0 && entry_data_hex != NULL)
    {
        int64 eplsn = entry_partition_lsn(entry_payload);
        int64 flushed = eplsn > 1 ? data_local_flush_plsn(ctx) : -1;

        if (flushed >= 0 && eplsn > flushed + 1)
        {
            static TimestampTz last_gap_note = 0;

            if (last_gap_note == 0 ||
                TimestampDifferenceExceeds(last_gap_note, GetCurrentTimestamp(), 10000))
            {
                last_gap_note = GetCurrentTimestamp();
                elog(LOG, "pg_raft: group %lld 数据条目 idx=%lld 的 plsn=%lld 会在本地流里留空洞（本地只到 %lld），"
                     "拒收让 leader 回退补发",
                     (long long) ctx->group_id, (long long) entry_idx,
                     (long long) eplsn, (long long) flushed);
            }
            return true;
        }
    }

    SpinLockAcquire(&ctx->log->mutex);

    if (has_entry)
    {
        bool already_present = false;

        if (entry_idx <= ctx->log->last_log_index)
        {
            RaftLogEntry *exist = log_slot(ctx, entry_idx);
            RaftLogEntry  old;
            bool          have_old = false;
            uint64        observed_epoch = ctx->log->mutation_epoch;

            if (exist->index == entry_idx)
            {
                old = *exist;
                have_old = true;
            }
            else
            {
                /*
                 * 环外的老条目：leader 正在补发我早就持有的一段。此时不能按
                 * "槽位对不上"直接拒 —— 那正是落后超过环容量的节点永远追不上
                 * 的第二道闸（第一道在 leader 侧的独立 RDL 回读）。
                 * 环外条目必须从持久 RDL 取，事务性 SQL 投影不能作为依据。
                 */
                SpinLockRelease(&ctx->log->mutex);
                raft_spi_ctx = true;
                have_old = log_get_entry_sql(ctx, entry_idx, &old);
                raft_spi_ctx = false;
                SpinLockAcquire(&ctx->log->mutex);

                if (!have_old || ctx->log->mutation_epoch != observed_epoch)
                {
                    /* 环外且日志里也没有 = 空洞，拒绝，让 leader 继续回退 */
                    SpinLockRelease(&ctx->log->mutex);
                    return true;
                }
            }

            /* The same (term,index) cannot name different commands. Compare
             * semantic JSON outside the spinlock, then recheck content epoch.
             * In particular, whitespace INSIDE strings must not be ignored. */
            if (old.term == entry_term)
            {
                bool same;

                SpinLockRelease(&ctx->log->mutex);
                same = strcmp(old.op_type, entry_op) == 0 &&
                       payload_json_equal(old.payload, entry_payload);
                SpinLockAcquire(&ctx->log->mutex);
                if (!same || ctx->log->mutation_epoch != observed_epoch)
                {
                    SpinLockRelease(&ctx->log->mutex);
                    return true;
                }
            }

            if (old.term != entry_term)
            {
                RaftLogEntry durable_old;
                char *old_hex = NULL;
                bool same_old;

                if (entry_idx - 1 < ctx->log->commit_index ||
                    entry_idx - 1 < ctx->log->last_applied ||
                    entry_idx - 1 < ctx->log->base_index)
                {
                    SpinLockRelease(&ctx->log->mutex);
                    return true;
                }
                SpinLockRelease(&ctx->log->mutex);
                same_old = raft_journal_read(ctx, entry_idx, &durable_old,
                                             &old_hex) &&
                           durable_old.term == old.term &&
                           strcmp(durable_old.op_type, old.op_type) == 0 &&
                           payload_json_equal(durable_old.payload, old.payload);
                if (old_hex != NULL)
                    pfree(old_hex);
                if (!same_old)
                {
                    raft_hardstate_fail(ctx);
                    return true;
                }
                if (strcmp(entry_op, RAFT_OP_PARWAL) == 0 &&
                    (entry_data_hex == NULL ||
                     !data_entry_size_matches_hex(entry_payload,
                                                  entry_data_hex)))
                    return true;
                if (strcmp(durable_old.op_type, RAFT_OP_PARWAL) == 0)
                {
                    conflict_plsn = entry_partition_lsn(durable_old.payload);
                    if (conflict_plsn <= 0 ||
                        !data_group_stage_conflict(ctx, entry_idx,
                                                   conflict_plsn - 1,
                                                   durable_old.term,
                                                   entry_term))
                        return true;
                    staged_conflict = true;
                    staged_keep_plsn = conflict_plsn - 1;
                    staged_old_term = durable_old.term;
                }
                if (!raft_journal_truncate(ctx, entry_idx - 1))
                    return true;
                /* T7.20：截掉的那段里若有未提交的 CONFIG，成员集必须退回 */
                if (!raft_membership_protocol_active(ctx->group_id))
                    raft_config_rollback(ctx, entry_idx - 1);
                /* SQL is a diagnostic projection. Its suffix is reconciled
                 * independently; a row/table lock cannot veto the durable
                 * truncation or block unrelated voter heartbeats. */
                SpinLockAcquire(&ctx->log->mutex);
            }
            else
                already_present = true;
        }

        if (entry_idx == ctx->log->last_log_index + 1)
        {
            SpinLockRelease(&ctx->log->mutex);
            if (strcmp(entry_op, RAFT_OP_PARWAL) == 0)
            {
                if (entry_data_hex == NULL)
                    return true;
                durable_hex = pstrdup(entry_data_hex);
            }
            /* The independent RDL owns the exact bytes before any physical
             * ParWAL mutation. A crash after this append leaves a recoverable
             * descriptor, never an untracked physical orphan. The verifier
             * writes/repairs and syncs the matching physical tail before ACK. */
            if (raft_journal_append_new(ctx, entry_idx, entry_term,
                                        entry_op, entry_payload, durable_hex) != entry_idx)
            {
                if (durable_hex != NULL)
                    pfree(durable_hex);
                return true;
            }
            if (durable_hex != NULL &&
                !data_entry_verify_and_fence_on_error(ctx, entry_payload,
                                                      durable_hex))
            {
                /* The log is durable but the physical record is not proved.
                 * Refuse voting and ACK until a restarted recovery verifies
                 * every RDL byte and reconstructs the physical prefix. */
                raft_hardstate_fail(ctx);
                pfree(durable_hex);
                return true;
            }
            if (durable_hex != NULL)
            {
                pfree(durable_hex);
                durable_hex = NULL;
            }
            if (staged_conflict)
            {
                if (!data_group_resolve_conflict(ctx, entry_idx,
                                                 staged_old_term, entry_term,
                                                 "commit_new",
                                                 strcmp(entry_op, RAFT_OP_PARWAL) == 0
                                                    ? entry_partition_lsn(entry_payload)
                                                    : staged_keep_plsn))
                {
                    raft_hardstate_fail(ctx);
                    return true;
                }
                raft_physical_conflict_set(ctx, false);
            }
            /* T7.20：follower 也在 append 那一刻生效，与 leader 同一规则 */
            if (strcmp(entry_op, RAFT_OP_CONFIG) == 0 &&
                !raft_membership_protocol_active(ctx->group_id))
                raft_config_apply(ctx, entry_idx, entry_payload);
            SpinLockAcquire(&ctx->log->mutex);
        }
        else if (already_present)
        {
            /*
             * 已持有完全相同的这一条（环内或环外）——重传。不重复 append，
             * 但**继续往下走**：数据组还要确认字节确实在盘上。
             */
            SpinLockRelease(&ctx->log->mutex);
            {
                RaftLogEntry journal_entry;
                char *journal_hex = NULL;
                bool valid = raft_journal_read(ctx, entry_idx, &journal_entry,
                                               &journal_hex) &&
                             journal_entry.term == entry_term &&
                             strcmp(journal_entry.op_type, entry_op) == 0 &&
                             payload_json_equal(journal_entry.payload, entry_payload);

                if (valid && strcmp(entry_op, RAFT_OP_PARWAL) == 0)
                {
                    valid = journal_hex != NULL &&
                            (entry_data_hex == NULL ||
                             strcmp(entry_data_hex, journal_hex) == 0);
                    if (valid &&
                        !data_entry_verify_and_fence_on_error(ctx,
                                                              entry_payload,
                                                              journal_hex))
                    {
                        raft_hardstate_fail(ctx);
                        valid = false;
                    }
                }

                if (journal_hex != NULL) pfree(journal_hex);
                if (!valid)
                    return true;
            }
            SpinLockAcquire(&ctx->log->mutex);
        }
        else
        {
            SpinLockRelease(&ctx->log->mutex);
            return true;
        }
    }

    /*
     * ★ P7-N45（2026-10-03）：提交点只能推到"本次确认一致的最后一条"（Raft 原文：
     * min(leaderCommit, index of last new entry)）——带条目时是这条，纯心跳时是 prev。
     * 原来推到 min(leader_commit, 本地 last_log_index)：本地尾巴若还挂着前任期没提交的
     * 分叉条目，而 leader 的 prev 落在分叉点之前，那些分叉条目会被当成已提交 apply 掉。
     * 也正因为有这条上限，prev=0 的保活心跳（见 replicate_to_peer）推不动提交点。
     */
    commit_to_mark = Min(leader_commit, has_entry ? entry_idx : prev_idx);
    commit_to_mark = Min(commit_to_mark, ctx->log->last_log_index);
    SpinLockRelease(&ctx->log->mutex);
    SpinLockAcquire(&ctx->log->mutex);
    cfg_commit = ctx->log->commit_index;
    SpinLockRelease(&ctx->log->mutex);
    if (commit_to_mark > cfg_commit &&
        !raft_journal_commit(ctx, commit_to_mark))
        return true;
    SpinLockAcquire(&ctx->log->mutex);
    cfg_commit = ctx->log->commit_index;
    commit_to_mark = cfg_commit;
    SpinLockRelease(&ctx->log->mutex);
    if (!raft_membership_protocol_active(ctx->group_id))
        raft_config_note_commit(ctx, cfg_commit);

    if (!persist_hard_state_unlocked(ctx))
        return true;

    /* RDL append/truncate/commit and the matching physical ParWAL are the
     * follower's proof. raft_log is rebuilt by maintenance after SQL locks
     * clear, including after a crash loses every in-memory repair hint.
     * Never wait for its INSERT/UPDATE/DELETE before acknowledging a prefix. */

    if (!raft_hardstate_healthy(ctx))
        return true;
    *success = 1;
    /* P7-N41：合并心跳里数据组不在这里 apply（同理撞行锁）；topology monitor 周期性 apply_all_data 会做 */
    if (!raft_in_hb_multi || ctx->group_id == RAFT_CONTROL_GROUP)
        group_apply_pending(ctx);
    if (!raft_hardstate_healthy(ctx))
        *success = 0;
    return true;
}

/* Serialize prefix validation, conflict truncation, append and follower
 * commit as one term-bound request. A higher term either wins this lock
 * first and rejects the stale request, or takes effect after it completes. */
static bool
handle_append_entries(RaftGroupCtx *ctx, int64 in_term, int leader_id,
                      int64 prev_idx, int64 prev_term, int64 leader_commit,
                      int64 entry_idx, int64 entry_term, const char *entry_op,
                      const char *entry_payload, const char *entry_data_hex,
                      int64 *out_term, int *success)
{
    LOCKTAG lock = raft_transition_lock(ctx);
    volatile bool result = false;

    raft_transition_acquire(&lock);
    PG_TRY();
    {
        if (refresh_control_genesis())
            result = handle_append_entries_inner(ctx, in_term, leader_id, prev_idx,
                                                 prev_term, leader_commit, entry_idx,
                                                 entry_term, entry_op, entry_payload,
                                                 entry_data_hex, out_term, success);
        else
        {
            *out_term = 0;
            *success = 0;
            result = true;
        }
    }
    PG_FINALLY();
    {
        raft_transition_release(&lock);
    }
    PG_END_TRY();
    return result;
}

Datum
pg_raft_append_entries(PG_FUNCTION_ARGS)
{
    int64  in_term = PG_GETARG_INT64(0);
    int    leader_id = PG_GETARG_INT32(1);
    int64  prev_idx = PG_GETARG_INT64(2);
    int64  prev_term = PG_GETARG_INT64(3);
    int64  leader_commit = PG_GETARG_INT64(4);
    int64  entry_idx = PG_ARGISNULL(5) ? 0 : PG_GETARG_INT64(5);
    int64  entry_term = PG_ARGISNULL(6) ? 0 : PG_GETARG_INT64(6);
    char  *entry_op = PG_ARGISNULL(7) ? NULL : text_to_cstring(PG_GETARG_TEXT_PP(7));
    char  *entry_payload = PG_ARGISNULL(8) ? NULL : text_to_cstring(PG_GETARG_TEXT_PP(8));
    int64  group_id = (PG_NARGS() > 9 && !PG_ARGISNULL(9))
                        ? PG_GETARG_INT64(9) : RAFT_CONTROL_GROUP;
    char  *entry_data_hex = NULL;
    int64  out_term = 0;
    int    success = 0;
    char   out[64];
    RaftGroupCtx ctx;

    if (RaftGroups == NULL || !pg_raft_raft_enabled)
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));

    if (!raft_peer_allowed(leader_id))
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));

    raft_rpc_bound_lock_wait();
    parse_peers();

    /* Reject before hearsay can allocate a new group for an invalid CONFIG. */
    if (entry_op != NULL &&
        ((strcmp(entry_op, RAFT_OP_CONFIG) == 0 &&
          !raft_membership_protocol_active(group_id)) ||
         (strcmp(entry_op, "OP_NODE_IDENTITY") == 0 && group_id != RAFT_CONTROL_GROUP)))
    {
        if (raft_group_ctx(group_id, &ctx))
        {
            restore_hard_state_if_needed(&ctx);
            SpinLockAcquire(&ctx.cons->mutex);
            out_term = ctx.cons->current_term;
            SpinLockRelease(&ctx.cons->mutex);
        }
        if (entry_op)
            pfree(entry_op);
        if (entry_payload)
            pfree(entry_payload);
        PG_RETURN_TEXT_P(cstring_to_text(psprintf("%lld 0", (long long) out_term)));
    }

    /* follower 可能是第一次听说这个数据组：按 leader 的通告自动建组 */
    if (!raft_group_ensure(group_id, NULL, 0, &ctx, true))   /* hearsay */
    {
        if (entry_op)
            pfree(entry_op);
        if (entry_payload)
            pfree(entry_payload);
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));
    }

    /* Legacy map lookup may fill a set; unknown membership is rejected by
     * handle_append_entries, and legacy map provenance is not yet proven. */
    (void) group_resolve_membership(&ctx);

    if (PG_NARGS() > 10 && !PG_ARGISNULL(10))
    {
        bytea *raw = PG_GETARG_BYTEA_PP(10);
        int    len = VARSIZE_ANY_EXHDR(raw);

        entry_data_hex = (char *) palloc(len * 2 + 1);
        (void) hex_encode(VARDATA_ANY(raw), len, entry_data_hex);
        entry_data_hex[len * 2] = '\0';
    }

    (void) handle_append_entries(&ctx, in_term, leader_id, prev_idx, prev_term,
                                 leader_commit, entry_idx, entry_term,
                                 entry_op, entry_payload, entry_data_hex,
                                 &out_term, &success);

    if (entry_op)
        pfree(entry_op);
    if (entry_payload)
        pfree(entry_payload);
    if (entry_data_hex)
        pfree(entry_data_hex);

    snprintf(out, sizeof(out), "%lld %d", (long long) out_term, success);
    PG_RETURN_TEXT_P(cstring_to_text(out));
}



PG_FUNCTION_INFO_V1(pg_raft_append_entries_batch);

/*
 * pg_raft_append_entries_batch(term, leader_id, prev_idx, prev_term, leader_commit, group_id,
 *                              idx bigint[], entry_term bigint, payloads text[], data_hex text[]) → "term ok"
 *
 * P7-N41 group commit 的接收端：一批连续的 OP_PARWAL 条目，逐条走 handle_append_entries
 * （prev 依次串起来），parwal 字节在批内只写不 fsync（partwal_defer_sync_begin），
 * 全批写完**一次 fsync**（partwal_defer_sync_end）之后才回 ok=1。
 * 任何一条被拒（prev 不符、环满、落盘失败）⇒ ok=0；已落下的前缀无害（下次重传按"已持有"处理）。
 * fsync 失败 ⇒ ERROR ⇒ RPC 失败 ⇒ 不 ack。
 */
Datum
pg_raft_append_entries_batch(PG_FUNCTION_ARGS)
{
    int64        in_term = PG_GETARG_INT64(0);
    int          leader_id = PG_GETARG_INT32(1);
    int64        prev_idx = PG_GETARG_INT64(2);
    int64        prev_term = PG_GETARG_INT64(3);
    int64        leader_commit = PG_GETARG_INT64(4);
    int64        group_id = PG_GETARG_INT64(5);
    ArrayType   *a_idx = PG_GETARG_ARRAYTYPE_P(6);
    int64        entry_term = PG_GETARG_INT64(7);
    ArrayType   *a_pl = PG_GETARG_ARRAYTYPE_P(8);
    ArrayType   *a_hex = PG_GETARG_ARRAYTYPE_P(9);
    Datum       *d_idx, *d_pl, *d_hex;
    bool        *n_idx, *n_pl, *n_hex;
    int          n, n2, n3, k;
    int64        out_term = 0;
    int          success = 0;
    bool         deferred = false;
    bool         spi_owned;
    char         out[64];
    RaftGroupCtx ctx;
    TimestampTz  t_start = GetCurrentTimestamp();

    if (RaftGroups == NULL || !pg_raft_raft_enabled || group_id <= 0)
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));
    if (!raft_peer_allowed(leader_id))
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));
    raft_rpc_bound_lock_wait();
    parse_peers();
    if (!raft_group_ensure(group_id, NULL, 0, &ctx, true))   /* hearsay */
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));
    (void) group_resolve_membership(&ctx);

    deconstruct_array(a_idx, INT8OID, 8, FLOAT8PASSBYVAL, TYPALIGN_DOUBLE, &d_idx, &n_idx, &n);
    deconstruct_array(a_pl, TEXTOID, -1, false, TYPALIGN_INT, &d_pl, &n_pl, &n2);
    deconstruct_array(a_hex, TEXTOID, -1, false, TYPALIGN_INT, &d_hex, &n_hex, &n3);
    if (n <= 0 || n != n2 || n != n3)
        ereport(ERROR, (errmsg("pg_raft: 批量 AppendEntries 数组长度不一致（%d/%d/%d）", n, n2, n3)));

    if (raft_persist_spi_begin(&spi_owned))
    {
        deferred = (SPI_execute("SELECT partdist.partwal_defer_sync_begin()", false, 1) == SPI_OK_SELECT);
        raft_persist_spi_end(spi_owned);
    }

    for (k = 0; k < n; k++)
    {
        int64  eidx;
        char  *pl;
        char  *hx;

        if (n_idx[k] || n_pl[k] || n_hex[k])
            break;
        eidx = DatumGetInt64(d_idx[k]);
        pl = TextDatumGetCString(d_pl[k]);
        hx = TextDatumGetCString(d_hex[k]);
        success = 0;
        /* A descriptor can already be fsynced while this batch's ParWAL
         * bytes are still awaiting the single end-of-batch fsync. Never
         * publish a leader commit cursor from an intermediate item. */
        (void) handle_append_entries(&ctx, in_term, leader_id, prev_idx, prev_term,
                                     0, eidx, entry_term,
                                     RAFT_OP_PARWAL, pl, hx, &out_term, &success);
        pfree(pl);
        pfree(hx);
        if (!success)
            break;
        prev_idx = eidx;
        prev_term = entry_term;
    }

    /* 全批一次 fsync；失败即 ERROR（不 ack） */
    if (deferred)
    {
        if (!raft_persist_spi_begin(&spi_owned))
            ereport(ERROR, (errmsg("pg_raft: cannot finish deferred ParWAL sync for batch")));
        if (SPI_execute("SELECT partdist.partwal_defer_sync_end()", false, 1) != SPI_OK_SELECT)
            ereport(ERROR, (errmsg("pg_raft: 批量落盘 fsync 失败")));
        raft_persist_spi_end(spi_owned);
    }

    /* The byte fsync is now complete. A plain heartbeat rechecks the exact
     * batch suffix and term, and only then may advance durable commit/apply.
     * A rejected/partial batch has no externally acknowledged commit. */
    if (k == n && success && leader_commit > 0)
    {
        success = 0;
        (void) handle_append_entries(&ctx, in_term, leader_id, prev_idx,
                                     prev_term, leader_commit, 0, 0,
                                     NULL, NULL, NULL, &out_term, &success);
    }

    {
        long ms = (long) ((GetCurrentTimestamp() - t_start) / 1000);

        if (ms > 2000)
            elog(LOG, "pg_raft: group %lld 批量收 %d 条用了 %ld ms（落下 %d 条）",
                 (long long) group_id, n, ms, k);
    }

    snprintf(out, sizeof(out), "%lld %d", (long long) out_term,
             (k == n && success) ? 1 : 0);
    PG_RETURN_TEXT_P(cstring_to_text(out));
}
PG_FUNCTION_INFO_V1(pg_raft_heartbeat_multi);

/*
 * pg_raft_heartbeat_multi(leader_id int, req text) → text
 *
 * P7-N41：合并心跳的接收端。req = 若干项 "group_id term prev_idx prev_term commit"，
 * 分号分隔；逐组按 pg_raft_append_entries 的纯心跳路径处理（hearsay 建组、补成员集、
 * handle_append_entries），回执每组一行 "group_id term ok"。
 * 每组一个子事务：一个组出错（坏日志、SPI 失败）只记该组 ok=0，不连累同批其他组。
 */
Datum
pg_raft_heartbeat_multi(PG_FUNCTION_ARGS)
{
    int             leader_id = PG_GETARG_INT32(0);
    char           *req = text_to_cstring(PG_GETARG_TEXT_PP(1));
    char           *p = req;
    StringInfoData  out;
    MemoryContext   oldcxt = CurrentMemoryContext;
    ResourceOwner   oldowner = CurrentResourceOwner;

    initStringInfo(&out);
    if (RaftGroups == NULL || !pg_raft_raft_enabled)
        PG_RETURN_TEXT_P(cstring_to_text(""));
    if (!raft_peer_allowed(leader_id))
        PG_RETURN_TEXT_P(cstring_to_text(""));
    parse_peers();

    /*
     * 兜底：任何一组撞上锁都不许把整条合并心跳拖住（后面的组会因此超时改选）。
     * 选举计时器在 handle_append_entries 开头就已刷新（共享内存，不随子事务回滚），
     * 锁等超时只让这一组本轮 ok=0。
     */
    if (LockTimeout <= 0 || LockTimeout > 300)
        (void) set_config_option("lock_timeout", "300", PGC_USERSET, PGC_S_SESSION,
                                 GUC_ACTION_LOCAL, true, 0, false);

    while (*p)
    {
        long long    gid, term, prev_idx, prev_term, commit;
        int          used = 0;
        int64        out_term = 0;
        int          success = 0;
        RaftGroupCtx ctx;

        if (sscanf(p, "%lld %lld %lld %lld %lld%n",
                   &gid, &term, &prev_idx, &prev_term, &commit, &used) != 5 || used == 0)
            break;
        p += used;
        while (*p == ';' || *p == ' ')
            p++;

        BeginInternalSubTransaction(NULL);
        MemoryContextSwitchTo(oldcxt);
        PG_TRY();
        {
            if (raft_group_ensure((int64) gid, NULL, 0, &ctx, true))   /* hearsay */
            {
                (void) group_resolve_membership(&ctx);
                raft_in_hb_multi = true;
                (void) handle_append_entries(&ctx, (int64) term, leader_id,
                                             (int64) prev_idx, (int64) prev_term,
                                             (int64) commit, 0, 0, NULL, NULL, NULL,
                                             &out_term, &success);
                raft_in_hb_multi = false;
            }
            ReleaseCurrentSubTransaction();
            MemoryContextSwitchTo(oldcxt);
            CurrentResourceOwner = oldowner;
        }
        PG_CATCH();
        {
            ErrorData *ed;

            MemoryContextSwitchTo(oldcxt);
            ed = CopyErrorData();
            FlushErrorState();
            RollbackAndReleaseCurrentSubTransaction();
            MemoryContextSwitchTo(oldcxt);
            CurrentResourceOwner = oldowner;
            raft_spi_ctx = false;
            raft_in_hb_multi = false;
            elog(WARNING, "pg_raft: 合并心跳里组 %lld 处理失败：%s", gid, ed->message);
            FreeErrorData(ed);
            success = 0;
        }
        PG_END_TRY();

        appendStringInfo(&out, "%lld %lld %d\n", gid, (long long) out_term, success);
    }

    pfree(req);
    PG_RETURN_TEXT_P(cstring_to_text(out.data));
}
PG_FUNCTION_INFO_V1(pg_raft_install_snapshot);

/*
 * InstallSnapshot 的接收侧（控制面专用，见 send_install_snapshot 的注释）。
 *
 * 处理顺序按 Raft 论文 §7：
 *   1. term 落后直接拒（只回自己的 term）；
 *   2. 认 leader、重置选举计时器（快照传输期间不该被误判为失联）；
 *   3. **若本地在 last_included_index 上恰好持有同 term 的条目**，保留其后的
 *      日志尾巴（对端只是想让我跳过前面那段）；否则整段日志作废 —— 那意味着
 *      我持有的是另一条历史；
 *   4. 用快照内容整体替换状态机（node_map / partition_map），并把路由层
 *      同步一遍；
 *   5. 基点、三个游标、hardstate 落定。
 *
 * 这一整套跑在 RPC 的 client backend 里，SPI 天然可用。
 */
Datum
pg_raft_install_snapshot(PG_FUNCTION_ARGS)
{
    int64        in_term = PG_GETARG_INT64(0);
    int          leader_id = PG_GETARG_INT32(1);
    int64        last_idx = PG_GETARG_INT64(2);
    int64        last_term = PG_GETARG_INT64(3);
    char        *node_map = text_to_cstring(PG_GETARG_TEXT_PP(4));
    char        *partition_map = text_to_cstring(PG_GETARG_TEXT_PP(5));
    RaftGroupCtx ctx;
    int64        my_term_at_idx = 0;
    bool         keep_tail;
    int64        out_term = 0;
    int          success = 0;
    char         out[64];

    if (RaftGroups == NULL || !pg_raft_raft_enabled)
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));

    if (!raft_peer_allowed(leader_id))
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));

    parse_peers();
    if (!raft_control_ctx(&ctx))
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));

    /* Legacy SQL-only installation can acknowledge an uncommitted state and
     * advance hardstate beyond the independently durable journal. */
    PG_RETURN_TEXT_P(cstring_to_text("0 0"));

    restore_hard_state_if_needed(&ctx);
    if (!restore_persistent_log_if_needed(&ctx) || !raft_hardstate_healthy(&ctx))
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));

    if (last_idx <= 0 || last_term <= 0 || in_term < last_term)
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));

    SpinLockAcquire(&ctx.cons->mutex);
    if (ctx.g->hs_failed)
    {
        SpinLockRelease(&ctx.cons->mutex);
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));
    }
    if (in_term > ctx.cons->current_term)
    {
        ctx.cons->current_term = in_term;
        ctx.cons->voted_for = 0;
    }
    out_term = ctx.cons->current_term;
    if (in_term < ctx.cons->current_term)
    {
        SpinLockRelease(&ctx.cons->mutex);
        snprintf(out, sizeof(out), "%lld 0", (long long) out_term);
        PG_RETURN_TEXT_P(cstring_to_text(out));
    }
    ctx.cons->state = RAFT_FOLLOWER;
    ctx.cons->leader_id = leader_id;
    reset_election_deadline_locked(&ctx);
    SpinLockRelease(&ctx.cons->mutex);

    /* Persist a newly observed term before either an idempotent success or
     * any of the snapshot installation's other early exits. */
    if (!persist_hard_state_unlocked(&ctx))
    {
        snprintf(out, sizeof(out), "%lld 0", (long long) out_term);
        PG_RETURN_TEXT_P(cstring_to_text(out));
    }

    /* An older snapshot must not replace already committed/applied state.
     * At the exact base boundary also check its term, rather than treating
     * a contradictory identity as an idempotent retransmission. */
    SpinLockAcquire(&ctx.log->mutex);
    if (ctx.log->commit_index >= last_idx)
    {
        bool compatible = ctx.log->base_index != last_idx ||
                          ctx.log->base_term == last_term;
        SpinLockRelease(&ctx.log->mutex);
        snprintf(out, sizeof(out), "%lld %d", (long long) out_term,
                 compatible ? 1 : 0);
        PG_RETURN_TEXT_P(cstring_to_text(out));
    }
    SpinLockRelease(&ctx.log->mutex);

    raft_spi_ctx = true;
    keep_tail = (log_term_at(&ctx, last_idx, &my_term_at_idx) &&
                 my_term_at_idx == last_term);
    raft_spi_ctx = false;

    if (!pg_raft_apply_snapshot_state(node_map, partition_map))
    {
        snprintf(out, sizeof(out), "%lld 0", (long long) out_term);
        PG_RETURN_TEXT_P(cstring_to_text(out));
    }

    /*
     * 日志行：保留尾巴时只删基点及之前；整段作废时连尾巴一起删 ——
     * 那段尾巴是另一条历史，留着会在 restore 时被灌回环。
     */
    if (!keep_tail)
        delete_log_entries_after_sql(&ctx, last_idx);
    {
        StringInfoData sql;
        bool           spi_owned;

        if (raft_persist_spi_begin(&spi_owned))
        {
            if (raft_log_table_ready())
            {
                initStringInfo(&sql);
                appendStringInfo(&sql,
                                 "DELETE FROM partdist.raft_log "
                                 "WHERE group_id = 0 AND log_index <= %lld",
                                 (long long) last_idx);
                (void) SPI_execute(sql.data, false, 0);
                pfree(sql.data);
            }
            raft_persist_spi_end(spi_owned);
        }
    }

    SpinLockAcquire(&ctx.log->mutex);
    ctx.log->base_index = last_idx;
    ctx.log->base_term = last_term;
    ctx.log->mutation_epoch++;
    if (!keep_tail || ctx.log->last_log_index < last_idx)
        ctx.log->last_log_index = last_idx;
    if (ctx.log->commit_index < last_idx)
        ctx.log->commit_index = last_idx;
    /*
     * apply 游标**回拨**到 last_idx，不是只往上抬。状态机刚被整表替换成
     * "截至 last_idx 的那一份"，保留下来的尾巴（last_idx+1..）必须在它上面
     * 重放一遍才对得上；只抬不降的话，本地 last_applied 若已经越过 last_idx，
     * 那段尾巴就永远不会再 apply —— 状态机反而**倒退**成快照那一刻的样子。
     * 控制面的 apply 全是幂等 upsert（partition_map 还带任期栅栏），重放无害。
     */
    ctx.log->last_applied = last_idx;
    SpinLockRelease(&ctx.log->mutex);

    if (!persist_hard_state_unlocked(&ctx) || !raft_hardstate_healthy(&ctx))
        ereport(ERROR,
                (errcode(ERRCODE_IO_ERROR),
                 errmsg("pg_raft: snapshot hardstate could not be persisted"),
                 errhint("The SQL transaction will abort and this Raft group remains fenced; in-memory state may require recovery.")));
    success = 1;

    elog(LOG, "pg_raft: 已安装组 0 快照 last_included=(%lld,%lld)，%s",
         (long long) last_idx, (long long) last_term,
         keep_tail ? "保留其后的日志尾巴" : "整段日志作废");

    snprintf(out, sizeof(out), "%lld %d", (long long) out_term, success);
    PG_RETURN_TEXT_P(cstring_to_text(out));
}

Datum
pg_raft_apply_committed(PG_FUNCTION_ARGS)
{
    volatile bool result = false;

    /* Keep control apply out of arbitrary long/prepared transactions. The
     * maintenance worker invokes this as one standalone autocommit query. */
    if (!superuser() || IsTransactionBlock() || ctrl_autocommit_apply ||
        !refresh_control_genesis())
        PG_RETURN_BOOL(false);
    ctrl_autocommit_apply = true;
    PG_TRY();
    {
        result = pg_raft_consensus_apply_pending();
    }
    PG_FINALLY();
    {
        ctrl_autocommit_apply = false;
    }
    PG_END_TRY();
    PG_RETURN_BOOL(result);
}

Datum
pg_raft_rpc(PG_FUNCTION_ARGS)
{
    char  *msg;
    char   type[8];
    int64  in_term = 0;
    int    in_node = 0;
    int64  in_last_idx = 0;
    int64  in_last_term = 0;
    long long in_group = 0;
    int    nparsed;
    volatile int64  my_term;
    volatile int    flag = 0;
    volatile bool   need_persist = false;
    char   out[64];
    RaftGroupCtx ctx;
    LOCKTAG outer_lock;

    if (RaftGroups == NULL || !pg_raft_raft_enabled)
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));

    msg = text_to_cstring(PG_GETARG_TEXT_PP(0));

    /* 第 6 个 token 是 group_id，缺省 0（兼容组化前的报文） */
    nparsed = sscanf(msg, "%7s %lld %d %lld %lld %lld",
                     type,
                     (long long *) &in_term,
                     &in_node,
                     (long long *) &in_last_idx,
                     (long long *) &in_last_term,
                     &in_group);
    if (nparsed < 3)
    {
        pfree(msg);
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));
    }
    if (nparsed < 6)
        in_group = 0;

    if ((strcmp(type,"RV")!=0 && strcmp(type,"PV")!=0 && strcmp(type,"AE")!=0) ||
        in_term<=0 || in_node<=0 || in_node>=PG_UINT16_MAX || in_group<0)
    {
        pfree(msg);
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));
    }

    if (!raft_peer_allowed(in_node))
    {
        pfree(msg);
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));
    }

    raft_rpc_bound_lock_wait();
    parse_peers();

    if (!raft_group_ensure((int64) in_group, NULL, 0, &ctx, true))   /* hearsay */
    {
        pfree(msg);
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));
    }

    /* Dynamic voters are read from the recovered journal, not genesis.
     * Restore before testing voter membership, with no term or vote change. */
    if (raft_membership_protocol_active(ctx.group_id))
    {
        restore_hard_state_if_needed(&ctx);
        if (!raft_hardstate_healthy(&ctx) || !restore_persistent_log_if_needed(&ctx))
        {
            pfree(msg);
            PG_RETURN_TEXT_P(cstring_to_text("0 0"));
        }
    }

    /* Unknown voters cannot grant votes. Legacy partition_map restoration
     * below is retained but does not prove durable configuration provenance;
     * secure learner/bootstrap integration is still required. */
    (void) group_resolve_membership(&ctx);

    /* Reject before loading/updating term or voting. A learner can receive a
     * leader's replication, but cannot vote or impersonate a voter leader. */
    if (((strcmp(type,"RV")==0 || strcmp(type,"PV")==0) &&
         !known_voters_allow_request(&ctx,in_node)) ||
        (strcmp(type,"AE")==0 && !known_voters_allow_leader(&ctx,in_node)))
    {
        pfree(msg);
        PG_RETURN_TEXT_P(cstring_to_text("0 0"));
    }

    restore_hard_state_if_needed(&ctx);
    if (!raft_hardstate_healthy(&ctx))
    {
        SpinLockAcquire(&ctx.cons->mutex);
        my_term = ctx.cons->current_term;
        SpinLockRelease(&ctx.cons->mutex);
        pfree(msg);
        snprintf(out, sizeof(out), "%ld 0", (long) my_term);
        PG_RETURN_TEXT_P(cstring_to_text(out));
    }

    /*
     * ★ 2026-10-12（安全性）：投票之前先把持久日志灌回内存。
     *
     * 重启后数据组的日志环是空的，要等某条有 SPI 的路径（AppendEntries、提案……）才从
     * partdist.raft_log 灌回来；投票路径原来只恢复 HardState、不恢复日志 ——
     * 于是刚重启的节点拿"空日志"去比候选人的日志新旧，**谁来都投**。实测（演示二 P059 整簇重启后）：
     * 日志只有 30 条的候选人拿到了日志有 35 条（31..35 已提交）的成员的票，当选后用新任期条目
     * 把那几条**已提交**的条目截掉重写 —— 违反 Raft 的 Leader Completeness。
     * 灌不回来（SPI 拿不到等）就不投：拒投只影响活性（下一轮再来），投错是安全性事故。
     */
    if (!restore_persistent_log_if_needed(&ctx) || !raft_hardstate_healthy(&ctx))
    {
        SpinLockAcquire(&ctx.cons->mutex);
        my_term = ctx.cons->current_term;
        SpinLockRelease(&ctx.cons->mutex);
        elog(LOG, "pg_raft: 组 %lld 本节点日志尚未从持久层灌回，暂不应答 %s（节点 %d）",
             in_group, type, in_node);
        pfree(msg);
        snprintf(out, sizeof(out), "%ld 0", (long) my_term);
        PG_RETURN_TEXT_P(cstring_to_text(out));
    }

    /* P7-N50：预选 —— 只回答"会不会投"，不改任何状态（任期、投票、计时器都不动） */
    if (strcmp(type, "PV") == 0)
    {
        bool leader_alive;
        bool config_permits = true;

        SpinLockAcquire(&ctx.cons->mutex);
        SpinLockAcquire(&ctx.log->mutex);
        my_term = ctx.cons->current_term;
        leader_alive = (ctx.cons->state == RAFT_LEADER) ||
            (ctx.cons->leader_id != 0 && ctx.cons->last_leader_contact != 0 &&
             !TimestampDifferenceExceeds(ctx.cons->last_leader_contact, GetCurrentTimestamp(),
                                         pg_raft_election_timeout_ms));
        if (raft_membership_protocol_active(ctx.group_id))
        {
            RaftMembershipMachine machine;

            config_permits = group_membership_machine_locked(&ctx, &machine) &&
                raft_membership_is_voter(&machine.effective, (uint32) pg_raft_node_id) == 1 &&
                raft_membership_is_voter(&machine.effective, (uint32) in_node) == 1;
        }
        if (config_permits && !ctx.g->hs_failed && !ctx.g->physical_conflict_pending && in_term > my_term && !leader_alive &&
            candidate_log_is_up_to_date_locked(&ctx, in_last_idx, in_last_term))
            flag = 1;
        SpinLockRelease(&ctx.log->mutex);
        SpinLockRelease(&ctx.cons->mutex);
        if (!raft_hardstate_healthy(&ctx))
            flag = 0;
        pfree(msg);
        snprintf(out, sizeof(out), "%ld %d", (long) my_term, flag);
        PG_RETURN_TEXT_P(cstring_to_text(out));
    }

    outer_lock = raft_transition_lock(&ctx);
    raft_transition_acquire(&outer_lock);
    PG_TRY();
    {
        bool admission = refresh_control_genesis();
        bool config_permits = true;

        SpinLockAcquire(&ctx.cons->mutex);
        SpinLockAcquire(&ctx.log->mutex);
        if (raft_membership_protocol_active(ctx.group_id))
        {
            RaftMembershipMachine machine;

            config_permits = group_membership_machine_locked(&ctx, &machine) &&
                raft_membership_is_voter(&machine.effective, (uint32) in_node) == 1 &&
                (strcmp(type, "RV") != 0 ||
                 raft_membership_is_voter(&machine.effective, (uint32) pg_raft_node_id) == 1);
        }
        my_term = ctx.cons->current_term;
        if (admission && config_permits && !ctx.g->hs_failed && !ctx.g->physical_conflict_pending)
        {
            if (in_term > ctx.cons->current_term)
            {
                ctx.cons->current_term = in_term;
                ctx.cons->state = RAFT_FOLLOWER;
                ctx.cons->voted_for = 0;
                ctx.cons->leader_id = 0;
                need_persist = true;
            }
            my_term = ctx.cons->current_term;
            if (strcmp(type, "RV") == 0)
            {
                if (in_term >= my_term &&
                    (ctx.cons->voted_for == 0 || ctx.cons->voted_for == in_node) &&
                    candidate_log_is_up_to_date_locked(&ctx, in_last_idx, in_last_term))
                {
                    ctx.cons->voted_for = in_node;
                    ctx.cons->state = RAFT_FOLLOWER;
                    reset_election_deadline_locked(&ctx);
                    need_persist = true;
                    flag = 1;
                }
            }
            else if (strcmp(type, "AE") == 0 && in_term >= my_term)
            {
                ctx.cons->state = RAFT_FOLLOWER;
                ctx.cons->leader_id = in_node;
                ctx.cons->last_leader_contact = GetCurrentTimestamp();
                reset_election_deadline_locked(&ctx);
                need_persist = true;
                flag = 1;
            }
            my_term = ctx.cons->current_term;
        }
        SpinLockRelease(&ctx.log->mutex);
        SpinLockRelease(&ctx.cons->mutex);
        if (need_persist && !persist_hard_state_unlocked(&ctx))
            flag = 0;
        if (!raft_hardstate_healthy(&ctx))
            flag = 0;
    }
    PG_FINALLY();
    {
        raft_transition_release(&outer_lock);
    }
    PG_END_TRY();

    pfree(msg);
    snprintf(out, sizeof(out), "%ld %d", (long) my_term, flag);
    PG_RETURN_TEXT_P(cstring_to_text(out));
}

/* ---- 组管理 SQL 接口 ---- */

/* 从 int[] 参数抽取成员节点 id */
static int
extract_members(ArrayType *arr, int *out)
{
    Datum *elems;
    bool  *nulls;
    int    nelems;
    int    n = 0;
    int    i;

    if (arr == NULL)
        return 0;

    deconstruct_array(arr, INT4OID, 4, true, TYPALIGN_INT,
                      &elems, &nulls, &nelems);
    if (nelems > RAFT_MAX_PEERS)
        ereport(ERROR,
                (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                 errmsg("pg_raft: a group cannot have more than %d members", RAFT_MAX_PEERS)));
    for (i = 0; i < nelems; i++)
    {
        int member, j;

        if (nulls[i])
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                     errmsg("pg_raft: group members cannot include NULL")));
        member = DatumGetInt32(elems[i]);
        if (member <= 0 || member >= PG_UINT16_MAX)
            ereport(ERROR,
                    (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                     errmsg("pg_raft: invalid member node id %d", member)));
        for (j = 0; j < n; j++)
            if (out[j] == member)
                ereport(ERROR,
                        (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                         errmsg("pg_raft: duplicate member node id %d", member)));
        out[n++] = member;
    }
    return n;
}

Datum
pg_raft_group_create(PG_FUNCTION_ARGS)
{
    int64        group_id = PG_GETARG_INT64(0);
    ArrayType   *arr = PG_ARGISNULL(1) ? NULL : PG_GETARG_ARRAYTYPE_P(1);
    int          members[RAFT_MAX_PEERS];
    int          n_members;
    RaftGroupCtx ctx;

    if (RaftGroups == NULL)
        PG_RETURN_BOOL(false);
    if (group_id <= 0)
        ereport(ERROR,
                (errmsg("pg_raft: group_id 必须 > 0（0 为控制面组，自动存在）")));

    /* An arbitrary SQL array cannot establish a durable genesis. Creating
     * even an inert slot would consume its permanent history marker, so do
     * not allocate anything until verified bootstrap is integrated. */
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("pg_raft: data-group bootstrap is disabled"),
             errdetail("Legacy membership arrays do not prove a committed configuration or safe local incarnation."),
             errhint("Use a verified bootstrap or offline upgrade procedure once available; preserve existing group files.")));

    parse_peers();
    n_members = extract_members(arr, members);

    /*
     * ★ 不接受"成员集未知"的数据组（DTX_2PC_DESIGN.md §9.2）。
     * p_members 的 SQL 默认值是 NULL，此前会直接建出一个 n_members == 0 的组，
     * 而旧语义把它当"全体节点"——该组于是向全集群广播选举、把多数派算成 5/9，
     * 实测导致真正的数据持有者掉成 follower、分片不可用。
     * 现在：先从控制面 partition_map 导出；导不出来就直接报错，不建这种组。
     */
    if (n_members == 0)
        n_members = group_members_from_partition_map(group_id, members);

    if (n_members == 0)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("pg_raft: 数据组 %lld 的成员集未知，拒绝建组",
                        (long long) group_id),
                 errdetail("数据组的多数派必须按真实副本集计算；分片副本集是全体节点的"
                           "真子集，空成员集不能当作\"全体节点\"。"),
                 errhint("显式给出成员集：partdist.pg_raft_group_create(%lld, ARRAY[...]::int[])；"
                         "或先让控制面把该分区登记进 partdist.partition_map。",
                         (long long) group_id)));

    /* master 只做协调与登记，不作任何分区的数据副本（主/从都不行） */
    if (pg_raft_coordinator_node_id > 0)
    {
        int i;

        for (i = 0; i < n_members; i++)
            if (members[i] == pg_raft_coordinator_node_id)
                ereport(ERROR,
                        (errmsg("pg_raft: 协调节点 %d 不作数据副本，不能加入数据组 %lld 的成员集",
                                pg_raft_coordinator_node_id, (long long) group_id)));
    }

    if (!raft_group_ensure(group_id, members, n_members, &ctx, false))
        PG_RETURN_BOOL(false);

    /* Ensure holds the lifecycle lock only internally; restore takes it
     * separately, so a bad persisted file cannot be reported as success. */
    restore_hard_state_if_needed(&ctx);
    PG_RETURN_BOOL(raft_hardstate_healthy(&ctx));
}

/* A committed control allocation permits only the designated, empty local
 * placement to establish its durable replica identity. It does not make the
 * placement a voting member. The caller must be a standalone, read-only
 * autocommit statement because these files outlive SQL transaction abort. */
static Oid
data_bootstrap_preflight_internal(int64 gid, uint64 generation, bool initial,
                                  int64 *allocation_index, int64 *allocation_term,
                                  unsigned char request_id[16], Oid *relfilenode)
{
    Oid types[3] = {INT8OID, INT4OID, BOOLOID};
    Datum values[3] = {Int64GetDatum(gid), Int32GetDatum(pg_raft_node_id), BoolGetDatum(initial)};
    Oid relid = InvalidOid;
    bool spi_owned, isnull;
    Datum datum;
    char *uuid;
    uint64 actual_generation;

    if (!raft_persist_spi_begin(&spi_owned))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_raft: cannot inspect local shard identity")));
    if (SPI_execute_with_args(
            "SELECT local_oid FROM partdist.shard_identity WHERE global_shard_id=$1",
            1, types, values, NULL, true, 2) == SPI_OK_SELECT &&
        SPI_processed == 1)
    {
        datum = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                              1, &isnull);
        if (!isnull)
            relid = DatumGetObjectId(datum);
    }
    raft_persist_spi_end(spi_owned);
    if (!OidIsValid(relid))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_raft: local shard identity for group %lld is missing",
                               (long long) gid),
                        errhint("Create the designated empty Citus placement and register its shard identity before bootstrap.")));

    /* Block writers, VACUUM, index creation and rewrites until all independent
     * files have been checked/synced. ShareRowExclusiveLock also conflicts
     * with the ShareLock taken by non-concurrent CREATE INDEX; plain ShareLock
     * would allow that catalog/file set change during baseline inspection.
     * AccessExclusiveLock WAL-logs the lock for standby replay and assigns an
     * XID even in this otherwise read-only statement, invalidating the
     * committed-input-only check below. Keep that check: bootstrap must never
     * certify this transaction's catalog/data changes. */
    LockRelationOid(relid, ShareRowExclusiveLock);
    if (!DatumGetBool(DirectFunctionCall1(pg_raft_verify_group_allocation,
                                          Int64GetDatum(gid))))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_raft: group %lld has no matching committed control allocation",
                               (long long) gid)));
    if (!raft_persist_spi_begin(&spi_owned))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_raft: cannot inspect allocation and physical shard")));
    if (SPI_execute_with_args(
            "SELECT g.control_index,g.control_term,g.change_id::text,c.relfilenode "
            "FROM partdist.raft_group_genesis g "
            "JOIN partdist.shard_identity si ON si.global_shard_id=g.group_id "
            "JOIN pg_catalog.pg_class c ON c.oid=si.local_oid "
            "JOIN pg_catalog.pg_dist_shard ds ON ds.shardid=g.group_id "
            "WHERE g.group_id=$1 AND g.state='allocated' "
            "AND g.placement_node=$2 AND g.generation=$1::numeric+1 "
            "AND g.cluster_uuid::text=partdist.pg_raft_cluster_uuid() "
            "AND si.local_oid=c.oid AND si.relfilenode=c.relfilenode "
            "AND si.relfilenode<>0 AND si.local_relname=c.relname "
            "AND si.logical_relid=ds.logicalrelid "
            "AND c.relkind='r' AND c.relpersistence='p' "
            "AND c.oid=pg_catalog.to_regclass(pg_catalog.shard_name(ds.logicalrelid,ds.shardid))::oid "
            "AND (NOT $3 OR pg_catalog.pg_relation_size(c.oid)=0)",
            3, types, values, NULL, true, 2) != SPI_OK_SELECT ||
        SPI_processed != 1)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_raft: placement %lld is not the allocated empty physical shard on this node",
                               (long long) gid),
                        errhint("Check placement node, shard_identity, pg_dist_shard, relfilenode, and empty heap; never overwrite an existing shard.")));
    datum = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                          1, &isnull);
    if (isnull || (*allocation_index = DatumGetInt64(datum)) <= 0)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("pg_raft: invalid allocation index")));
    datum = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                          2, &isnull);
    if (isnull || (*allocation_term = DatumGetInt64(datum)) <= 0)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("pg_raft: invalid allocation term")));
    uuid = SPI_getvalue(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3);
    if (uuid == NULL || rci_parse_uuid(uuid, request_id) != 0)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("pg_raft: invalid allocation request UUID")));
    pfree(uuid);
    datum = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                          4, &isnull);
    if (isnull || !OidIsValid(*relfilenode = DatumGetObjectId(datum)))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("pg_raft: invalid shard relfilenode")));
    raft_persist_spi_end(spi_owned);

    if (initial && !raft_persist_spi_begin(&spi_owned))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_raft: cannot inspect physical baseline")));
    if (initial)
    {
      values[0] = ObjectIdGetDatum(relid);
      types[0] = OIDOID;
      if (SPI_execute_with_args(
            "SELECT (b.status->>'state')='missing' "
            "AND (b.status->>'checkpoint_durable') IS NULL "
            "AND (i.status->>'prefix_count')='0' "
            "AND (i.status->>'physical_max_plsn')='0' "
            "AND (i.status->>'verified_through_plsn')='0' "
            "FROM (SELECT partdist.shard_baseline_status($1) AS status) b "
            "CROSS JOIN (SELECT partdist.partwal_verify_prefix_inventory($1,0) AS status) i",
            1, types, values, NULL, true, 1) != SPI_OK_SELECT ||
        SPI_processed != 1 ||
        (datum = SPI_getbinval(SPI_tuptable->vals[0],
                               SPI_tuptable->tupdesc, 1, &isnull),
         isnull || !DatumGetBool(datum)))
          ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                          errmsg("pg_raft: local shard %u has no verified empty baseline", relid),
                          errhint("Inspect shard_baseline_status and partwal_verify_prefix_inventory; a previously used shard cannot be initial placement.")));
      if (SPI_execute("SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_prepared_xacts)",
                    true, 1) != SPI_OK_SELECT || SPI_processed != 1 ||
        (datum = SPI_getbinval(SPI_tuptable->vals[0],
                               SPI_tuptable->tupdesc, 1, &isnull),
         isnull || DatumGetBool(datum)))
          ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                          errmsg("pg_raft: prepared transactions prevent empty placement bootstrap"),
                          errhint("Resolve prepared transactions and retry the same allocation.")));
      raft_persist_spi_end(spi_owned);
    }
    if (TransactionIdIsValid(GetTopTransactionIdIfAny()) ||
        !pg_raft_group_generation(gid, &actual_generation) ||
        actual_generation != generation)
        ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                        errmsg("pg_raft: bootstrap preflight cannot establish committed identity")));

    /* The Citus empty relation and catalog rows came from an earlier commit.
     * Flush their PG WAL before independently durable RLI/RDL/HardState. This
     * is only the PG WAL leg of the durability proof. Use the record END,
     * not the next-record address past a still-unwritten page header. */
    XLogFlush(GetXLogInsertEndRecPtr());
    return relid;
}

/* Citus hides physical shard pg_class rows from ordinary client sessions.
 * Evidence must not depend on whether this call arrived on a Citus-internal
 * connection or a direct administrator / recovery connection. Scope the
 * visibility setting to this inspection only, on both success and ERROR.
 * This changes no catalog, transaction protocol, admission or write fence. */
static Oid
data_bootstrap_preflight(int64 gid, uint64 generation, bool initial,
                         int64 *allocation_index, int64 *allocation_term,
                         unsigned char request_id[16], Oid *relfilenode)
{
    int nest = NewGUCNestLevel();
    Oid relid = InvalidOid;

    PG_TRY();
    {
        (void) set_config_option("citus.override_table_visibility", "false",
                                 PGC_SUSET, PGC_S_SESSION, GUC_ACTION_SAVE,
                                 true, ERROR, false);
        relid = data_bootstrap_preflight_internal(gid, generation, initial,
                                                  allocation_index, allocation_term,
                                                  request_id, relfilenode);
    }
    PG_FINALLY();
    {
        AtEOXact_GUC(false, nest);
    }
    PG_END_TRY();
    return relid;
}

static bool
data_bootstrap_file_present(const char *path)
{
    struct stat st;

    if (lstat(path, &st) == 0)
    {
        if (!S_ISREG(st.st_mode) || st.st_nlink != 1)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("pg_raft: unsafe bootstrap file %s", path)));
        return true;
    }
    if (errno != ENOENT)
        ereport(ERROR, (errcode_for_file_access(),
                        errmsg("pg_raft: cannot inspect bootstrap file %s: %m", path)));
    return false;
}

Datum
pg_raft_group_bootstrap_allocated(PG_FUNCTION_ARGS)
{
    int64 gid = PG_GETARG_INT64(0);
    uint64 generation;
    int64 allocation_index = 0, allocation_term = 0;
    unsigned char allocation_request[16];
    unsigned char cluster_uuid[16];
    RliIdentity identity = {0};
    RliRecord replica = {0};
    RaftInitialBaselineFile baseline;
    RaftGroupState *scratch;
    RaftGroupCtx staging, live;
    LOCKTAG transition;
    Oid relid, relfilenode = InvalidOid;
    bool already_active = false;
    char path_seen[MAXPGPATH], path_rdl[MAXPGPATH], path_hs[MAXPGPATH];
    char path_baseline[MAXPGPATH];
    bool seen, rdl, hs, proof, was_present;
    int found;
    char *status;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("pg_raft: data bootstrap requires superuser")));
    if (gid <= 0 || pg_raft_node_id <= 0 ||
        pg_raft_node_id >= PG_UINT16_MAX ||
        pg_raft_node_id == pg_raft_coordinator_node_id)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("pg_raft: invalid local data placement identity")));
    if (IsTransactionBlock() || TransactionIdIsValid(GetTopTransactionIdIfAny()))
        ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                        errmsg("pg_raft: data bootstrap requires one standalone autocommit statement")));
    if (!enableFsync || !pg_raft_raft_enabled || RaftGroups == NULL ||
        DataDir == NULL ||
        !pg_raft_cluster_identity(cluster_uuid) ||
        !pg_raft_group_generation(gid, &generation) || generation == 0)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_raft: local durable cluster identity is unavailable")));

    scratch = palloc0(sizeof(*scratch));
    scratch->group_id = gid;
    scratch->in_use = true;
    SpinLockInit(&scratch->cons.mutex);
    SpinLockInit(&scratch->log.mutex);
    staging.group_id = gid;
    staging.slot_generation = 0; /* private unpublished bootstrap state */
    staging.g = scratch;
    staging.cons = &scratch->cons;
    staging.log = &scratch->log;
    identity.system_identifier = GetSystemIdentifier();
    identity.node_id = (uint32) pg_raft_node_id;
    memcpy(identity.cluster_uuid, cluster_uuid, sizeof(cluster_uuid));
    snprintf(path_seen, sizeof(path_seen), "%s/pg_raft_seen.%lld", DataDir,
             (long long) gid);
    snprintf(path_rdl, sizeof(path_rdl), "%s/pg_raft_durable_log.%lld", DataDir,
             (long long) gid);
    hard_state_path(&staging, path_hs, sizeof(path_hs));
    data_initial_baseline_path(gid, path_baseline);
    transition = raft_transition_lock(&staging);
    raft_transition_acquire(&transition);
    PG_TRY();
    {
        LWLock *hardlock = raft_hardstate_lock(gid);
        RaftJournalGuard journal;
        uint64 base = 0, base_term = 0, last = 0, committed = 0;

        found = rli_try_get(DataDir, &identity, (uint64) gid, &replica);
        if (found < 0)
        {
            int saved_errno = errno;
            ereport(ERROR, (errcode(saved_errno == EAGAIN ? ERRCODE_LOCK_NOT_AVAILABLE :
                                    saved_errno == EILSEQ ? ERRCODE_DATA_CORRUPTED : ERRCODE_IO_ERROR),
                            errmsg("pg_raft: local replica identity is unavailable: %m"),
                            errhint("Retry the same request after concurrent identity updates finish; preserve files if the error is persistent.")));
        }
        if (found == 1 && replica.state != RLI_STATE_STAGING &&
            replica.state != RLI_STATE_ACTIVE)
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("pg_raft: retired group %lld needs an authorized rejoin, not initial bootstrap",
                                   (long long) gid)));
        already_active = found == 1 && replica.state == RLI_STATE_ACTIVE;
        if (found == 0 &&
            (pg_raft_history_status(gid) != 0 ||
             data_bootstrap_file_present(path_seen) ||
             data_bootstrap_file_present(path_rdl) ||
             data_bootstrap_file_present(path_hs) ||
             data_bootstrap_file_present(path_baseline) ||
             raft_group_ctx(gid, &live)))
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("pg_raft: group %lld has historical files or participation but no local replica identity",
                                   (long long) gid),
                            errhint("Do not initialize a new group over historical state; use verified offline recovery.")));
        relid = data_bootstrap_preflight(gid, generation, !already_active,
                                         &allocation_index, &allocation_term,
                                         allocation_request, &relfilenode);
        if (found == 0)
        {
            if (rli_try_transition(DataDir, &identity, (uint64) gid, generation,
                               0, RLI_STATE_STAGING, 0,
                               (uint64) allocation_index,
                               (uint64) allocation_term,
                               allocation_request, &replica) != 0)
            {
                int saved_errno = errno;
                ereport(ERROR, (errcode(saved_errno == EAGAIN ? ERRCODE_LOCK_NOT_AVAILABLE : ERRCODE_IO_ERROR),
                                errmsg("pg_raft: cannot durably stage local replica: %m"),
                                errhint("Retain the allocation UUID and retry; lock contention does not authorize reinitialization.")));
            }
        }
        else if (replica.group_generation != generation ||
                 replica.local_incarnation != 1 ||
                 replica.authorization_group_id != 0 ||
                 replica.authorization_index != (uint64) allocation_index ||
                 replica.authorization_term != (uint64) allocation_term ||
                 (replica.state == RLI_STATE_STAGING &&
                  memcmp(replica.request_id, allocation_request, 16) != 0))
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("pg_raft: local replica does not match committed first allocation")));

        LWLockAcquire(hardlock, LW_EXCLUSIVE);
        PG_TRY(_bootstrap_hard);
        {
            seen = data_bootstrap_file_present(path_seen);
            rdl = data_bootstrap_file_present(path_rdl);
            hs = data_bootstrap_file_present(path_hs);
            if (already_active && (!seen || !rdl || !hs))
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                                errmsg("pg_raft: active replica %lld lost durable consensus history",
                                       (long long) gid)));
            if ((!seen && (rdl || hs)) || (!rdl && hs))
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                                errmsg("pg_raft: inconsistent staged consensus files for group %lld",
                                       (long long) gid)));
            if (already_active)
            {
                if (!pg_raft_history_check(gid, false, true))
                    ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                                    errmsg("pg_raft: active group history is unavailable")));
            }
            else if (!pg_raft_history_prepare_staged(gid))
                ereport(ERROR, (errcode(ERRCODE_IO_ERROR),
                                errmsg("pg_raft: cannot durably prepare staged group history")));
            was_present = false;
            if (!raft_seen_marker(&staging, true, &was_present) ||
                was_present != seen)
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                                errmsg("pg_raft: group seen marker is unavailable or inconsistent")));
            if (!already_active && !hs &&
                !raft_journal_prepare_staged_initial(&staging))
                ereport(ERROR, (errcode(ERRCODE_IO_ERROR),
                                errmsg("pg_raft: cannot durably prepare staged Raft descriptor journal")));
            if (!raft_journal_open(&staging, &journal))
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                                errmsg("pg_raft: cannot verify local Raft descriptor journal")));
            if (rdl_base_index(journal.journal, &base, &base_term) != 0 ||
                rdl_last_index(journal.journal, &last) != 0 ||
                rdl_commit_index(journal.journal, &committed) != 0 ||
                (!already_active &&
                 (base != 0 || base_term != 0 || last != 0 || committed != 0)))
            {
                raft_journal_close(&journal);
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                                errmsg("pg_raft: staged descriptor journal is not a never-voted empty genesis")));
            }
            raft_journal_close(&journal);
            if (!hs)
            {
                if (!raft_initial_hardstate_create(&staging))
                    ereport(ERROR, (errcode(ERRCODE_IO_ERROR),
                                    errmsg("pg_raft: cannot durably create initial hardstate")));
                staging.g->hs_loaded = true;
            }
            else
            {
                restore_hard_state_under_lock(&staging);
                if (!raft_hardstate_healthy(&staging) ||
                    (!already_active &&
                     (staging.cons->current_term != 0 ||
                      staging.cons->voted_for != 0 ||
                      staging.log->commit_index != 0 ||
                      staging.log->last_applied != 0 ||
                      staging.log->base_index != 0)))
                    ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                                    errmsg("pg_raft: staged hardstate is not a never-voted empty genesis")));
            }
        }
        PG_FINALLY(_bootstrap_hard);
        {
            LWLockRelease(hardlock);
        }
        PG_END_TRY(_bootstrap_hard);

        proof = data_bootstrap_file_present(path_baseline);
        if (already_active && !proof)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("pg_raft: active replica lost its initial physical baseline proof")));
        if (!proof &&
            !data_initial_baseline_create(gid, &identity, &replica,
                                          relid, relfilenode))
            ereport(ERROR, (errcode(ERRCODE_IO_ERROR),
                            errmsg("pg_raft: cannot durably bind initial physical baseline: %m")));
        if (!data_initial_baseline_read(gid, &identity, &replica, &baseline) ||
            baseline.local_oid != relid ||
            baseline.relfilenode != relfilenode ||
            memcmp(baseline.allocation_request, allocation_request, 16) != 0)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("pg_raft: initial physical baseline proof conflicts with local placement")));
        if (!already_active)
        {
            if (rli_try_transition(DataDir, &identity, (uint64) gid, generation,
                               replica.local_incarnation, RLI_STATE_ACTIVE, 0,
                               (uint64) allocation_index,
                               (uint64) allocation_term,
                               baseline.activation_request, &replica) != 0)
            {
                int saved_errno = errno;
                ereport(ERROR, (errcode(saved_errno == EAGAIN ? ERRCODE_LOCK_NOT_AVAILABLE : ERRCODE_IO_ERROR),
                                errmsg("pg_raft: local replica activation outcome is uncertain: %m"),
                                errhint("Retry the same allocation; never delete staged files on an unknown outcome.")));
            }
        }
        if (!raft_group_ensure(gid, NULL, 0, &live, true))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("pg_raft: durable local replica exists but its nonvoting slot is unavailable"),
                            errhint("Retry after resolving slot capacity or pending group lifecycle state.")));
        restore_hard_state_if_needed(&live);
        if (!raft_hardstate_healthy(&live) ||
            !restore_persistent_log_if_needed(&live))
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                            errmsg("pg_raft: durable local replica exists but journal recovery is incomplete"),
                            errhint("Inspect local incarnation, baseline, RDL, hardstate and ParWAL; retry only after correcting the reported cause.")));
    }
    PG_FINALLY();
    {
        raft_transition_release(&transition);
    }
    PG_END_TRY();

    status = psprintf("{\"state\":\"prepared_nonvoting\",\"group_id\":%lld,"
                      "\"local_oid\":%u,\"local_incarnation\":%llu,"
                      "\"already_prepared\":%s}",
                      (long long) gid, relid,
                      (unsigned long long) replica.local_incarnation,
                      already_active ? "true" : "false");
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(status)));
}

Datum
pg_raft_group_drop(PG_FUNCTION_ARGS)
{
    int64        group_id = PG_GETARG_INT64(0);
    RaftGroupCtx ctx;
    char         path[MAXPGPATH];
    LWLock      *lock;
    bool         dropped = false;

    if (RaftGroups == NULL)
        PG_RETURN_BOOL(false);
    if (group_id == RAFT_CONTROL_GROUP)
        ereport(ERROR, (errmsg("pg_raft: 控制面组 0 不可删除")));

    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("pg_raft: data-group retirement is disabled"),
             errdetail("A committed tombstone and local incarnation fencing have not been integrated."),
             errhint("Preserve group files until a verified retirement procedure is available.")));

    lock = raft_hardstate_lock(group_id);
    LWLockAcquire(lock, LW_EXCLUSIVE);
    PG_TRY();
    {
        if (raft_group_ctx(group_id, &ctx))
        {
            if (!raft_hardstate_healthy(&ctx))
                ereport(ERROR,
                        (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                         errmsg("pg_raft: cannot drop group %lld after hardstate failure",
                                (long long) group_id),
                         errhint("Preserve the group files and use a verified recovery procedure.")));
            SpinLockAcquire(&RaftGroups->mutex);
            if (ctx.g->in_use && ctx.g->group_id == group_id)
            {
                ctx.g->in_use = false;
                RaftGroups->n_groups--;
                dropped = true;
            }
            SpinLockRelease(&RaftGroups->mutex);
            if (dropped)
            {
                raft_tombstone_add(group_id);
                hard_state_path(&ctx, path, sizeof(path));
                if (unlink(path) != 0 && errno != ENOENT)
                    elog(WARNING, "pg_raft: 删除 hardstate 文件 \"%s\" 失败: %m", path);
            }
        }
    }
    PG_FINALLY();
    {
        LWLockRelease(lock);
    }
    PG_END_TRY();
    PG_RETURN_BOOL(dropped);
}

/*
 * pg_raft_hardstate_purge(group_ids bigint[]) —— ★ P7-N110：按组号删 hardstate 文件，不要求组在内存里。
 *
 * 删表的自动清理拆完组后对被删的组号调一遍：兜住拆组时这台节点不在线、或旧版本写者把文件
 * 写回来的情况（拆组和核对都只看内存里的组，看不到这种文件）。组还在内存里的、组 0 一律跳过。
 * 只能用于确定已经删掉的分片（组号已不在 pg_dist_shard 里）。返回删掉的文件数。
 */
Datum
pg_raft_hardstate_purge(PG_FUNCTION_ARGS)
{
    ArrayType  *arr = PG_GETARG_ARRAYTYPE_P(0);
    Datum      *elems;
    bool       *nulls;
    int         n;
    int         i;
    int         removed = 0;

    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("pg_raft: hardstate purge is disabled"),
             errdetail("Deleting local history without a verified durable tombstone can revive an old replica.")));

    deconstruct_array(arr, INT8OID, 8, FLOAT8PASSBYVAL, TYPALIGN_DOUBLE, &elems, &nulls, &n);
    for (i = 0; i < n; i++)
    {
        int64        gid;
        RaftGroupCtx ctx;
        char         path[MAXPGPATH];
        LWLock      *lock;

        if (nulls[i])
            continue;
        gid = DatumGetInt64(elems[i]);
        if (gid == RAFT_CONTROL_GROUP)
            continue;
        lock = raft_hardstate_lock(gid);
        LWLockAcquire(lock, LW_EXCLUSIVE);
        PG_TRY();
        {
            if (!raft_group_ctx(gid, &ctx))
            {
                snprintf(path, sizeof(path), "%s/pg_raft_hardstate.%lld", DataDir, (long long) gid);
                if (unlink(path) == 0)
                    removed++;
                else if (errno != ENOENT)
                    elog(WARNING, "pg_raft: 删除 hardstate 文件 \"%s\" 失败: %m", path);
            }
        }
        PG_FINALLY();
        {
            LWLockRelease(lock);
        }
        PG_END_TRY();
    }
    PG_RETURN_INT32(removed);
}

/*
 * pg_raft_group_campaign —— 受控切主：让**本节点**在下一个 tick 就对**这一个组**发起选举。
 *
 * ★ 2026-09-18（扩展验收 [9] 第 2 轮 FAIL 定因）：此前唯一的切主手段是节点级 GUC ——
 *   旧主 heartbeat_ms 调到 60 s、目标 election_timeout 调到 300 ms。这两个旋钮都作用于
 *   **节点上的全部组**：旧主当主的每个组一起断心跳，目标又以 300 ms 超时在 2 vCPU 抖动下
 *   顺手抢走第三台的组。实测一次"切组 102747"把 6 个组全部压到 :5435，其升主前置在同一条
 *   异步连接上串行排队，102747 排在一个卡满 60 s 的组后面，还没轮到就丢了领导权。
 *
 * 做法：给该组置 campaign_pending，本节点下一个 tick 无条件发起一次选举（一次性，tick 读后
 * 清零；没选上由调用方再发）。不用"把选举截止期置到期"：现任 leader 的心跳会把它推回去。
 * 投票规则不变（Raft 原样：更高任期 + 日志至少一样新即投），旧主收到更高任期的 RV 自行降为
 * follower，别的组一概不受影响。本节点已是 leader、或不是该组成员时不做任何事。返回是否已置位。
 */
Datum
pg_raft_group_campaign(PG_FUNCTION_ARGS)
{
    int64        group_id = PG_GETARG_INT64(0);
    RaftGroupCtx ctx;
    bool         armed = false;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        PG_RETURN_BOOL(false);
    if (group_id == RAFT_CONTROL_GROUP)
        ereport(ERROR, (errmsg("pg_raft: 控制面组 0 不走受控切主")));
    if (!raft_group_ctx(group_id, &ctx))
        PG_RETURN_BOOL(false);
    if (!group_has_member(&ctx, pg_raft_node_id))
        PG_RETURN_BOOL(false);
    restore_hard_state_if_needed(&ctx);
    if (!restore_persistent_log_if_needed(&ctx) || !raft_hardstate_healthy(&ctx))
        PG_RETURN_BOOL(false);

    SpinLockAcquire(&ctx.cons->mutex);
    if (!ctx.g->hs_failed && ctx.cons->state != RAFT_LEADER)
    {
        ctx.cons->campaign_pending = true;
        armed = true;
    }
    SpinLockRelease(&ctx.cons->mutex);

    if (armed)
        ereport(LOG,
                (errmsg("pg_raft: 组 %lld 受控切主：本节点 %d 下一个 tick 发起选举",
                        (long long) group_id, pg_raft_node_id)));
    PG_RETURN_BOOL(armed);
}

/*
 * ★ P7-N94/N102（2026-10-17）：计划内领导权转交 —— 在**现任主**上调用。
 *
 * 只用 pg_raft_group_campaign（在目标上强制竞选）做计划内切主，持续写入时是在碰运气：
 * 从核对"目标日志不短于现任主"到目标真正发起竞选之间，主又写进几条，目标日志就比主和
 * 另一个从都短，投票被拒；而强制竞选跳过预选、抬了任期，现任主见到更高任期先退位 ——
 * 整组重新选举、在途提交被丢弃、新任期登记又触发归队检查给目标重发基线（2026-10-17
 * 演示预演实测：orders 分片任期 4 → 8，写入断了 3 分钟）。
 *
 * 这里按 Raft 论文 §3.10 的做法：
 *   ① 拿住本组的复制认领位 —— 新的提交都在 replicate_claim 门口排队，日志不再增长；
 *   ② 把目标追平到本节点日志末尾（match_index == last_log_index）；
 *   ③ 请目标在下一个 tick 竞选（它的日志和本节点一样新，另外的成员不可能更新，必然当选）；
 *   ④ 等本节点被新任期替下（或超时），再放开认领位 —— 排队的提交此时发现本节点已不是主，
 *      报"不是该分区组的 leader"（与任何一次切主时在途提交的结局相同）。
 * 目标要能顶上（回放槽位就绪、基线收尾）由调用方先核对（partdist.replica_warmup）。
 * 返回 transferred… 或没转成的原因；认领位一定归还。
 */
PG_FUNCTION_INFO_V1(pg_raft_group_transfer_leader);

Datum
pg_raft_group_transfer_leader(PG_FUNCTION_ARGS)
{
    int64        group_id = PG_GETARG_INT64(0);
    int          target = PG_GETARG_INT32(1);
    int          timeout_ms = PG_ARGISNULL(2) ? 10000 : PG_GETARG_INT32(2);
    RaftGroupCtx ctx;
    int          slot = -1;
    int          i;
    int64        term0;
    int64        last = 0;
    int64        match = 0;
    volatile bool caught_up = false;
    volatile bool sent = false;
    volatile bool stepped = false;
    TimestampTz  start;
    char        *result;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        ereport(ERROR, (errmsg("pg_raft: Raft 没有开启")));
    if (group_id == RAFT_CONTROL_GROUP)
        ereport(ERROR, (errmsg("pg_raft: 控制面组 0 不走领导权转交")));
    if (timeout_ms < 100)
        timeout_ms = 100;

    parse_peers();
    restore_groups_if_needed();
    if (!raft_group_ctx(group_id, &ctx))
        ereport(ERROR, (errmsg("pg_raft: 本节点没有组 %lld", (long long) group_id)));
    if (target == pg_raft_node_id)
        PG_RETURN_TEXT_P(cstring_to_text("already_leader"));

    SpinLockAcquire(&ctx.cons->mutex);
    term0 = ctx.cons->current_term;
    i = ctx.cons->state;
    SpinLockRelease(&ctx.cons->mutex);
    if (i != RAFT_LEADER)
        ereport(ERROR,
                (errmsg("pg_raft: 本节点不是组 %lld 的 leader，转交要在现任主上调用", (long long) group_id)));
    if (!group_has_member(&ctx, target))
        ereport(ERROR,
                (errmsg("pg_raft: 节点 %d 不是组 %lld 的成员", target, (long long) group_id)));
    for (i = 0; i < n_peers; i++)
        if (peers[i].node_id == target)
            slot = i;
    if (slot < 0)
        ereport(ERROR, (errmsg("pg_raft: pg_raft.peers 里没有节点 %d", target)));

    replicate_claim(&ctx);              /* ① 挡住本组新的提交 */
    raft_spi_ctx = true;
    start = GetCurrentTimestamp();
    PG_TRY();
    {
        if (!restore_persistent_log_if_needed(&ctx) || !raft_hardstate_healthy(&ctx))
            ereport(ERROR,
                    (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                     errmsg("pg_raft: group %lld log is not restored; leadership transfer refused",
                            (long long) group_id)));

        /* ② 追平目标 */
        while (!TimestampDifferenceExceeds(start, GetCurrentTimestamp(), timeout_ms))
        {
            int64 m0;
            int64 n0;
            int64 n1;
            bool  leader;

            SpinLockAcquire(&ctx.cons->mutex);
            leader = (ctx.cons->state == RAFT_LEADER && ctx.cons->current_term == term0);
            SpinLockRelease(&ctx.cons->mutex);
            if (!leader)
                break;

            SpinLockAcquire(&ctx.log->mutex);
            last = ctx.log->last_log_index;
            m0 = match = ctx.log->peer_match_index[slot];
            n0 = ctx.log->peer_next_index[slot];
            SpinLockRelease(&ctx.log->mutex);
            if (match >= last)
            {
                caught_up = true;
                break;
            }
            if (!catchup_batch_to_peer(&ctx, slot))
                replicate_to_peer(&ctx, slot);

            SpinLockAcquire(&ctx.log->mutex);
            match = ctx.log->peer_match_index[slot];
            n1 = ctx.log->peer_next_index[slot];
            SpinLockRelease(&ctx.log->mutex);
            if (match == m0 && n1 == n0)
                pg_usleep(50 * 1000L);      /* 没进展（对端忙 / 退避中）：别空转 */
            CHECK_FOR_INTERRUPTS();
        }

        /* ③ 请目标竞选 */
        if (caught_up)
        {
            PGconn   *conn = peer_conn_get(&peers[slot]);
            char      sql[128];
            PGresult *res;

            snprintf(sql, sizeof(sql), "SELECT partdist.pg_raft_group_campaign(%lld)::text",
                     (long long) group_id);
            res = (conn != NULL) ? pq_exec_bounded(conn, sql) : NULL;
            if (res == NULL)
                peer_conn_reset(slot);
            else
            {
                sent = (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1 &&
                        strcmp(PQgetvalue(res, 0, 0), "true") == 0);
                PQclear(res);
            }
        }

        /* ④ 等本节点被新任期替下 */
        while (sent && !TimestampDifferenceExceeds(start, GetCurrentTimestamp(), timeout_ms))
        {
            SpinLockAcquire(&ctx.cons->mutex);
            stepped = (ctx.cons->state != RAFT_LEADER || ctx.cons->current_term != term0);
            SpinLockRelease(&ctx.cons->mutex);
            if (stepped)
                break;
            pg_usleep(20 * 1000L);
            CHECK_FOR_INTERRUPTS();
        }
    }
    PG_FINALLY();
    {
        raft_spi_ctx = false;
        replicate_release(&ctx);
    }
    PG_END_TRY();

    if (stepped)
        result = psprintf("transferred: 组 %lld 交给节点 %d（日志追平到 %lld，用时 %ld ms）",
                          (long long) group_id, target, (long long) last,
                          (long) ((GetCurrentTimestamp() - start) / 1000));
    else if (!caught_up)
        result = psprintf("target_lagging %lld/%lld", (long long) match, (long long) last);
    else if (!sent)
        result = pstrdup("campaign_not_sent");
    else
        result = pstrdup("timeout_still_leader");
    ereport(LOG,
            (errmsg("pg_raft: 组 %lld 领导权转交给节点 %d：%s", (long long) group_id, target, result)));
    PG_RETURN_TEXT_P(cstring_to_text(result));
}

Datum
pg_raft_group_propose(PG_FUNCTION_ARGS)
{
    int64        group_id = PG_GETARG_INT64(0);
    char        *op_type = text_to_cstring(PG_GETARG_TEXT_PP(1));
    char        *payload = text_to_cstring(PG_GETARG_TEXT_PP(2));
    RaftGroupCtx ctx;
    int64        idx;

    /* Membership changes must go through the validated change API. */
    if (strcmp(op_type, RAFT_OP_CONFIG) == 0)
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("pg_raft: OP_CONFIG cannot be proposed directly"),
                 errhint("Use pg_raft_group_change_member for supported data groups.")));
    if (strcmp(op_type, "OP_NODE_IDENTITY") == 0)
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("pg_raft: OP_NODE_IDENTITY requires validated node-identity admission")));
    if (strcmp(op_type, PG_RAFT_OP_GROUP_ALLOCATE) == 0)
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("pg_raft: use the standalone group-allocation request API")));

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        PG_RETURN_INT64(0);

    parse_peers();
    restore_groups_if_needed();

    if (!raft_group_ctx(group_id, &ctx))
        PG_RETURN_INT64(0);

    idx = group_propose(&ctx, op_type, payload);

    pfree(op_type);
    pfree(payload);
    PG_RETURN_INT64(idx);
}

/* Reserve a node identity/address in the existing control quorum. STAGING
 * permits passive prefix catch-up only, never voting. Caller obtains
 * the exact local credential from the target's identity-status endpoint.
 * Activation, retirement and replacement remain separate validated steps. */
static Datum
node_identity_management_request(FunctionCallInfo fcinfo, RniNodeEventKind kind)
{
    int node = PG_GETARG_INT32(0);
    char *sid_text = text_to_cstring(PG_GETARG_TEXT_PP(1));
    pg_uuid_t *incarnation = PG_GETARG_UUID_P(2);
    pg_uuid_t *request = PG_GETARG_UUID_P(kind == RNI_ADDRESS ? 5 : 3);
    RniNodeEvent event;
    RaftGroupCtx ctx;
    unsigned long long sid;
    char *end, *p;
    char payload[RNI_EVENT_MAX_BYTES];
    char *result;
    int64 index;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("pg_raft: superuser required")));
    if (IsTransactionBlock() || TransactionIdIsValid(GetTopTransactionIdIfAny()))
        ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                        errmsg("pg_raft: node identity management requires a standalone autocommit statement")));
    if (node <= 0 || node >= PG_UINT16_MAX || !*sid_text ||
        (*sid_text == '0' && sid_text[1]))
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("pg_raft: invalid node identity")));
    for (p = sid_text; *p; p++)
        if (*p < '0' || *p > '9')
            ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("pg_raft: invalid system identifier")));
    errno = 0;
    sid = strtoull(sid_text, &end, 10);
    if (errno || *end || !sid)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("pg_raft: invalid system identifier")));
    parse_peers();
    if (!pg_raft_raft_enabled || !refresh_control_genesis() || !raft_control_ctx(&ctx) ||
        !restore_persistent_log_if_needed(&ctx) || !raft_admission_healthy(&ctx))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_raft: control identity or durable history is unavailable")));
    memset(&event, 0, sizeof(event));
    memcpy(event.cluster_uuid, control_cluster_uuid, 16);
    event.identity.node_id = (uint32) node;
    event.identity.system_identifier = (uint64) sid;
    memcpy(event.identity.incarnation, incarnation->data, 16);
    memcpy(event.request_id, request->data, 16);
    event.kind = kind;
    if (kind == RNI_ADDRESS)
    {
        char *host = text_to_cstring(PG_GETARG_TEXT_PP(3));
        int port = PG_GETARG_INT32(4), i;
        if (!rni_hostname_valid(host) || port < 1 || port > 65535)
            ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                            errmsg("pg_raft: invalid peer address; expected host up to 127 ASCII characters and port 1..65535")));
        for (i = 0; i < n_peers; i++)
            if ((peers[i].node_id == node && (peers[i].port != port || strcmp(peers[i].host, host))) ||
                (peers[i].node_id != node && peers[i].port == port && !strcmp(peers[i].host, host)))
                ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                                errmsg("pg_raft: peer address conflicts with an existing node")));
        strlcpy(event.hostname, host, sizeof(event.hostname));
        event.port = (uint32) port;
    }
    event.log_index = event.log_term = 1; /* envelope positions come from append */
    if (rni_event_encode(&event, payload, sizeof(payload)) < 0)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("pg_raft: node identity and request UUID must be valid and nonzero")));
    node_identity_api_active = true;
    PG_TRY();
    {
        index = group_propose(&ctx, "OP_NODE_IDENTITY", payload);
    }
    PG_FINALLY();
    {
        node_identity_api_active = false;
    }
    PG_END_TRY();
    result = index > 0 ?
        psprintf("{\"state\":\"control_committed\",\"control_index\":%lld,\"voting_granted\":false}",
                 (long long) index) :
        pstrdup("{\"state\":\"outcome_unknown\",\"control_index\":null,\"voting_granted\":false}");
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(result)));
}

Datum
pg_raft_stage_node_identity(PG_FUNCTION_ARGS)
{
    return node_identity_management_request(fcinfo, RNI_STAGE);
}

Datum
pg_raft_register_node_address(PG_FUNCTION_ARGS)
{
    return node_identity_management_request(fcinfo, RNI_ADDRESS);
}

/* ACTIVE admits this exact identity to peer authentication; voting remains
 * governed independently by the committed/effective group configuration. */
Datum
pg_raft_activate_node_identity(PG_FUNCTION_ARGS)
{
    return node_identity_management_request(fcinfo, RNI_ACTIVATE);
}

/* Run on the current control leader as one standalone autocommit request.
 * The UUID is caller-owned and must be reused unchanged after an unknown
 * result. The exact committed RDL entry, not the SQL projection, is the
 * authoritative deduplication record. A separate status call after this
 * statement commits checks whether the intended worker has applied it. */
Datum
pg_raft_request_group_allocation(PG_FUNCTION_ARGS)
{
    int64 gid = PG_GETARG_INT64(0);
    int placement = PG_GETARG_INT32(1);
    pg_uuid_t *uuid = PG_GETARG_UUID_P(2);
    unsigned char cluster_uuid[16];
    uint64 generation;
    char cluster_text[37], request_text[37];
    char *payload, *status;
    RaftGroupCtx control;
    int64 index;
    int i;
    bool nonzero = false;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("pg_raft: group allocation requires superuser")));
    if (gid <= 0 || placement <= 0 || placement >= PG_UINT16_MAX)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("pg_raft: invalid group or placement node")));
    for (i = 0; i < 16; i++)
        nonzero |= uuid->data[i] != 0;
    if (!nonzero)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("pg_raft: allocation request UUID must be nonzero")));
    if (IsTransactionBlock() || TransactionIdIsValid(GetTopTransactionIdIfAny()))
        ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                        errmsg("pg_raft: allocation requires a standalone autocommit statement")));
    if (!pg_raft_raft_enabled || RaftGroups == NULL ||
        !pg_raft_cluster_identity(cluster_uuid) ||
        !pg_raft_group_generation(gid, &generation) || generation == 0)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_raft: durable control identity is unavailable")));
    parse_peers();
    if (!raft_control_ctx(&control) || !group_membership_known(&control))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_raft: control group is unavailable")));
    restore_hard_state_if_needed(&control);
    if (!raft_hardstate_healthy(&control) ||
        !restore_persistent_log_if_needed(&control))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("pg_raft: control journal recovery is incomplete")));
    rci_format_uuid(cluster_uuid, cluster_text);
    rci_format_uuid(uuid->data, request_text);
    payload = psprintf("{\"group_id\":\"%lld\",\"generation\":\"%llu\","
                       "\"placement_node\":%d,\"cluster_uuid\":\"%s\","
                       "\"change_id\":\"%s\"}",
                       (long long) gid, (unsigned long long) generation,
                       placement, cluster_text, request_text);
    allocation_request_api_active = true;
    PG_TRY();
    {
        index = group_propose(&control, PG_RAFT_OP_GROUP_ALLOCATE, payload);
    }
    PG_FINALLY();
    {
        allocation_request_api_active = false;
    }
    PG_END_TRY();
    pfree(payload);
    status = index > 0 ?
        psprintf("{\"state\":\"control_committed\",\"control_index\":%lld,"
                 "\"projection\":\"check_after_commit\"}", (long long) index) :
        pstrdup("{\"state\":\"outcome_unknown\",\"control_index\":null}");
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(status)));
}

/* Call on the intended worker. Only a committed matching control RDL entry
 * plus its local SQL projection reports committed_projected. A missing local
 * entry says nothing about other nodes and must be retried, not reallocated. */
Datum
pg_raft_group_allocation_status(PG_FUNCTION_ARGS)
{
    int64 gid = PG_GETARG_INT64(0);
    int placement = PG_GETARG_INT32(1);
    pg_uuid_t *uuid = PG_GETARG_UUID_P(2);
    RaftAllocationRequest wanted;
    RaftGroupCtx control;
    LOCKTAG transition;
    int64 index = 0;
    int result = -1;
    char *status;
    bool projected = false;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("pg_raft: allocation status requires superuser")));
    if (gid <= 0 || placement <= 0 || placement >= PG_UINT16_MAX ||
        !pg_raft_raft_enabled || RaftGroups == NULL)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("pg_raft: invalid allocation status request")));
    if (IsTransactionBlock() || TransactionIdIsValid(GetTopTransactionIdIfAny()))
        ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                        errmsg("pg_raft: allocation status requires a standalone read-only statement")));
    if (pg_raft_node_id != placement)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("pg_raft: allocation status must be checked on placement node %d", placement)));
    memset(&wanted, 0, sizeof(wanted));
    wanted.group_id = gid;
    wanted.placement_node = placement;
    rci_format_uuid(uuid->data, wanted.request_id);
    parse_peers();
    if (!raft_control_ctx(&control) || !group_membership_known(&control))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_raft: local control group is unavailable")));
    restore_hard_state_if_needed(&control);
    if (!raft_hardstate_healthy(&control) ||
        !restore_persistent_log_if_needed(&control))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("pg_raft: local control journal recovery is incomplete")));
    transition = raft_transition_lock(&control);
    raft_transition_acquire(&transition);
    PG_TRY();
    {
        result = raft_allocation_lookup(&control, &wanted, &index);
        if (result == 1)
            projected = DatumGetBool(DirectFunctionCall1(
                pg_raft_verify_group_allocation, Int64GetDatum(gid)));
    }
    PG_FINALLY();
    {
        raft_transition_release(&transition);
    }
    PG_END_TRY();
    if (result < 0)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("pg_raft: allocation journal scan failed")));
    status = psprintf("{\"state\":\"%s\",\"control_index\":%s}",
                      result == 1 ?
                        (projected ? "committed_projected" : "committed_projection_pending") :
                      result == 2 ? "durable_uncommitted" : "not_observed_locally",
                      index > 0 ? psprintf("%lld", (long long) index) : "null");
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(status)));
}

static void
membership_json_nodes(StringInfo out, const uint32 *nodes, int count)
{
    int i;

    appendStringInfoChar(out, '[');
    for (i = 0; i < count; i++)
        appendStringInfo(out, "%s%u", i ? "," : "", nodes[i]);
    appendStringInfoChar(out, ']');
}

/* Called with the same control transition lock as the subsequent append.
 * Do not infer this proof from a cached match index: issue a fresh authenticated
 * heartbeat for the exact committed prefix in this leadership term, then
 * check the target's independently recovered configuration and applied floor.
 * The heartbeat receiver validates and synchronizes its RDL before ACK. */
static bool
control_nonvoter_caught_up(RaftGroupCtx *ctx, const RniNodeEvent *event,
                           int64 term, int identity_state, const char **why)
{
    RaftMembershipMachine machine;
    RniNodeIdentity identity;
    int slot = -1, i, flag = 0;
    int64 barrier, last, applied, barrier_term, reply_term = 0;
    bool valid;
    PGconn *conn;
    PGresult *res;
    StringInfoData voters, learners;
    char cluster[37], incarnation[37], node[16], sid[32];
    char config_index[32], config_term[32], floor[32];
    const char *values[12];

    *why = "target must match the required committed identity and registered address";
    if ((identity_state != RNI_STAGING && identity_state != RNI_ACTIVE) ||
        ctx->group_id != RAFT_CONTROL_GROUP || !refresh_control_genesis() ||
        control_node_ledger == NULL ||
        rni_ledger_lookup(control_node_ledger, event->identity.node_id, &identity) != identity_state ||
        !control_identity_equal(&identity, &event->identity))
        return false;
    for (i = 0; i < n_peers; i++)
        if (peers[i].node_id == (int) identity.node_id)
            slot = i;
    if (slot < 0 || slot >= RAFT_MAX_PEERS)
        return false;
    /* Configured addresses alone cannot substitute for a committed ADDRESS. */
    valid = false;
    for (i = 0; i < (int) control_node_ledger->node_count; i++)
        if (control_node_ledger->nodes[i].identity.node_id == identity.node_id)
            valid = control_node_ledger->nodes[i].port == (uint32) peers[slot].port &&
                    !strcmp(control_node_ledger->nodes[i].hostname, peers[slot].host);
    if (!valid)
        return false;
    SpinLockAcquire(&ctx->log->mutex);
    valid = group_membership_machine_locked(ctx, &machine);
    barrier = ctx->log->commit_index;
    last = ctx->log->last_log_index;
    applied = ctx->log->last_applied;
    SpinLockRelease(&ctx->log->mutex);
    *why = "control log must have a fully committed and applied prefix with no pending membership transition";
    if (!valid || machine.has_pending || machine.committed.phase != RAFT_MEMBERSHIP_STABLE ||
        machine.committed.config_index != machine.effective.config_index ||
        machine.log_commit_index != (uint64) barrier || barrier <= 0 ||
        barrier != last || applied != barrier ||
        raft_membership_is_voter(&machine.effective, identity.node_id) != 0 ||
        !log_term_at(ctx, barrier, &barrier_term))
        return false;
    *why = "target has not durably acknowledged the fixed control prefix in the current leader term";
    if (!send_append_entries_rpc(ctx, &peers[slot], term, pg_raft_node_id,
                                 barrier, barrier_term, barrier,
                                 0, 0, NULL, NULL, NULL, &reply_term, &flag))
        return false;
    if (reply_term > term)
        step_down_if_higher(ctx, reply_term);
    if (!flag || reply_term != term)
        return false;

    initStringInfo(&voters);
    initStringInfo(&learners);
    membership_json_nodes(&voters, machine.committed.old_voters, machine.committed.old_count);
    membership_json_nodes(&learners, machine.committed.learners, machine.committed.learner_count);
    rci_format_uuid(control_cluster_uuid, cluster);
    rci_format_uuid(identity.incarnation, incarnation);
    snprintf(node, sizeof(node), "%u", identity.node_id);
    snprintf(sid, sizeof(sid), "%llu", (unsigned long long) identity.system_identifier);
    snprintf(config_index, sizeof(config_index), "%llu", (unsigned long long) machine.committed.config_index);
    snprintf(config_term, sizeof(config_term), "%llu", (unsigned long long) machine.committed.config_term);
    snprintf(floor, sizeof(floor), "%lld", (long long) barrier);
    values[0] = cluster; values[1] = node; values[2] = sid; values[3] = incarnation;
    values[4] = config_index; values[5] = config_term; values[6] = voters.data;
    values[7] = learners.data; values[8] = floor;
    values[9] = raft_membership_protocol_active(0) ? "durable_config_journal" : "immutable_genesis";
    values[10] = psprintf("%lld", (long long) term);
    values[11] = identity_state == RNI_ACTIVE ? "active" : "staging";
    *why = "target status does not prove the same identity, configuration and committed/applied control prefix";
    valid = false;
    conn = peer_conn_get(&peers[slot]);
    if (conn != NULL)
    {
        res = pq_exec_params_bounded(conn,
            "WITH s AS (SELECT partdist.pg_raft_membership_status(0) AS j, "
            "partdist.pg_raft_node_identity_status() AS i), "
            "g AS (SELECT * FROM partdist.pg_raft_group_status() WHERE group_id=0) "
            "SELECT coalesce(i->>'cluster_uuid'=$1 AND i->>'node_id'=$2 "
            "AND i->>'system_identifier'=$3 AND i->>'incarnation'=$4 AND i->>'state'=$12 "
            "AND j->>'cluster_uuid'=$1 AND j->>'local_node'=$2 AND j->>'generation'='1' "
            "AND j->>'local_voter'='false' AND j->>'phase'='stable' AND j->>'source'=$10 "
            "AND j->>'config_index'=$5 AND j->>'config_term'=$6 "
            "AND j->'committed_voters'=$7::jsonb AND j->'effective_old_voters'=$7::jsonb "
            "AND j->'committed_new_voters'='[]'::jsonb AND j->'effective_new_voters'='[]'::jsonb "
            "AND j->'learners'=$8::jsonb AND j->'effective_learners'=$8::jsonb "
            "AND (j->>'journal_commit_index')::bigint=$9::bigint "
            "AND (j->>'last_applied')::bigint=$9::bigint "
            "AND (j->>'last_log_index')::bigint >= $9::bigint "
            "AND g.state='follower' AND g.current_term=$11::bigint, false)::text FROM s CROSS JOIN g",
            12, values);
        if (res == NULL)
            peer_conn_reset(slot);
        else
        {
            valid = PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1 &&
                    PQnfields(res) == 1 && !PQgetisnull(res, 0, 0) &&
                    !strcmp(PQgetvalue(res, 0, 0), "true");
            PQclear(res);
        }
    }
    pfree(voters.data);
    pfree(learners.data);
    pfree((void *) values[10]);
    if (!valid)
        return false;
    /* Any local recovery failure or term transition invalidates the proof.
     * No network call is made after this check before the durable append. */
    SpinLockAcquire(&ctx->cons->mutex);
    valid = ctx->cons->state == RAFT_LEADER && ctx->cons->current_term == term &&
            !ctx->g->hs_failed && !ctx->g->physical_conflict_pending;
    SpinLockRelease(&ctx->cons->mutex);
    *why = "local leader term or durable state changed during target validation";
    return valid;
}

/* Diagnostic local evidence only; a remote caller must independently bind
 * the response to the expected peer, UUID, configuration and catch-up point. */
Datum
pg_raft_membership_status(PG_FUNCTION_ARGS)
{
    int64 gid = PG_GETARG_INT64(0);
    int64 committed, last, applied;
    bool known, dynamic;
    RaftGroupCtx ctx;
    RaftMembershipMachine machine;
    StringInfoData out;
    unsigned char *uuid;

    if (!superuser() || gid != RAFT_CONTROL_GROUP || !pg_raft_raft_enabled ||
        RaftGroups == NULL || !refresh_control_genesis())
        PG_RETURN_NULL();
    parse_peers();
    if (!raft_control_ctx(&ctx))
        PG_RETURN_NULL();
    restore_hard_state_if_needed(&ctx);
    if (!raft_hardstate_healthy(&ctx) || !restore_persistent_log_if_needed(&ctx))
        PG_RETURN_NULL();
    SpinLockAcquire(&ctx.log->mutex);
    known = group_membership_machine_locked(&ctx, &machine);
    committed = ctx.log->commit_index;
    last = ctx.log->last_log_index;
    applied = ctx.log->last_applied;
    SpinLockRelease(&ctx.log->mutex);
    if (!known || !refresh_control_genesis() || !raft_admission_healthy(&ctx))
        PG_RETURN_NULL();

    dynamic = raft_membership_protocol_active(gid);
    uuid = machine.committed.identity.cluster_uuid;
    initStringInfo(&out);
    appendStringInfo(&out,
        "{\"group_id\":0,\"cluster_uuid\":\"%02x%02x%02x%02x-%02x%02x-%02x%02x-"
        "%02x%02x-%02x%02x%02x%02x%02x%02x\",\"generation\":1,"
        "\"source\":\"%s\",\"phase\":\"%s\","
        "\"config_index\":%llu,\"config_term\":%llu,\"journal_commit_index\":%lld,"
        "\"last_log_index\":%lld,\"last_applied\":%lld,"
        "\"local_node\":%d,\"local_voter\":%s,\"committed_voters\":",
        uuid[0], uuid[1], uuid[2], uuid[3], uuid[4], uuid[5], uuid[6], uuid[7],
        uuid[8], uuid[9], uuid[10], uuid[11], uuid[12], uuid[13], uuid[14], uuid[15],
        dynamic ? "durable_config_journal" : "immutable_genesis",
        machine.effective.phase == RAFT_MEMBERSHIP_JOINT ? "joint" : "stable",
        (unsigned long long) machine.committed.config_index,
        (unsigned long long) machine.committed.config_term,
        (long long) committed, (long long) last, (long long) applied, pg_raft_node_id,
        raft_membership_is_voter(&machine.effective, (uint32) pg_raft_node_id) == 1 ? "true" : "false");
    membership_json_nodes(&out, machine.committed.old_voters, machine.committed.old_count);
    appendStringInfoString(&out, ",\"committed_new_voters\":");
    membership_json_nodes(&out, machine.committed.new_voters, machine.committed.new_count);
    appendStringInfoString(&out, ",\"learners\":");
    membership_json_nodes(&out, machine.committed.learners, machine.committed.learner_count);
    appendStringInfoString(&out, ",\"effective_old_voters\":");
    membership_json_nodes(&out, machine.effective.old_voters, machine.effective.old_count);
    appendStringInfoString(&out, ",\"effective_new_voters\":");
    membership_json_nodes(&out, machine.effective.new_voters, machine.effective.new_count);
    appendStringInfoString(&out, ",\"effective_learners\":");
    membership_json_nodes(&out, machine.effective.learners, machine.effective.learner_count);
    appendStringInfo(&out, ",\"membership_change_supported\":%s,\"target_progress_available\":false}",
                     raft_membership_change_supported(gid) ? "true" : "false");
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(out.data)));
}

/* Find an earlier learner request in committed or uncommitted control RDL.
 * Caller holds the transition lock. A matching suffix is an unknown outcome,
 * but retrying its UUID returns the same index rather than appending twice. */
static int
control_find_membership_request(RaftGroupCtx *ctx, const unsigned char id[16],
                                RaftMembershipEvent wanted, uint32 target,
                                int64 *found_index)
{
    RaftJournalGuard guard;
    uint64 base, base_term, last, commit, index, term;
    const void *bytes;
    size_t len;
    bool valid;
    RaftMembershipEvent origin_event = 0;
    uint32 origin_target = 0;
    int64 origin_index = 0, final_index = 0;

    *found_index = 0;
    if (!raft_journal_open(ctx, &guard))
        return -1;
    valid = rdl_base_index(guard.journal, &base, &base_term) == 0 && base == 0 &&
            rdl_last_index(guard.journal, &last) == 0 && last <= PG_INT64_MAX &&
            rdl_commit_index(guard.journal, &commit) == 0 && commit <= last;
    for (index = 1; valid && index <= last; index++)
    {
        RaftLogEntry entry;
        RaftMembershipConfig config;
        RaftMembershipEvent event;
        uint32 node;
        valid = rdl_get(guard.journal, index, &term, &bytes, &len) == 0 &&
                raft_journal_decode(index, term, bytes, len, &entry, NULL);
        if (valid && strcmp(entry.op_type, RAFT_OP_CONFIG) == 0)
        {
            valid = raft_membership_record_decode(entry.payload, index, term,
                                                  &event, &node, &config) == 0 &&
                    config.identity.group_id == RAFT_CONTROL_GROUP &&
                    config.identity.group_generation == 1 &&
                    memcmp(config.identity.cluster_uuid, control_cluster_uuid, 16) == 0;
            if (valid && memcmp(config.change_id, id, 16) == 0)
            {
                if (event == RAFT_MEMBERSHIP_EVENT_FINAL)
                {
                    if (final_index != 0 || origin_index == 0 ||
                        (origin_event != RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT &&
                         origin_event != RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT))
                        valid = false;
                    else
                        final_index = (int64) index;
                }
                else
                {
                    if (origin_index != 0 || final_index != 0)
                        valid = false;
                    else
                    {
                        origin_event = event;
                        origin_target = node;
                        origin_index = (int64) index;
                    }
                }
            }
        }
    }
    raft_journal_close(&guard);
    if (!valid)
    {
        raft_hardstate_fail(ctx);
        return -1;
    }
    if (origin_index == 0)
        return 0;
    if (wanted == RAFT_MEMBERSHIP_EVENT_FINAL)
    {
        if (origin_event != RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT &&
            origin_event != RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT)
            return 2;
        *found_index = final_index;
        return final_index != 0 ? 1 : 0;
    }
    if (origin_event != wanted || origin_target != target)
        return 2;
    *found_index = origin_index;
    return 1;
}

/* Caller holds transition. A learner's durable Raft ACK is necessary but not
 * sufficient: the target must independently report the same committed
 * config and a locally committed/applied control state at the fixed barrier.
 * Peer hello + target node/cluster checks fence accidental misrouting; shared
 * superuser credentials do not authenticate a malicious impersonator. */
static bool
control_learner_caught_up(RaftGroupCtx *ctx, const RaftMembershipMachine *machine,
                          uint32 target, int64 barrier, int64 term, const char **why)
{
    RniNodeEvent event;
    int i;
    bool learner = false;

    memset(&event, 0, sizeof(event));
    *why = "target is not an ACTIVE identity in the committed learner configuration";
    for (i = 0; i < machine->committed.learner_count; i++)
        if (machine->committed.learners[i] == target)
            learner = true;
    if (!learner || machine->has_pending ||
        machine->committed.phase != RAFT_MEMBERSHIP_STABLE ||
        machine->log_commit_index != (uint64) barrier ||
        control_node_ledger == NULL ||
        rni_ledger_lookup(control_node_ledger, target, &event.identity) != RNI_ACTIVE)
        return false;
    return control_nonvoter_caught_up(ctx, &event, term, RNI_ACTIVE, why);
}

/* Construct only a shape-valid candidate. Journal provenance, request UUID
 * uniqueness and target catch-up are independently checked by the caller. */
static bool
control_build_membership_change(const RaftMembershipMachine *machine,
                                RaftMembershipEvent event, uint32 target,
                                const unsigned char request[16], uint64 index,
                                uint64 term, RaftMembershipConfig *out)
{
    return raft_control_build_change(machine, event, target, request, index, term, out) == 0;
}

/* Finish an already durable membership request. A positive return proves its
 * committed index; zero is UNKNOWN, including term loss or quorum timeout.
 * A retry never appends a duplicate, including after SQL rollback/connection
 * loss. An older-term suffix is committed by the usual current-term NOOP. */
static int64
control_finish_membership_request(RaftGroupCtx *ctx, int64 index, int64 term)
{
    int64 candidate, committed;

    SpinLockAcquire(&ctx->log->mutex);
    committed = ctx->log->commit_index;
    SpinLockRelease(&ctx->log->mutex);
    if (index <= committed)
    {
        control_step_down_removed(ctx);
        return index;
    }
    (void) sync_replicate_index(ctx, index, term);
    if (!raft_admission_healthy(ctx))
        return 0;
    SpinLockAcquire(&ctx->log->mutex);
    candidate = compute_new_commit_index(ctx, term);
    SpinLockRelease(&ctx->log->mutex);
    if (raft_journal_commit_as_leader(ctx, candidate, term) != 1 ||
        !persist_hard_state_unlocked(ctx))
        return 0;
    SpinLockAcquire(&ctx->log->mutex);
    committed = ctx->log->commit_index;
    SpinLockRelease(&ctx->log->mutex);
    if (committed < index)
        return 0;
    control_step_down_removed(ctx);
    mark_log_committed_sql(ctx, committed);
    flush_replication(ctx, index, term);
    group_apply_pending(ctx);
    return raft_hardstate_healthy(ctx) ? index : 0;
}

/* Caller holds the transition lock. Validate one durable RDL view and its
 * published cursors before returning a current-term committed or pending
 * index. SQL raft_log visibility and cached ACKs are not recovery evidence.
 * Outputs remain zero on term loss, identity/I/O failure or inconsistency. */
static bool
control_term_progress_locked(RaftGroupCtx *ctx, int64 term,
                              int64 *committed, int64 *pending)
{
    RaftJournalGuard guard;
    uint64 last = 0, commit = 0, commit_term = 0, last_term = 0;
    const void *bytes;
    size_t len;
    bool leader, valid;
    int64 shared_last, shared_commit;

    *committed = *pending = 0;
    if (ctx->group_id != RAFT_CONTROL_GROUP || term <= 0 ||
        !refresh_control_genesis() || !group_has_member(ctx, pg_raft_node_id))
        return false;
    SpinLockAcquire(&ctx->cons->mutex);
    leader = ctx->cons->state == RAFT_LEADER && ctx->cons->current_term == term &&
             !ctx->g->hs_failed && !ctx->g->physical_conflict_pending;
    SpinLockRelease(&ctx->cons->mutex);
    if (!leader || !raft_journal_open(ctx, &guard))
        return false;
    SpinLockAcquire(&ctx->log->mutex);
    shared_last = ctx->log->last_log_index;
    shared_commit = ctx->log->commit_index;
    SpinLockRelease(&ctx->log->mutex);
    valid = rdl_last_index(guard.journal, &last) == 0 &&
            rdl_commit_index(guard.journal, &commit) == 0 &&
            last <= PG_INT64_MAX && commit <= last &&
            last == (uint64) shared_last && commit == (uint64) shared_commit;
    if (valid && commit > 0)
        valid = rdl_get(guard.journal, commit, &commit_term, &bytes, &len) == 0 &&
                commit_term > 0 && commit_term <= (uint64) term;
    if (valid && last > 0)
        valid = rdl_get(guard.journal, last, &last_term, &bytes, &len) == 0 &&
                last_term > 0 && last_term <= (uint64) term;
    raft_journal_close(&guard);
    if (!valid)
    {
        raft_hardstate_fail(ctx);
        return false;
    }
    if (commit_term == (uint64) term)
        *committed = (int64) commit;
    else if (last_term == (uint64) term)
        *pending = (int64) last;
    return true;
}

/* Establish once per leader term; retry an already durable pending entry
 * instead of extending the log after an unknown response. Concurrent calls
 * serialize selection/append, then release the transition lock for RPCs.
 * A later term invalidates this request. A positive result proves historical
 * commitment in the expected term, not current network quorum liveness. */
static int64
control_term_barrier(RaftGroupCtx *ctx, int64 term)
{
    LOCKTAG transition = raft_transition_lock(ctx);
    volatile int64 result = 0;
    int64 committed, pending;

    raft_transition_acquire(&transition);
    PG_TRY();
    {
        if (control_term_progress_locked(ctx, term, &committed, &pending))
        {
            if (committed > 0)
                result = committed;
            else if (pending > 0)
                result = pending;
            else
                result = raft_journal_append_as_leader(ctx, 0, term, "OP_NOOP", "{}", NULL, NULL);
        }
    }
    PG_FINALLY();
    {
        raft_transition_release(&transition);
    }
    PG_END_TRY();
    if (result <= 0 || control_finish_membership_request(ctx, result, term) <= 0)
        return 0;
    result = 0;
    raft_transition_acquire(&transition);
    PG_TRY();
    {
        if (control_term_progress_locked(ctx, term, &committed, &pending))
            result = committed;
    }
    PG_FINALLY();
    {
        raft_transition_release(&transition);
    }
    PG_END_TRY();
    return result;
}

Datum
pg_raft_control_term_barrier(PG_FUNCTION_ARGS)
{
    int64 term = PG_GETARG_INT64(0);
    RaftGroupCtx ctx;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("pg_raft: superuser required")));
    if (term <= 0)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("pg_raft: expected term must be positive")));
    if (IsTransactionBlock() || TransactionIdIsValid(GetTopTransactionIdIfAny()))
        ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                        errmsg("pg_raft: term barrier requires a standalone autocommit statement")));
    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        PG_RETURN_INT64(0);
    parse_peers();
    if (!refresh_control_genesis() || !raft_control_ctx(&ctx))
        PG_RETURN_INT64(0);
    restore_hard_state_if_needed(&ctx);
    if (!raft_hardstate_healthy(&ctx) || !restore_persistent_log_if_needed(&ctx))
        PG_RETURN_INT64(0);
    PG_RETURN_INT64(control_term_barrier(&ctx, term));
}

/* All four stages use one serialized durable request history. The FINAL
 * stage reuses the JOINT request UUID; another change cannot interleave.
 * The capability stays closed until the full runtime protocol is verified. */
static Datum
control_membership_request(FunctionCallInfo fcinfo, RaftMembershipEvent event)
{
    int32 target = event == RAFT_MEMBERSHIP_EVENT_FINAL ? 0 : PG_GETARG_INT32(0);
    pg_uuid_t *request = PG_GETARG_UUID_P(event == RAFT_MEMBERSHIP_EVENT_FINAL ? 0 : 1);
    RaftGroupCtx ctx;
    RaftMembershipMachine machine;
    RaftMembershipConfig next;
    RniNodeIdentity identity;
    LOCKTAG transition;
    volatile int64 result = 0;
    int64 term = 0, index, last, committed, existing = 0;
    int i, lookup;
    bool leader, address = false, nonzero = false;
    char payload[RAFT_MEMBERSHIP_RECORD_MAX];

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("pg_raft: superuser required")));
    if (!raft_membership_change_supported(RAFT_CONTROL_GROUP))
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("pg_raft: control membership changes are disabled"),
                        errdetail("Learner catch-up, joint consensus and recovery are not yet verified.")));
    if ((event == RAFT_MEMBERSHIP_EVENT_FINAL && target != 0) ||
        (event != RAFT_MEMBERSHIP_EVENT_FINAL && (target <= 0 || target >= PG_UINT16_MAX)))
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("pg_raft: invalid membership target")));
    for (i = 0; i < UUID_LEN; i++)
        nonzero |= request->data[i] != 0;
    if (!nonzero)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("pg_raft: request UUID must be nonzero")));
    if (IsTransactionBlock() || TransactionIdIsValid(GetTopTransactionIdIfAny()))
        ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                        errmsg("pg_raft: membership change requires a standalone autocommit statement")));
    parse_peers();
    if (!refresh_control_genesis() || !raft_control_ctx(&ctx))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE), errmsg("pg_raft: control identity unavailable")));
    restore_hard_state_if_needed(&ctx);
    if (!raft_hardstate_healthy(&ctx) || !restore_persistent_log_if_needed(&ctx))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE), errmsg("pg_raft: control journal is unavailable")));

    SpinLockAcquire(&ctx.cons->mutex);
    term = ctx.cons->current_term;
    SpinLockRelease(&ctx.cons->mutex);
    if (control_term_barrier(&ctx, term) <= 0)
        PG_RETURN_INT64(0); /* unknown; retain request UUID */

    transition = raft_transition_lock(&ctx);
    raft_transition_acquire(&transition);
    PG_TRY();
    {
        SpinLockAcquire(&ctx.cons->mutex);
        leader = ctx.cons->state == RAFT_LEADER && !ctx.g->hs_failed &&
                 !ctx.g->physical_conflict_pending && ctx.cons->current_term == term;
        SpinLockRelease(&ctx.cons->mutex);
        if (!leader || !refresh_control_genesis())
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE), errmsg("pg_raft: control leader is unavailable")));
        lookup = control_find_membership_request(&ctx, request->data, event,
                                                (uint32) target, &existing);
        if (lookup < 0)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("pg_raft: cannot verify membership request history")));
        if (lookup == 2)
            ereport(ERROR, (errcode(ERRCODE_UNIQUE_VIOLATION), errmsg("pg_raft: request UUID belongs to a different membership change")));
        if (lookup == 1)
            result = existing;
        else
        {
            SpinLockAcquire(&ctx.log->mutex);
            leader = group_membership_machine_locked(&ctx, &machine);
            last = ctx.log->last_log_index;
            committed = ctx.log->commit_index;
            SpinLockRelease(&ctx.log->mutex);
            if (!leader || machine.has_pending || last != committed || last == PG_INT64_MAX)
                ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                                errmsg("pg_raft: control prefix or another membership change is still pending"),
                                errhint("Wait for quorum reconciliation; retain and retry the original request UUID.")));
            index = last + 1;
            if (event == RAFT_MEMBERSHIP_EVENT_LEARNER_ADD ||
                event == RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT)
            {
                for (i = 0; i < n_peers; i++)
                    if (peers[i].node_id == target)
                        address = true;
                if (!address || control_node_ledger == NULL ||
                    rni_ledger_lookup(control_node_ledger, target, &identity) != RNI_ACTIVE)
                    ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                                    errmsg("pg_raft: target has no admitted ACTIVE peer identity and address")));
            }
            if (event == RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT)
            {
                const char *why;
                if (!control_learner_caught_up(&ctx, &machine, target, committed, term, &why))
                    ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                                    errmsg("pg_raft: learner promotion is not ready"), errdetail("%s", why),
                                    errhint("Restore target recovery and catch-up before retrying the same request UUID.")));
            }
            if (!control_build_membership_change(&machine, event, target, request->data,
                                                  index, term, &next))
                ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                                errmsg("pg_raft: membership request does not match the committed configuration"),
                                errhint("Add a learner before promotion; finish the committed joint change with its original UUID.")));
            if (raft_membership_record_encode(event, (uint32) target, &next, payload, sizeof(payload)) < 0)
                ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                                errmsg("pg_raft: membership configuration exceeds supported capacity")));
            result = raft_journal_append_as_leader(&ctx, index, term, RAFT_OP_CONFIG, payload, NULL, NULL);
        }
    }
    PG_FINALLY();
    {
        raft_transition_release(&transition);
    }
    PG_END_TRY();
    if (result > 0)
        result = control_finish_membership_request(&ctx, result, term);
    PG_RETURN_INT64(result);
}

Datum
pg_raft_control_add_learner(PG_FUNCTION_ARGS)
{
    return control_membership_request(fcinfo, RAFT_MEMBERSHIP_EVENT_LEARNER_ADD);
}

Datum
pg_raft_control_promote_learner(PG_FUNCTION_ARGS)
{
    return control_membership_request(fcinfo, RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT);
}

Datum
pg_raft_control_remove_voter(PG_FUNCTION_ARGS)
{
    return control_membership_request(fcinfo, RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT);
}

Datum
pg_raft_control_finalize(PG_FUNCTION_ARGS)
{
    return control_membership_request(fcinfo, RAFT_MEMBERSHIP_EVENT_FINAL);
}

/* A local RDL observation, not a claim that an absent UUID never reached a
 * different leader. No SQL projection is consulted and no retry is appended. */
Datum
pg_raft_control_membership_request_status(PG_FUNCTION_ARGS)
{
    pg_uuid_t *request = PG_GETARG_UUID_P(0);
    RaftControlRequestScan scan;
    RaftGroupCtx ctx;
    RaftJournalGuard guard;
    LOCKTAG transition;
    uint64 base, base_term, last = 0, commit = 0, index, term;
    const void *bytes;
    size_t len;
    bool valid;
    const char *state;
    char *result;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("pg_raft: superuser required")));
    if (raft_control_request_scan_begin(&scan, request->data) < 0)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("pg_raft: invalid request UUID")));
    parse_peers();
    if (!pg_raft_raft_enabled || !refresh_control_genesis() || !raft_control_ctx(&ctx) ||
        !restore_persistent_log_if_needed(&ctx) || !raft_admission_healthy(&ctx))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("pg_raft: local control history is unavailable")));
    transition = raft_transition_lock(&ctx);
    raft_transition_acquire(&transition);
    PG_TRY();
    {
        valid = raft_journal_open(&ctx, &guard);
        if (valid)
        {
            PG_TRY(request_scan);
            {
                valid = rdl_base_index(guard.journal, &base, &base_term) == 0 && base == 0 && base_term == 0 &&
                        rdl_last_index(guard.journal, &last) == 0 && last <= PG_INT64_MAX &&
                        rdl_commit_index(guard.journal, &commit) == 0 && commit <= last;
                for (index = 1; valid && index <= last; index++)
                {
                    RaftLogEntry entry;
                    RaftMembershipConfig config;
                    RaftMembershipEvent event;
                    uint32 target;
                    valid = rdl_get(guard.journal, index, &term, &bytes, &len) == 0 &&
                            raft_journal_decode(index, term, bytes, len, &entry, NULL);
                    if (valid && !strcmp(entry.op_type, RAFT_OP_CONFIG))
                        valid = raft_membership_record_decode(entry.payload, index, term, &event, &target, &config) == 0 &&
                                config.identity.group_id == 0 && config.identity.group_generation == 1 &&
                                !memcmp(config.identity.cluster_uuid, control_cluster_uuid, 16) &&
                                raft_control_request_scan_observe(&scan, index, event, target, &config) == 0;
                }
            }
            PG_FINALLY(request_scan);
            {
                raft_journal_close(&guard);
            }
            PG_END_TRY(request_scan);
        }
        if (!valid)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("pg_raft: membership request history could not be verified")));
    }
    PG_FINALLY();
    {
        raft_transition_release(&transition);
    }
    PG_END_TRY();
    state = !scan.origin_index ? "not_observed_locally" :
            scan.final_index ? (scan.final_index <= commit ? "final_committed" : "final_durable_uncommitted") :
            scan.origin_index > commit ? "durable_uncommitted" :
            scan.origin_event == RAFT_MEMBERSHIP_EVENT_LEARNER_ADD ? "learner_committed" : "joint_committed";
    result = psprintf("{\"state\":\"%s\",\"origin_event\":%u,\"target_node\":%u,"
                      "\"origin_index\":%llu,\"final_index\":%llu,\"local_commit_index\":%llu,"
                      "\"local_last_index\":%llu,\"local_observation_only\":true}",
                      state, scan.origin_event, scan.origin_target,
                      (unsigned long long) scan.origin_index, (unsigned long long) scan.final_index,
                      (unsigned long long) commit, (unsigned long long) last);
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(result)));
}

/* Read-only capability for callers that must fail before making side effects. */
Datum
pg_raft_group_membership_change_supported(PG_FUNCTION_ARGS)
{
    int64 group_id = PG_GETARG_INT64(0);

    PG_RETURN_BOOL(raft_membership_change_supported(group_id));
}

/* pg_raft_group_change_member: the historical single-set implementation below
 * is unreachable while the capability is false. It is not evidence of safe
 * learner admission, joint consensus, retirement, or crash recovery. */
Datum
pg_raft_group_change_member(PG_FUNCTION_ARGS)
{
    int64          group_id = PG_GETARG_INT64(0);
    int            node_id  = PG_GETARG_INT32(1);
    bool           add      = PG_GETARG_BOOL(2);
    RaftGroupCtx   ctx;
    int            cur[RAFT_MAX_PEERS];
    int            ncur = 0;
    int            next[RAFT_MAX_PEERS];
    int            nnext = 0;
    int            i;
    bool           present = false;
    bool           is_leader;
    int            peer_matches = 0;
    int64          pending;
    int64          commit_idx;
    int64          idx;
    StringInfoData payload;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("pg_raft 未启用")));

    /* Group 0 currently derives voters from local peers and does not restore
     * CONFIG state safely. Treating its implicit list as a real empty config
     * here would replace all voters with the newly added node. */
    if (group_id == RAFT_CONTROL_GROUP)
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("pg_raft: control-group membership changes are not supported"),
                 errhint("Group 0 requires a durable, coordinated membership protocol.")));

    if (node_id <= 0 || node_id >= PG_UINT16_MAX)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("pg_raft: invalid member node id %d", node_id),
                 errhint("Node IDs must be between 1 and 65534.")));

    parse_peers();
    restore_groups_if_needed();

    for (i = 0; i < n_peers; i++)
        if (peers[i].node_id == node_id)
            peer_matches++;
    if (peer_matches != 1)
        ereport(ERROR,
                (errcode(ERRCODE_UNDEFINED_OBJECT),
                 errmsg("pg_raft: member node %d has no unique peer address", node_id),
                 errhint("Configure a unique node id and address in pg_raft.peers first.")));

    if (!raft_group_ctx(group_id, &ctx))
        ereport(ERROR,
                (errcode(ERRCODE_UNDEFINED_OBJECT),
                 errmsg("pg_raft: 本节点上没有组 %lld", (long long) group_id)));

    /* ① 只有 leader 能改 */
    SpinLockAcquire(&ctx.cons->mutex);
    is_leader = (ctx.cons->state == RAFT_LEADER);
    SpinLockRelease(&ctx.cons->mutex);
    if (!is_leader)
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: 本节点不是组 %lld 的 leader，成员变更只能在 leader 上发起",
                        (long long) group_id),
                 errhint("用 partdist.pg_raft_group_status() 找到当前 leader 再重试。")));

    /* ② 成员集必须已知 */
    if (!group_membership_known(&ctx))
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: 组 %lld 的成员集未知，不能变更",
                        (long long) group_id),
                 errdetail("成员集未知的组不参与选举与提案（DTX_2PC_DESIGN.md §9.2）。"),
                 errhint("先用 partdist.pg_raft_group_create(gid, ARRAY[...]) 交底。")));

    SpinLockAcquire(&RaftGroups->mutex);
    ncur = ctx.g->n_members;
    for (i = 0; i < ncur; i++)
        cur[i] = ctx.g->members[i];
    pending = ctx.g->pending_cfg_index;
    SpinLockRelease(&RaftGroups->mutex);

    SpinLockAcquire(&ctx.log->mutex);
    commit_idx = ctx.log->commit_index;
    SpinLockRelease(&ctx.log->mutex);

    /* ③ 同时只允许一个未提交的变更 */
    if (pending > 0 && pending > commit_idx)
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: 组 %lld 还有一个未提交的成员变更（日志条目 %lld，提交点 %lld）",
                        (long long) group_id, (long long) pending,
                        (long long) commit_idx),
                 errdetail("单节点成员变更的安全性前提是「任意时刻只有相邻两个配置」——"
                           "并发两个变更会让两个多数派不再必然相交。"),
                 errhint("等上一个变更提交后再发起下一个。")));

    /* ④ 一次只加/减一个 */
    for (i = 0; i < ncur; i++)
        if (cur[i] == node_id)
            present = true;

    if (add && present)
        ereport(ERROR,
                (errcode(ERRCODE_DUPLICATE_OBJECT),
                 errmsg("pg_raft: 节点 %d 已经是组 %lld 的成员",
                        node_id, (long long) group_id)));
    if (!add && !present)
        ereport(ERROR,
                (errcode(ERRCODE_UNDEFINED_OBJECT),
                 errmsg("pg_raft: 节点 %d 不是组 %lld 的成员",
                        node_id, (long long) group_id)));
    if (!add && node_id == pg_raft_node_id)
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: a leader cannot remove itself from group %lld",
                        (long long) group_id),
                 errhint("Transfer leadership to another verified member first.")));
    if (!add && ncur <= 1)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("pg_raft: 不许把组 %lld 的成员集减到空",
                        (long long) group_id),
                 errdetail("空成员集 = 该组永久不可用（没有任何节点能凑出多数派）。")));
    if (add && ncur >= RAFT_MAX_PEERS)
        ereport(ERROR,
                (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED),
                 errmsg("pg_raft: group %lld already has the maximum %d members",
                        (long long) group_id, RAFT_MAX_PEERS)));

    /* Do not expose the existing CONFIG implementation as safe: it counts
     * removed peers' ACKs during transitions and does not yet recover
     * membership state correctly across crashes. */
    if (!raft_membership_change_supported(group_id))
        ereport(ERROR,
                (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                 errmsg("pg_raft: data-group membership changes are not supported safely"),
                 errdetail("Quorum accounting, concurrent changes and crash recovery require repair."),
                 errhint("Do not migrate replicas until the Raft membership protocol is repaired and validated.")));

    for (i = 0; i < ncur; i++)
        if (add || cur[i] != node_id)
            next[nnext++] = cur[i];
    if (add)
        next[nnext++] = node_id;

    initStringInfo(&payload);
    raft_config_format(next, nnext, &payload);

    idx = group_propose(&ctx, RAFT_OP_CONFIG, payload.data);
    pfree(payload.data);

    if (idx <= 0)
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: 组 %lld 的成员变更未能提交（多数派不足或日志环满）",
                        (long long) group_id),
                 errdetail("变更已按 append-time 规则生效过又被回滚，成员集保持变更前的样子。"),
                 errhint("查 partdist.pg_raft_group_flow_stats() 看丢弃计数。")));

    PG_RETURN_TEXT_P(cstring_to_text(psprintf(
        "group %lld: %s node %d, members now %d, log index %lld",
        (long long) group_id, add ? "added" : "removed", node_id,
        nnext, (long long) idx)));
}

Datum
pg_raft_group_status(PG_FUNCTION_ARGS)
{
    ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
    TupleDesc      tupdesc;
    Tuplestorestate *tupstore;
    MemoryContext   per_query_ctx;
    MemoryContext   oldcontext;
    int             i;
    static const char *state_names[] = {"follower", "candidate", "leader"};

    if (rsinfo == NULL || !(rsinfo->allowedModes & SFRM_Materialize))
        ereport(ERROR, (errmsg("pg_raft_group_status: 需要 materialize 模式")));
    if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
        ereport(ERROR, (errmsg("pg_raft_group_status: 返回类型必须是 record")));

    per_query_ctx = rsinfo->econtext->ecxt_per_query_memory;
    oldcontext = MemoryContextSwitchTo(per_query_ctx);
    tupstore = tuplestore_begin_heap(true, false, work_mem);
    rsinfo->returnMode = SFRM_Materialize;
    rsinfo->setResult = tupstore;
    rsinfo->setDesc = tupdesc;
    MemoryContextSwitchTo(oldcontext);

    if (RaftGroups == NULL)
        PG_RETURN_VOID();

    parse_peers();
    restore_groups_if_needed();

    for (i = 0; i < RAFT_MAX_GROUPS; i++)
    {
        RaftGroupState *g = &RaftGroups->groups[i];
        RaftGroupCtx    ctx;
        Datum           values[10];
        bool            nulls[10];
        int             state;
        bool            hs_failed;
        bool            log_restored;
        bool            membership_known;
        int64           term;
        int             leader_id;
        int64           last_idx;
        int64           commit_idx;
        int64           applied;
        int64           base_idx;
        int64           base_term;

        if (!raft_group_ctx_slot((int) (g - RaftGroups->groups), &ctx))
            continue;

        /*
         * ★ P7-N96：先把落盘的 hardstate / 日志灌回来再报数。重启后组槽位是这里惰性建出来的，
         * 不灌就报 last_log_index = 0 —— leader 的追平通道拿它当起点，整组从 index 1 重发。
         */
        restore_hard_state_if_needed(&ctx);
        log_restored = raft_hardstate_healthy(&ctx) &&
                       restore_persistent_log_if_needed(&ctx);

        SpinLockAcquire(&ctx.cons->mutex);
        state = ctx.cons->state;
        term = ctx.cons->current_term;
        leader_id = ctx.cons->leader_id;
        hs_failed = ctx.g->hs_failed;
        SpinLockRelease(&ctx.cons->mutex);

        SpinLockAcquire(&ctx.log->mutex);
        last_idx = ctx.log->last_log_index;
        commit_idx = ctx.log->commit_index;
        applied = ctx.log->last_applied;
        base_idx = ctx.log->base_index;
        base_term = ctx.log->base_term;
        SpinLockRelease(&ctx.log->mutex);

        membership_known = group_membership_known(&ctx);

        memset(nulls, 0, sizeof(nulls));
        values[0] = Int64GetDatum(g->group_id);
        values[1] = CStringGetTextDatum(hs_failed ? "hardstate_error" :
            (!membership_known ?
             ((ctx.group_id == RAFT_CONTROL_GROUP &&
               (!control_genesis_loaded || control_genesis_failed || !control_rli_ready)) ?
              "identity_unavailable" : "membership_unavailable") :
             (!log_restored ? "log_unavailable" :
              ((state >= 0 && state <= 2) ? state_names[state] : "unknown"))));
        values[2] = Int64GetDatum(term);
        values[3] = Int32GetDatum((hs_failed || !log_restored || !membership_known) ? 0 :
                                  ((state == RAFT_LEADER) ? pg_raft_node_id : leader_id));
        values[4] = Int64GetDatum(last_idx);
        values[5] = Int64GetDatum(commit_idx);
        values[6] = Int64GetDatum(applied);
        values[7] = Int32GetDatum(group_cluster_size(&ctx));
        values[8] = Int64GetDatum(base_idx);
        values[9] = Int64GetDatum(base_term);

        tuplestore_putvalues(tupstore, tupdesc, values, nulls);
    }

    PG_RETURN_VOID();
}

/*
 * pg_raft_group_flow_stats — 每组的背压 / 丢弃计数（§13 约束 13）。
 *
 * **单独开一个函数而不是往 pg_raft_group_status() 加列**：改返回类型要 DROP +
 * CREATE，而这套 Citus 集群上动扩展对象的代价见 patches/README；新增函数是
 * 纯增量，老调用方一行不用改。
 *
 * 怎么读这几个数：
 *   ring_full_waits > 0   写入速度短暂超过 apply，已经靠背压吸收，正常。
 *   ring_full_drops > 0   背压等到超时仍无空位 ⇒ **有提案被丢弃**。
 *   quorum_drops    > 0   多数派不足导致条目被丢弃，且 leader 段里那条也被截掉。
 *
 * 后两个非零就意味着：该分区的副本**可能已与 leader 永久分叉**（leader 的物理
 * 变更不随事务回滚），需要重做物理基线。last_drop_plsn 给出最早的怀疑点。
 */
/*
 * pg_raft_group_quorum_alive(group_id) → boolean（P7-W6，2026-09-15）
 *
 * 这是预检提示，不是租约或新提交的证明。当前 leader 的本地持久票及最近
 * 两个选举超时内、同任期、覆盖已提交日志和有效配置的正确认，必须满足
 * 真实成员配置的多数派；JOINT 同时满足旧、新两侧。拒绝答复不算持久确认。
 * 单凭旧 match_index 或“对端有回应”均不足；实际操作仍走共识提交协议。
 */
static bool group_quorum_alive_excl(int64 gid, int exclude_node);

PG_FUNCTION_INFO_V1(pg_raft_group_quorum_alive);
Datum
pg_raft_group_quorum_alive(PG_FUNCTION_ARGS)
{
    PG_RETURN_BOOL(group_quorum_alive_excl(PG_GETARG_INT64(0), 0));
}

/*
 * pg_raft_group_quorum_alive_excl(group_id, exclude_node) → boolean（2026-10-12）
 *
 * 同上，但**不把 exclude_node 算作存活**。给自动归队用：给某个成员重供基线时，基线条目
 * 要靠"除它以外"的成员凑多数派（它正被截空重建，指望不上）。凑不齐还硬发，基线提案一直
 * 拿不到票，期间独占该组的复制认领位，用户写入全部排队直到超时（实测 commit_survives_failover_p7n35：
 * 4 成员组一台宕机一台被锁，新主上任即给第四台重供，写入卡 60 s 报"等待复制认领位超时"）。
 */
PG_FUNCTION_INFO_V1(pg_raft_group_quorum_alive_excl);
Datum
pg_raft_group_quorum_alive_excl(PG_FUNCTION_ARGS)
{
    PG_RETURN_BOOL(group_quorum_alive_excl(PG_GETARG_INT64(0), PG_GETARG_INT32(1)));
}

/* Advisory liveness of the CURRENT durable config. This is not a new log
 * commit, a lease, or permission to bypass the real membership protocol.
 * Both sides of JOINT must have recent positive ACKs covering the current
 * commit/config floor; merely receiving a NACK is not durability evidence. */
static bool
group_quorum_alive_excl(int64 gid, int exclude_node)
{
    RaftGroupCtx ctx;
    RaftMembershipMachine machine;
    uint32 nodes[RAFT_MAX_PEERS];
    TimestampTz now = GetCurrentTimestamp();
    uint64 floor;
    int64 term;
    bool eligible = false, quorum = false;
    int i, count = 0;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        return false;
    parse_peers();
    if (!raft_group_ctx(gid, &ctx) || !raft_log_is_restored(&ctx) ||
        !group_has_member(&ctx, pg_raft_node_id))
        return false;
    SpinLockAcquire(&ctx.cons->mutex);
    term = ctx.cons->current_term;
    if (ctx.cons->state == RAFT_LEADER && !ctx.g->hs_failed && !ctx.g->physical_conflict_pending)
    {
        SpinLockAcquire(&ctx.log->mutex);
        eligible = group_membership_machine_locked(&ctx, &machine);
        if (eligible)
        {
            floor = Max(machine.log_commit_index, machine.effective.config_index);
            if (pg_raft_node_id != exclude_node &&
                raft_membership_is_voter(&machine.effective, pg_raft_node_id) == 1)
                nodes[count++] = (uint32) pg_raft_node_id;
            for (i = 0; i < n_peers && i < RAFT_MAX_PEERS; i++)
            {
                int node = peers[i].node_id;
                TimestampTz ack = ctx.log->peer_durable_ack_at[i];

                if (node == pg_raft_node_id || node == exclude_node ||
                    raft_membership_is_voter(&machine.effective, node) != 1)
                    continue;
                if (count < RAFT_MAX_PEERS && ack != 0 && ack <= now &&
                    ctx.log->peer_durable_ack_term[i] == term &&
                    ctx.log->peer_match_index[i] >= 0 && (uint64) ctx.log->peer_match_index[i] >= floor &&
                    ack > ctx.log->peer_last_fail[i] &&
                    !TimestampDifferenceExceeds(ack, now, 2 * pg_raft_election_timeout_ms))
                    nodes[count++] = (uint32) node;
            }
            quorum = group_membership_quorum(&machine, nodes, count);
        }
        SpinLockRelease(&ctx.log->mutex);
    }
    SpinLockRelease(&ctx.cons->mutex);
    return eligible && quorum;
}

PG_FUNCTION_INFO_V1(pg_raft_group_flow_stats);
Datum
pg_raft_group_flow_stats(PG_FUNCTION_ARGS)
{
    ReturnSetInfo   *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
    TupleDesc        tupdesc;
    Tuplestorestate *tupstore;
    MemoryContext    per_query_ctx;
    MemoryContext    oldcontext;
    int              i;

    if (rsinfo == NULL || !(rsinfo->allowedModes & SFRM_Materialize))
        ereport(ERROR, (errmsg("pg_raft_group_flow_stats: 需要 materialize 模式")));
    if (get_call_result_type(fcinfo, NULL, &tupdesc) != TYPEFUNC_COMPOSITE)
        ereport(ERROR, (errmsg("pg_raft_group_flow_stats: 返回类型必须是 record")));

    per_query_ctx = rsinfo->econtext->ecxt_per_query_memory;
    oldcontext = MemoryContextSwitchTo(per_query_ctx);
    tupstore = tuplestore_begin_heap(true, false, work_mem);
    rsinfo->returnMode = SFRM_Materialize;
    rsinfo->setResult = tupstore;
    rsinfo->setDesc = tupdesc;
    MemoryContextSwitchTo(oldcontext);

    if (RaftGroups == NULL)
        PG_RETURN_VOID();

    for (i = 0; i < RAFT_MAX_GROUPS; i++)
    {
        RaftGroupState *g = &RaftGroups->groups[i];
        RaftGroupCtx pinctx;
        Datum           values[7];
        bool            nulls[7];
        int64           depth, waits, drops, qdrops, last_plsn;

        if (!raft_group_ctx_slot((int) (g - RaftGroups->groups), &pinctx))
            continue;

        SpinLockAcquire(&g->log.mutex);
        depth     = g->log.last_log_index - g->log.last_applied;
        waits     = g->log.ring_full_waits;
        drops     = g->log.ring_full_drops;
        qdrops    = g->log.quorum_drops;
        last_plsn = g->log.last_drop_plsn;
        SpinLockRelease(&g->log.mutex);

        memset(nulls, 0, sizeof(nulls));
        values[0] = Int64GetDatum(g->group_id);
        values[1] = Int64GetDatum(depth);
        values[2] = Int32GetDatum(RAFT_LOG_CAPACITY);
        values[3] = Int64GetDatum(waits);
        values[4] = Int64GetDatum(drops);
        values[5] = Int64GetDatum(qdrops);
        values[6] = Int64GetDatum(last_plsn);

        tuplestore_putvalues(tupstore, tupdesc, values, nulls);
    }

    PG_RETURN_VOID();
}

/*
 * 数据条目提交核心：把本节点 pg_parwal 里 partition_lsn 这条记录作为 Raft entry
 * 提交到 ctx 组。返回 Raft log index，0 表示失败（非 leader / 记录不存在 /
 * 未达多数派）。成功时推进本组的 last_data_plsn（prepare 接线的增量下界）。
 * 重复 propose 同一 plsn 无害：follower 落盘幂等，apply 单调。
 */
static int64
data_propose_one(RaftGroupCtx *ctx, int64 partition_lsn)
{
    StringInfoData payload;
    StringInfoData sql;
    bool         spi_owned;
    bool         isnull;
    char        *orig_lsn = NULL;
    char         orig_lsn_buf[32];
    int          rmid = 0;
    int          info = 0;
    int          flags = 0;
    int64        gxid = 0;
    int64        nbytes = 0;
    int64        local_oid;
    int64        idx;

    local_oid = group_local_partition(ctx);
    if (local_oid <= 0)
        ereport(ERROR,
                (errmsg("pg_raft: group %lld 在本节点没有对应分片（先跑 partdist.rebuild_shard_identity()）",
                        (long long) ctx->group_id)));

    /* 读出记录头部字段，组装描述符 */
    if (!raft_persist_spi_begin(&spi_owned))
        return 0;

    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT orig_lsn::text, rmid, info, gxid, length(data), flags "
                     "FROM partdist.partwal_read_record(%u::oid, %lld)",
                     (unsigned) local_oid, (long long) partition_lsn);
    if (SPI_execute(sql.data, true, 1) != SPI_OK_SELECT || SPI_processed == 0)
    {
        pfree(sql.data);
        raft_persist_spi_end(spi_owned);
        elog(WARNING,
             "pg_raft: 组 %lld 读不到本地 parwal 记录 plsn=%lld(local_oid=%lld)——"
             "该 partition_lsn 在本节点不存在",
             (long long) ctx->group_id, (long long) partition_lsn,
             (long long) local_oid);
        return 0;
    }
    /*
     * ★ 逐列判 NULL（2026-08-03 修，gdb 实锤的 SIGSEGV）。
     *
     * partwal_read_record 查不到记录时 PG_RETURN_NULL() —— 在
     * `SELECT ... FROM f(...)` 形态下这不是"零行"，而是**一行全 NULL**
     * （SPI_processed == 1），上面的 SPI_processed == 0 挡不住它。
     * 此前对第 1 列直接 TextDatumGetCString(0) → text_to_cstring(NULL)
     * → pg_detoast_datum_packed 解引用空指针，si_addr=0x0。
     *
     * 何时会读到不存在的 plsn：历史上是 leader 失败回滚的
     * partwal_truncate_to 把并发事务的字节一起截掉（该截断已随本次修复
     * 移除，失败提案保留尾条）；仍可能出现的场景是
     * 归队 follower 被 AppendEntries 冲突截断后本地游标短暂超前，以及
     * 段文件损坏/被运维清理。无论成因，正确行为都是按"记录不存在"
     * 返回 0 —— 调用方 ERROR、事务中止；绝不是崩掉整个节点。
     */
    {
        Datum d;
        bool  null1;

        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &null1);
        if (!null1)
        {
            /*
             * ★ 拷出 SPI 上下文（顺手修的同族隐患）：TextDatumGetCString 的
             * 结果分配在 SPI proc context 里，raft_persist_spi_end（内部
             * SPI_finish）会释放它 —— 旧代码在 end 之后仍拿它拼 payload，
             * 是潜伏的 use-after-free，只是该内存至今未被覆写过。
             */
            strlcpy(orig_lsn_buf, TextDatumGetCString(d), sizeof(orig_lsn_buf));
            orig_lsn = orig_lsn_buf;
        }
        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull);
        rmid = isnull ? 0 : DatumGetInt32(d);
        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3, &isnull);
        info = isnull ? 0 : DatumGetInt32(d);
        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 4, &isnull);
        gxid = isnull ? 0 : DatumGetInt64(d);
        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 5, &isnull);
        nbytes = isnull ? 0 : DatumGetInt32(d);
        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 6, &isnull);
        flags = isnull ? PARTWAL_FLAG_DATA : DatumGetInt32(d);

        if (null1)
        {
            pfree(sql.data);
            raft_persist_spi_end(spi_owned);
            elog(WARNING,
                 "pg_raft: 组 %lld 本地 parwal 无记录 plsn=%lld(local_oid=%lld，"
                 "可能已被失多数派回滚截断)，按 propose 失败处理",
                 (long long) ctx->group_id, (long long) partition_lsn,
                 (long long) local_oid);
            return 0;
        }
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    /*
     * 描述符里带的是 **gxid**（含来源节点号）与记录类别 flags：follower 落盘时
     * 必须原样写回头部。若只传 32 位本地 xid，同一节点上两个 leader 的副本在
     * 事务层就会撞号（FRD §9.1）。
     */
    initStringInfo(&payload);
    appendStringInfo(&payload,
                     "{\"partition_lsn\":%lld,\"orig_lsn\":\"%s\",\"rmid\":%d,"
                     "\"info\":%d,\"flags\":%d,\"gxid\":%lld,\"nbytes\":%lld}",
                     (long long) partition_lsn, orig_lsn, rmid, info, flags,
                     (long long) gxid, (long long) nbytes);

    idx = group_propose(ctx, RAFT_OP_PARWAL, payload.data);

    pfree(payload.data);

    if (idx <= 0)
    {
        int state;
        int64 last_idx, commit_idx, applied;

        SpinLockAcquire(&ctx->cons->mutex);
        state = ctx->cons->state;
        SpinLockRelease(&ctx->cons->mutex);
        SpinLockAcquire(&ctx->log->mutex);
        last_idx = ctx->log->last_log_index;
        commit_idx = ctx->log->commit_index;
        applied = ctx->log->last_applied;
        SpinLockRelease(&ctx->log->mutex);

        elog(WARNING,
             "pg_raft: 组 %lld propose plsn=%lld 失败(state=%d last_log_index=%lld "
             "commit_index=%lld last_applied=%lld 环容量=%d 成员数=%d)",
             (long long) ctx->group_id, (long long) partition_lsn, state,
             (long long) last_idx, (long long) commit_idx, (long long) applied,
             RAFT_LOG_CAPACITY, group_cluster_size(ctx));
    }
    else if (partition_lsn > ctx->g->last_data_plsn)
        ctx->g->last_data_plsn = partition_lsn;
    return idx;
}


/*
 * ───────────── P7-N41（2026-10-03）：数据组 group commit（批量复制 + 批量刷盘） ─────────────
 *
 * 原路径一条 parwal 记录一轮：leader 追加 → 逐个对端同步 RPC（串行）→ 对端各自
 * 「落字节 fsync + 写 checkpoint fsync + 提交 raft_log 那一行（WAL fsync）」→ ack →
 * leader 提交、写 hardstate（fsync）、apply。一笔 INSERT 事务通常 3 条记录（heap / btree /
 * 提交标记），副本因子 3 时就是 3 轮 × 2 对端 × 3 次 fsync。
 *
 * 现在 replicate_group_upto 一次把该组**积压的全部记录**（上限 pg_raft.replicate_batch_max）
 * 作为一批：
 *   · leader 一次追加 n 条（同一次持锁，index 连续）；
 *   · 一条多条目 AppendEntries（pg_raft_append_entries_batch）**并发**发给全部成员；
 *   · 对端整批落盘，**最后 fsync 一次**（partwal_defer_sync_begin/end），全批都落了才 ack；
 *   · 多数派 ack 后一次提交、一次 hardstate、一次 apply。
 * 这就是"刷盘前的缓冲区"：并发事务在 parwal 里排队的记录，被下一个拿到复制认领位的
 * backend 一并带走（与 PG 自己的 WAL group commit 同一思路）。
 *
 * 语义不变：ack ⇔ 对端整批已 fsync；提交点只越过多数派持有的前缀；
 * 凑不齐多数派的尾巴按原规则丢弃（字节留作孤儿等重推）。
 * pg_raft.replicate_batch_max = 1 退回逐条路径（A/B 对比用）。
 */
#define GC_MAX_PEERS RAFT_MAX_PEERS

/* 一批条目发给一个对端的 SQL */
static void
gc_build_batch_sql(StringInfo sql, RaftGroupCtx *ctx, int64 term, int64 prev_idx,
                   int64 prev_term, int64 leader_commit, int n, const int64 *idx,
                   int64 entry_term, const char *const *payload, const char *const *hex)
{
    int k;

    appendStringInfo(sql,
                     "SELECT partdist.pg_raft_append_entries_batch(%lld::bigint, %d, %lld::bigint, "
                     "%lld::bigint, %lld::bigint, %lld::bigint, ARRAY[",
                     (long long) term, pg_raft_node_id, (long long) prev_idx,
                     (long long) prev_term, (long long) leader_commit,
                     (long long) ctx->group_id);
    for (k = 0; k < n; k++)
        appendStringInfo(sql, "%s%lld", k ? "," : "", (long long) idx[k]);
    appendStringInfo(sql, "]::bigint[], %lld::bigint, ARRAY[", (long long) entry_term);
    for (k = 0; k < n; k++)
    {
        appendStringInfoString(sql, k ? "," : "");
        appendStringInfoString(sql, quote_literal_cstr(payload[k]));
    }
    appendStringInfoString(sql, "]::text[], ARRAY[");
    for (k = 0; k < n; k++)
    {
        appendStringInfoString(sql, k ? "," : "");
        appendStringInfoString(sql, quote_literal_cstr(hex[k]));
    }
    appendStringInfoString(sql, "]::text[])");
}

/*
 * 把 [first, first+n) 这 n 条（全部是本任期刚追加的 OP_PARWAL）并发发给各成员。
 * 返回 ack 数（含 leader 自己）。
 *
 * ★ P7-N114（2026-10-21）：回执也并发收 —— 哪个先到先处理。原来按 peers 顺序逐个等、
 * 共用一个时限：排在前面的成员慢，就把排在后面、早已回执的成员也算成超时，
 * 一个从慢整组就写不进（lab：worker1 盘忙、worker3 正常，报"未达多数派"）。
 * 凑够多数派之后再给其余成员留 RAFT_STRAGGLER_GRACE_MS；还没回执的断开连接
 * （对端那一批照样落完，确认由后台追平通道按它自报的位置接上），不再陪它等到超时。
 */
static bool
batch_reached_quorum(RaftGroupCtx *ctx, int64 last, int64 term, int acks, int majority)
{
    int64 candidate;

    if (!raft_membership_protocol_active(ctx->group_id))
        return acks >= majority;
    SpinLockAcquire(&ctx->log->mutex);
    candidate = compute_new_commit_index(ctx, term);
    SpinLockRelease(&ctx->log->mutex);
    return candidate >= last;
}

static int
gc_replicate_batch(RaftGroupCtx *ctx, int64 term, int64 first, int n,
                   const int64 *idx, const char *const *payload, const char *const *hex)
{
    PGconn        *conns[GC_MAX_PEERS];
    bool           sent[GC_MAX_PEERS];
    bool           done[GC_MAX_PEERS];
    int64          prev_idx = first - 1;
    int64          prev_term = 0;
    int64          leader_commit;
    int64          last = first + n - 1;
    TimestampTz    start;
    TimestampTz    quorum_at = 0;
    int            acks = group_has_member(ctx, pg_raft_node_id) ? 1 : 0;
    int            majority = cluster_majority(ctx);
    int            pending = 0;
    int            i;
    int            timeout_ms;
    bool           stepped = false;
    bool           expired = false;
    bool           quorum_reached = false;
    StringInfoData sql;
    StringInfoData late;

    if (!raft_admission_healthy(ctx))
        return 0;
    SpinLockAcquire(&ctx->log->mutex);
    if (prev_idx > 0)
    {
        RaftLogEntry *pe = log_slot(ctx, prev_idx);

        if (pe->index == prev_idx)
            prev_term = pe->term;
        else if (prev_idx == ctx->log->base_index)
            prev_term = ctx->log->base_term;
    }
    leader_commit = ctx->log->commit_index;
    if (!ctx->log->repl_inited)
    {
        int64 nx = ctx->log->last_log_index + 1;
        int   j;

        for (j = 0; j < RAFT_MAX_PEERS; j++)
        {
            ctx->log->peer_next_index[j] = nx;
            ctx->log->peer_match_index[j] = 0;
        }
        ctx->log->repl_inited = true;
    }
    SpinLockRelease(&ctx->log->mutex);

    initStringInfo(&sql);
    gc_build_batch_sql(&sql, ctx, term, prev_idx, prev_term, leader_commit, n, idx, term, payload, hex);

    /*
     * 批的上限按条数放宽：对端每条都要走一遍 SQL 落行 + parwal 写 + apply，
     * 2 vCPU 满载时 32 条一批实测会超过单条 RPC 的 5 s 上限 —— 超时即按"没确认"处理，
     * 两个成员同时超时整批就凑不齐多数派（实测 2000 行的种子插入因此失败）。
     */
    timeout_ms = Min(RAFT_RPC_EXEC_TIMEOUT_MS + 300 * n, 30000);

    start = GetCurrentTimestamp();
    for (i = 0; i < n_peers && i < GC_MAX_PEERS; i++)
    {
        LOCKTAG transition;
        volatile bool allowed = false;

        conns[i] = NULL;
        sent[i] = false;
        if (stepped)
            continue;
        if (!peer_replication_target(ctx, i) || peer_in_backoff(&peers[i]))
            continue;
        conns[i] = peer_conn_get(&peers[i]);
        if (conns[i] == NULL)
        {
            peer_mark_result(&peers[i], false);
            peer_stamp(ctx, i, false);
            continue;
        }
        transition = raft_transition_lock(ctx);
        raft_transition_acquire(&transition);
        PG_TRY();
        {
            SpinLockAcquire(&ctx->cons->mutex);
            allowed = ctx->cons->state == RAFT_LEADER && ctx->cons->current_term == term &&
                      !ctx->g->hs_failed && !ctx->g->physical_conflict_pending;
            SpinLockRelease(&ctx->cons->mutex);
            if (allowed)
                sent[i] = (PQsendQuery(conns[i], sql.data) == 1);
        }
        PG_FINALLY();
        {
            raft_transition_release(&transition);
        }
        PG_END_TRY();
        if (!allowed)
        {
            stepped = true;
            continue;
        }
        if (!sent[i])
        {
            peer_conn_reset(i);
            peer_mark_result(&peers[i], false);
            peer_stamp(ctx, i, false);
        }
    }
    pfree(sql.data);

    for (i = 0; i < n_peers && i < GC_MAX_PEERS; i++)
    {
        done[i] = !sent[i];
        if (sent[i])
            pending++;
    }

    while (pending > 0 && !stepped)
    {
        fd_set         rf;
        int            maxfd = -1;
        struct timeval tv;
        TimestampTz    now;

        for (i = 0; i < n_peers && i < GC_MAX_PEERS; i++)
        {
            PGresult *res;
            int64     rt = 0;
            int       ok = 0;
            bool      parsed = false;

            if (done[i])
                continue;
            /* 回执没到齐就先看下一个（不阻塞）；连接坏了 PQconsumeInput 返回 0，下面按失败处理 */
            if (PQconsumeInput(conns[i]) && PQisBusy(conns[i]))
                continue;
            done[i] = true;
            pending--;
            res = pq_result_bounded(conns[i], start, timeout_ms);
            if (res != NULL && PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1)
                parsed = parse_resp2(PQgetvalue(res, 0, 0), &rt, &ok);
            if (res == NULL || (!parsed && PQstatus(conns[i]) != CONNECTION_OK))
            {
                static TimestampTz last_warn = 0;

                if (last_warn == 0 || TimestampDifferenceExceeds(last_warn, GetCurrentTimestamp(), 10000))
                {
                    last_warn = GetCurrentTimestamp();
                    elog(WARNING, "pg_raft: group %lld 批量复制 %d 条到节点 %d 时连接断了，按该成员未确认处理",
                         (long long) ctx->group_id, n, peers[i].node_id);
                }
                if (res != NULL)
                    PQclear(res);
                peer_conn_reset(i);
                peer_mark_result(&peers[i], false);
                peer_stamp(ctx, i, false);
                continue;
            }
            if (!parsed)
                elog(WARNING, "pg_raft: group %lld 批量复制到节点 %d 出错：%s",
                     (long long) ctx->group_id, peers[i].node_id, PQresultErrorMessage(res));
            PQclear(res);
            peer_mark_result(&peers[i], true);
            peer_stamp(ctx, i, true);
            if (!parsed)
                continue;
            if (rt > term)
            {
                stepped = true;
                step_down_if_higher(ctx, rt);
                continue;
            }
            if (ok && rt == term)
            {
                if (!raft_record_peer_match(ctx, i, term, last, true))
                {
                    stepped = true;
                    continue;
                }
                if (group_has_member(ctx, peers[i].node_id))
                    acks++;
                peer_straggle_until[i] = 0;
            }
        }
        quorum_reached = batch_reached_quorum(ctx, last, term, acks, majority);
        if (pending == 0 || stepped)
            break;

        now = GetCurrentTimestamp();
        if (TimestampDifferenceExceeds(start, now, timeout_ms))
        {
            expired = true;
            break;
        }
        if (quorum_reached)
        {
            if (quorum_at == 0)
                quorum_at = now;
            else if (TimestampDifferenceExceeds(quorum_at, now, RAFT_STRAGGLER_GRACE_MS))
                break;
        }

        FD_ZERO(&rf);
        for (i = 0; i < n_peers && i < GC_MAX_PEERS; i++)
        {
            int sock;

            if (done[i] || (sock = PQsocket(conns[i])) < 0)
                continue;
            FD_SET(sock, &rf);
            if (sock > maxfd)
                maxfd = sock;
        }
        tv.tv_sec = 0;
        tv.tv_usec = 50 * 1000;
        (void) select(maxfd + 1, &rf, NULL, NULL, &tv);
        CHECK_FOR_INTERRUPTS();
    }

    /*
     * 没回执的成员：连接上还挂着那一批，断开（不能留给下一个 RPC 复用）。
     * 多数派没凑够（超时）的按"没确认"处理，同原来；凑够多数派后落在后面的只断开，
     * 不记不可达 —— 它活着，只是慢，后台追平通道按它自报的位置接着补。
     */
    initStringInfo(&late);
    for (i = 0; i < n_peers && i < GC_MAX_PEERS; i++)
    {
        if (done[i])
            continue;
        peer_conn_reset(i);
        if (stepped)
            continue;
        appendStringInfo(&late, "%s%d", late.len > 0 ? "、" : "", peers[i].node_id);
        if (!quorum_reached)
        {
            peer_mark_result(&peers[i], false);
            peer_stamp(ctx, i, false);
        }
        else
            peer_straggle_until[i] = GetCurrentTimestamp() + (int64) 2 * RAFT_STRAGGLER_GRACE_MS * 1000L;
    }
    if (late.len > 0)
    {
        static TimestampTz last_late = 0;

        if (last_late == 0 || TimestampDifferenceExceeds(last_late, GetCurrentTimestamp(), 10000))
        {
            last_late = GetCurrentTimestamp();
            if (!quorum_reached)
                elog(WARNING, "pg_raft: group %lld 批量复制 %d 条：节点 %s 超时没回执（上限 %d ms），按未确认处理，多数派不足（%d/%d）",
                     (long long) ctx->group_id, n, late.data, timeout_ms, acks, majority);
            else
                elog(LOG, "pg_raft: group %lld 批量复制 %d 条：已凑够多数派（%d/%d），节点 %s %s还没回执，先提交，它交给后台追平",
                     (long long) ctx->group_id, n, acks, majority, late.data,
                     expired ? "到时限" : psprintf("又过了 %d ms ", RAFT_STRAGGLER_GRACE_MS));
        }
    }
    pfree(late.data);
    return stepped ? 1 : acks;
}

/*
 * P7-N41：追平通道也走批量。
 *
 * 原来追平一个落后 N 条的成员要 N 次单条 RPC —— 追平跑在 topology monitor 进程里，
 * 和共识 tick 是同一个进程：重启后补发 264 条实测用了一分半钟，期间本节点当 leader 的
 * 所有组心跳全停、升主前置的自连握手也超时（新主两分半钟才登记上路由）。
 * 这里把 next_index 起、同一任期、连续的 OP_PARWAL 条目一次发一批（上限 replicate_batch_max）；
 * 条件不满足（非数据条目、prev 取不到证、跨任期）就返回 false，由调用方走原来的单条路径。
 */
static bool
catchup_batch_to_peer(RaftGroupCtx *ctx, int slot)
{
    int64        term;
    int64        next_idx;
    int64        last_idx;
    int64        prev_idx;
    int64        prev_term = 0;
    int64        leader_commit;
    int64        eterm = 0;
    int64        idx[RAFT_LOG_CAPACITY];
    char        *payload[RAFT_LOG_CAPACITY];
    char        *hex[RAFT_LOG_CAPACITY];
    int          n = 0;
    int          maxn = Min(pg_raft_replicate_batch_max, RAFT_LOG_CAPACITY);
    bool         prev_known = false;
    StringInfoData sql;
    PGconn      *conn;
    PGresult    *res;
    int64        rt = 0;
    int          ok = 0;
    bool         parsed = false;
    int          k;

    if (maxn <= 1 || !raft_spi_ctx || peer_in_backoff(&peers[slot]))
        return false;

    SpinLockAcquire(&ctx->cons->mutex);
    term = ctx->cons->current_term;
    if (ctx->cons->state != RAFT_LEADER || ctx->g->hs_failed ||
        ctx->g->physical_conflict_pending)
    {
        SpinLockRelease(&ctx->cons->mutex);
        return false;
    }
    SpinLockRelease(&ctx->cons->mutex);

    SpinLockAcquire(&ctx->log->mutex);
    next_idx = ctx->log->peer_next_index[slot];
    last_idx = ctx->log->last_log_index;
    leader_commit = ctx->log->commit_index;
    prev_idx = next_idx - 1;
    if (prev_idx == 0)
        prev_known = true;
    else if (prev_idx == ctx->log->base_index)
    {
        prev_term = ctx->log->base_term;
        prev_known = true;
    }
    else
    {
        RaftLogEntry *pe = log_slot(ctx, prev_idx);

        if (pe->index == prev_idx)
        {
            prev_term = pe->term;
            prev_known = true;
        }
    }
    SpinLockRelease(&ctx->log->mutex);

    if (next_idx <= 0 || next_idx > last_idx || last_idx - next_idx < 1)
        return false;           /* 只差一条就走单条路径 */
    if (!prev_known)
    {
        RaftLogEntry old;

        if (!log_get_entry_sql(ctx, prev_idx, &old))
            return false;
        prev_term = old.term;
    }

    for (k = 0; k < maxn && next_idx + k <= last_idx; k++)
    {
        RaftLogEntry e;
        bool         got;

        SpinLockAcquire(&ctx->log->mutex);
        got = log_get_entry_locked(ctx, next_idx + k, &e);
        SpinLockRelease(&ctx->log->mutex);
        if (!got && !log_get_entry_sql(ctx, next_idx + k, &e))
            break;
        if (strcmp(e.op_type, RAFT_OP_PARWAL) != 0)
            break;
        if (n > 0 && e.term != eterm)
            break;              /* 一批只带一个任期 */
        hex[n] = raft_journal_data_hex(ctx, &e);
        if (hex[n] == NULL)
            break;
        eterm = e.term;
        idx[n] = e.index;
        payload[n] = pstrdup(e.payload);
        n++;
    }
    if (n < 2)
        return false;

    initStringInfo(&sql);
    gc_build_batch_sql(&sql, ctx, term, prev_idx, prev_term, leader_commit, n, idx, eterm,
                       (const char *const *) payload, (const char *const *) hex);

    conn = peer_conn_get(&peers[slot]);
    if (conn == NULL)
    {
        pfree(sql.data);
        peer_mark_result(&peers[slot], false);
        return false;
    }
    {
        LOCKTAG transition = raft_transition_lock(ctx);
        volatile bool allowed = false;
        volatile int sent = 0;

        raft_transition_acquire(&transition);
        PG_TRY();
        {
            SpinLockAcquire(&ctx->cons->mutex);
            allowed = ctx->cons->state == RAFT_LEADER && ctx->cons->current_term == term &&
                      !ctx->g->hs_failed && !ctx->g->physical_conflict_pending;
            SpinLockRelease(&ctx->cons->mutex);
            if (allowed)
                sent = PQsendQuery(conn, sql.data);
        }
        PG_FINALLY();
        {
            raft_transition_release(&transition);
        }
        PG_END_TRY();
        if (!allowed)
        {
            pfree(sql.data);
            return false;
        }
        if (sent != 1)
        {
            pfree(sql.data);
            peer_conn_reset(slot);
            return false;
        }
    }
    pfree(sql.data);
    res = pq_result_bounded(conn, GetCurrentTimestamp(),
                            Min(RAFT_RPC_EXEC_TIMEOUT_MS + 300 * n, 30000));
    if (res == NULL)
    {
        peer_conn_reset(slot);
        peer_mark_result(&peers[slot], false);
        peer_stamp(ctx, slot, false);
        return false;
    }
    if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1)
        parsed = parse_resp2(PQgetvalue(res, 0, 0), &rt, &ok);
    PQclear(res);
    if (!parsed)
        return false;
    peer_mark_result(&peers[slot], true);
    peer_stamp(ctx, slot, true);
    if (rt > term)
    {
        step_down_if_higher(ctx, rt);
        return true;
    }
    if (!ok || rt != term)
        return false;           /* 让单条路径按原规则回退 next_index */

    return raft_record_peer_match(ctx, slot, term, idx[n - 1], true);
}

/*
 * 批量 propose：n 条 OP_PARWAL 描述符（payload）+ 字节（hex）。
 * 返回从第一条起连续提交成功的条数（0 = 一条都没成）。
 */
static int
group_propose_batch(RaftGroupCtx *ctx, int n, char **payload, char **hex)
{
    int64  idx[RAFT_LOG_CAPACITY];
    int64  term;
    int64  first;
    int64  committed_upto;
    int64  candidate_commit;
    int64  last;
    int    acks;
    int    majority;
    int    k;
    int    room;
    bool   is_leader;

    SpinLockAcquire(&ctx->cons->mutex);
    is_leader = (ctx->cons->state == RAFT_LEADER && !ctx->g->hs_failed &&
                 !ctx->g->physical_conflict_pending);
    term = ctx->cons->current_term;
    SpinLockRelease(&ctx->cons->mutex);
    if (!is_leader || n <= 0)
        return 0;

    if (!restore_persistent_log_if_needed(ctx) || !raft_admission_healthy(ctx))
        return 0;
    parse_peers();
    majority = cluster_majority(ctx);

    if (!wait_for_log_room(ctx))
        return 0;               /* 交给逐条路径去报"环满"那条详尽的 WARNING */

    SpinLockAcquire(&ctx->log->mutex);
    room = (int) (RAFT_LOG_CAPACITY - 1 - (ctx->log->last_log_index - ctx->log->last_applied));
    if (n > room)
        n = room;
    SpinLockRelease(&ctx->log->mutex);
    for (k = 0; k < n; k++)
    {
        idx[k] = raft_journal_append_as_leader(ctx, 0, term, RAFT_OP_PARWAL,
                                               payload[k], hex[k], NULL);
        if (idx[k] <= 0)
            break;
    }
    n = k;
    if (n <= 0)
        return 0;
    first = idx[0];
    last = idx[n - 1];

    for (k = 0; k < n; k++)
        persist_log_entry_sql(ctx, idx[k], term, RAFT_OP_PARWAL, payload[k], false);

    if (!raft_admission_healthy(ctx))
        return 0;

    raft_spi_ctx = true;
    acks = gc_replicate_batch(ctx, term, first, n, idx,
                              (const char *const *) payload, (const char *const *) hex);
    if (!raft_admission_healthy(ctx))
    {
        raft_spi_ctx = false;
        return 0;
    }

    SpinLockAcquire(&ctx->log->mutex);
    candidate_commit = compute_new_commit_index(ctx, term);
    committed_upto = ctx->log->commit_index;
    SpinLockRelease(&ctx->log->mutex);
    if (raft_journal_commit_as_leader(ctx, candidate_commit, term) != 1)
    {
        raft_spi_ctx = false;
        note_unconfirmed_entry(ctx, last);
        return 0;
    }
    SpinLockAcquire(&ctx->log->mutex);
    committed_upto = ctx->log->commit_index;
    SpinLockRelease(&ctx->log->mutex);
    if (!persist_hard_state_unlocked(ctx))
    {
        raft_spi_ctx = false;
        return 0;
    }

    if (committed_upto < last)
    {
        int64 j;

        elog(LOG,
             "pg_raft: group %lld 批量 propose idx=%lld..%lld term=%lld 多数派不足（%d/%d），保留日志尾部，结果未知",
             (long long) ctx->group_id, (long long) first, (long long) last,
             (long long) term, acks, majority);
        raft_spi_ctx = false;
        for (j = last; j > committed_upto && j >= first; j--)
            note_unconfirmed_entry(ctx, j);
        if (committed_upto < first)
            return 0;
        raft_spi_ctx = true;
    }

    mark_log_committed_sql(ctx, Min(committed_upto, last));
    flush_replication(ctx, Min(committed_upto, last), term);
    raft_spi_ctx = false;
    group_apply_pending(ctx);
    if (!raft_hardstate_healthy(ctx))
        return 0;
    return (int) (Min(committed_upto, last) - first + 1);
}

/*
 * 批量版 data_propose_one：一次 SPI 读出 [lo, hi] 的描述符与字节，批量 propose。
 * 返回从 lo 起连续成功的条数；0 = 第一条就没成（调用方按原规则 ERROR）。
 */
static int
data_propose_batch(RaftGroupCtx *ctx, int64 lo, int64 hi)
{
    StringInfoData sql;
    bool           spi_owned;
    int64          local_oid;
    int            n = 0;
    int            want = (int) (hi - lo + 1);
    int            done;
    char         **payload;
    char         **hex;
    MemoryContext  oldcxt;
    uint64         r;

    local_oid = group_local_partition(ctx);
    if (local_oid <= 0)
        ereport(ERROR,
                (errmsg("pg_raft: group %lld 在本节点没有对应分片（先跑 partdist.rebuild_shard_identity()）",
                        (long long) ctx->group_id)));
    if (!raft_persist_spi_begin(&spi_owned))
        return 0;

    payload = (char **) MemoryContextAllocZero(TopTransactionContext, sizeof(char *) * want);
    hex = (char **) MemoryContextAllocZero(TopTransactionContext, sizeof(char *) * want);

    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT s, r.orig_lsn::text, r.rmid, r.info, r.gxid, length(r.data), r.flags, "
                     "       encode(r.data, 'hex') "
                     "FROM generate_series(%lld::bigint, %lld::bigint) s "
                     "LEFT JOIN LATERAL partdist.partwal_read_record(%u::oid, s) r ON true "
                     "ORDER BY s",
                     (long long) lo, (long long) hi, (unsigned) local_oid);
    if (SPI_execute(sql.data, true, 0) == SPI_OK_SELECT)
    {
        oldcxt = MemoryContextSwitchTo(TopTransactionContext);
        for (r = 0; r < SPI_processed && n < want; r++)
        {
            HeapTuple  tup = SPI_tuptable->vals[r];
            TupleDesc  td = SPI_tuptable->tupdesc;
            bool       isnull;
            Datum      d;
            char      *orig;
            int64      plsn;
            int        rmid, info, flags;
            int64      gxid, nbytes;
            StringInfoData pl;

            plsn = DatumGetInt64(SPI_getbinval(tup, td, 1, &isnull));
            d = SPI_getbinval(tup, td, 2, &isnull);
            if (isnull || plsn != lo + n)
                break;          /* 记录不存在：停在这里，剩下的交给逐条路径去报错 */
            orig = TextDatumGetCString(d);
            d = SPI_getbinval(tup, td, 3, &isnull);  rmid = isnull ? 0 : DatumGetInt32(d);
            d = SPI_getbinval(tup, td, 4, &isnull);  info = isnull ? 0 : DatumGetInt32(d);
            d = SPI_getbinval(tup, td, 5, &isnull);  gxid = isnull ? 0 : DatumGetInt64(d);
            d = SPI_getbinval(tup, td, 6, &isnull);  nbytes = isnull ? 0 : DatumGetInt32(d);
            d = SPI_getbinval(tup, td, 7, &isnull);  flags = isnull ? PARTWAL_FLAG_DATA : DatumGetInt32(d);
            d = SPI_getbinval(tup, td, 8, &isnull);
            if (isnull)
                break;
            hex[n] = TextDatumGetCString(d);

            initStringInfo(&pl);
            appendStringInfo(&pl,
                             "{\"partition_lsn\":%lld,\"orig_lsn\":\"%s\",\"rmid\":%d,"
                             "\"info\":%d,\"flags\":%d,\"gxid\":%lld,\"nbytes\":%lld}",
                             (long long) plsn, orig, rmid, info, flags,
                             (long long) gxid, (long long) nbytes);
            payload[n] = pl.data;
            n++;
        }
        MemoryContextSwitchTo(oldcxt);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    if (n == 0)
        return 0;
    done = group_propose_batch(ctx, n, payload, hex);
    if (done > 0 && lo + done - 1 > ctx->g->last_data_plsn)
        ctx->g->last_data_plsn = lo + done - 1;
    return done;
}
/*
 * pg_raft_data_propose(group_id, partition_lsn)
 *
 * 在数据组的 leader 上调用：把本节点 pg_parwal 里 partition_lsn 这条记录作为
 * Raft entry 提交到该组。返回分配到的 Raft log index，0 表示失败（非 leader /
 * 记录不存在 / 未达多数派）。
 *
 * 提交成功即意味着：该条记录的**原始字节已在多数派节点 fsync 落盘**，且各节点
 * 的 applied_part_lsn 已推进到该 partition_lsn（平凡 apply，不含 redo）。
 */
Datum
pg_raft_data_propose(PG_FUNCTION_ARGS)
{
    int64        group_id = PG_GETARG_INT64(0);
    int64        partition_lsn = PG_GETARG_INT64(1);
    RaftGroupCtx ctx;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        PG_RETURN_INT64(0);
    if (group_id <= 0)
        ereport(ERROR, (errmsg("pg_raft: 数据条目只能提交到 group_id > 0 的数据组")));

    parse_peers();
    restore_groups_if_needed();

    if (!raft_group_ctx(group_id, &ctx))
        PG_RETURN_INT64(0);

    PG_RETURN_INT64(data_propose_one(&ctx, partition_lsn));
}

/*
 * 后台追平通道（计划文档 §12.4 #5 的后半段）。
 *
 * 缺口：数据条目只在 client backend 的 propose 路径下发，环外条目也只有 SPI
 * 语境才读得回来。于是**没有写入流量时，落后的 follower 不会自行收敛** ——
 * 掉线重启的副本要等下一笔业务写入才被顺带补齐；一直没有写入就一直不补。
 * 落后超过环容量（128）时更糟：连下一笔写入也补不动，静默永久卡死。
 *
 * 本函数就是那条通道：由 TopologyMonitor 经 libpq 自连周期触发（与
 * force_probe / dtx_recover_prepared 同一手法），因而跑在**真正的 client
 * backend** 里 —— SPI 可用，既能读 parwal 字节，也能回读环外条目。
 *
 * 语义边界（务必保持）：
 *   - 只补发**已存在**的条目，不产生新提案，不改变"多数派才提交"的语义；
 *     commit_index 仍由 compute_new_commit_index 按多数派 match 推进。
 *   - 只在本节点是该组 leader 时做事；非 leader 组直接跳过。
 *   - 与 prepare 路径共用复制认领位，但**取不到就跳过**（非阻塞）：追平是
 *     尽力而为的后台工作，绝不能去和事务提交路径抢锁、更不能让它等待。
 *   - 每组每轮的补发条数有上限，避免一次调用把 tick 拖得过久。
 */
#define RAFT_CATCHUP_MAX_ROUNDS  256

PG_FUNCTION_INFO_V1(pg_raft_catchup);

Datum
pg_raft_catchup(PG_FUNCTION_ARGS)
{
    int   i;
    int64 shipped = 0;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        PG_RETURN_INT64(0);

    parse_peers();
    if (n_peers == 0)
        PG_RETURN_INT64(0);

    restore_groups_if_needed();

    /* ★ P7-N115：先看各组登记的 prepared 事务结局，回滚了的按环把 SQL 日志补回去（不只 leader 组） */
    prep_markers_resolve();

    for (i = 0; i < RAFT_MAX_GROUPS; i++)
    {
        RaftGroupState *g = &RaftGroups->groups[i];
        RaftGroupCtx    ctx;
        int             state;
        int             round;
        bool            yielded = false;

        if (!raft_group_ctx_slot((int) (g - RaftGroups->groups), &ctx))
            continue;

        SpinLockAcquire(&ctx.cons->mutex);
        state = ctx.cons->state;
        SpinLockRelease(&ctx.cons->mutex);
        if (state != RAFT_LEADER)
            continue;

        if (!group_membership_known(&ctx))
            continue;

        if (!replicate_try_claim(&ctx))
            continue;

        raft_spi_ctx = true;
        catchup_channel_active = true;     /* P7-N116：本组追平期间可以从其他成员补本节点日志的洞 */
        PG_TRY();
        {
            int p0;

            if (!restore_persistent_log_if_needed(&ctx) || !raft_hardstate_healthy(&ctx))
                goto catchup_restore_done;

            journal_projection_reconcile(&ctx);

            /*
             * ★ R-P4-12（2026-08-15 解冻批次 #4，周期化）：先把**本节点自己**
             * 的 apply 积压排空，再去补发给 follower。
             *
             * 新当选的 leader 可能正是尚未 apply 某条决议的成员（决议在多数派
             * 上、选举合法）；它的本地 dtx_decision 缺那一行，dtx_peek 的
             * leader 门控又只认本地表 ⇒ 谁都问不到判决。首版把 drain 挂在
             * dtx_peek 里，只在"有人来问"时才追平——没人问的窗口依旧空转
             * （实测 T4.7 的 M4/Q3 在 3 轮里各红过 1–2 次，形态一致）。
             * 挂到这里就变成**周期性自愈**：monitor 每 catchup_interval_ms
             * 触发一次，且此处已确认本节点是该组 leader、已持复制认领、
             * 日志已恢复——正是排空的最佳时机。group_apply_pending 幂等，
             * 无积压时是一次空转。
             */
            group_apply_pending(&ctx);

            /* 先按对端自报的 last_log_index 给 next_index 一个起点（只降不升） */
            for (p0 = 0; p0 < n_peers; p0++)
            {
                int64 hint;
                int64 cur_next;

                if (!peer_replication_target(&ctx, p0))
                    continue;

                SpinLockAcquire(&ctx.log->mutex);
                cur_next = ctx.log->peer_next_index[p0];
                SpinLockRelease(&ctx.log->mutex);

                if (cur_next <= 1)
                    continue;

                hint = peer_last_log_index(&ctx, &peers[p0]);
                if (hint < 0)
                    continue;

                /*
                 * ★ P7-N96：提示被 match_index 托底。对端在本任期里确认过的位置不会丢
                 * （日志落盘，重启也在；只有更高任期的 leader 才可能截它），比它还低的提示
                 * 只可能是对端还没把落盘日志灌回内存（重启后 group_status 曾报 0）——
                 * 照着压下去就是整组从 index 1 重发（实测 1425 条、约 3 分钟）。
                 */
                SpinLockAcquire(&ctx.log->mutex);
                if (hint < ctx.log->peer_match_index[p0])
                    hint = ctx.log->peer_match_index[p0];
                if (ctx.log->peer_next_index[p0] > hint + 1)
                    ctx.log->peer_next_index[p0] = hint + 1;
                SpinLockRelease(&ctx.log->mutex);
            }

            for (round = 0; round < RAFT_CATCHUP_MAX_ROUNDS && !yielded; round++)
            {
                int64 last_idx;
                bool  any_behind = false;
                bool  any_change = false;
                int   p;

                CHECK_FOR_INTERRUPTS();

                SpinLockAcquire(&ctx.log->mutex);
                last_idx = ctx.log->last_log_index;
                SpinLockRelease(&ctx.log->mutex);

                for (p = 0; p < n_peers; p++)
                {
                    int64 before;
                    int64 after;
                    int64 next_before;
                    int64 next_after;

                    if (!peer_replication_target(&ctx, p))
                        continue;

                    /*
                     * P7-N99：有写入在等认领位就让路，剩下的下一次追平（5 s 后）接着补。
                     * 第一轮不让：每次调用至少给每个落后成员发一批，持续写入时追平也不至于停住。
                     */
                    if (round > 0 && replicate_has_waiter(&ctx))
                    {
                        yielded = true;
                        break;
                    }

                    SpinLockAcquire(&ctx.log->mutex);
                    before = ctx.log->peer_match_index[p];
                    next_before = ctx.log->peer_next_index[p];
                    SpinLockRelease(&ctx.log->mutex);

                    if (before >= last_idx)
                        continue;

                    any_behind = true;

                    /* 不可达对端在退避窗口里，send_sql_rpc 自己会跳过 */
                    if (!catchup_batch_to_peer(&ctx, p))    /* P7-N41：能成批就成批 */
                        replicate_to_peer(&ctx, p);

                    SpinLockAcquire(&ctx.log->mutex);
                    after = ctx.log->peer_match_index[p];
                    next_after = ctx.log->peer_next_index[p];
                    SpinLockRelease(&ctx.log->mutex);

                    if (after > before)
                        shipped += after - before;
                    /*
                     * next_index **下探**同样算进展：新当选的 leader 会把所有
                     * peer 的 next_index 初始化成 last+1，落后很远的成员要先被
                     * 一步步探回到它真正持有的位置（本实现的 AppendEntries 响应
                     * 不带 conflict hint），这一段一条都发不出去。若把"没发出
                     * 条目"当成没进展而收手，一次调用只能下探一格，追平会慢到
                     * 看起来像没生效 —— 首版实测就是这样卡在 0。
                     */
                    if (after != before || next_after != next_before)
                        any_change = true;
                }

                /* 全都追平了，或者这一轮什么都没动（对端不可达）：收手 */
                if (!any_behind || !any_change)
                    break;
            }

            /*
             * 补齐后重算提交点：落后成员归队可能让更老的条目刚刚够多数派。
             * 让路时跳过 —— 等着的那笔提交自己就会推进提交点。
             */
            if (!yielded)
            {
                leader_replicate_and_commit(&ctx);
                group_apply_pending(&ctx);
            }
catchup_restore_done:
            ;
        }
        PG_FINALLY();
        {
            raft_spi_ctx = false;
            catchup_channel_active = false;
            replicate_release(&ctx);
        }
        PG_END_TRY();
    }

    PG_RETURN_INT64(shipped);
}

/*
 * 追平通道要不要跑（纯 shmem 读，BGW 可调）：本节点当着某个组的 leader，
 * 或者还有登记着、没看结局的 prepared 事务（P7-N115 —— 当时是主、现在是从的节点也得补）。
 */
static bool
pg_raft_catchup_wanted_local_pinned(void)
{
    return pg_raft_any_group_leader_local() || prep_markers_pending_local();
}

bool
pg_raft_catchup_wanted_local(void)
{
    bool result = false;
    raft_pins_scope_begin();
    PG_TRY();
    {
        result = pg_raft_catchup_wanted_local_pinned();
    }
    PG_FINALLY();
    {
        raft_pins_scope_end();
    }
    PG_END_TRY();
    return result;
}

/*
 * 本节点是否是**任何一个**组的 leader（纯 shmem 读，BGW 可调）。
 * TopologyMonitor 用它决定要不要为追平通道开一条自连接。
 */
static bool
pg_raft_any_group_leader_local_pinned(void)
{
    int i;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        return false;

    for (i = 0; i < RAFT_MAX_GROUPS; i++)
    {
        RaftGroupState *g = &RaftGroups->groups[i];
        RaftGroupCtx pinctx;
        int             state;

        if (!raft_group_ctx_slot((int) (g - RaftGroups->groups), &pinctx))
            continue;

        SpinLockAcquire(&g->cons.mutex);
        state = g->cons.state;
        SpinLockRelease(&g->cons.mutex);

        if (state == RAFT_LEADER && !g->hs_failed)
        {
            bool restored;
            SpinLockAcquire(&g->log.mutex);
            restored = g->log_restored;
            SpinLockRelease(&g->log.mutex);
            if (restored)
                return true;
        }
    }
    return false;
}

bool
pg_raft_any_group_leader_local(void)
{
    bool result = false;
    raft_pins_scope_begin();
    PG_TRY();
    {
        result = pg_raft_any_group_leader_local_pinned();
    }
    PG_FINALLY();
    {
        raft_pins_scope_end();
    }
    PG_END_TRY();
    return result;
}

/*
 * ★ P7-N47：本节点上某数据组此刻的角色与任期（纯共享内存）。
 * 返回 false = 本节点没有这个组的状态（未加载 / 不是成员），调用方别据此下结论。
 */
static bool raft_role_restoring = false;   /* 防重入：灌注册表的 SPI 查询本身也会开表 */

static bool
pg_raft_data_group_role_pinned(int64 group_id, bool *is_leader, int64 *term,
                        TimestampTz *leader_seen_at)
{
    int i;

    if (!pg_raft_raft_enabled || RaftGroups == NULL || group_id <= 0)
        return false;
    for (i = 0; i < RAFT_MAX_GROUPS; i++)
    {
        RaftGroupState *g = &RaftGroups->groups[i];
        RaftGroupCtx pinctx;

        if (!raft_group_ctx_slot((int) (g - RaftGroups->groups), &pinctx) || g->group_id != group_id)
            continue;
        {
            bool ready;

            SpinLockAcquire(&g->log.mutex);
            ready = g->log_restored;
            SpinLockRelease(&g->log.mutex);
            SpinLockAcquire(&g->cons.mutex);
            ready = ready && !g->hs_failed;
            *is_leader = ready && g->cons.state == RAFT_LEADER;
            *term = g->cons.current_term;
            SpinLockRelease(&g->cons.mutex);
            if (leader_seen_at)
                *leader_seen_at = ready ? g->leader_seen_at : 0;
        }
        return true;
    }

    /*
     * 没找到：重启后组注册表是各后端首次走 SQL 路径时惰性灌回共享内存的。读闸门恰恰
     * 要管"刚拉起"这个窗口，所以本后端还没灌过就就地灌一次再查（需要事务 + SPI）。
     */
    if (!groups_restored && IsTransactionState() && !raft_role_restoring)
    {
        bool found;

        raft_role_restoring = true;
        PG_TRY();
        {
            parse_peers();
            restore_groups_if_needed();
        }
        PG_FINALLY();
        {
            raft_role_restoring = false;
        }
        PG_END_TRY();
        found = false;
        for (i = 0; i < RAFT_MAX_GROUPS && !found; i++)
        {
            RaftGroupState *g = &RaftGroups->groups[i];
            RaftGroupCtx pinctx;

            if (!raft_group_ctx_slot((int) (g - RaftGroups->groups), &pinctx) || g->group_id != group_id)
                continue;
            {
                bool ready;

                SpinLockAcquire(&g->log.mutex);
                ready = g->log_restored;
                SpinLockRelease(&g->log.mutex);
                SpinLockAcquire(&g->cons.mutex);
                ready = ready && !g->hs_failed;
                *is_leader = ready && g->cons.state == RAFT_LEADER;
                *term = g->cons.current_term;
                SpinLockRelease(&g->cons.mutex);
                if (leader_seen_at)
                    *leader_seen_at = ready ? g->leader_seen_at : 0;
            }
            found = true;
        }
        return found;
    }
    return false;
}

bool
pg_raft_data_group_role(int64 group_id, bool *is_leader, int64 *term, TimestampTz *leader_seen_at)
{
    bool result = false;
    raft_pins_scope_begin();
    PG_TRY();
    {
        result = pg_raft_data_group_role_pinned(group_id, is_leader, term, leader_seen_at);
    }
    PG_FINALLY();
    {
        raft_pins_scope_end();
    }
    PG_END_TRY();
    return result;
}

/*
 * 本组 prepare 复制的串行化（DTX_2PC_DESIGN.md §9.1）。
 *
 * 为什么需要：让路窗口修复之后，并发 backend 不再各自提前返回，而是**都会**
 * 对同一个分区调用复制挂钩。若不串行，两个 backend 会同时读到同一个
 * last_data_plsn 并各自 propose 同一段 plsn —— 字节层面无害（follower 落盘幂等、
 * apply 单调），但每条重复提案都白占一个 RAFT_LOG_CAPACITY(128) 的环槽位，
 * 高并发下会把环烧满并触发背压。串行之后，后到者进入临界区时 last_data_plsn
 * 已被推进，循环直接空转返回。
 *
 * 回收：正常路径由 PG_FINALLY 释放（覆盖 ERROR）；持有者 FATAL/被杀时其
 * PGPROC 消失，等待者按 BackendPidGetProc() 回收（liveness 检查必须在**出
 * 自旋锁之后**做 —— 它内部要拿 ProcArrayLock，自旋锁下不允许再取 LWLock）。
 * 硬崩溃走 postmaster 全局重启，shmem 重建，无残留。
 *
 * 复用 RaftGroups->mutex：它原本只护注册表（in_use/group_id/members），
 * 这里扩到"每组的复制认领位"。二者都是短临界区、无嵌套取锁，安全。
 */
#define RAFT_REPLICATE_CLAIM_TIMEOUT_MS  60000
/*
 * ★ P7-N34（2026-09-20）：控制面 apply 里等认领位要**短**。
 *
 * 控制面那条"登记为主"的 apply 跑在 AE 的 RPC 事务里：它先 UPSERT partition_map
 * （握着那一行的行锁），再走 partwal_notify_primary_switch 发交接广播 —— 广播要复制，
 * 于是在**握着行锁**的状态下等该分片的认领位。此刻若有写入先拿到认领位，两边就互等：
 * 认领位是本扩展自己在 shmem 里的位，PG 的死锁检测看不见它，只能等超时。实测宕机切主后
 * 新主上写入被卡到 60 s 超时，反复几轮共约 6 分钟不可写。
 *
 * 让 apply 这一侧先放手：等不到就快速失败，事务回滚（apply 游标由 P7-N29 退回），
 * 下一次 AE 心跳自然重做，代价是几秒；而占着认领位的那笔写入立刻能走完。
 */
#define RAFT_REPLICATE_CLAIM_APPLY_MS    3000

/*
 * 本后端已持有的认领位（组 → 重入深度）。
 *
 * 认领位原本不可重入：持有者自己再申请一次会去等自己，直到 60 s 超时报错。
 * 复制路径上会嵌套（基线/交接广播里再触发一次复制），事务 ERROR 后也可能留下
 * "shmem 记着我、本后端却已经不在那段代码里"的残留。两种情形都不该等自己。
 */
#define RAFT_MAX_SELF_CLAIMS 8
static struct { int64 gid; int depth; } raft_self_claims[RAFT_MAX_SELF_CLAIMS];

static int *
self_claim_depth(int64 group_id, bool create)
{
    int i;
    int free_i = -1;

    for (i = 0; i < RAFT_MAX_SELF_CLAIMS; i++)
    {
        if (raft_self_claims[i].depth > 0 && raft_self_claims[i].gid == group_id)
            return &raft_self_claims[i].depth;
        if (raft_self_claims[i].depth == 0 && free_i < 0)
            free_i = i;
    }
    if (!create || free_i < 0)
        return NULL;
    raft_self_claims[free_i].gid = group_id;
    raft_self_claims[free_i].depth = 0;
    return &raft_self_claims[free_i].depth;
}

static void
replicate_claim(RaftGroupCtx *ctx)
{
    /*
     * ★ P7-N99：超时按墙钟算。原来按 1 ms 睡眠的次数累计（waited_us += 1000），
     * 2 vCPU 满载时一次 1 ms 睡眠墙钟要 2.7–2.9 ms，"60 s" 实际要等 3 分钟。
     */
    TimestampTz wait_start = GetCurrentTimestamp();
    int  timeout_ms = raft_in_control_apply ? RAFT_REPLICATE_CLAIM_APPLY_MS
                                            : RAFT_REPLICATE_CLAIM_TIMEOUT_MS;
    int *depth = self_claim_depth(ctx->group_id, false);

    if (depth != NULL)          /* 已经是自己持有：重入，不要等自己 */
    {
        (*depth)++;
        return;
    }

    for (;;)
    {
        bool got = false;
        int  holder = 0;
        TimestampTz now = GetCurrentTimestamp();

        SpinLockAcquire(&RaftGroups->mutex);
        if (!ctx->g->replicate_in_progress)
        {
            ctx->g->replicate_in_progress = true;
            ctx->g->replicate_pid = MyProcPid;
            got = true;
        }
        else
        {
            holder = ctx->g->replicate_pid;
            if (holder == MyProcPid)
            {
                /* shmem 记着我、本后端却没有在册深度 ⇒ 上一笔事务 ERROR 后的残留，收回继续用 */
                ctx->g->replicate_in_progress = true;
                got = true;
            }
            else
                ctx->g->replicate_wait_seen = now;   /* P7-N99：告诉追平通道有人在等 */
        }
        SpinLockRelease(&RaftGroups->mutex);

        if (got)
        {
            depth = self_claim_depth(ctx->group_id, true);
            if (depth != NULL)
                *depth = 1;
            return;
        }

        /* 持有者还活着吗？（出锁后做：BackendPidGetProc 会取 ProcArrayLock） */
        if (holder != 0 && holder != MyProcPid &&
            BackendPidGetProc(holder) == NULL)
        {
            SpinLockAcquire(&RaftGroups->mutex);
            if (ctx->g->replicate_in_progress &&
                ctx->g->replicate_pid == holder)
            {
                ctx->g->replicate_pid = MyProcPid;
                got = true;
            }
            SpinLockRelease(&RaftGroups->mutex);

            if (got)
            {
                elog(WARNING,
                     "pg_raft: 组 %lld 的复制认领位由已消失的 backend %d 持有，已回收",
                     (long long) ctx->group_id, holder);
                depth = self_claim_depth(ctx->group_id, true);
                if (depth != NULL)
                    *depth = 1;
                return;
            }
        }

        if (TimestampDifferenceExceeds(wait_start, now, timeout_ms))
            ereport(ERROR,
                    (errcode(ERRCODE_LOCK_NOT_AVAILABLE),
                     errmsg("pg_raft: 等待组 %lld 的复制认领位超过 %d ms，%s",
                            (long long) ctx->group_id, timeout_ms,
                            raft_in_control_apply ? "本次控制面 apply 放弃（回滚后由下一次 AE 重做，P7-N34）"
                                                  : "prepare 失败"),
                     errdetail("持有者 backend %d 可能卡在对端 RPC 上。", holder)));

        CHECK_FOR_INTERRUPTS();
        pg_usleep(1000L);       /* 1ms */
    }
}

/*
 * ★ P7-N99：追平通道要不要把认领位让出来——最近 200 ms 内有人在 replicate_claim 里排队
 * （提交路径、交接广播）。追平是尽力而为的后台活，原来一拿就把整组追平（最多 256 轮）做完才放手，
 * 归队节点要从头重发时一条单分片 INSERT 被拖了 3 分钟。现在每轮之间看一眼，有人等就收手。
 */
static bool
replicate_has_waiter(RaftGroupCtx *ctx)
{
    TimestampTz seen;

    SpinLockAcquire(&RaftGroups->mutex);
    seen = ctx->g->replicate_wait_seen;
    SpinLockRelease(&RaftGroups->mutex);
    return seen != 0 && !TimestampDifferenceExceeds(seen, GetCurrentTimestamp(), 200);
}

/*
 * 非阻塞版认领：取不到就返回 false。后台追平通道用它 —— 追平是尽力而为的
 * 后台工作，绝不能排队等在事务提交路径（prepare 复制）后面。
 */
static bool
replicate_try_claim(RaftGroupCtx *ctx)
{
    bool got = false;
    int *depth = self_claim_depth(ctx->group_id, false);

    if (depth != NULL)          /* 已经是自己持有：重入（P7-N34） */
    {
        (*depth)++;
        return true;
    }

    SpinLockAcquire(&RaftGroups->mutex);
    if (!ctx->g->replicate_in_progress || ctx->g->replicate_pid == MyProcPid)
    {
        ctx->g->replicate_in_progress = true;
        ctx->g->replicate_pid = MyProcPid;
        got = true;
    }
    SpinLockRelease(&RaftGroups->mutex);

    if (got)
    {
        depth = self_claim_depth(ctx->group_id, true);
        if (depth != NULL)
            *depth = 1;
    }
    return got;
}

static void
replicate_release(RaftGroupCtx *ctx)
{
    int *depth = self_claim_depth(ctx->group_id, false);

    if (depth != NULL)
    {
        if (*depth > 1)         /* 嵌套：外层还要用，别真放（P7-N34） */
        {
            (*depth)--;
            return;
        }
        *depth = 0;
    }

    SpinLockAcquire(&RaftGroups->mutex);
    if (ctx->g->replicate_in_progress && ctx->g->replicate_pid == MyProcPid)
    {
        ctx->g->replicate_in_progress = false;
        ctx->g->replicate_pid = 0;
    }
    SpinLockRelease(&RaftGroups->mutex);
}

/*
 * 把本组的 parwal 增量复制到多数派，直到（含）cur_plsn。
 *
 * 调用方必须已持有本组的复制认领位（replicate_claim）。任何一条未达多数派
 * 即 ERROR —— 对 prepare 路径是"事务中止"，对决议路径是"决议未成立"。
 *
 * 增量下界必须在**进入临界区之后**读取：等待认领位期间，并发 backend 很可能
 * 已经把这一段复制完了，此时循环空转即返回。
 *
 * 为什么决议记录也必须走"整段增量"而不是只 propose 自己那一条：follower 的
 * AppendPartWALRecordAt 遇到 plsn 空洞会 ERROR（不留洞是物理回放的前提），
 * 单独 propose 决议那一条会因为前面缺记录而拿不到 ack。
 */
static void
replicate_group_upto(RaftGroupCtx *ctx, int64 cur_plsn, Oid partition_id)
{
    int64 last;
    int64 plsn;

    last = ctx->g->last_data_plsn;
    if (last == 0)
    {
        int64 p;

        /* 重启后运行期游标为 0：从环内最后一条 OP_PARWAL 回推 */
        SpinLockAcquire(&ctx->log->mutex);
        for (p = ctx->log->last_log_index; p > 0 &&
             p > ctx->log->last_log_index - RAFT_LOG_CAPACITY; p--)
        {
            RaftLogEntry e;

            if (log_get_entry_locked(ctx, p, &e) &&
                strcmp(e.op_type, RAFT_OP_PARWAL) == 0)
            {
                last = entry_partition_lsn(e.payload);
                break;
            }
        }
        SpinLockRelease(&ctx->log->mutex);
        if (last > 0)
            ctx->g->last_data_plsn = last;
    }

    for (plsn = last + 1; plsn <= cur_plsn; plsn++)
    {
        int64 idx;

        /*
         * P7-N41 group commit：积压不止一条就整批走（上限 replicate_batch_max）；
         * 批量路径一条都没成时落回下面的逐条路径，由它按原规则报错。
         */
        if (pg_raft_replicate_batch_max > 1 && cur_plsn > plsn)
        {
            int64 hi = Min(cur_plsn, plsn + pg_raft_replicate_batch_max - 1);
            int   done;

            CHECK_FOR_INTERRUPTS();
            done = data_propose_batch(ctx, plsn, hi);
            if (done > 0)
            {
                plsn += done - 1;       /* 循环尾的 plsn++ 补上最后一格 */
                continue;
            }
        }

        /*
         * P7-N21：历史补发可能很长（冷启动的组从 plsn 1 起逐条重提），每条都给取消/终止
         * 一个响应点 —— 否则只能 immediate 重启回收。认领位由调用方的 PG_FINALLY 归还。
         */
        CHECK_FOR_INTERRUPTS();

        /*
         * group_propose 只在拿到多数派 ack 之后才返回 idx > 0，而 follower
         * 是**先 fsync 再 ack** 的（运输层加固 §11.5.1 #1/#3）——所以
         * "返回成功" 严格等价于 "该条目已在多数派持久化"。
         * prepare 路径靠它得到 prepared 语义；决议路径靠它得到**提交点**。
         */
        idx = data_propose_one(ctx, plsn);

        if (idx <= 0)
            ereport(ERROR,
                    (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                     errmsg("pg_raft: 分区 %u(组 %lld) record %lld 未达多数派",
                            partition_id, (long long) ctx->group_id,
                            (long long) plsn)));
    }
}

/*
 * prepare 接线（计划文档 §4 阶段 3 四步设计的第 2 步）。
 *
 * 由 pg_partdist 的 PartWALFlush 在事务 PRE_COMMIT / PRE_PREPARE 时经
 * rendezvous variable 调用（[A] 本地 parwal fsync 之后、[B] pg_wal 提交 fsync
 * 之前），对本事务涉及的每个分区：若其存在数据组，把新落盘的记录逐条 propose
 * 给该组（一条 record 一次备份）。
 *
 * 语义：
 *   - 分区无数据组：直接返回，行为与接线前完全一致（合成分区/未纳管分片）。
 *   - 组存在但本节点不是 leader：ERROR —— 写栅栏。切主后旧 primary 上仍在途的
 *     事务在 prepare 即被拒绝，不会产生分叉写入。
 *   - 复制凑不齐多数派：ERROR —— 事务中止（步骤 4：多数派持久化才算 prepared）；
     *     已追加的尾条保留，结果未知；SQL 描述符仍随调用者事务回滚，独立持久化尚待修复。
 *   - 增量下界取本组 last_data_plsn（重启后从环内最后一条 OP_PARWAL 回推），
 *     配合幂等落盘，重复/回退都无害；顺带把组建立前的历史记录自动补齐复制。
 */
void
pg_raft_partwal_replicate(Oid partition_id)
{
    RaftGroupCtx ctx;
    StringInfoData sql;
    bool         spi_owned;
    bool         isnull;
    int64        gid = 0;
    int64        cur = 0;
    int          state;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        return;

    parse_peers();
    if (n_peers == 0)
        return;
    restore_groups_if_needed();

    if (!raft_persist_spi_begin(&spi_owned))
        return;
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT partdist.global_id_for_partition(%u::oid)::bigint, "
                     "       partdist.get_partition_flush_lsn(%u::oid)",
                     (unsigned) partition_id, (unsigned) partition_id);
    if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
    {
        Datum d;

        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        if (!isnull)
            gid = DatumGetInt64(d);
        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull);
        if (!isnull)
            cur = DatumGetInt64(d);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    if (gid <= 0)
        return;                 /* 非全局分片（无 shard_identity）：不纳管 */
    if (!raft_group_ctx(gid, &ctx))
        return;                 /* 无数据组：行为与接线前一致 */

    /*
     * ★ 成员集未知的数据组拒绝参与 prepare（DTX_2PC_DESIGN.md §9.2）。
     * 先尝试从控制面 partition_map 导出；仍未知则 **ERROR 中止事务**，
     * 而不是"跳过复制照常提交" —— 后者等于让写入在没有任何多数派保证的
     * 情况下返回成功，正是本项目刚修掉的那类丢数据形态。
     */
    if (!group_resolve_membership(&ctx))
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: 分区 %u(组 %lld)的成员集未知，写入被拒",
                        partition_id, (long long) gid),
                 errdetail("数据组的多数派必须按真实副本集计算；partition_map 中没有该分区的登记，"
                           "无法确定副本集。"),
                 errhint("先让控制面登记该分区，或在各副本节点执行 "
                         "partdist.pg_raft_group_create(%lld, ARRAY[...]::int[])。",
                         (long long) gid)));

    restore_hard_state_if_needed(&ctx);
    if (!restore_persistent_log_if_needed(&ctx) || !raft_hardstate_healthy(&ctx))
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: group %lld log is not restored; replication refused",
                        (long long) gid)));

    SpinLockAcquire(&ctx.cons->mutex);
    state = ctx.cons->state;
    SpinLockRelease(&ctx.cons->mutex);
    if (state != RAFT_LEADER)
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: 分区 %u(组 %lld)的本地写入被拒：本节点不是该分区组的 leader",
                        partition_id, (long long) gid),
                 errdetail("分区主副本可能已切换，请经路由层重试。")));

    if (cur <= 0)
        return;

    /*
     * cur 是取自本地 parwal 的当前 flush 点，它必然 >= 本事务刚落盘的那些记录的
     * partition_lsn —— group commit 让路时本事务的记录是被并发 backend 写下去的，
     * 但"写下去"发生在 flushed_upto 推进之前，所以到这里 cur 已经覆盖它们。
     * 因此"复制到 cur"是覆盖本事务的安全上界（DTX_2PC_DESIGN.md §9.1）。
     */
    replicate_claim(&ctx);
    in_txn_replication = true;
    PG_TRY();
    {
        /*
         * 增量下界必须在**进入临界区之后**重新读取：等待期间并发 backend
         * 很可能已经把这一段（含本事务的记录）复制完了，此时循环空转即返回。
         */
        replicate_group_upto(&ctx, cur, partition_id);
    }
    PG_FINALLY();
    {
        in_txn_replication = false;
        replicate_release(&ctx);
    }
    PG_END_TRY();
}

/* A bulk reset used to delete nontransactional shared/disk state while its
 * SQL wrapper deleted transactional registry rows. Partial failures can make
 * those views irreconcilable. Refuse before touching any group or file. */
Datum
pg_raft_group_reset(PG_FUNCTION_ARGS)
{
    (void) fcinfo;
    ereport(ERROR,
            (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
             errmsg("pg_raft: bulk group reset is disabled"),
             errhint("Preserve existing groups and files; safe group lifecycle and recovery are not yet implemented.")));
    PG_RETURN_INT32(0);
}

/* ================================================================== */
/* DTX-2PC 决议层（DTX_2PC_DESIGN.md §6）                              */
/* ================================================================== */

/*
 * dtx_write_decision — 在协调组写一条 DECISION 记录并复制到多数派。
 *
 * **这是全局提交点**：只有 replicate_group_upto 返回（= 该记录已在协调组的
 * 多数派 fsync 落盘）之后，事务才算正式提交（用户方案阶段 2 第 4 步）。
 * 任何一步失败都 ERROR —— 决议不成立，调用方不得向客户端返回成功。
 *
 * 调用方必须已确认本节点是协调组 leader，并已持有复制认领位。
 * 返回该 DECISION 记录的 partition_lsn。
 */
static int64
dtx_write_decision(RaftGroupCtx *ctx, int64 local_oid, int64 dtxid,
                   int32 verdict, uint64 commit_ts,
                   const char *participants_sql)
{
    StringInfoData sql;
    bool  spi_owned;
    bool  isnull;
    int64 plsn = 0;

    if (!raft_persist_spi_begin(&spi_owned))
        ereport(ERROR, (errmsg("pg_raft: dtx 决议需要 SPI")));

    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT partdist.partwal_append_dtx_record("
                     "%u::oid, 2, %lld::bigint, %lld::bigint, %llu::bigint, %d, %s)",
                     (unsigned) local_oid, (long long) dtxid,
                     (long long) ctx->group_id, (unsigned long long) commit_ts,
                     verdict, participants_sql);
    if (SPI_execute(sql.data, false, 1) == SPI_OK_SELECT && SPI_processed > 0)
    {
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                                1, &isnull);
        if (!isnull)
            plsn = DatumGetInt64(d);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    if (plsn <= 0)
        ereport(ERROR,
                (errmsg("pg_raft: 组 %lld 写 DECISION 记录失败（dtxid=%lld）",
                        (long long) ctx->group_id, (long long) dtxid)));

    /* ★ 提交点：这一步返回即"决议已在协调组多数派持久化" */
    replicate_group_upto(ctx, plsn, (Oid) local_oid);

    /*
     * 本地索引。其余成员由 data_entry_apply 在 apply 该条目时各自写入，
     * 因此协调组切主后新 leader 手里天然有全表（§6.2）。
     */
    if (raft_persist_spi_begin(&spi_owned))
    {
        initStringInfo(&sql);
        appendStringInfo(&sql,
                         "INSERT INTO partdist.dtx_decision"
                         "(dtxid, coord_gsid, verdict, commit_ts, participants, decided_plsn) "
                         "VALUES (%lld, %lld, %d, %llu, %s, %lld) "
                         "ON CONFLICT (dtxid) DO NOTHING",
                         (long long) dtxid, (long long) ctx->group_id, verdict,
                         (unsigned long long) commit_ts, participants_sql,
                         (long long) plsn);
        (void) SPI_execute(sql.data, false, 0);
        pfree(sql.data);
        raft_persist_spi_end(spi_owned);
    }

    /*
     * T4.5②：决议主动广播（§3.3）。**在提交点之后**触发，纯优化——推不到
     * 的参与者由读者问询/清扫拉取收敛。实现在 pg_partdist（经 rendezvous
     * "partdist_dtx_broadcast_fn"），失败一律吞掉，绝不影响已提交事务。
     */
    {
        static void **bcast_rv = NULL;

        if (bcast_rv == NULL)
            bcast_rv = find_rendezvous_variable("partdist_dtx_broadcast_fn");
        if (*bcast_rv != NULL)
        {
            void (*bcast) (int64, int, int64) =
                (void (*) (int64, int, int64)) *bcast_rv;

            PG_TRY();
            {
                bcast(dtxid, (int) verdict, (int64) commit_ts);
            }
            PG_CATCH();
            {
                FlushErrorState();  /* 广播是尽力而为，绝不打穿提交路径 */
            }
            PG_END_TRY();
        }
    }

    return plsn;
}

/* 查已有决议；返回 verdict，0 = 尚无决议 */
static int32
dtx_lookup_decision(int64 dtxid)
{
    StringInfoData sql;
    bool  spi_owned;
    bool  isnull;
    int32 verdict = 0;

    if (!raft_persist_spi_begin(&spi_owned))
        return 0;
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT verdict FROM partdist.dtx_decision WHERE dtxid = %lld",
                     (long long) dtxid);
    PushActiveSnapshot(GetLatestSnapshot());
    if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
    {
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                                1, &isnull);
        if (!isnull)
            verdict = DatumGetInt16(d);
    }
    PopActiveSnapshot();
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);
    return verdict;
}

/* Keep decision writers serialized until their SQL indexes commit, not merely
 * until the shorter Raft replication claim is released. */
static void
dtx_lock_transaction(int64 dtxid)
{
    bool owned;
    char q[128];
    if (!raft_persist_spi_begin(&owned)) elog(ERROR, "DTX requires SPI");
    snprintf(q, sizeof(q), "SELECT pg_catalog.pg_advisory_xact_lock(%lld)", (long long) dtxid);
    if (SPI_execute(q, false, 0) != SPI_OK_SELECT) elog(ERROR, "DTX lock failed");
    raft_persist_spi_end(owned);
}

static bool
dtx_has_commit_decision(int64 dtxid)
{
    bool owned;
    bool found;
    char q[160];
    if (!raft_persist_spi_begin(&owned)) elog(ERROR, "DTX requires SPI");
    snprintf(q, sizeof(q), "SELECT 1 FROM partdist.dtx_commit_decided WHERE dtxid=%lld",
             (long long) dtxid);
    PushActiveSnapshot(GetLatestSnapshot());
    found = SPI_execute(q, true, 1) == SPI_OK_SELECT && SPI_processed == 1;
    PopActiveSnapshot();
    raft_persist_spi_end(owned);
    return found;
}

/* A new leader must commit its current term and apply the inherited prefix
 * before interpreting an absent decision as ABORT. Called under replicate_claim.
 */
static void
dtx_decision_barrier(RaftGroupCtx *ctx)
{
    int64 term, commit;
    bool current;
    bool owned;
    StringInfoData sql;
    RaftLogEntry entry;
    SpinLockAcquire(&ctx->cons->mutex);
    term = ctx->cons->current_term;
    SpinLockRelease(&ctx->cons->mutex);
    SpinLockAcquire(&ctx->log->mutex);
    commit = ctx->log->commit_index;
    current = commit > 0 && log_get_entry_locked(ctx, commit, &entry) && entry.term == term;
    SpinLockRelease(&ctx->log->mutex);
    if (!current && group_propose(ctx, "OP_NOOP", "{}") <= 0)
        elog(ERROR, "DTX coordinator could not establish a current-term quorum");
    group_apply_pending(ctx);
    SpinLockAcquire(&ctx->log->mutex);
    current = ctx->log->last_applied >= ctx->log->commit_index;
    SpinLockRelease(&ctx->log->mutex);
    if (!current) elog(ERROR, "DTX coordinator decision index is not caught up");
    /* A quorum record can outlive the SQL transaction that indexed it. Replay
     * from a transactional cursor before interpreting absence as ABORT or
     * selecting a second timestamp. Only the committed prefix is authoritative.
     */
    if (!raft_persist_spi_begin(&owned)) elog(ERROR, "DTX requires SPI");
    initStringInfo(&sql);
    appendStringInfo(&sql,
        "SELECT partdist.dtx_reindex_committed(%lld,%u::oid,"
        "partdist.pg_raft_group_committed_plsn(%lld))",
        (long long) ctx->group_id, (unsigned) group_local_partition(ctx),
        (long long) ctx->group_id);
    if (SPI_execute(sql.data, false, 0) != SPI_OK_SELECT)
        elog(ERROR, "could not refresh coordinator decision index");
    pfree(sql.data);
    raft_persist_spi_end(owned);
}

/*
 * 协调组的公共前置：解析组、确认成员集已知、确认本节点是 leader。
 * 不是 leader 返回 false（调用方应返回 NULL，由上层按 partition_map 重新寻址）。
 */
static bool
dtx_coord_ctx(int64 coord_gsid, RaftGroupCtx *ctx, int64 *local_oid)
{
    int state;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        return false;
    parse_peers();
    restore_groups_if_needed();

    if (!raft_group_ctx(coord_gsid, ctx))
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: 协调组 %lld 在本节点不存在",
                        (long long) coord_gsid)));
    if (!group_resolve_membership(ctx))
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: 协调组 %lld 的成员集未知，无法做决议",
                        (long long) coord_gsid)));

    restore_hard_state_if_needed(ctx);
    if (!restore_persistent_log_if_needed(ctx) || !raft_hardstate_healthy(ctx))
        return false;

    SpinLockAcquire(&ctx->cons->mutex);
    state = ctx->cons->state;
    SpinLockRelease(&ctx->cons->mutex);
    if (state != RAFT_LEADER)
        return false;

    *local_oid = group_local_partition(ctx);
    if (*local_oid <= 0)
        ereport(ERROR,
                (errmsg("pg_raft: 协调组 %lld 在本节点没有对应分片",
                        (long long) coord_gsid)));
    return true;
}

/* 把 int8[] 渲染成可嵌进 SQL 的字面量；NULL/空 → '{}'::bigint[] */
static char *
dtx_participants_sql(ArrayType *arr)
{
    StringInfoData buf;
    Datum *elems;
    bool  *nulls;
    int    n = 0;
    int    i;
    bool   first = true;

    initStringInfo(&buf);
    appendStringInfoString(&buf, "ARRAY[");
    if (arr != NULL)
    {
        deconstruct_array(arr, INT8OID, 8, true, 'd', &elems, &nulls, &n);
        for (i = 0; i < n; i++)
        {
            if (nulls[i])
                continue;
            if (!first)
                appendStringInfoChar(&buf, ',');
            appendStringInfo(&buf, "%lld", (long long) DatumGetInt64(elems[i]));
            first = false;
        }
    }
    appendStringInfoString(&buf, "]::bigint[]");
    return buf.data;
}

/*
 * partdist.dtx_decide(coord_gsid, dtxid, verdict, participants[]) → int
 *
 * 在协调组 leader 上执行。返回最终生效的 verdict（1=COMMIT 2=ABORT）；
 * 本节点不是协调组 leader 时返回 NULL —— 调用方据此按 partition_map 重新寻址。
 *
 * **决议槽一次性**：若该 dtxid 已有决议（例如恢复守护抢先写了 ABORT），
 * 直接返回已有的那个，不覆盖。这是推定中止与正常提交路径并发时的收敛点。
 */
PG_FUNCTION_INFO_V1(pg_raft_dtx_decide);

Datum
pg_raft_dtx_decide(PG_FUNCTION_ARGS)
{
    int64        coord_gsid = PG_GETARG_INT64(0);
    int64        dtxid = PG_GETARG_INT64(1);
    int32        verdict = PG_GETARG_INT32(2);
    ArrayType   *parts = PG_ARGISNULL(3) ? NULL : PG_GETARG_ARRAYTYPE_P(3);
    int64        p_commit_ts = (PG_NARGS() > 4 && !PG_ARGISNULL(4))
                               ? PG_GETARG_INT64(4) : 0;
    RaftGroupCtx ctx;
    int64        local_oid = 0;
    int32        existing;
    char        *parts_sql;
    uint64       commit_ts;

    if (verdict != 1 && verdict != 2)
        ereport(ERROR,
                (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                 errmsg("pg_raft: verdict 必须是 1(COMMIT) 或 2(ABORT)")));

    if (!dtx_coord_ctx(coord_gsid, &ctx, &local_oid))
        PG_RETURN_NULL();

    dtx_lock_transaction(dtxid);

    /*
     * T4.4 换源：驱动节点在"全部票齐"点从 TSO 取的 commit_ts 经参数传入
     * （p_commit_ts > 0），决议记录原子携带之 —— 多数派落盘即提交点（§2-6）。
     * 未配置 TSO 的遗留路径 p_commit_ts = 0：沿用协调者本地时钟（§9.8），
     * 行为与换源前逐字节一致。决议的原子性来自 Raft 多数派，不依赖时间戳。
     */
    commit_ts = (verdict == 1)
        ? (p_commit_ts > 0 ? (uint64) p_commit_ts : (uint64) GetCurrentTimestamp())
        : 0;
    parts_sql = dtx_participants_sql(parts);

    replicate_claim(&ctx);
    in_txn_replication = true;
    PG_TRY();
    {
        dtx_decision_barrier(&ctx);
        /* 进入临界区后再查一次：等待期间可能已被恢复守护写了决议 */
        existing = dtx_lookup_decision(dtxid);
        if (existing == 0)
        {
            bool committed = dtx_has_commit_decision(dtxid);
            if (committed && verdict == 2)
                verdict = 0;    /* irrevocably committed, timestamp still pending */
            else
            {
                if (committed && p_commit_ts <= 0)
                    elog(ERROR, "a durable COMMIT decision requires its TSO timestamp");
                (void) dtx_write_decision(&ctx, local_oid, dtxid, verdict,
                                          commit_ts, parts_sql);
            }
        }
        else
            verdict = existing;
    }
    PG_FINALLY();
    {
        in_txn_replication = false;
        replicate_release(&ctx);
    }
    PG_END_TRY();

    pfree(parts_sql);
    PG_RETURN_INT32(verdict);
}

/* Irrevocable commit point for the first-shard protocol. Deliberately has no
 * TSO call: commit_ts is allocated only AFTER this request commits successfully.
 */
PG_FUNCTION_INFO_V1(pg_raft_dtx_choose_commit);
Datum
pg_raft_dtx_choose_commit(PG_FUNCTION_ARGS)
{
    int64 coord = PG_GETARG_INT64(0);
    int64 id = PG_GETARG_INT64(1);
    ArrayType *parts = PG_GETARG_ARRAYTYPE_P(2);
    RaftGroupCtx ctx;
    int64 oid = 0;
    char *parts_sql;
    int verdict = 0;
    bool owned;
    StringInfoData q;
    bool isnull;
    int64 plsn;

    if (coord <= 0 || id <= 0 || ARR_NDIM(parts) != 1 ||
        ArrayGetNItems(ARR_NDIM(parts), ARR_DIMS(parts)) <= 0 || ARR_HASNULL(parts))
        elog(ERROR, "COMMIT decision requires a coordinator, transaction and participants");
    if (!dtx_coord_ctx(coord, &ctx, &oid)) PG_RETURN_NULL();
    dtx_lock_transaction(id);
    parts_sql = dtx_participants_sql(parts);
    replicate_claim(&ctx);
    in_txn_replication = true;
    PG_TRY();
    {
        dtx_decision_barrier(&ctx);
        verdict = dtx_lookup_decision(id);
        if (verdict == 0 && !dtx_has_commit_decision(id))
        {
            if (!raft_persist_spi_begin(&owned)) elog(ERROR, "DTX requires SPI");
            initStringInfo(&q);
            appendStringInfo(&q,
                "SELECT partdist.partwal_append_dtx_record(%u::oid,6,%lld,%lld,0,1,%s)",
                (unsigned) oid, (long long) id, (long long) coord, parts_sql);
            if (SPI_execute(q.data, false, 1) != SPI_OK_SELECT || SPI_processed != 1)
                elog(ERROR, "could not append COMMIT decision");
            plsn = DatumGetInt64(SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull));
            if (isnull || plsn <= 0) elog(ERROR, "invalid COMMIT decision position");
            pfree(q.data);
            raft_persist_spi_end(owned);
            replicate_group_upto(&ctx, plsn, (Oid) oid);
            if (!raft_persist_spi_begin(&owned)) elog(ERROR, "DTX requires SPI");
            data_apply_dtx_one(&ctx, oid, plsn, 6);
            raft_persist_spi_end(owned);
        }
        if (verdict == 0) verdict = 1;
    }
    PG_FINALLY();
    {
        in_txn_replication = false;
        replicate_release(&ctx);
    }
    PG_END_TRY();
    pfree(parts_sql);
    PG_RETURN_INT32(verdict);
}

PG_FUNCTION_INFO_V1(pg_raft_dtx_refresh);
Datum
pg_raft_dtx_refresh(PG_FUNCTION_ARGS)
{
    RaftGroupCtx ctx;
    int64 oid;
    if (!dtx_coord_ctx(PG_GETARG_INT64(0), &ctx, &oid)) PG_RETURN_BOOL(false);
    replicate_claim(&ctx);
    in_txn_replication = true;
    PG_TRY();
    {
        dtx_decision_barrier(&ctx);
    }
    PG_FINALLY();
    {
        in_txn_replication = false;
        replicate_release(&ctx);
    }
    PG_END_TRY();
    PG_RETURN_BOOL(true);
}

/*
 * partdist.dtx_status(coord_gsid, dtxid) → int
 *
 * 参与者恢复时查询决议。**推定中止**（§2.2）：查无决议时**先写一条
 * ABORT DECISION 并达多数派**，再返回 2。
 *
 * 这一步不能省 —— 否则"问的时候没有、答完之后原提交路径又把 COMMIT 写进去"
 * 会让同一事务出现两个互相矛盾的结论。先写后答之后，决议槽已被 ABORT 占住，
 * 后到的 COMMIT 会被 dtx_decide 的一次性检查挡下。
 *
 * 本节点不是协调组 leader 时返回 NULL。
 */
/*
 * pg_raft_group_drain_apply(group_id) → int
 *
 * R-P4-12（2026-08-15 解冻批次 #4）：把**本节点自己**这一组的 apply 积压
 * 排空，返回排空后的 last_applied。
 *
 * 为什么需要：杀掉协调组 leader 后，新当选的 leader 可能正是**尚未 apply
 * 该决议**的成员（决议在多数派上、选举合法）。此时它的本地
 * partdist.dtx_decision 里没有那一行，dtx_peek 的 leader 门控又只认本地表
 * ⇒ 谁都问不到判决，in-doubt 收敛被拖到"选举 + 追平"之外（实测 90s 未收敛）。
 *
 * pg_raft_catchup() 治不了这个：它是 leader→follower 的**补发**通道，推的是
 * 别人，推不动 leader 自己。这里直接调 group_apply_pending —— 它本就是
 * "把已提交但未 apply 的条目按序 apply 掉"，对 leader 同样适用，且幂等。
 *
 * 由 dtx_peek 在读表**之前**调用：应答前先把自己追平，答案才是权威的。
 */
/*
 * pg_raft_group_peer_decision(group_id, dtxid) → int（verdict，0=未知）
 *
 * R-P4-13 绕行（2026-08-15）：本地决议行缺失时，向**组内其他成员**只读拉取
 * 该决议的 verdict/commit_ts。
 *
 * 背景：决议条目在多数派上、日志游标也全 applied，但个别成员的本地
 * partdist.dtx_decision 仍可能缺行（R-P4-13，apply 侧未走 DTX 登记分支，
 * 根因待查）。此时若它恰好当选 leader，dtx_peek 的 leader 门控只认本地表
 * ⇒ 无人可答。既然决议本身在多数派上是**确定的事实**，就直接去问成员 ——
 * 这不改变正确性边界（只读、不写推定中止、不改变"决议一次性"语义），
 * 只是把"本地有没有那一行"从可用性的单点依赖上摘掉。
 *
 * 只读远端 partdist.dtx_decision（不调 dtx_peek，避免递归与 leader 门控）。
 * 任一成员答出 1/2 即返回；全部不可达或都没有该行则返回 0。
 */
PG_FUNCTION_INFO_V1(pg_raft_group_peer_decision);

Datum
pg_raft_group_peer_decision(PG_FUNCTION_ARGS)
{
    int64        group_id = PG_GETARG_INT64(0);
    int64        dtxid = PG_GETARG_INT64(1);
    RaftGroupCtx ctx;
    int          verdict = 0;
    int64        cts = 0;
    int          i;

    if (!pg_raft_raft_enabled || RaftGroups == NULL || dtxid == 0)
        PG_RETURN_INT32(0);

    parse_peers();
    if (!raft_group_ctx(group_id, &ctx))
        PG_RETURN_INT32(0);
    if (!group_resolve_membership(&ctx))
        PG_RETURN_INT32(0);

    for (i = 0; i < n_peers && verdict == 0; i++)
    {
        char        conninfo[256];
        char        qry[192];
        PGconn     *conn;
        PGresult   *res;

        if (!peer_in_group(&ctx, i))
            continue;
        if (peers[i].node_id == pg_raft_node_id)
            continue;           /* 本地已经查过了，调用方才来问的 */

        pg_raft_format_conninfo(peers[i].host, peers[i].port,
                                conninfo, sizeof(conninfo));
        conn = PQconnectdb(conninfo);
        if (PQstatus(conn) != CONNECTION_OK)
        {
            PQfinish(conn);
            continue;           /* 不可达就问下一个 */
        }
        snprintf(qry, sizeof(qry),
                 "SELECT verdict, commit_ts FROM partdist.dtx_decision "
                 " WHERE dtxid = %lld", (long long) dtxid);
        res = PQexec(conn, qry);
        if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1 &&
            !PQgetisnull(res, 0, 0))
        {
            verdict = atoi(PQgetvalue(res, 0, 0));
            if (!PQgetisnull(res, 0, 1))
                cts = strtoll(PQgetvalue(res, 0, 1), NULL, 10);
        }
        PQclear(res);
        PQfinish(conn);
    }

    if (verdict != 1 && verdict != 2)
        PG_RETURN_INT32(0);

    /*
     * 顺带把学到的决议补进本地表（幂等、ON CONFLICT DO NOTHING）——
     * 下次就不必再远程问一趟。失败不影响返回值。
     */
    {
        StringInfoData sql;
        bool           spi_owned;

        if (raft_persist_spi_begin(&spi_owned))
        {
            initStringInfo(&sql);
            appendStringInfo(&sql,
                             "INSERT INTO partdist.dtx_decision"
                             "(dtxid, coord_gsid, verdict, commit_ts, participants, decided_plsn) "
                             "VALUES (%lld, %lld, %d, %lld, '{}'::bigint[], 0) "
                             "ON CONFLICT (dtxid) DO NOTHING",
                             (long long) dtxid, (long long) group_id,
                             verdict, (long long) cts);
            (void) SPI_execute(sql.data, false, 0);
            pfree(sql.data);
            raft_persist_spi_end(spi_owned);
        }
    }

    PG_RETURN_INT32(verdict);
}

PG_FUNCTION_INFO_V1(pg_raft_group_drain_apply);

Datum
pg_raft_group_drain_apply(PG_FUNCTION_ARGS)
{
    int64        group_id = PG_GETARG_INT64(0);
    RaftGroupCtx ctx;
    int64        applied = -1;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        PG_RETURN_INT64(-1);

    parse_peers();
    restore_groups_if_needed();
    if (!raft_group_ctx(group_id, &ctx))
        PG_RETURN_INT64(-1);        /* 本节点没有该组：无从追平，静默 */

    restore_hard_state_if_needed(&ctx);
    if (!restore_persistent_log_if_needed(&ctx) || !raft_hardstate_healthy(&ctx))
        PG_RETURN_INT64(-1);

    /*
     * 排空自身积压。group_apply_pending 内部自带认领与错误处置（#39），
     * 这里不额外包 PG_TRY —— 让它的既有语义原样生效。
     */
    group_apply_pending(&ctx);

    SpinLockAcquire(&ctx.log->mutex);
    applied = ctx.log->last_applied;
    SpinLockRelease(&ctx.log->mutex);

    PG_RETURN_INT64(applied);
}

PG_FUNCTION_INFO_V1(pg_raft_dtx_status);

Datum
pg_raft_dtx_status(PG_FUNCTION_ARGS)
{
    int64        coord_gsid = PG_GETARG_INT64(0);
    int64        dtxid = PG_GETARG_INT64(1);
    RaftGroupCtx ctx;
    int64        local_oid = 0;
    int32        existing;
    char        *parts_sql;

    if (!dtx_coord_ctx(coord_gsid, &ctx, &local_oid))
        PG_RETURN_NULL();

    dtx_lock_transaction(dtxid);

    parts_sql = dtx_participants_sql(NULL);
    replicate_claim(&ctx);
    in_txn_replication = true;
    PG_TRY();
    {
        dtx_decision_barrier(&ctx);
        existing = dtx_lookup_decision(dtxid);
        if (existing == 0 && !dtx_has_commit_decision(dtxid))
        {
            (void) dtx_write_decision(&ctx, local_oid, dtxid, 2 /* ABORT */,
                                      0, parts_sql);
            existing = 2;
        }
    }
    PG_FINALLY();
    {
        in_txn_replication = false;
        replicate_release(&ctx);
    }
    PG_END_TRY();

    pfree(parts_sql);
    PG_RETURN_INT32(existing);
}

/* ================================================================== */
/* DTX-2PC 恢复守护（参与者侧，DTX_2PC_DESIGN.md §7）                  */
/* ================================================================== */

/*
 * gid 编码：shardpg_dtx_<dtxid>_<coord_gsid>（§5.4）
 *
 * 为什么把 dtx 信息编进 gid：参与者**崩溃重启后**唯一还在的线索就是
 * pg_prepared_xacts —— 它是 PG 原生持久化的。任何放在本地表里的映射都可能
 * 与 prepared 事务不同步，而 gid 与 prepared 事务同生共死。
 */
static bool
dtx_parse_gid(const char *gid, int64 *dtxid, int64 *coord_gsid)
{
    long long d = 0, c = 0;
    unsigned long long branch = 0;

    if (gid == NULL)
        return false;
    if (sscanf(gid, "shardpg_fc_%lld_%lld_%llu", &d, &c, &branch) == 3 && d > 0 && c > 0)
    {
        *dtxid = d;
        *coord_gsid = c;
        return true;
    }
    if (sscanf(gid, "shardpg_dtx_%lld_%lld", &d, &c) != 2)
        return false;
    if (d <= 0 || c <= 0)
        return false;
    *dtxid = (int64) d;
    *coord_gsid = (int64) c;
    return true;
}

/*
 * 向协调组现任 leader 问决议。
 *
 * 寻址走 partdist.partition_map[coord_gsid].primary_node —— 切主重构（§13）
 * 保证它随数据组自治选举实时更新，因此**协调者宕机后寻址自动指向新 leader**，
 * 这正是决议放数据组、而不是放某个固定 worker 的收益。
 *
 * 返回 1=COMMIT / 2=ABORT / 0=问不到（对端不是 leader、连不上、元数据没追平），
 * 0 时调用方保持 prepared 不动，下轮再问 —— 绝不擅自决定。
 */
static int
dtx_ask_coordinator(int64 coord_gsid, int64 dtxid)
{
    StringInfoData sql;
    bool      spi_owned;
    bool      isnull;
    int       coord_node = 0;
    int       slot = -1;
    int       i;
    int       verdict = 0;
    char      conninfo[256];
    char      qry[192];
    PGconn   *conn;
    PGresult *res;

    /* 1) 查协调组的现任 primary 节点 */
    if (!raft_persist_spi_begin(&spi_owned))
        return 0;
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT primary_node FROM partdist.partition_map "
                     " WHERE partition_id = %llu::oid",
                     (unsigned long long) coord_gsid);
    if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
    {
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                                1, &isnull);
        if (!isnull)
            coord_node = DatumGetInt32(d);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    if (coord_node <= 0)
        return 0;               /* 元数据还没追平：下轮再问 */

    /* Even self-queries use an autonomous connection: a newly chosen ABORT
     * must commit its SQL index before COMMIT/ROLLBACK PREPARED consults it. */
    for (i = 0; i < n_peers; i++)
        if (peers[i].node_id == coord_node)
        {
            slot = i;
            break;
        }
    if (slot < 0)
        return 0;

    pg_raft_format_conninfo(peers[slot].host, peers[slot].port,
                            conninfo, sizeof(conninfo));
    conn = PQconnectdb(conninfo);
    if (PQstatus(conn) != CONNECTION_OK)
    {
        PQfinish(conn);
        return 0;               /* 协调者不可达：保持 prepared，下轮再问 */
    }
    snprintf(qry, sizeof(qry), "SELECT partdist.dtx_status(%lld, %lld)",
             (long long) coord_gsid, (long long) dtxid);
    res = PQexec(conn, qry);
    if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1 &&
        !PQgetisnull(res, 0, 0))
        verdict = atoi(PQgetvalue(res, 0, 0));
    PQclear(res);
    PQfinish(conn);
    return verdict;
}

/*
 * 未走本项目 2PC 的 prepared 事务（快路径 / 写集 ≤ 1 组 / 无纳管分片）按
 * **Citus 原生规则**闭合：提交点是 master 的本地提交，凭据是
 * pg_dist_transaction 里有没有该 gid 的**已提交**行。
 *
 * 为什么必须由我们来做：§9.4 关掉了 Citus 自己的 2PC 恢复（它会把我们决议为
 * ABORT 的事务无条件 COMMIT，造成分叉），关掉之后这一类事务就没人收尾了。
 * 两条规则各管各的：coord_gsid 有值 ⇒ 协调组权威；为空 ⇒ Citus 规则。
 *
 * 推定中止的时间窗与 Citus 自己的恢复同源：master 还在跑这笔事务时行尚未提交，
 * 但那时 prepared 事务的年龄也还没到超时。超时设保守即可，不影响正确性边界。
 *
 * 返回 1=COMMIT / 2=ABORT / 0=问不到（master 不可达，保持 prepared）。
 */
static int
dtx_ask_citus_coordinator(const char *gid)
{
    int       slot = -1;
    int       i;
    int       verdict = 0;
    char      conninfo[256];
    PGconn   *conn;
    PGresult *res;
    char     *quoted;
    StringInfoData qry;

    if (pg_raft_coordinator_node_id <= 0)
        return 0;

    for (i = 0; i < n_peers; i++)
        if (peers[i].node_id == pg_raft_coordinator_node_id)
        {
            slot = i;
            break;
        }
    if (slot < 0)
        return 0;

    pg_raft_format_conninfo(peers[slot].host, peers[slot].port,
                            conninfo, sizeof(conninfo));
    conn = PQconnectdb(conninfo);
    if (PQstatus(conn) != CONNECTION_OK)
    {
        PQfinish(conn);
        return 0;
    }

    /*
     * ★ initiator 存活栅栏（2026-08-04 审查补上）。
     *
     * pg_dist_transaction 的行在 master **本地提交之前不可见**。若 master 只是
     * 慢（发起 backend 还活着、尚未走到本地提交），凭"行不可见"就推定中止，
     * 会把一笔 master 随后会成功提交的事务在参与者上回滚 —— 分叉提交。
     * Citus 自己的恢复靠共享内存里的活跃分布式事务号拦这个窗口；我们按 §9.4
     * 把它关掉了，就必须自己补等价物：gid 里恰好编着发起 backend 的 pid
     * （citus_<group>_<pid>_<txn>_<conn>），它还在 master 的 pg_stat_activity
     * 里就先不动，下轮再看。pid 复用只会造成多等一轮，是保守方向。
     *
     * ★ 顺序敏感：必须**先**查 pid、**后**查行。pid 已消失意味着
     * "若它曾提交，提交必先于退出"，随后的行查询必然看得见该提交；
     * 反过来先查行再查 pid，就存在"查行时未提交、查 pid 前刚提交并退出"
     * 的窗口 —— 行不可见 + pid 不在 ⇒ 误判 ABORT，丢一笔已提交事务。
     */
    {
        long long g_group = 0, g_pid = 0, g_txn = 0, g_conn = 0;

        if (sscanf(gid, "citus_%lld_%lld_%lld_%lld",
                   &g_group, &g_pid, &g_txn, &g_conn) == 4 && g_pid > 0)
        {
            char alive_qry[128];
            bool alive = false;

            snprintf(alive_qry, sizeof(alive_qry),
                     "SELECT count(*) FROM pg_stat_activity WHERE pid = %lld",
                     g_pid);
            res = PQexec(conn, alive_qry);
            if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1 &&
                !PQgetisnull(res, 0, 0))
                alive = (atoi(PQgetvalue(res, 0, 0)) > 0);
            else
                alive = true;   /* 查不动就当活着：保守方向，下轮再来 */
            PQclear(res);

            if (alive)
            {
                PQfinish(conn);
                return 0;
            }
        }
    }

    quoted = PQescapeLiteral(conn, gid, strlen(gid));
    if (quoted == NULL)
    {
        PQfinish(conn);
        return 0;
    }
    initStringInfo(&qry);
    appendStringInfo(&qry,
                     "SELECT count(*) FROM pg_catalog.pg_dist_transaction WHERE gid = %s",
                     quoted);
    PQfreemem(quoted);

    res = PQexec(conn, qry.data);
    if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1 &&
        !PQgetisnull(res, 0, 0))
        verdict = (atoi(PQgetvalue(res, 0, 0)) > 0) ? 1 : 2;
    PQclear(res);
    pfree(qry.data);
    PQfinish(conn);
    return verdict;
}

/*
 * 按 gid 取本节点的参与登记：coord_gsid（0 = master 未下发过）与本节点在这笔
 * 事务里写过的分区组。返回 false 表示查无此登记（legacy gid / 该表不存在）。
 *
 * ★ coord_gsid 为 NULL 的语义是推定中止的支点：master 严格"先下发协调组、
 * 后做决议"，所以查到 NULL 就意味着**决议必然还没做过**。
 */
static bool
dtx_lookup_participant(const char *gid, int64 *dtxid, int64 *coord_gsid,
                       int64 *gsids, int max_gsids, int *ngsids)
{
    StringInfoData sql;
    bool           found = false;
    char          *quoted;

    *dtxid = 0;
    *coord_gsid = 0;
    *ngsids = 0;

    quoted = quote_literal_cstr(gid);
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT dtxid, coalesce(coord_gsid, 0), gsids "
                     "  FROM partdist.dtx_participant WHERE gid = %s", quoted);
    pfree(quoted);

    if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
    {
        bool   isnull;
        Datum  d;

        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &isnull);
        if (!isnull)
        {
            *dtxid = DatumGetInt64(d);
            found = true;
        }
        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &isnull);
        if (!isnull)
            *coord_gsid = DatumGetInt64(d);

        d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 3, &isnull);
        if (!isnull)
        {
            ArrayType *arr = DatumGetArrayTypeP(d);
            Datum     *elems;
            bool      *nulls;
            int        n = 0;
            int        i;

            deconstruct_array(arr, INT8OID, 8, true, 'd', &elems, &nulls, &n);
            for (i = 0; i < n && *ngsids < max_gsids; i++)
                if (!nulls[i])
                    gsids[(*ngsids)++] = DatumGetInt64(elems[i]);
        }
    }
    pfree(sql.data);
    return found;
}

/*
 * partdist.dtx_recover_prepared(timeout_ms) → int
 *
 * 参与者侧的恢复守护（§7）：扫描本节点上**超时未闭合**的 prepared 事务，
 * 向协调组问决议并据此 COMMIT/ROLLBACK PREPARED，同时在该分区的 parwal 流里
 * 补写 DTX_COMMIT / DTX_ABORT 标记。返回本轮处理掉的事务数。
 *
 * 超时只影响"多久开始问"，不影响正确性：与正常路径（master 驱动的阶段 3）
 * 并发执行也安全——COMMIT PREPARED 对同一 gid 只会成功一次，标记记录按
 * dtxid 幂等。设保守一点是为了别和正常路径抢答。
 *
 * 问不到决议（协调者不可达/正在选举/元数据没追平）时**保持 prepared 不动**，
 * 绝不擅自决定——推定中止的权力只在协调组手里（由它先写 ABORT 决议达多数派）。
 */
PG_FUNCTION_INFO_V1(pg_raft_dtx_recover_prepared);

Datum
pg_raft_dtx_recover_prepared(PG_FUNCTION_ARGS)
{
    int32          timeout_ms = PG_ARGISNULL(0) ? 30000 : PG_GETARG_INT32(0);
    StringInfoData sql;
    bool           spi_owned;
    int            handled = 0;
    int            ntodo = 0;
    int            i;
    char         **gids = NULL;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        PG_RETURN_INT32(0);
    parse_peers();

    /* 1) 取出待处理的 gid 列表（先取完再逐个处理：处理会改 pg_prepared_xacts） */
    if (!raft_persist_spi_begin(&spi_owned))
        PG_RETURN_INT32(0);
    initStringInfo(&sql);
    /*
     * 用 strpos 而不是 LIKE：gid 前缀里含 '_'（LIKE 的单字符通配符），
     * 而 '%' 又要在 appendStringInfo 里转义，两层转义极易写错 ——
     * 初版写成 LIKE 'shardpg_dtx=%%' ESCAPE '='，转义后是字面量 "shardpg_dtx%"，
     * **永远匹配不到任何 gid**，恢复守护静默空转。
     */
    appendStringInfo(&sql,
                     "SELECT gid FROM pg_prepared_xacts "
                     " WHERE (strpos(gid, 'shardpg_dtx_') = 1 OR strpos(gid, 'citus_') = 1 "
                     "        OR strpos(gid, 'shardpg_fc_') = 1) "
                     "   AND prepared < now() - interval '%d milliseconds' "
                     " ORDER BY prepared LIMIT 64",
                     timeout_ms);
    if (SPI_execute(sql.data, true, 0) == SPI_OK_SELECT && SPI_processed > 0)
    {
        MemoryContext old = MemoryContextSwitchTo(CurTransactionContext);

        ntodo = (int) SPI_processed;
        gids = (char **) palloc(sizeof(char *) * ntodo);
        for (i = 0; i < ntodo; i++)
            gids[i] = SPI_getvalue(SPI_tuptable->vals[i],
                                   SPI_tuptable->tupdesc, 1);
        MemoryContextSwitchTo(old);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    /* 2) 逐个问决议并闭合 */
    for (i = 0; i < ntodo; i++)
    {
        int64 dtxid = 0;
        int64 coord_gsid = 0;
        int64 mygsids[64];
        int   nmygsids = 0;
        int   verdict;
        int   k;

        /*
         * 决议的寻址依据，按优先级：
         *   a) partdist.dtx_participant（正常路径，Citus gid 走这里）——
         *      coord_gsid 有值 ⇒ 协调组权威；为 NULL ⇒ 决议必然未做过，
         *      按 Citus 原生规则闭合（快路径 / 无纳管分片的事务）；
         *   b) gid 自带的 shardpg_dtx_<dtxid>_<coord>（机制测试用的自造 gid）。
         */
        if (!raft_persist_spi_begin(&spi_owned))
            break;
        (void) dtx_lookup_participant(gids[i], &dtxid, &coord_gsid,
                                      mygsids, lengthof(mygsids), &nmygsids);
        raft_persist_spi_end(spi_owned);

        /*
         * ★ 协调组的来源有两个，**gid 里编的那个优先**（§5.4）：
         * 登记行里 coord_gsid 为 NULL 只说明"master 没下发过"，
         * 而 shardpg_dtx_<dtxid>_<coord> 这种 gid 本身就带着协调组。
         * 初版写成"登记行查到了就不再看 gid"，于是自造 gid 的事务被当成
         * 未走 2PC、按 Citus 规则去问 pg_dist_transaction（那里当然没有），
         * 结果**该提交的事务被推定中止回滚**（raft_21 A 段抓到）。
         * 真正的 Citus gid 解析不出协调组，coord_gsid 仍为 0，照旧走 Citus 规则。
         */
        if (coord_gsid <= 0)
        {
            int64 g_dtxid = 0;
            int64 g_coord = 0;

            if (dtx_parse_gid(gids[i], &g_dtxid, &g_coord))
            {
                if (dtxid == 0)
                    dtxid = g_dtxid;
                coord_gsid = g_coord;
            }
        }
        /*
         * ★ 登记缺失的 citus gid 也必须能闭合（2026-08-04 审查补上）。
         * 走到这里的 gid 只可能是 citus_% / shardpg_dtx_%（扫描已过滤）。
         * citus gid 查无登记的来源：该 prepared 事务产生时接线是关的
         * （dtx_2pc_enabled=off），或历史版本的异步登记随崩溃丢失。
         * 原实现在这里直接 continue —— 这类事务从此**没有任何人**收尾
         * （Citus 自己的恢复已被 §9.4 关掉），prepared 事务连同行锁永久滞留。
         * 处置：从 citus gid 解析出 dtxid（只为日志可读；verdict 本身按 gid
         * 查 pg_dist_transaction，不需要 dtxid），按 Citus 规则闭合；
         * 无登记 ⇒ 无 gsids ⇒ 不补标记。
         */
        if (dtxid == 0 && !dtx_dtxid_from_gid(gids[i], &dtxid))
            continue;           /* 不认识的 gid：完全不碰 */

        if (coord_gsid > 0)
            verdict = dtx_ask_coordinator(coord_gsid, dtxid);
        else
            verdict = dtx_ask_citus_coordinator(gids[i]);

        if (verdict != 1 && verdict != 2)
            continue;           /* 问不到：保持 prepared，下轮再来 */

        if (!raft_persist_spi_begin(&spi_owned))
            break;

        /*
         * 标记要补在**本节点自己写过的**分区组上，不是协调组上 ——
         * 一个参与者通常并不承载协调组的分片。没有登记（legacy gid）时退回
         * 协调组，保持旧行为。
         */
        if (nmygsids == 0 && coord_gsid > 0)
            mygsids[nmygsids++] = coord_gsid;

        /*
         * ★ COMMIT/ROLLBACK PREPARED **不能经 SPI 执行**：它们不允许出现在
         * 事务块里，而 SQL 函数体永远在调用方的事务里 —— SPI 跑必然报
         * "COMMIT PREPARED cannot run inside a transaction block"。
         * 只能像 TopologyMonitor 的 self-probe 那样，经 libpq 连回本节点，
         * 让它作为**顶层语句**执行。
         *
         * 先闭合事务、再补标记记录。顺序无关正确性（决议已在协调组持久化，
         * 是终局的），但闭合优先能尽快释放 prepared 事务持有的锁。
         */

        /*
         * ★ R-P4-9（2026-08-14 解冻批次 #3）：**闭合之前**先把判决落进
         * 本节点的 TX2 分片 clog。
         *
         * 缺此一步的实测形态：参与者崩溃且本组已切主时，守护问到决议并
         * COMMIT PREPARED 闭合成功，但下面补标记的本地写被写栅栏拒
         * （非 leader 不得本地写）——判决没进分片 clog，而原生 prepared
         * 已消失、2PC 段随之作废、未决登记失去载体，那些行**永久不可见**。
         *
         * 顺序必须是"先落账后闭合"：落账失败可整轮重来（登记还在），
         * 闭合后失败则无从补救。落账本身幂等（与广播/清扫同一函数）。
         * 未装 pg_partdist / 遗留模式（登记恒空）时该调用返回 0，行为不变。
         */
        {
            static int (**apply_rv)(int64, int, int64) = NULL;

            if (apply_rv == NULL)
                apply_rv = (int (**)(int64, int, int64))
                    find_rendezvous_variable("partdist_dtx_apply_decision_fn");
            if (*apply_rv != NULL && dtxid != 0)
            {
                int   n_applied = 0;
                int64 dcts = 0;
                bool  ts_isnull = true;

                /*
                 * commit_ts 从**本地** dtx_decision 取：决议条目经组日志
                 * 复制、各成员 apply 时各自登记，所以本节点若参与过这笔
                 * 事务、其协调组决议必已 apply 到本地（§6.2）。取不到就
                 * 传 0——落账侧对 ABORT 本就忽略 ts，对 COMMIT 传 0 会被
                 * 视为遗留语义（对一切快照可见），因此**取不到时不落账**，
                 * 留给拉取通道带着正确 ts 收敛。
                 */
                initStringInfo(&sql);
                appendStringInfo(&sql,
                                 "SELECT commit_ts FROM partdist.dtx_decision "
                                 " WHERE dtxid = %lld", (long long) dtxid);
                if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT &&
                    SPI_processed > 0)
                {
                    Datum d = SPI_getbinval(SPI_tuptable->vals[0],
                                            SPI_tuptable->tupdesc, 1,
                                            &ts_isnull);

                    if (!ts_isnull)
                        dcts = DatumGetInt64(d);
                }
                pfree(sql.data);

                /*
                 * 本地取不到 ⇒ 向协调组 leader 补取一次（决议本就是问来的，
                 * dtx_peek 是 T4.5 的只读窥视口，绝不写推定中止）。
                 * 实测必要性：参与者崩溃重启后本地 dtx_decision 尚未 apply
                 * 回来（决议写在切主后的新 leader 上），只查本地必然落空，
                 * 判决就永远落不进分片 clog（R-P4-9 首版即栽在这里）。
                 */
                if (verdict == 1 && dcts <= 0 && coord_gsid > 0)
                {
                    int   cnode = 0;
                    int   cslot = -1;
                    int   ci;

                    initStringInfo(&sql);
                    appendStringInfo(&sql,
                                     "SELECT primary_node FROM partdist.partition_map "
                                     " WHERE partition_id = %llu::oid",
                                     (unsigned long long) coord_gsid);
                    if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT &&
                        SPI_processed > 0)
                    {
                        Datum d = SPI_getbinval(SPI_tuptable->vals[0],
                                                SPI_tuptable->tupdesc, 1,
                                                &ts_isnull);

                        if (!ts_isnull)
                            cnode = DatumGetInt32(d);
                    }
                    pfree(sql.data);

                    for (ci = 0; ci < n_peers && cnode > 0; ci++)
                        if (peers[ci].node_id == cnode)
                        {
                            cslot = ci;
                            break;
                        }
                    if (cslot >= 0 || cnode == pg_raft_node_id)
                    {
                        char      pconn[256];
                        char      pqry[192];
                        PGconn   *pc;
                        PGresult *pres;

                        if (cnode == pg_raft_node_id)
                            pg_raft_format_conninfo("127.0.0.1", PostPortNumber,
                                                    pconn, sizeof(pconn));
                        else
                            pg_raft_format_conninfo(peers[cslot].host,
                                                    peers[cslot].port,
                                                    pconn, sizeof(pconn));
                        pc = PQconnectdb(pconn);
                        if (PQstatus(pc) == CONNECTION_OK)
                        {
                            snprintf(pqry, sizeof(pqry),
                                     "SELECT commit_ts FROM partdist.dtx_peek(%lld, %lld) WHERE verdict IN (1, 2)",
                                     (long long) coord_gsid, (long long) dtxid);
                            pres = PQexec(pc, pqry);
                            if (PQresultStatus(pres) == PGRES_TUPLES_OK &&
                                PQntuples(pres) == 1 && !PQgetisnull(pres, 0, 0))
                                dcts = strtoll(PQgetvalue(pres, 0, 0), NULL, 10);
                            PQclear(pres);
                        }
                        PQfinish(pc);
                    }
                }

                /*
                 * ★ 落账拿不到 commit_ts（协调组正在切主、dtx_peek 的 leader
                 * 门控合法拒答等）⇒ **本轮不闭合**，留着 prepared 与登记，
                 * 守护下一轮重来。闭合是不可逆的（原生 prepared 一消失，
                 * 2PC 段作废、登记失去载体），而多等一轮只是延迟——两害相权，
                 * 宁可慢，不可丢。ABORT 不需要 ts，照常闭合。
                 */
                if (verdict == 1 && dcts <= 0)
                {
                    elog(LOG,
                         "pg_raft: dtx 恢复：dtxid=%lld 取不到 commit_ts，"
                         "本轮不闭合（保留 prepared 与登记，下轮重试）",
                         (long long) dtxid);
                    raft_persist_spi_end(spi_owned);
                    continue;
                }

                if (verdict == 2 || dcts > 0)
                {
                    PG_TRY();
                    {
                        n_applied = (*apply_rv)(dtxid, (int) verdict, dcts);
                    }
                    PG_CATCH();
                    {
                        FlushErrorState();  /* 落账失败不阻断闭合：下轮重来 */
                        n_applied = -1;
                    }
                    PG_END_TRY();
                    if (n_applied > 0)
                        elog(LOG,
                             "pg_raft: dtx 恢复：dtxid=%lld 判决先落 TX2 分片 clog"
                             "（%d 笔，cts=%lld）",
                             (long long) dtxid, n_applied, (long long) dcts);
                }
            }
        }

        {
            char      selfconn[256];
            char      cmd[256];
            PGconn   *sc;
            PGresult *sres;

            pg_raft_format_conninfo("127.0.0.1", PostPortNumber,
                                    selfconn, sizeof(selfconn));
            sc = PQconnectdb(selfconn);
            if (PQstatus(sc) != CONNECTION_OK)
            {
                elog(WARNING, "pg_raft: dtx 恢复：连回本节点失败: %s",
                     PQerrorMessage(sc));
                PQfinish(sc);
                raft_persist_spi_end(spi_owned);
                continue;
            }
            snprintf(cmd, sizeof(cmd), "%s PREPARED '%s'",
                     (verdict == 1) ? "COMMIT" : "ROLLBACK", gids[i]);
            sres = PQexec(sc, cmd);
            if (PQresultStatus(sres) == PGRES_COMMAND_OK)
                handled++;
            else
                elog(WARNING, "pg_raft: dtx 恢复：%s 失败: %s",
                     cmd, PQerrorMessage(sc));
            PQclear(sres);
            PQfinish(sc);
        }

        for (k = 0; k < nmygsids; k++)
        {
            int64 local_oid = 0;
            bool  isnull;

            initStringInfo(&sql);
            appendStringInfo(&sql,
                             "SELECT partdist.local_partition_for_shard(%lld)",
                             (long long) mygsids[k]);
            if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
            {
                Datum d = SPI_getbinval(SPI_tuptable->vals[0],
                                        SPI_tuptable->tupdesc, 1, &isnull);

                if (!isnull)
                    local_oid = DatumGetInt64(d);
            }
            pfree(sql.data);

            if (local_oid <= 0)
                continue;       /* 本节点不承载这个分片：没有 parwal 流可补 */

            initStringInfo(&sql);
            appendStringInfo(&sql,
                             "SELECT partdist.partwal_append_dtx_record("
                             "%u::oid, %d, %lld::bigint, %lld::bigint)",
                             (unsigned) local_oid,
                             (verdict == 1) ? 3 : 4,   /* DTX_COMMIT / DTX_ABORT */
                             (long long) dtxid, (long long) coord_gsid);
            (void) SPI_execute(sql.data, false, 1);
            pfree(sql.data);
        }
        raft_persist_spi_end(spi_owned);

        elog(LOG, "pg_raft: dtx 恢复：gid=%s 决议=%s，已闭合",
             gids[i], (verdict == 1) ? "COMMIT" : "ABORT");
    }

    /*
     * 回执清扫（§9.7 acked）：本节点已闭合（prepared 已不在）但登记还在的行，
     * 向协调组 leader 回执本节点写过的组；被接受后删除登记行。协调组 leader
     * 收齐全部参与组的回执后写 FORGET 记录（dtx_ack 内触发），决议行随 apply
     * 在**全体成员**上删除 —— 决议的 GC 由此闭环。coord 为 NULL 的行（快路径/
     * 机制测试）没有决议、无回执可言，留给 dtx_gc_participant 按龄清理。
     */
    dtx_ack_sweep();

    /*
     * FORGET 重试清扫：acked 已收齐但 FORGET 尚未写成（当时失多数派等）的
     * 决议行，由现任协调组 leader 补写。acked 是 leader 本地的 GC 提示，
     * 选举转移会丢——那些行保守地留在表里（正确性不受影响），见 §9.7。
     */
    dtx_forget_sweep();

    /*
     * 顺手做参与登记的 GC（§9.7）：dtx_gc_participant 此前没有任何自动调用方
     * ——prepare 失败留下的孤儿行、已闭合事务的行会无限累积（2026-08-04 审查
     * 发现，与"恢复守护无人调用"同一类缺口）。它只删"已无对应 prepared 事务
     * 且超龄（默认 1h）"的行，有 prepared 在就绝不删（那是恢复寻址的唯一线索），
     * 安全幂等；失败就等下轮。
     */
    if (raft_persist_spi_begin(&spi_owned))
    {
        (void) SPI_execute("SELECT partdist.dtx_gc_participant()", false, 1);
        raft_persist_spi_end(spi_owned);
    }

    /*
     * pg_dist_transaction 的 GC（§9.4 残留边界 → §9.7）：只在 Citus 协调节点、
     * 每 6 轮（约 1 分钟）一次。Citus 的恢复本来兼任这张表的 GC，被 §9.4 关掉
     * 后行只增不减；而它是 citus 规则的真相源，删错一行 = 把仍在等收尾的事务
     * 错判成 ABORT，所以删除条件是"发起 backend 已死 && 所有节点都已无该 gid
     * 的 prepared 事务"，任一节点不可达即整轮放弃。
     */
    if (pg_raft_coordinator_node_id > 0 &&
        pg_raft_node_id == pg_raft_coordinator_node_id)
    {
        static int gc_tick = 0;

        if (++gc_tick >= 6)
        {
            gc_tick = 0;
            (void) dtx_gc_dist_transaction();
        }
    }

    PG_RETURN_INT32(handled);
}

/* ================================================================== */
/* DTX-2PC 决议 GC：回执（acked）与 FORGET（DTX_2PC_DESIGN.md §9.7）    */
/* ================================================================== */

/*
 * 与 dtx_coord_ctx 同一套前置，但**任何不满足都静默返回 false**，不 ERROR。
 * 清扫路径用：清扫是尽力而为的后台工作，一个组的异常不该杀掉整轮守护。
 */
static bool
dtx_coord_ctx_soft(int64 coord_gsid, RaftGroupCtx *ctx, int64 *local_oid)
{
    int state;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        return false;
    if (!raft_group_ctx(coord_gsid, ctx))
        return false;
    if (!group_resolve_membership(ctx))
        return false;

    restore_hard_state_if_needed(ctx);
    if (!restore_persistent_log_if_needed(ctx) || !raft_hardstate_healthy(ctx))
        return false;

    SpinLockAcquire(&ctx->cons->mutex);
    state = ctx->cons->state;
    SpinLockRelease(&ctx->cons->mutex);
    if (state != RAFT_LEADER)
        return false;

    *local_oid = group_local_partition(ctx);
    return (*local_oid > 0);
}

/*
 * 在协调组日志里追加一条 FORGET 记录并复制到多数派。
 * 调用方必须已确认 leader 身份并持有复制认领位。
 * 决议行的删除**不在这里做**——由每个成员（含 leader 自己）apply 该条目时
 * 执行，删除因此走与写入相同的复制路径，全体成员同步回收。
 */
static void
dtx_forget_append(RaftGroupCtx *ctx, int64 local_oid, int64 dtxid)
{
    StringInfoData sql;
    bool  spi_owned;
    bool  isnull;
    int64 plsn = 0;

    if (!raft_persist_spi_begin(&spi_owned))
        ereport(ERROR, (errmsg("pg_raft: dtx FORGET 需要 SPI")));
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT partdist.partwal_append_dtx_record("
                     "%u::oid, 5, %lld::bigint, %lld::bigint)",
                     (unsigned) local_oid, (long long) dtxid,
                     (long long) ctx->group_id);
    if (SPI_execute(sql.data, false, 1) == SPI_OK_SELECT && SPI_processed > 0)
    {
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                                1, &isnull);

        if (!isnull)
            plsn = DatumGetInt64(d);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    if (plsn <= 0)
        ereport(ERROR,
                (errmsg("pg_raft: 组 %lld 写 FORGET 记录失败（dtxid=%lld）",
                        (long long) ctx->group_id, (long long) dtxid)));

    replicate_group_upto(ctx, plsn, (Oid) local_oid);
}

/*
 * partdist.dtx_ack(coord_gsid, dtxid, gsids[]) → bool
 *
 * 参与者回执（§9.7）：在协调组 leader 上把 gsids 并进该决议的 acked。
 * 非 leader 返回 NULL（调用方按 partition_map 重新寻址）。
 * 行不存在返回 true —— 已被 FORGET（或从未有决议），对回执方都算闭环。
 * acked 收齐（⊇ participants 且非空）即写 FORGET 记录复制到多数派；
 * FORGET 失败则 ERROR，acked 已记下（leader 本地），下轮清扫重试。
 */
PG_FUNCTION_INFO_V1(pg_raft_dtx_ack);

Datum
pg_raft_dtx_ack(PG_FUNCTION_ARGS)
{
    int64        coord_gsid = PG_GETARG_INT64(0);
    int64        dtxid = PG_GETARG_INT64(1);
    ArrayType   *arr = PG_ARGISNULL(2) ? NULL : PG_GETARG_ARRAYTYPE_P(2);
    RaftGroupCtx ctx;
    int64        local_oid = 0;
    char        *gsids_sql;
    StringInfoData sql;
    bool         spi_owned;
    bool         row_exists = false;
    bool         complete = false;

    if (!dtx_coord_ctx(coord_gsid, &ctx, &local_oid))
        PG_RETURN_NULL();

    gsids_sql = dtx_participants_sql(arr);
    dtx_lock_transaction(dtxid);

    if (!raft_persist_spi_begin(&spi_owned))
        ereport(ERROR, (errmsg("pg_raft: dtx_ack 需要 SPI")));
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "UPDATE partdist.dtx_decision SET acked = "
                     " (SELECT coalesce(array_agg(DISTINCT t.x ORDER BY t.x), '{}'::bigint[]) "
                     "    FROM unnest(acked || %s) AS t(x)) "
                     " WHERE dtxid = %lld "
                     " RETURNING acked @> participants AND participants <> '{}'::bigint[]",
                     gsids_sql, (long long) dtxid);
    if (SPI_execute(sql.data, false, 1) == SPI_OK_UPDATE_RETURNING &&
        SPI_processed > 0)
    {
        bool  isnull;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                                1, &isnull);

        row_exists = true;
        if (!isnull)
            complete = DatumGetBool(d);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);
    pfree(gsids_sql);

    if (row_exists && complete)
    {
        replicate_claim(&ctx);
        in_txn_replication = true;
        PG_TRY();
        {
            dtx_forget_append(&ctx, local_oid, dtxid);
        }
        PG_FINALLY();
        {
            in_txn_replication = false;
            replicate_release(&ctx);
        }
        PG_END_TRY();
    }

    PG_RETURN_BOOL(true);
}

/*
 * 回执清扫（守护每轮调用）。逐行经 libpq 送达协调组 leader（对自己也走
 * libpq——统一软失败语义，一行失败不影响其余），被接受后删登记行。
 */
static void
dtx_ack_sweep(void)
{
    StringInfoData sql;
    bool           spi_owned;
    int            n = 0;
    int            i;
    char         **gids = NULL;
    long long     *dtxids = NULL;
    long long     *coords = NULL;
    char         **gsids_txt = NULL;
    bool         (*dtx_pending_check)(int64) = NULL;

    if (!raft_persist_spi_begin(&spi_owned))
        return;
    initStringInfo(&sql);
    appendStringInfoString(&sql,
        "SELECT p.dtxid, p.gid, p.coord_gsid, p.gsids::text "
        "  FROM partdist.dtx_participant p "
        " WHERE p.coord_gsid IS NOT NULL "
        "   AND p.noted_at < now() - interval '5 seconds' "
        "   AND NOT EXISTS (SELECT 1 FROM pg_prepared_xacts x WHERE x.gid = p.gid) "
        "   AND NOT EXISTS (SELECT 1 FROM partdist.dtx_participant p2 "
        "                   JOIN pg_prepared_xacts x2 ON x2.gid=p2.gid "
        "                  WHERE p2.dtxid=p.dtxid) "
        " LIMIT 16");
    if (SPI_execute(sql.data, true, 0) == SPI_OK_SELECT && SPI_processed > 0)
    {
        MemoryContext old = MemoryContextSwitchTo(CurTransactionContext);

        n = (int) SPI_processed;
        gids = (char **) palloc(sizeof(char *) * n);
        dtxids = (long long *) palloc(sizeof(long long) * n);
        coords = (long long *) palloc(sizeof(long long) * n);
        gsids_txt = (char **) palloc(sizeof(char *) * n);
        for (i = 0; i < n; i++)
        {
            char *v;

            v = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1);
            dtxids[i] = v ? atoll(v) : 0;
            gids[i] = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2);
            v = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 3);
            coords[i] = v ? atoll(v) : 0;
            gsids_txt[i] = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 4);
        }
        MemoryContextSwitchTo(old);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    /*
     * R-P4-5（2026-08-14 解冻批次 #2）：回执后移。tx 时代的闭合判据是
     * "原生 prepared 已不在"，但 TX2 的分片 clog 终局要靠决议收敛——
     * 回执→FORGET 抢在收敛之前会把决议提前遗忘（实测目击）。经 rendezvous
     * 问 pg_partdist 的未决登记：该 dtxid 在本节点还挂着就跳过本轮回执。
     * 未装 pg_partdist / 遗留模式（登记恒空）行为与从前逐字节一致。
     */
    {
        static bool (**dtx_pending_check_rv)(int64) = NULL;

        if (dtx_pending_check_rv == NULL)
            dtx_pending_check_rv = (bool (**)(int64))
                find_rendezvous_variable("partdist_dtx_pending_check_fn");
        dtx_pending_check = *dtx_pending_check_rv;
    }

    for (i = 0; i < n; i++)
    {
        int       coord_node = 0;
        int       slot = -1;
        int       j;
        char      conninfo[256];
        StringInfoData qry;
        PGconn   *conn;
        PGresult *res;
        bool      acked_ok = false;

        if (dtx_pending_check != NULL && dtx_pending_check(dtxids[i]))
            continue;       /* R-P4-5：本节点 TX2 收敛未完成，回执后移 */

        if (dtxids[i] <= 0 || coords[i] <= 0 ||
            gids[i] == NULL || gsids_txt[i] == NULL)
            continue;

        /* 协调组现任 leader */
        if (!raft_persist_spi_begin(&spi_owned))
            break;
        initStringInfo(&qry);
        appendStringInfo(&qry,
                         "SELECT primary_node FROM partdist.partition_map "
                         " WHERE partition_id = %llu::oid",
                         (unsigned long long) coords[i]);
        if (SPI_execute(qry.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
        {
            bool  isnull;
            Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                                    1, &isnull);

            if (!isnull)
                coord_node = DatumGetInt32(d);
        }
        pfree(qry.data);
        raft_persist_spi_end(spi_owned);
        if (coord_node <= 0)
            continue;

        if (coord_node == pg_raft_node_id)
            pg_raft_format_conninfo("127.0.0.1", PostPortNumber,
                                    conninfo, sizeof(conninfo));
        else
        {
            for (j = 0; j < n_peers; j++)
                if (peers[j].node_id == coord_node)
                {
                    slot = j;
                    break;
                }
            if (slot < 0)
                continue;
            pg_raft_format_conninfo(peers[slot].host, peers[slot].port,
                                    conninfo, sizeof(conninfo));
        }

        conn = PQconnectdb(conninfo);
        if (PQstatus(conn) != CONNECTION_OK)
        {
            PQfinish(conn);
            continue;
        }
        initStringInfo(&qry);
        appendStringInfo(&qry,
                         "SELECT partdist.dtx_ack(%lld, %lld, '%s'::bigint[])",
                         coords[i], dtxids[i], gsids_txt[i]);
        res = PQexec(conn, qry.data);
        if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1 &&
            !PQgetisnull(res, 0, 0) &&
            strcmp(PQgetvalue(res, 0, 0), "t") == 0)
            acked_ok = true;
        PQclear(res);
        PQfinish(conn);
        pfree(qry.data);

        if (!acked_ok)
            continue;           /* 非 leader / 不可达：下轮再来 */

        /* 回执已被 leader 记下（或已 FORGET）：登记行的使命结束 */
        if (!raft_persist_spi_begin(&spi_owned))
            break;
        initStringInfo(&qry);
        appendStringInfo(&qry,
                         "DELETE FROM partdist.dtx_participant "
                         " WHERE dtxid = %lld AND gid = %s",
                         dtxids[i], quote_literal_cstr(gids[i]));
        (void) SPI_execute(qry.data, false, 0);
        pfree(qry.data);
        raft_persist_spi_end(spi_owned);
    }
}

/*
 * FORGET 重试清扫：本地 dtx_decision 里 acked 已收齐但行还在的决议，
 * 若本节点仍是该协调组的 leader 就补写 FORGET。
 */
static void
dtx_forget_sweep(void)
{
    StringInfoData sql;
    bool           spi_owned;
    int            n = 0;
    int            i;
    long long     *dtxids = NULL;
    long long     *coords = NULL;

    if (!raft_persist_spi_begin(&spi_owned))
        return;
    initStringInfo(&sql);
    appendStringInfoString(&sql,
        "SELECT dtxid, coord_gsid FROM partdist.dtx_decision "
        " WHERE participants <> '{}'::bigint[] AND acked @> participants "
        " LIMIT 8");
    if (SPI_execute(sql.data, true, 0) == SPI_OK_SELECT && SPI_processed > 0)
    {
        MemoryContext old = MemoryContextSwitchTo(CurTransactionContext);

        n = (int) SPI_processed;
        dtxids = (long long *) palloc(sizeof(long long) * n);
        coords = (long long *) palloc(sizeof(long long) * n);
        for (i = 0; i < n; i++)
        {
            char *v;

            v = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1);
            dtxids[i] = v ? atoll(v) : 0;
            v = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2);
            coords[i] = v ? atoll(v) : 0;
        }
        MemoryContextSwitchTo(old);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    for (i = 0; i < n; i++)
    {
        RaftGroupCtx ctx;
        int64        local_oid = 0;

        if (dtxids[i] <= 0 || coords[i] <= 0)
            continue;
        if (!dtx_coord_ctx_soft(coords[i], &ctx, &local_oid))
            continue;           /* 不是这组的 leader：由现任 leader 负责 */

        dtx_lock_transaction(dtxids[i]);
        replicate_claim(&ctx);
        in_txn_replication = true;
        PG_TRY();
        {
            dtx_forget_append(&ctx, local_oid, dtxids[i]);
        }
        PG_FINALLY();
        {
            in_txn_replication = false;
            replicate_release(&ctx);
        }
        PG_END_TRY();
    }
}

/*
 * pg_dist_transaction 的 GC（§9.7）。返回删除行数；-1 = 本轮放弃
 * （有节点不可达，保守不删）。删除条件（缺一不可）：
 *   1) 发起 backend 已死（gid 里编的 pid 不在本机 pg_stat_activity）——
 *      活着说明 master 可能还没走完提交，行随时会被用到；
 *   2) 每个 peer 节点都确认无该 gid 的 prepared 事务 —— 有 prepared 在，
 *      这行就是它按 citus 规则收尾的真相源，删了会被错判成 ABORT。
 */
static int
dtx_gc_dist_transaction(void)
{
    StringInfoData sql;
    bool           spi_owned;
    int            n = 0;
    int            i, j;
    char         **gids = NULL;
    bool          *keep = NULL;
    int            deleted = 0;

    if (!raft_persist_spi_begin(&spi_owned))
        return -1;

    /* 表不存在（非 Citus 库）直接返回 */
    initStringInfo(&sql);
    appendStringInfoString(&sql,
        "SELECT to_regclass('pg_catalog.pg_dist_transaction') IS NOT NULL");
    {
        bool present = false;

        if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
        {
            bool  isnull;
            Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                                    1, &isnull);

            present = !isnull && DatumGetBool(d);
        }
        pfree(sql.data);
        if (!present)
        {
            raft_persist_spi_end(spi_owned);
            return 0;
        }
    }

    /*
     * 候选 = 发起 backend 已死的行。存活栅栏在同一条 SQL 里做（都在本机）：
     * gid 第二段是发起 backend 的 pid。
     */
    initStringInfo(&sql);
    appendStringInfoString(&sql,
        "SELECT DISTINCT t.gid FROM pg_catalog.pg_dist_transaction t "
        " WHERE (split_part(t.gid, '_', 3) ~ '^[0-9]+$') "
        "   AND NOT EXISTS (SELECT 1 FROM pg_stat_activity a "
        "                    WHERE a.pid = split_part(t.gid, '_', 3)::int) "
        " LIMIT 128");
    if (SPI_execute(sql.data, true, 0) == SPI_OK_SELECT && SPI_processed > 0)
    {
        MemoryContext old = MemoryContextSwitchTo(CurTransactionContext);

        n = (int) SPI_processed;
        gids = (char **) palloc(sizeof(char *) * n);
        keep = (bool *) palloc0(sizeof(bool) * n);
        for (i = 0; i < n; i++)
            gids[i] = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1);
        MemoryContextSwitchTo(old);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    if (n == 0)
        return 0;

    /* 逐节点确认无 prepared；任一节点不可达 ⇒ 整轮放弃 */
    parse_peers();
    for (j = 0; j < n_peers; j++)
    {
        char      conninfo[256];
        PGconn   *conn;
        PGresult *res;
        StringInfoData qry;
        int       r;

        pg_raft_format_conninfo(peers[j].host, peers[j].port,
                                conninfo, sizeof(conninfo));
        conn = PQconnectdb(conninfo);
        if (PQstatus(conn) != CONNECTION_OK)
        {
            elog(DEBUG1, "pg_raft: dist_transaction GC：节点 %d 不可达，本轮放弃",
                 peers[j].node_id);
            PQfinish(conn);
            return -1;
        }

        initStringInfo(&qry);
        appendStringInfoString(&qry,
            "SELECT gid FROM pg_prepared_xacts WHERE gid = ANY(ARRAY[");
        for (i = 0; i < n; i++)
        {
            char *esc = PQescapeLiteral(conn, gids[i], strlen(gids[i]));

            if (esc == NULL)
                continue;
            appendStringInfo(&qry, "%s%s", (i == 0) ? "" : ",", esc);
            PQfreemem(esc);
        }
        appendStringInfoString(&qry, "]::text[])");

        res = PQexec(conn, qry.data);
        if (PQresultStatus(res) != PGRES_TUPLES_OK)
        {
            PQclear(res);
            PQfinish(conn);
            pfree(qry.data);
            return -1;
        }
        for (r = 0; r < PQntuples(res); r++)
        {
            const char *g = PQgetvalue(res, r, 0);

            for (i = 0; i < n; i++)
                if (strcmp(gids[i], g) == 0)
                    keep[i] = true;
        }
        PQclear(res);
        PQfinish(conn);
        pfree(qry.data);
    }

    /* 删除全网确认已闭合的行 */
    if (!raft_persist_spi_begin(&spi_owned))
        return -1;
    for (i = 0; i < n; i++)
    {
        if (keep[i] || gids[i] == NULL)
            continue;
        initStringInfo(&sql);
        appendStringInfo(&sql,
                         "DELETE FROM pg_catalog.pg_dist_transaction WHERE gid = %s",
                         quote_literal_cstr(gids[i]));
        if (SPI_execute(sql.data, false, 0) == SPI_OK_DELETE)
            deleted += (int) SPI_processed;
        pfree(sql.data);
    }
    raft_persist_spi_end(spi_owned);

    if (deleted > 0)
        elog(LOG, "pg_raft: dist_transaction GC：清理 %d 行（全网确认已闭合）", deleted);
    return deleted;
}

/* SQL 包装：测试与手工运维入口 */
PG_FUNCTION_INFO_V1(pg_raft_dtx_gc_dist_transaction);

Datum
pg_raft_dtx_gc_dist_transaction(PG_FUNCTION_ARGS)
{
    (void) fcinfo;
    parse_peers();
    PG_RETURN_INT32(dtx_gc_dist_transaction());
}

/* ================================================================== */
/* DTX-2PC 升主 in-doubt 闭合（DTX_2PC_DESIGN.md §9.6，机制先行）        */
/* ================================================================== */

/*
 * 全网找一笔事务的决议。返回 1=COMMIT 2=ABORT 0=找不到（保持 in-doubt）。
 *
 * 优先级（每一级都是"能给出终局答案才返回"）：
 *   a) 本地登记里有 coord_gsid ⇒ 问协调组现任 leader（dtx_status，含推定
 *      中止的权威——查无决议时它会先写 ABORT 达多数派再答复）；
 *   b) 本地 dtx_decision（本节点是协调组成员时 apply 已建好索引）；
 *   c) 广播全部 peer 的 dtx_decision —— 决议在协调组多数派上都有索引行，
 *      任何一个成员可达即命中；
 *   d) citus 形态的 dtxid：按前缀查 master 的 pg_dist_transaction（带发起者
 *      存活栅栏）。**只有"行在 ⇒ COMMIT"是终局的**；行不在不能推出 ABORT
 *      ——决议可能存在于此刻不可达的协调组里，而我们不知道协调组是谁、
 *      也就无法把推定中止**写下来**（§2.2：先写 ABORT 决议再答复）。
 *
 * 找不到就返回 0，调用方保持 in-doubt。这与 §7 的守护同一条纪律：
 * 拿不到权威答案绝不擅自决定。
 */
static int
dtx_resolve_verdict_anywhere(int64 dtxid, int64 reg_coord)
{
    StringInfoData sql;
    bool           spi_owned;
    int            verdict = 0;
    int            j;

    /* a) 登记里的协调组：权威通道 */
    if (reg_coord > 0)
    {
        verdict = dtx_ask_coordinator(reg_coord, dtxid);
        if (verdict == 1 || verdict == 2)
            return verdict;
    }

    /* b) 本地决议索引 */
    if (raft_persist_spi_begin(&spi_owned))
    {
        initStringInfo(&sql);
        appendStringInfo(&sql,
                         "SELECT verdict FROM partdist.dtx_decision WHERE dtxid = %lld",
                         (long long) dtxid);
        if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
        {
            bool  isnull;
            Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                                    1, &isnull);

            if (!isnull)
                verdict = (int) DatumGetInt16(d);
        }
        pfree(sql.data);
        raft_persist_spi_end(spi_owned);
        if (verdict == 1 || verdict == 2)
            return verdict;
    }

    /* c) 广播 peer 的决议索引 */
    for (j = 0; j < n_peers; j++)
    {
        char      conninfo[256];
        char      qry[128];
        PGconn   *conn;
        PGresult *res;

        if (peers[j].node_id == pg_raft_node_id)
            continue;
        pg_raft_format_conninfo(peers[j].host, peers[j].port,
                                conninfo, sizeof(conninfo));
        conn = PQconnectdb(conninfo);
        if (PQstatus(conn) != CONNECTION_OK)
        {
            PQfinish(conn);
            continue;
        }
        snprintf(qry, sizeof(qry),
                 "SELECT verdict FROM partdist.dtx_decision WHERE dtxid = %lld",
                 (long long) dtxid);
        res = PQexec(conn, qry);
        if (PQresultStatus(res) == PGRES_TUPLES_OK && PQntuples(res) == 1 &&
            !PQgetisnull(res, 0, 0))
            verdict = atoi(PQgetvalue(res, 0, 0));
        PQclear(res);
        PQfinish(conn);
        if (verdict == 1 || verdict == 2)
            return verdict;
    }

    /* d) citus 形态：按 gid 前缀问 master（只认 COMMIT） */
    {
        long long g_group = (long long) ((((uint64) dtxid) >> 55) & 0xFF);
        long long g_pid = (long long) ((((uint64) dtxid) >> 33) & 0x3FFFFF);
        long long g_txn = (long long) (((uint64) dtxid) & 0x1FFFFFFFFLL);

        if (g_pid > 0 && g_txn > 0 && pg_raft_coordinator_node_id > 0)
        {
            int       slot = -1;
            char      conninfo[256];
            char      qry[256];
            PGconn   *conn;
            PGresult *res;

            for (j = 0; j < n_peers; j++)
                if (peers[j].node_id == pg_raft_coordinator_node_id)
                {
                    slot = j;
                    break;
                }
            if (slot >= 0)
            {
                pg_raft_format_conninfo(peers[slot].host, peers[slot].port,
                                        conninfo, sizeof(conninfo));
                conn = PQconnectdb(conninfo);
                if (PQstatus(conn) == CONNECTION_OK)
                {
                    bool alive = true;

                    /* 发起者存活栅栏（先查 pid 后查行，顺序敏感，§9.4） */
                    snprintf(qry, sizeof(qry),
                             "SELECT count(*) FROM pg_stat_activity WHERE pid = %lld",
                             g_pid);
                    res = PQexec(conn, qry);
                    if (PQresultStatus(res) == PGRES_TUPLES_OK &&
                        PQntuples(res) == 1 && !PQgetisnull(res, 0, 0))
                        alive = (atoi(PQgetvalue(res, 0, 0)) > 0);
                    PQclear(res);

                    if (!alive)
                    {
                        snprintf(qry, sizeof(qry),
                                 "SELECT count(*) FROM pg_catalog.pg_dist_transaction "
                                 " WHERE gid LIKE 'citus\\_%lld\\_%lld\\_%lld\\_%%'",
                                 g_group, g_pid, g_txn);
                        res = PQexec(conn, qry);
                        if (PQresultStatus(res) == PGRES_TUPLES_OK &&
                            PQntuples(res) == 1 && !PQgetisnull(res, 0, 0) &&
                            atoi(PQgetvalue(res, 0, 0)) > 0)
                            verdict = 1;
                        PQclear(res);
                    }
                    PQfinish(conn);
                }
                else
                    PQfinish(conn);
            }
        }
    }

    return verdict;
}

/*
 * partdist.dtx_close_indoubt(partition_id) → int
 *
 * 对本节点该分区的 parwal 流做 §9.6 的 in-doubt 闭合：找出"有 DTX_PREPARE、
 * 无 DECISION/COMMIT/ABORT"的 dtxid，全网求决议，找到就补写闭合标记。
 * 返回本轮闭合的事务数；找不到决议的保持 in-doubt（NOTICE 报数），
 * 调用方（升主序列/重试循环）下轮再来。
 *
 * 机制先行（§10.1）：函数本身不依赖惰性回放——它按**事务粒度**问决议补标记，
 * 不做任何元组级可见性判定。升主序列落地时在追平之后、对外服务之前调它。
 * 补写的标记本轮不主动复制（升主语境下本节点即将成为 leader，随后的
 * propose/心跳会带出去）。
 */
/*
 * partdist.pg_raft_all_data_peers_reachable() → bool
 *
 * ★ P7-N52（之四，2026-10-05）：全部数据节点（除 master）此刻是否都连得上、能执行语句。
 *
 * 读者在"本机无未决登记、就地闭合后全网仍找不到判决"时据此决定能不能按"未决"处理。
 * 找不到判决不等于没有判决：协调组 leader 刚写下 COMMIT 决议（客户端已收到提交成功）
 * 就断电，follower 已持有那条记录却还没 apply 进 dtx_decision，选出新 leader 之前全网
 * 都查不到 —— 而那台断电的节点此刻必然连不上。所以：全部可达 ⇒ 查不到即未决；
 * 有节点不可达 ⇒ 结论不可信，读者报可重试错误。
 */
/*
 * partdist.pg_raft_group_leader_settled(group_id) → bool
 *
 * ★ P7-N65（2026-10-05）：本节点是该组 leader，且**已经提交过本任期的条目**、apply 也追到了
 * 提交点 —— 只有这时它说"我这里没有某条决议"才算数（Raft 的 ReadIndex 前提）。
 *
 * 新 leader 刚上任时，前任期留下的条目（可能正是一条已被客户端确认的 COMMIT 决议）还没
 * 提交、也就没被任何节点 apply；它要等升主前置补提本任期空条目（N35）才顺带提交 ——
 * 升主前置要排队、要追平，实测这个窗口长达 5 分钟。窗口里 dtx_peek 回答"未决"，读者就把
 * 已提交的事务当成未提交，同一快照部分可见（总额少 160）。
 */
PG_FUNCTION_INFO_V1(pg_raft_group_leader_settled);

Datum
pg_raft_group_leader_settled(PG_FUNCTION_ARGS)
{
    int64        group_id = PG_GETARG_INT64(0);
    RaftGroupCtx ctx;
    int          state;
    int64        term;
    int64        commit_idx;
    int64        applied;
    int64        cterm = -1;
    RaftLogEntry e;

    if (!pg_raft_raft_enabled || RaftGroups == NULL)
        PG_RETURN_BOOL(false);
    parse_peers();
    restore_groups_if_needed();
    if (!raft_group_ctx(group_id, &ctx))
        PG_RETURN_BOOL(false);
    restore_hard_state_if_needed(&ctx);
    if (!restore_persistent_log_if_needed(&ctx) || !raft_hardstate_healthy(&ctx))
        PG_RETURN_BOOL(false);

    SpinLockAcquire(&ctx.cons->mutex);
    state = ctx.cons->state;
    term = ctx.cons->current_term;
    SpinLockRelease(&ctx.cons->mutex);
    if (state != RAFT_LEADER)
        PG_RETURN_BOOL(false);

    SpinLockAcquire(&ctx.log->mutex);
    commit_idx = ctx.log->commit_index;
    applied = ctx.log->last_applied;
    if (commit_idx > 0 && log_get_entry_locked(&ctx, commit_idx, &e))
        cterm = e.term;
    SpinLockRelease(&ctx.log->mutex);

    PG_RETURN_BOOL(cterm == term && applied >= commit_idx);
}

PG_FUNCTION_INFO_V1(pg_raft_all_data_peers_reachable);

Datum
pg_raft_all_data_peers_reachable(PG_FUNCTION_ARGS)
{
    int i;

    if (!pg_raft_raft_enabled)
        PG_RETURN_BOOL(true);
    parse_peers();
    for (i = 0; i < n_peers; i++)
    {
        char      conninfo[256];
        PGconn   *conn;
        PGresult *res;
        bool      ok;

        if (peers[i].node_id == pg_raft_node_id ||
            peers[i].node_id == pg_raft_coordinator_node_id)
            continue;
        pg_raft_format_conninfo(peers[i].host, peers[i].port,
                                conninfo, sizeof(conninfo));
        conn = PQconnectdb(conninfo);
        if (PQstatus(conn) != CONNECTION_OK)
        {
            PQfinish(conn);
            PG_RETURN_BOOL(false);
        }
        res = PQexec(conn, "SELECT 1");
        ok = (PQresultStatus(res) == PGRES_TUPLES_OK);
        PQclear(res);
        PQfinish(conn);
        if (!ok)
            PG_RETURN_BOOL(false);
    }
    PG_RETURN_BOOL(true);
}

PG_FUNCTION_INFO_V1(pg_raft_dtx_close_indoubt);

Datum
pg_raft_dtx_close_indoubt(PG_FUNCTION_ARGS)
{
    Oid            partition_id = PG_GETARG_OID(0);
    StringInfoData sql;
    bool           spi_owned;
    int            n = 0;
    int            i;
    long long     *dtxids = NULL;
    int           *sverd = NULL;        /* 流内已有的闭合记录：1=COMMIT 2=ABORT 0=无 */
    long long     *scts = NULL;         /* 流内闭合记录带的 commit_ts */
    long long     *sxids = NULL;        /* 映射出的分片 xid；0 = 映射不到（遗留宇宙） */
    long long     *hgx = NULL;          /* 该事务 PREPARE 记录的头部 gxid */
    int            closed = 0;
    int            unresolved = 0;

    if (!pg_raft_raft_enabled)
        PG_RETURN_INT32(0);
    parse_peers();

    /*
     * 1) in-doubt 清单 —— ★ P7-N12（之二，2026-09-17）改从**分片 clog** 出发。
     *
     * 原判据"流里有 DTX_PREPARE、无 DTX_COMMIT/ABORT"漏掉了一整类：升主序列此前只往流里
     * 追加一条闭合记录，本节点的分片 clog 从不更新、回放侧也不认那条记录（分片 clog 只在
     * 回放带分片 xid 的 MARKER 时落判决）。于是"流里已闭合、clog 仍 PREPARED"的事务永远
     * 不可见，且再也不会被本函数看见（实测：3 个 PREPARED 残留，本函数只报 1 笔 in-doubt）。
     *
     * 现在：列出全部 DTX_PREPARE；按 DTX_PREPARE 与 PREPARE MARKER 共享的头部 gxid 把 dtxid
     * 映射回分片 xid（partdist.partwal_prepare_sxid）；**分片 clog 仍 PREPARED 的一律处理**，
     * 判决优先取流里已有的闭合记录（本地、权威、不用 RPC），没有才问决议。
     * 映射不到分片 xid 的（遗留宇宙 / 未打标）沿用旧判据。
     */
    if (!raft_persist_spi_begin(&spi_owned))
        PG_RETURN_INT32(0);
    initStringInfo(&sql);
    appendStringInfo(&sql,
        "WITH recs AS ("
        "  SELECT g AS plsn, d.kind, d.dtxid, d.commit_ts"
        "    FROM generate_series(1, partdist.get_partition_flush_lsn(%u::oid)) g"
        "    LEFT JOIN LATERAL partdist.partwal_read_dtx_record(%u::oid, g) d ON true"
        "   WHERE d.dtxid IS NOT NULL), "
        "prep AS (SELECT DISTINCT dtxid FROM recs WHERE kind = 1), "
        "cl AS (SELECT dtxid, max(CASE kind WHEN 3 THEN 1 WHEN 4 THEN 2 ELSE 0 END) AS v, "
        "              max(CASE WHEN kind = 3 THEN commit_ts ELSE 0 END) AS cts "
        "         FROM recs WHERE kind IN (3, 4) GROUP BY dtxid) "
        "SELECT p.dtxid, coalesce(cl.v, 0), coalesce(cl.cts, 0), "
        "       coalesce(m.sxid, 0), coalesce(m.hdr_gxid, 0) "
        "  FROM prep p LEFT JOIN cl ON cl.dtxid = p.dtxid "
        "  LEFT JOIN LATERAL partdist.partwal_prepare_sxid(%u::oid, p.dtxid, "
        "                       partdist.get_partition_flush_lsn(%u::oid)) m ON true "
        " WHERE (m.sxid IS NOT NULL AND partdist.shard_is_prepared(%u::oid, m.sxid)) "
        "    OR (m.sxid IS NULL AND cl.v IS NULL) "
        " LIMIT 64",
        (unsigned) partition_id, (unsigned) partition_id,
        (unsigned) partition_id, (unsigned) partition_id, (unsigned) partition_id);
    if (SPI_execute(sql.data, true, 0) == SPI_OK_SELECT && SPI_processed > 0)
    {
        MemoryContext old = MemoryContextSwitchTo(CurTransactionContext);

        n = (int) SPI_processed;
        dtxids = (long long *) palloc(sizeof(long long) * n);
        sverd = (int *) palloc(sizeof(int) * n);
        scts = (long long *) palloc(sizeof(long long) * n);
        sxids = (long long *) palloc(sizeof(long long) * n);
        hgx = (long long *) palloc(sizeof(long long) * n);
        for (i = 0; i < n; i++)
        {
            char *v;

            v = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1);
            dtxids[i] = v ? atoll(v) : 0;
            v = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2);
            sverd[i] = v ? atoi(v) : 0;
            v = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 3);
            scts[i] = v ? atoll(v) : 0;
            v = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 4);
            sxids[i] = v ? atoll(v) : 0;
            v = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 5);
            hgx[i] = v ? atoll(v) : 0;
        }
        MemoryContextSwitchTo(old);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    /* 2) 逐笔求决议、落分片 clog + 判决 MARKER、补闭合记录 */
    for (i = 0; i < n; i++)
    {
        long long reg_coord = 0;
        int       verdict = sverd[i];
        int64     cts = (int64) scts[i];

        if (dtxids[i] <= 0)
            continue;

        if (raft_persist_spi_begin(&spi_owned))
        {
            initStringInfo(&sql);
            appendStringInfo(&sql,
                             "SELECT coord_gsid FROM partdist.dtx_participant "
                             " WHERE dtxid = %lld AND coord_gsid IS NOT NULL LIMIT 1",
                             dtxids[i]);
            if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
            {
                bool  isnull;
                Datum d = SPI_getbinval(SPI_tuptable->vals[0],
                                        SPI_tuptable->tupdesc, 1, &isnull);

                if (!isnull)
                    reg_coord = (long long) DatumGetInt64(d);
            }
            pfree(sql.data);
            raft_persist_spi_end(spi_owned);
        }

        /*
         * 流里没有闭合记录，或有 COMMIT 却没带 commit_ts（旧格式）：先经
         * partdist.dtx_inquire 问（拿得到 commit_ts），问不到再走四级寻址。
         */
        if ((verdict != 1 && verdict != 2) || (verdict == 1 && cts == 0))
        {
            int   iv = 0;
            int64 ic = 0;

            if (reg_coord > 0 && raft_persist_spi_begin(&spi_owned))
            {
                initStringInfo(&sql);
                appendStringInfo(&sql,
                                 "SELECT verdict, commit_ts FROM partdist.dtx_inquire(%lld, %lld)",
                                 reg_coord, dtxids[i]);
                if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
                {
                    bool  n1, n2;
                    Datum d1 = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 1, &n1);
                    Datum d2 = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc, 2, &n2);

                    if (!n1)
                        iv = DatumGetInt32(d1);
                    if (!n2)
                        ic = DatumGetInt64(d2);
                }
                pfree(sql.data);
                raft_persist_spi_end(spi_owned);
            }
            if (iv == 1 || iv == 2)
            {
                if (verdict != 1 && verdict != 2)
                    verdict = iv;
                if (verdict == 1 && cts == 0)
                    cts = ic;
            }
            if (verdict != 1 && verdict != 2)
                verdict = dtx_resolve_verdict_anywhere((int64) dtxids[i], (int64) reg_coord);
        }
        if (verdict != 1 && verdict != 2)
        {
            unresolved++;
            continue;
        }

        /* 分片 clog + 带分片 xid 的判决 MARKER（与 leader 侧 dtx_replicate_verdict 同构） */
        if (sxids[i] > 0 && raft_persist_spi_begin(&spi_owned))
        {
            initStringInfo(&sql);
            appendStringInfo(&sql,
                             "SELECT partdist.shard_verdict_apply(%u::oid, %lld::bigint, %lld::bigint, %s, %lld::bigint)",
                             (unsigned) partition_id, sxids[i], hgx[i],
                             (verdict == 1) ? "true" : "false", (long long) cts);
            (void) SPI_execute(sql.data, false, 1);
            pfree(sql.data);
            raft_persist_spi_end(spi_owned);
        }

        /* 流里还没有闭合记录才补一条（带 commit_ts，供后来者直接取） */
        if (sverd[i] == 0 && raft_persist_spi_begin(&spi_owned))
        {
            initStringInfo(&sql);
            appendStringInfo(&sql,
                             "SELECT partdist.partwal_append_dtx_record("
                             "%u::oid, %d, %lld::bigint, %lld::bigint, %lld::bigint)",
                             (unsigned) partition_id,
                             (verdict == 1) ? 3 : 4,
                             dtxids[i], reg_coord, (long long) cts);
            (void) SPI_execute(sql.data, false, 1);
            pfree(sql.data);
            raft_persist_spi_end(spi_owned);
        }
        closed++;
        elog(LOG, "pg_raft: in-doubt 闭合：分区 %u dtxid=%lld → %s（分片 xid %lld，%s）",
             partition_id, dtxids[i], (verdict == 1) ? "COMMIT" : "ABORT",
             sxids[i], sxids[i] > 0 ? "已落分片 clog 并发判决 MARKER" : "映射不到分片 xid，只追加 DTX 记录");
    }

    if (unresolved > 0)
        ereport(NOTICE,
                (errmsg("pg_raft: 分区 %u 仍有 %d 笔 in-doubt 事务找不到决议，保持不动",
                        partition_id, unresolved)));

    PG_RETURN_INT32(closed);
}

/* ================================================================== */
/* DTX-2PC master 侧驱动（DTX_2PC_DESIGN.md §3.3 / §9.3）              */
/* ================================================================== */

/*
 * 挂在内核补丁 0004 的 pre_record_commit_hook 上：Citus 已把
 * PREPARE TRANSACTION 发给全部参与者并收齐应答，本地 commit record 尚未写入。
 * 这里 ereport(ERROR) 仍然能把整个事务干净地翻进 abort 路径。
 *
 * 三步（顺序是正确性的一部分，不能调换）：
 *   1) 逐参与节点读 partdist.dtx_local_participant(dtxid) 合并出**真实写集**
 *      —— 只读参与者返回空数组，天然被剔除（§8.3）；
 *   2) 写集 0 组 ⇒ 未写纳管分片，直接返回；≥ 1 组（含单组 2PC，P7-N10）都算
 *      coord_gsid = participants[dtxid % n]，并**先**把它下发到全部参与节点；
 *   3) 到协调组现任 leader 上调 partdist.dtx_decide() —— 该决议记录在协调组
 *      达多数派持久化即为**全局提交点**，返回 COMMIT 之后本函数才放行，
 *      客户端随后收到的 COMMIT 成功因此是有多数派保证的。
 *
 * 为什么第 2 步的下发必须严格早于第 3 步：参与者崩溃重启后只能靠
 * partdist.dtx_participant.coord_gsid 找协调组。若先决议后下发，就会出现
 * "全局已 COMMIT、参与者却查不到协调组"的不可解状态；反过来则永远安全 ——
 * coord_gsid 为 NULL 蕴含决议尚未做过，推定中止（回滚）是正确答案。
 */

/* Citus gid → dtxid。**镜像**实现，权威在 pg-partdist-src/src/dtx/dtx_participant.c
 * 的 DtxidFromGid()：两个扩展之间无编译期依赖，改一处必须同步改另一处。 */
static bool
dtx_dtxid_from_gid(const char *gid, int64 *dtxid)
{
    long long group = 0, pid = 0, txn = 0, conn = 0;
    long long d = 0, c = 0;

    if (gid == NULL)
        return false;

    if (sscanf(gid, "shardpg_fc_%lld_%lld_%lld", &d, &c, &conn) == 3 && d > 0)
    {
        *dtxid = d;
        return true;
    }

    if (sscanf(gid, "citus_%lld_%lld_%lld_%lld", &group, &pid, &txn, &conn) == 4)
    {
        if (pid <= 0 || txn <= 0)
            return false;
        *dtxid = ((int64) (group & 0xFF) << 55) |
                 ((int64) (pid & 0x3FFFFF) << 33) |
                 ((int64) (txn & 0x1FFFFFFFFLL));
        return (*dtxid > 0);
    }
    if (sscanf(gid, "shardpg_dtx_%lld_%lld", &d, &c) == 2 && d > 0)
    {
        *dtxid = (int64) d;
        return true;
    }
    return false;
}

/* ---- 每 backend 的 libpq 连接缓存（每事务重连太贵） ---- */
#define DTX_CONN_CACHE_MAX 16

typedef struct DtxConnCacheEntry
{
    char    host[NAMEDATALEN];
    int     port;
    PGconn *conn;
} DtxConnCacheEntry;

static DtxConnCacheEntry dtx_conns[DTX_CONN_CACHE_MAX];
static int               dtx_nconns = 0;

/*
 * ★ P7-N105（2026-10-18）：缓存连接复用前探活。PQstatus 只是 libpq 上次读写时看到的状态：
 * 对端重启过（或那个后端被终止）之后，缓存里的连接仍显示 CONNECTION_OK，直到第一次用它
 * 才读到 FATAL + EOF ⇒ 本事务的 2PC 探针 / 判决下发直接 ERROR、整个事务回滚。现场：用户同一个
 * psql 会话跨过一次 worker 重启（高可用演示第 4 步停 :5433），之后 add_node 提交时报
 * "DTX 驱动在 localhost:5433 上执行失败 / SSL SYSCALL error: EOF detected"。
 * 空闲的缓存连接上本不该有待读数据：套接字可读就读掉，读到 EOF / 出错即判死，
 * 只是通知之类就接着用。不能改成"执行失败后重试"：dtx_decide 半途断开时可能已经执行过。
 */
static bool
dtx_conn_usable(PGconn *conn)
{
    int i;

    if (PQstatus(conn) != CONNECTION_OK || PQtransactionStatus(conn) != PQTRANS_IDLE)
        return false;
    for (i = 0; i < 8; i++)
    {
        int            sock = PQsocket(conn);
        fd_set         rf;
        struct timeval tv;
        int            rc;

        if (sock < 0)
            return false;
        FD_ZERO(&rf);
        FD_SET(sock, &rf);
        tv.tv_sec = 0;
        tv.tv_usec = 0;
        rc = select(sock + 1, &rf, NULL, NULL, &tv);
        if (rc == 0)
            return true;
        if (rc < 0)
        {
            if (errno == EINTR)
                continue;
            return false;
        }
        if (!PQconsumeInput(conn) || PQstatus(conn) != CONNECTION_OK)
            return false;
    }
    return PQstatus(conn) == CONNECTION_OK;
}

static PGconn *
dtx_get_conn(const char *host, int port)
{
    char conninfo[256];
    int  i;
    int  slot = -1;

    for (i = 0; i < dtx_nconns; i++)
        if (dtx_conns[i].port == port && strcmp(dtx_conns[i].host, host) == 0)
        {
            slot = i;
            break;
        }

    if (slot >= 0)
    {
        if (dtx_conn_usable(dtx_conns[slot].conn))
            return dtx_conns[slot].conn;
        if (dtx_conns[slot].conn != NULL)
            elog(LOG, "pg_raft: DTX 驱动到 %s:%d 的缓存连接已断开（对端重启过或连接被终止），重连", host, port);
        PQreset(dtx_conns[slot].conn);
        if (PQstatus(dtx_conns[slot].conn) == CONNECTION_OK)
            return dtx_conns[slot].conn;
        PQfinish(dtx_conns[slot].conn);
        dtx_conns[slot].conn = NULL;
    }

    pg_raft_format_conninfo(host, port, conninfo, sizeof(conninfo));

    if (slot < 0)
    {
        if (dtx_nconns >= DTX_CONN_CACHE_MAX)
        {
            /* 缓存满：牺牲第 0 槽（拓扑规模远小于 16，实际到不了这里） */
            PQfinish(dtx_conns[0].conn);
            slot = 0;
        }
        else
            slot = dtx_nconns++;
        strlcpy(dtx_conns[slot].host, host, NAMEDATALEN);
        dtx_conns[slot].port = port;
    }

    dtx_conns[slot].conn = PQconnectdb(conninfo);
    if (PQstatus(dtx_conns[slot].conn) != CONNECTION_OK)
    {
        char *msg = pstrdup(PQerrorMessage(dtx_conns[slot].conn));

        PQfinish(dtx_conns[slot].conn);
        dtx_conns[slot].conn = NULL;
        if (slot == dtx_nconns - 1)
            dtx_nconns--;
        ereport(ERROR,
                (errcode(ERRCODE_CONNECTION_FAILURE),
                 errmsg("pg_raft: DTX 驱动连不上参与节点 %s:%d", host, port),
                 errdetail("%s", msg)));
    }
    return dtx_conns[slot].conn;
}

/* 把 int8[] 的文本形式 "{1,2,3}" / "{}" 解析进 out，返回元素个数 */
static int
dtx_parse_int8_array(const char *text, int64 *out, int max)
{
    const char *p = text;
    int         n = 0;

    if (p == NULL)
        return 0;
    while (*p != '\0' && *p != '{')
        p++;
    if (*p == '{')
        p++;
    while (*p != '\0' && *p != '}' && n < max)
    {
        char *end = NULL;
        long long v;

        while (*p == ',' || *p == ' ')
            p++;
        if (*p == '\0' || *p == '}')
            break;
        v = strtoll(p, &end, 10);
        if (end == p)
            break;
        out[n++] = (int64) v;
        p = end;
    }
    return n;
}

static int
dtx_cmp_int64(const void *a, const void *b)
{
    int64 x = *(const int64 *) a;
    int64 y = *(const int64 *) b;

    return (x < y) ? -1 : ((x > y) ? 1 : 0);
}

/* 在远端节点上执行一条返回单值的 SQL；返回值需 pfree，NULL 表示 SQL NULL */
static char *
dtx_remote_scalar(const char *host, int port, const char *sql)
{
    PGconn   *conn = dtx_get_conn(host, port);
    PGresult *res = PQexec(conn, sql);
    char     *out = NULL;

    if (PQresultStatus(res) != PGRES_TUPLES_OK)
    {
        char *msg = pstrdup(PQerrorMessage(conn));

        PQclear(res);
        ereport(ERROR,
                (errcode(ERRCODE_CONNECTION_EXCEPTION),
                 errmsg("pg_raft: DTX 驱动在 %s:%d 上执行失败", host, port),
                 errdetail("%s", msg),
                 errhint("SQL: %s", sql)));
    }
    if (PQntuples(res) == 1 && !PQgetisnull(res, 0, 0))
        out = pstrdup(PQgetvalue(res, 0, 0));
    PQclear(res);
    return out;
}

#define DTX_MAX_PARTICIPANT_NODES  RAFT_MAX_PEERS
#define DTX_MAX_PARTICIPANT_GROUPS 512

/*
 * 本库是否装了 Citus 的两张目录表。必须在 SPI 已连接、快照已压好的状态下调用。
 *
 * 缓存策略：只缓存"有"。缓存"没有"会让同一 session 里后建的 citus 扩展
 * 永远看不见；而"有"之后再消失只可能是 DROP EXTENSION citus，那种情况下
 * 本节点也早就不是 Citus 协调者了。
 */
static bool dtx_citus_present = false;

static bool
dtx_citus_catalog_present(void)
{
    bool isnull;

    if (dtx_citus_present)
        return true;

    if (SPI_execute("SELECT to_regclass('pg_catalog.pg_dist_transaction') IS NOT NULL "
                    "   AND to_regclass('pg_catalog.pg_dist_node') IS NOT NULL",
                    true, 1) != SPI_OK_SELECT || SPI_processed == 0)
        return false;

    dtx_citus_present = DatumGetBool(SPI_getbinval(SPI_tuptable->vals[0],
                                                   SPI_tuptable->tupdesc, 1, &isnull))
                        && !isnull;
    return dtx_citus_present;
}

typedef struct DtxNodeAddr
{
    char host[NAMEDATALEN];
    int  port;
} DtxNodeAddr;

/*
 * dtx_master_try_write_abort — 尽力在协调组写一条**显式** ABORT 决议。
 *
 * 何时该调：master 已经把 coord_gsid 下发给全体参与者、但决议没能做成的
 * 每一条失败出口。此后参与者收尾时会去协调组问决议；有这条显式记录，
 * 它们当场就能得到 ABORT，不必等恢复守护的超时（pg_raft.dtx_recover_timeout_ms，
 * 默认 30s）到点后由 dtx_status 反向把 ABORT 创造出来。
 *
 * **纯优化，不是正确性所必需**：写不成也没关系，presumed abort 兜底
 * （DTX_2PC_DESIGN.md §2.2/§7）—— 决议槽一次性，先到的那条获胜，
 * 这里写的 ABORT 与恢复路径后来写的 ABORT 是同一个结论。
 *
 * 因此全程吞掉错误：调用点马上就要 ereport(ERROR) 抛出真正的失败原因，
 * 不能让"补写 ABORT 失败"这种次要错误把它盖掉。
 *
 * 覆盖不到的一类失败要说清楚：**参与者 prepare 失败**时 master 的
 * CommitTransaction() 根本没走到，本函数所在的 pre_record_commit_hook
 * 从不触发。那条路径不需要决议 —— Citus 会同步对全体已 prepared 的连接发
 * ROLLBACK PREPARED，没有参与者会滞留 in-doubt（除非它同时崩溃，
 * 而那正是 presumed abort 的适用场景）。
 */
static void
dtx_master_try_write_abort(int64 coord_gsid, int64 dtxid,
                           const int64 *parts, int nparts)
{
    PG_TRY();
    {
        bool  spi_owned;
        int   coord_node = 0;
        int   slot = -1;
        int   i;
        char  qry[512];
        char *r;
        int   n;
        StringInfoData s;

        /*
         * ★ 本块内的提前退出一律 goto done，**不能 return**。
         *
         * 从 PG_TRY() 块里 return 会跳过 PG_END_TRY()，而恢复
         * PG_exception_stack 的正是 PG_END_TRY()。于是该指针继续指向本函数
         * 这个**已经退栈**的帧里的 _local_sigjmp_buf，之后同一 backend 里任何
         * 一次 ereport(ERROR) 都会 siglongjmp 进死帧 —— glibc 的
         * _FORTIFY_SOURCE 检查到栈指针方向不对就 abort()：
         *     *** longjmp causes uninitialized stack frame ***: terminated
         *     server process was terminated by signal 6: Aborted
         *     DETAIL: Failed process was running: COMMIT;
         * 2026-08-10 在全新复现环境 pg-citus-tx2 上实测到（coordinator 崩、
         * TX1 的跨分区事务提交失败）。偶发：要先走到这几个提前退出之一，
         * 之后同一 backend 再发生一次 ERROR 才触发，所以暖环境连跑四轮全量
         * 都没碰上。
         *
         * 三个退出点都没有待清理的资源（raft_persist_spi_end 在下面已调过），
         * 所以 goto 与原来的 return 语义等价，只是让 PG_END_TRY() 必定执行。
         */
        if (!raft_persist_spi_begin(&spi_owned))
            goto done;
        initStringInfo(&s);
        appendStringInfo(&s,
                         "SELECT primary_node FROM partdist.partition_map "
                         " WHERE partition_id = %llu::oid",
                         (unsigned long long) coord_gsid);
        if (SPI_execute(s.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
        {
            bool  isnull;
            Datum d = SPI_getbinval(SPI_tuptable->vals[0],
                                    SPI_tuptable->tupdesc, 1, &isnull);

            if (!isnull)
                coord_node = DatumGetInt32(d);
        }
        pfree(s.data);
        raft_persist_spi_end(spi_owned);

        if (coord_node <= 0)
            goto done;

        parse_peers();
        for (i = 0; i < n_peers; i++)
            if (peers[i].node_id == coord_node)
            {
                slot = i;
                break;
            }
        if (slot < 0)
            goto done;

        n = snprintf(qry, sizeof(qry),
                     "SELECT partdist.dtx_decide(%lld, %lld, 2, ARRAY[",
                     (long long) coord_gsid, (long long) dtxid);
        for (i = 0; i < nparts && n < (int) sizeof(qry) - 32; i++)
            n += snprintf(qry + n, sizeof(qry) - n, "%s%lld",
                          (i == 0) ? "" : ",", (long long) parts[i]);
        snprintf(qry + n, sizeof(qry) - n, "]::bigint[])");

        r = dtx_remote_scalar(peers[slot].host, peers[slot].port, qry);
        if (r != NULL)
        {
            elog(LOG, "pg_raft: dtx %lld 已写入显式 ABORT 决议（协调组 %lld，verdict=%s）",
                 (long long) dtxid, (long long) coord_gsid, r);
            pfree(r);
        }
done:
        ;   /* 统一出口：落到这里就走 PG_END_TRY()，不绕过它 */
    }
    PG_CATCH();
    {
        FlushErrorState();
        elog(LOG,
             "pg_raft: dtx %lld 补写显式 ABORT 决议未成功，退回推定中止"
             "（参与者将在恢复守护超时后从协调组取到 ABORT）",
             (long long) dtxid);
    }
    PG_END_TRY();
}

static void
dtx_master_pre_record_commit(void)
{
    StringInfoData  sql;
    bool            spi_owned;
    int64           dtxid = 0;
    DtxNodeAddr     nodes[DTX_MAX_PARTICIPANT_NODES];
    int             nnodes = 0;
    int64           parts[DTX_MAX_PARTICIPANT_GROUPS];
    int             nparts = 0;
    int64           coord_gsid;
    int             coord_node = 0;
    int             i, j;
    int             verdict = 0;
    int64           dtx_cts = 0;
    int             probe_rows = 0;     /* T7.1：探针命中的 pg_dist_transaction 行数 */

    /*
     * ★ T7.1 期改（2026-09-09）：这条原本是无条件 LOG，每个库的每次提交都打一行
     * （协调者日志里几千行"挂钩已进入"），而它**只说进来了、不说为什么走掉** ——
     * 决议没做时从日志上完全看不出卡在哪一步。降到 DEBUG1，改由下面的探针结果
     * 行承担诊断（与 §13 约束 13 那条"三个 return false 在日志上看不出区别"
     * 同一教训）。
     */
    elog(DEBUG1, "pg_raft: [R11] 挂钩已进入 raft=%d dtx2pc=%d",
         pg_raft_raft_enabled ? 1 : 0, pg_raft_dtx_2pc_enabled ? 1 : 0);
    if (!pg_raft_raft_enabled || !pg_raft_dtx_2pc_enabled)
        return;
    /*
     * T4.4 决议搬迁（§9.1 MX 定案）：整条 DTX 链在**哪个节点驱动事务就在
     * 哪个节点成立**（本地 pg_dist_transaction 就是驱动者自己写的），协调
     * 节点身份判据随之撤除 —— MX worker 驱动的 2PC 同样在此做决议。
     *
     * 性能闸门的替补：① Citus 内部任务连接（application_name 前缀
     * "citus_internal"）只当参与者、永远不是驱动者，先行退出 —— 参与侧
     * 每条任务提交零开销；② 其余本地提交靠下面 pg_dist_transaction 的
     * xmin 探针过滤 —— 该表平时为空（GC 及时），探针是一次只读小查询
     * （代价挂 R-P4-3 风险单持续观察）。
     */
    if (application_name != NULL &&
        strncmp(application_name, "citus_internal", 14) == 0)
        return;
    if (!IsTransactionState() || GetTopTransactionIdIfAny() == InvalidTransactionId)
        return;

    /* ---- 1) 本事务刚写进 pg_dist_transaction 的行 = 已 prepare 的参与节点 ---- */
    if (!raft_persist_spi_begin(&spi_owned))
        return;

    /*
     * ★ 本库不一定装了 Citus。pg_raft/pg_partdist 在
     * shared_preload_libraries 里，因此**每个库**的每次提交都会进这个 hook ——
     * 包括一个全新的、连 citus 扩展都还没建的库。直接引用
     * pg_catalog.pg_dist_transaction 会在解析期就报 relation does not exist，
     * 于是连 `CREATE EXTENSION pg_partdist` 本身都提交不了
     * （2026-08-04：正是 raft_19 A 段的全新库冒烟抓到的 —— 常规回归全都跑在
     * 已装 Citus 的库上，完全静默）。
     */
    if (!dtx_citus_catalog_present())
    {
        raft_persist_spi_end(spi_owned);
        return;
    }

    initStringInfo(&sql);
    appendStringInfoString(
        &sql,
        "SELECT t.gid, n.nodename, n.nodeport "
        "  FROM pg_catalog.pg_dist_transaction t "
        "  JOIN pg_catalog.pg_dist_node n "
        "    ON n.groupid = t.groupid AND n.noderole = 'primary' "
        " WHERE t.xmin = pg_catalog.pg_current_xact_id()::xid");

    probe_rows = -1;
    if (SPI_execute(sql.data, true, 0) == SPI_OK_SELECT && SPI_processed > 0)
    {
        probe_rows = (int) SPI_processed;
        for (i = 0; i < (int) SPI_processed; i++)
        {
            char *gid = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 1);
            char *host = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 2);
            char *portstr = SPI_getvalue(SPI_tuptable->vals[i], SPI_tuptable->tupdesc, 3);
            int   port = (portstr != NULL) ? atoi(portstr) : 0;
            bool  dup = false;

            if (dtxid == 0 && !dtx_dtxid_from_gid(gid, &dtxid))
                continue;           /* 不是我们认识的 gid 形态 */
            if (host == NULL || port <= 0)
                continue;

            for (j = 0; j < nnodes; j++)
                if (nodes[j].port == port && strcmp(nodes[j].host, host) == 0)
                {
                    dup = true;
                    break;
                }
            if (!dup && nnodes < DTX_MAX_PARTICIPANT_NODES)
            {
                strlcpy(nodes[nnodes].host, host, NAMEDATALEN);
                nodes[nnodes].port = port;
                nnodes++;
            }
        }
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    /*
     * ★ T7.1 期加（2026-09-09）：探针结果留痕。
     * `probe_rows == 0/-1` = 本事务没往 pg_dist_transaction 写行 ⇒ 不是 2PC 驱动者，
     * 这是绝大多数提交的正常去向，DEBUG1 即可；
     * 探针**有行却仍然 dtxid=0 或 nnodes=0** 则是真异常（gid 形态不认识、
     * 或 pg_dist_node 里找不到对应 primary），必须 LOG 出来 ——
     * 否则表现就是"2PC 事务提交成功但决议永远不出现、行永久不可见"，
     * 而日志上一片安静（2026-09-09 在 pg-test 环境实测踩过一整轮）。
     */
    if (probe_rows > 0)
        elog(LOG, "pg_raft: [R11] 2PC 探针命中 %d 行：dtxid=" INT64_FORMAT " nnodes=%d",
             probe_rows, dtxid, nnodes);
    else
        elog(DEBUG1, "pg_raft: [R11] 2PC 探针无行（本事务不是 2PC 驱动者）");

    if (dtxid == 0 || nnodes == 0)
        return;                     /* 不是跨节点的 Citus 2PC 事务 */

    /* ---- 2) 逐节点取真实写集（只读参与者返回空数组，自动剔除） ---- */
    for (i = 0; i < nnodes; i++)
    {
        char   qry[128];
        char  *arr;
        int64  got[DTX_MAX_PARTICIPANT_GROUPS];
        int    ngot;

        snprintf(qry, sizeof(qry),
                 "SELECT partdist.dtx_local_participant(%lld)", (long long) dtxid);
        arr = dtx_remote_scalar(nodes[i].host, nodes[i].port, qry);
        if (arr == NULL)
            continue;
        ngot = dtx_parse_int8_array(arr, got, DTX_MAX_PARTICIPANT_GROUPS);
        pfree(arr);

        for (j = 0; j < ngot && nparts < DTX_MAX_PARTICIPANT_GROUPS; j++)
        {
            int  k;
            bool dup = false;

            for (k = 0; k < nparts; k++)
                if (parts[k] == got[j])
                {
                    dup = true;
                    break;
                }
            if (!dup)
                parts[nparts++] = got[j];
        }
    }

    /*
     * 写集 0 组 = 没写任何纳管分片，退化为接线前行为（Citus 原生规则收尾）。
     *
     * ★ P7-N10（2026-09-17）：这里原本是 `nparts <= 1`，把"写集只有 1 组"也当
     * §3.4 快路径直接返回。那条快路径说的是 **router 单分片 1PC**：根本没有
     * PREPARE，本函数在上面的 pg_dist_transaction 探针处就已经退出了，走不到这里。
     * 能走到这里的 1 组事务都是 **2PC 在用**（典型：协调者侧 INSERT…SELECT 只命中
     * 一个分片；多分片 UPDATE 只有一个分片真改到行）—— 参与者已经 PREPARE、
     * 分片 xid 记成 PREPARED、未决登记等着决议；COMMIT PREPARED 按 T4.5 不写终局。
     * 不做决议 = 判决永远不来 = **提交成功的行在打标表上永久不可见**，且
     * 恢复守护只看 pg_prepared_xacts，救不回来（协调者早就 COMMIT PREPARED 了）。
     * "该组自己的 quorum 已覆盖全部数据"只说明字节持久了，可见性要的是
     * 判决 + commit_ts，与组数无关。单组就按多组的退化情形照常下发协调组、
     * 做决议、广播 —— 多一轮决议的代价只落在本来就在付 2PC 的事务上。
     */
    if (nparts == 0)
        return;

    qsort(parts, nparts, sizeof(int64), dtx_cmp_int64);
    coord_gsid = parts[(uint64) dtxid % (uint64) nparts];

    /* ---- 3) 先下发协调组（必须严格早于决议，理由见函数头注释） ---- */
    for (i = 0; i < nnodes; i++)
    {
        char  qry[160];
        char *r;

        snprintf(qry, sizeof(qry),
                 "SELECT partdist.dtx_note_coord(%lld, %lld)",
                 (long long) dtxid, (long long) coord_gsid);
        r = dtx_remote_scalar(nodes[i].host, nodes[i].port, qry);
        /*
         * ★ P7-N68 注：下发失败时 dtx_remote_scalar 直接 ERROR（本事务随之中止、不会走到决议），
         * dtx_note_coord 也恒返回整数 —— "先下发到全部参与者、再决议"是严格成立的。参与者本地
         * "有登记、协调组号为空"因此是权威的"还没决议"（dtx_inquire_core 据此答复）。
         */
        if (r != NULL)
            pfree(r);
    }

    /*
     * 从这里往下，coord_gsid 已经下发给全体参与者了 —— 它们此后一旦需要收尾，
     * 会去协调组问决议。所以本段的**每一条失败出口**都要先尽力写一条显式
     * ABORT 决议再抛错，否则参与者只能等恢复守护的超时（默认 30s）到点后
     * 由 dtx_status 反向把 ABORT 创造出来。语义两者相同，差的是这段等待。
     */

    /* ---- 3.5) 决议 commit_ts："全部票齐"点取号（§2-4 两时机） ---- */
    {
        static void **tso_dts_rv = NULL;

        if (tso_dts_rv == NULL)
            tso_dts_rv = find_rendezvous_variable("partdist_tso_dtx_decision_ts_fn");
        if (*tso_dts_rv != NULL)
        {
            int64 (*fn)(void) = (int64 (*)(void)) *tso_dts_rv;

            PG_TRY();
            {
                dtx_cts = fn();     /* 未配置 TSO = 0（决议侧回退本地时钟） */
            }
            PG_CATCH();
            {
                /* fail-closed：TSO 不可达 ⇒ 先尽力写显式 ABORT 再抛（本段纪律） */
                dtx_master_try_write_abort(coord_gsid, dtxid, parts, nparts);
                PG_RE_THROW();
            }
            PG_END_TRY();
        }
    }

    /* ---- 4) 到协调组现任 leader 上做决议 ---- */
    if (!raft_persist_spi_begin(&spi_owned))
        ereport(ERROR,
                (errmsg("pg_raft: DTX 决议无法建立 SPI 连接")));
    initStringInfo(&sql);
    appendStringInfo(&sql,
                     "SELECT primary_node FROM partdist.partition_map "
                     " WHERE partition_id = %llu::oid",
                     (unsigned long long) coord_gsid);
    if (SPI_execute(sql.data, true, 1) == SPI_OK_SELECT && SPI_processed > 0)
    {
        bool  isnull;
        Datum d = SPI_getbinval(SPI_tuptable->vals[0], SPI_tuptable->tupdesc,
                                1, &isnull);

        if (!isnull)
            coord_node = DatumGetInt32(d);
    }
    pfree(sql.data);
    raft_persist_spi_end(spi_owned);

    if (coord_node <= 0)
    {
        dtx_master_try_write_abort(coord_gsid, dtxid, parts, nparts);
        ereport(ERROR,
                (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                 errmsg("pg_raft: 分布式事务 %lld 的协调组 %lld 查不到现任 leader",
                        (long long) dtxid, (long long) coord_gsid),
                 errdetail("partdist.partition_map 尚未追平该组的主节点登记。")));
    }

    parse_peers();
    {
        int   slot = -1;
        char  qry[512];
        char *r;
        int   n;

        for (i = 0; i < n_peers; i++)
            if (peers[i].node_id == coord_node)
            {
                slot = i;
                break;
            }
        if (slot < 0)
        {
            dtx_master_try_write_abort(coord_gsid, dtxid, parts, nparts);
            ereport(ERROR,
                    (errmsg("pg_raft: 协调组 %lld 的 leader 节点 %d 不在 pg_raft.peers 里",
                            (long long) coord_gsid, coord_node)));
        }

        n = snprintf(qry, sizeof(qry),
                     "SELECT partdist.dtx_decide(%lld, %lld, 1, ARRAY[",
                     (long long) coord_gsid, (long long) dtxid);
        for (i = 0; i < nparts && n < (int) sizeof(qry) - 64; i++)
            n += snprintf(qry + n, sizeof(qry) - n, "%s%lld",
                          (i == 0) ? "" : ",", (long long) parts[i]);
        snprintf(qry + n, sizeof(qry) - n, "]::bigint[], %lld)",
                 (long long) dtx_cts);

        r = dtx_remote_scalar(peers[slot].host, peers[slot].port, qry);
        if (r == NULL)
        {
            dtx_master_try_write_abort(coord_gsid, dtxid, parts, nparts);
            ereport(ERROR,
                    (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                     errmsg("pg_raft: 节点 %d 不是协调组 %lld 的 leader，无法做决议",
                            coord_node, (long long) coord_gsid),
                     errhint("协调组正在选举或 partition_map 未追平；重试本事务即可。")));
        }
        verdict = atoi(r);
        pfree(r);
    }

    if (verdict != 1)
        ereport(ERROR,
                (errcode(ERRCODE_T_R_SERIALIZATION_FAILURE),
                 errmsg("pg_raft: 分布式事务 %lld 的全局决议是 ABORT", (long long) dtxid),
                 errdetail("协调组 %lld 的日志里已有一条 ABORT 决议（多半是恢复守护"
                           "在推定中止时抢先写入）。决议槽一次性，不可翻盘。",
                           (long long) coord_gsid)));

    elog(DEBUG1, "pg_raft: dtx %lld COMMIT（协调组 %lld，参与组 %d 个）",
         (long long) dtxid, (long long) coord_gsid, nparts);
}

/*
 * 参与者自治登记的落地实现（pg_partdist 经 rendezvous variable
 * "partdist_dtx_note_participant_hook" 调用）。
 *
 * 必须写在**独立事务**里：调用点在 XACT_EVENT_PRE_PREPARE，本事务下一步就要
 * 变成 prepared，写在里面就永远不会有别的会话看得见。独立事务在 PG 里只能靠
 * libpq 自连接完成（与恢复守护跑 COMMIT PREPARED 同一手法）。
 *
 * ★ 登记必须**同步提交**（2026-08-04 审查改正）。初版用了
 * synchronous_commit=off，理由是"崩溃会让 prepared 事务连同登记一起消失"——
 * 这个理由**不成立**：登记发生在 [B]（PREPARE TRANSACTION 的 WAL fsync）
 * **之前**，节点在 [B] 之后崩溃时 prepared 事务是持久的，而异步提交的登记行
 * 可能没落盘。后果有两层：a) master 收齐 ack 后来读写集，本节点答空 ⇒
 * 写集缺一块，协调组选取与 participants[] 都按错的集合算；b) 本节点重启后
 * 这笔 prepared 事务查无登记 ⇒ 拿不到 coord_gsid，只能退回 Citus 规则，
 * 而它的数据其实归协调组决议管辖。同步提交的持久序恰好压住 [B]：
 * 登记落盘 < [B] < ack ⇒ "prepared 存在 ⇒ 登记必在"。一次小事务的 fsync
 * 换写集完整性，值得。
 */
bool
pg_raft_dtx_note_participant(int64 dtxid, const char *gid,
                             const int64 *gsids, int ngsids)
{
    StringInfoData sql;
    PGconn        *conn;
    PGresult      *res;
    bool           ok = false;
    int            i;
    char           selfconn[256];

    if (gid == NULL)
        return true;

    pg_raft_format_conninfo("127.0.0.1", PostPortNumber, selfconn, sizeof(selfconn));
    conn = PQconnectdb(selfconn);
    if (PQstatus(conn) != CONNECTION_OK)
    {
        elog(WARNING, "pg_raft: DTX 参与登记连回本节点失败: %s", PQerrorMessage(conn));
        PQfinish(conn);
        return false;
    }

    initStringInfo(&sql);
    /* Registration must survive whenever the subsequent native PREPARE does,
     * regardless of a cluster-wide asynchronous-commit setting. */
    res = PQexec(conn, "SET synchronous_commit = on");
    if (PQresultStatus(res) != PGRES_COMMAND_OK)
    {
        PQclear(res);
        PQfinish(conn);
        return false;
    }
    PQclear(res);
    appendStringInfoString(&sql, "SELECT partdist.dtx_note_participant(");
    appendStringInfo(&sql, "%lld, ", (long long) dtxid);
    {
        char *q = PQescapeLiteral(conn, gid, strlen(gid));

        if (q == NULL)
        {
            pfree(sql.data);
            PQfinish(conn);
            return false;
        }
        appendStringInfoString(&sql, q);
        PQfreemem(q);
    }
    appendStringInfoString(&sql, ", ARRAY[");
    for (i = 0; i < ngsids; i++)
        appendStringInfo(&sql, "%s%lld", (i == 0) ? "" : ",", (long long) gsids[i]);
    appendStringInfoString(&sql, "]::bigint[])");

    res = PQexec(conn, sql.data);
    ok = (PQresultStatus(res) == PGRES_TUPLES_OK ||
          PQresultStatus(res) == PGRES_COMMAND_OK);
    if (!ok)
        elog(WARNING, "pg_raft: DTX 参与登记失败: %s", PQerrorMessage(conn));
    PQclear(res);
    pfree(sql.data);
    PQfinish(conn);
    return ok;
}

/* _PG_init 调用：装内核补丁 0004 的挂点 + 参与登记挂点 */
void
pg_raft_dtx_install_hooks(void)
{
    void **rv;

    pre_record_commit_hook = dtx_master_pre_record_commit;

    rv = find_rendezvous_variable("partdist_dtx_note_participant_hook");
    *rv = (void *) pg_raft_dtx_note_participant;
}
