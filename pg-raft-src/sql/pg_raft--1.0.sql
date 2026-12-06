-- pg_raft 1.0 — 控制面 Raft（元数据 / failover）
-- 扩展安装在 partdist schema（见 pg_raft.control）

CREATE TABLE IF NOT EXISTS raft_state (
    singleton        INT PRIMARY KEY DEFAULT 1 CHECK (singleton = 1),
    leader_node_id   INT NOT NULL DEFAULT 1,
    current_term     BIGINT NOT NULL DEFAULT 1,
    lease_until      TIMESTAMPTZ NOT NULL DEFAULT now()
);

INSERT INTO raft_state (singleton, leader_node_id, current_term)
VALUES (1, 1, 1)
ON CONFLICT (singleton) DO NOTHING;

CREATE TABLE IF NOT EXISTS raft_log (
    log_id      BIGSERIAL PRIMARY KEY,
    log_index   BIGINT,
    term        BIGINT NOT NULL,
    op_type     TEXT NOT NULL,
    payload     JSONB NOT NULL,
    committed   BOOLEAN NOT NULL DEFAULT false,
    created_at  TIMESTAMPTZ DEFAULT now()
);

ALTER TABLE raft_log ADD COLUMN IF NOT EXISTS log_index BIGINT;
UPDATE raft_log SET log_index = log_id WHERE log_index IS NULL;
ALTER TABLE raft_log ALTER COLUMN log_index SET NOT NULL;

-- P1 分区级 Raft 组：日志按组分命名空间。group_id = 0 为控制面组，
-- 其余为数据面分区组（group_id == partdist.shard_identity.global_shard_id）。
ALTER TABLE raft_log ADD COLUMN IF NOT EXISTS group_id BIGINT NOT NULL DEFAULT 0;
DROP INDEX IF EXISTS idx_raft_log_log_index;
CREATE UNIQUE INDEX IF NOT EXISTS idx_raft_log_group_index
    ON raft_log(group_id, log_index);

-- 组注册表：重启后 shmem 只剩控制面组，数据组由此恢复。
CREATE TABLE IF NOT EXISTS raft_group (
    group_id   BIGINT PRIMARY KEY,
    members    INTEGER[] NOT NULL DEFAULT '{}',
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE raft_group IS
    '数据面 Raft 组注册表：group_id 取 partdist.shard_identity.global_shard_id（Citus shardid），members 为该分片副本所在节点。';

CREATE TABLE IF NOT EXISTS raft_snapshot (
    singleton           INT PRIMARY KEY DEFAULT 1 CHECK (singleton = 1),
    last_included_index BIGINT NOT NULL DEFAULT 0,
    node_map            JSONB NOT NULL DEFAULT '[]'::jsonb,
    partition_map       JSONB NOT NULL DEFAULT '[]'::jsonb,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- 日志压缩：基点那一条的 term。压缩之后条目本身没了，而 prev 一致性检查与
-- 选举的日志新旧比较还要用它，所以必须随快照一起持久化。
ALTER TABLE raft_snapshot ADD COLUMN IF NOT EXISTS last_included_term BIGINT NOT NULL DEFAULT 0;

COMMENT ON TABLE raft_state IS '控制面 Raft 持久化状态：leader 标识、term 与租约信息。';
COMMENT ON TABLE raft_log IS '控制面已复制日志：元数据变更、failover 决议等。';
COMMENT ON TABLE raft_snapshot IS '当前控制面元数据快照，用于恢复与后续快照安装。';

CREATE OR REPLACE FUNCTION pg_raft_version()
    RETURNS text LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_raft_version';

CREATE OR REPLACE FUNCTION pg_raft_cluster_uuid()
    RETURNS text LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_raft_cluster_uuid';

CREATE OR REPLACE FUNCTION pg_raft_bootstrap_voters()
    RETURNS text LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_raft_bootstrap_voters_sql';

CREATE OR REPLACE FUNCTION pg_raft_is_leader()
    RETURNS boolean LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_raft_is_leader';

CREATE OR REPLACE FUNCTION pg_raft_get_leader()
    RETURNS integer LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_raft_get_leader';

CREATE OR REPLACE FUNCTION pg_raft_get_cluster_status()
    RETURNS TABLE(
        leader_node_id integer,
        current_term bigint,
        local_node_id integer,
        is_leader boolean,
        backend text
    ) LANGUAGE c STABLE
    AS 'MODULE_PATHNAME', 'pg_raft_get_cluster_status';

CREATE OR REPLACE FUNCTION pg_raft_propose_node_status(p_node_id integer, p_status text)
    RETURNS bigint LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_propose_node_status';

CREATE OR REPLACE FUNCTION pg_raft_propose_partition_primary(
    p_partition_id oid,
    p_primary_node integer,
    p_secondary_nodes integer[]
) RETURNS bigint LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_propose_partition_primary';

CREATE OR REPLACE FUNCTION pg_raft_apply_payload(p_op_type text, p_payload jsonb)
    RETURNS boolean LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_apply_payload';

CREATE OR REPLACE FUNCTION raft_propose_node_status(p_node_id integer, p_status text)
    RETURNS bigint LANGUAGE sql STRICT VOLATILE
    AS $$ SELECT pg_raft_propose_node_status($1, $2) $$;

CREATE OR REPLACE FUNCTION raft_propose_partition_primary(
    p_partition_id oid,
    p_primary_node integer,
    p_secondary_nodes integer[]
) RETURNS bigint LANGUAGE sql STRICT VOLATILE
    AS $$ SELECT pg_raft_propose_partition_primary($1, $2, $3) $$;

CREATE OR REPLACE FUNCTION pg_raft_force_probe()
    RETURNS boolean LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_force_probe';

COMMENT ON FUNCTION pg_raft_force_probe() IS
    '手动触发一次 TopologyMonitor 循环（仅 Leader 执行）：探测节点并生成 failover 提议。';

CREATE OR REPLACE FUNCTION pg_raft_report_data_leader(
    p_group_id bigint,
    p_leader_node integer,
    p_term bigint,
    p_secondary_nodes integer[]
) RETURNS bigint LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_report_data_leader';

-- ★ P7-N58：批量登记。p_items = '[[组, 新主节点, 任期, [从副本...]], ...]'
CREATE OR REPLACE FUNCTION pg_raft_report_data_leader_batch(p_items text)
    RETURNS bigint LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_report_data_leader_batch';

-- ------------------------------------------------------------------
-- DTX-2PC 决议层（DTX_2PC_DESIGN.md §6）
-- ------------------------------------------------------------------
-- 决议记录写在协调组日志里。新协议采用首个登记到达的分片；关闭新协议时
-- 兼容路径仍在 master 收票后按 dtxid 取模选组。
-- 新协议先由 dtx_choose_commit 持久化不可撤销的决议，再取 TSO 时间戳，
-- dtx_decide 为其附加时间戳；兼容旧路径仍可一次写完整决议。索引表 partdist.dtx_decision 由各成员的 apply 路径维护，
-- 因此协调组切主后新 leader 立刻可答（协调权随 Raft 选举自动转移）。
CREATE OR REPLACE FUNCTION dtx_decide(
    p_coord_gsid bigint,
    p_dtxid bigint,
    p_verdict integer,
    p_participants bigint[] DEFAULT NULL,
    p_commit_ts bigint DEFAULT 0
) RETURNS integer LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_dtx_decide';

COMMENT ON FUNCTION dtx_decide(bigint, bigint, integer, bigint[], bigint) IS
    '在协调组 leader 上写入全局决议并等多数派持久化（=提交点）。返回最终生效的 verdict（1=COMMIT 2=ABORT）；本节点不是协调组 leader 时返回 NULL，调用方按 partition_map 重新寻址。决议槽一次性：已有决议则原样返回，不覆盖。';

-- R-P4-12：把本节点该组的 apply 积压排空（leader 自追平），返回 last_applied。
-- dtx_peek 在读表前调它——新 leader 可能尚未 apply 决议，先追平再应答。
-- R-P4-13 绕行：本地决议行缺失时，向组内其他成员只读拉取该决议。
CREATE OR REPLACE FUNCTION pg_raft_group_peer_decision(p_group_id bigint, p_dtxid bigint)
    RETURNS integer LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_peer_decision';

CREATE OR REPLACE FUNCTION pg_raft_group_drain_apply(p_group_id bigint)
    RETURNS bigint LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_drain_apply';

CREATE OR REPLACE FUNCTION dtx_status(
    p_coord_gsid bigint,
    p_dtxid bigint
) RETURNS integer LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_dtx_status';

CREATE OR REPLACE FUNCTION dtx_recover_prepared(
    p_timeout_ms integer DEFAULT 30000
) RETURNS integer LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_dtx_recover_prepared';

COMMENT ON FUNCTION dtx_recover_prepared(integer) IS
    '参与者侧恢复守护：扫描本节点超时未闭合的 shardpg_dtx_*/citus_* prepared 事务，向协调组（或按 Citus 规则向 master）问决议并 COMMIT/ROLLBACK PREPARED，同时补写 DTX_COMMIT/ABORT 标记。问不到决议时保持 prepared 不动。顺带做回执清扫、FORGET 重试与登记 GC。返回本轮处理数。';

-- ------------------------------------------------------------------
-- DTX-2PC 决议 GC：回执 + FORGET（DTX_2PC_DESIGN.md §9.7）
-- ------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dtx_ack(
    p_coord_gsid bigint,
    p_dtxid bigint,
    p_gsids bigint[] DEFAULT NULL
) RETURNS boolean LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_dtx_ack';

COMMENT ON FUNCTION dtx_ack(bigint, bigint, bigint[]) IS
    '参与者回执：在协调组 leader 上把 p_gsids 并进该决议的 acked。收齐（acked ⊇ participants）即追加 FORGET 记录复制到多数派，各成员 apply 时同步删除决议行。非 leader 返回 NULL；行已不存在（已 FORGET）返回 true。空数组调用 = 只做收齐检查与 FORGET 重试。';

CREATE OR REPLACE FUNCTION dtx_gc_dist_transaction()
    RETURNS integer LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_dtx_gc_dist_transaction';

COMMENT ON FUNCTION dtx_gc_dist_transaction() IS
    'pg_dist_transaction 的 GC（Citus 2PC 恢复被关闭后由本项目接管）：仅删除"发起 backend 已死且所有节点均确认无该 gid 的 prepared 事务"的行；任一节点不可达返回 -1 且整轮不删。';

-- ------------------------------------------------------------------
-- DTX-2PC 升主 in-doubt 闭合（DTX_2PC_DESIGN.md §9.6，机制先行）
-- ------------------------------------------------------------------
CREATE OR REPLACE FUNCTION dtx_close_indoubt(
    p_partition_id oid
) RETURNS integer LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_dtx_close_indoubt';

-- ★ P7-N65：本节点是该组 leader 且已提交过本任期条目、apply 追到提交点（dtx_peek 权威未决的前提）
CREATE OR REPLACE FUNCTION pg_raft_group_leader_settled(p_group_id bigint)
    RETURNS boolean LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_leader_settled';

-- ★ P7-N52（之四）：全部数据节点此刻是否都可达（读者判"找不到判决 ⇒ 未决"的前提）
CREATE OR REPLACE FUNCTION pg_raft_all_data_peers_reachable()
    RETURNS boolean LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_all_data_peers_reachable';

COMMENT ON FUNCTION dtx_close_indoubt(oid) IS
    '对本节点该分区的 parwal 流做 in-doubt 闭合：找出有 DTX_PREPARE 而无闭合记录的 dtxid，按 登记协调组 → 本地决议索引 → 广播 peers → citus 前缀规则 的顺序全网求决议，找到即补写 DTX_COMMIT/ABORT 标记。找不到的保持 in-doubt（NOTICE 报数）。返回闭合数。升主序列在追平之后、对外服务之前调用。';

COMMENT ON FUNCTION dtx_status(bigint, bigint) IS
    '参与者恢复时查询决议（推定中止）：查无决议时**先写一条 ABORT 决议并达多数派**再返回 2，防止"问的时候没有、答完又被写成 COMMIT"。本节点不是协调组 leader 时返回 NULL。';

COMMENT ON FUNCTION pg_raft_report_data_leader(bigint, integer, bigint, integer[]) IS
    '数据组新任 leader 的登记入口（须在 group 0 leader 上执行）：过任期栅栏后把 '
    'OP_PARTITION_PRIMARY 提进 group 0，apply 时各节点更新 partition_map 并把真实 '
    'Citus 分片的 pg_dist_placement 指向新主。返回 >0=已提名 / -1=无需登记 / 0=非 group 0 leader。';

COMMENT ON FUNCTION pg_raft_propose_partition_primary(oid, integer, integer[]) IS
    '提交 OP_PARTITION_PRIMARY 控制面决议；当前接口对外仍接收 partition_id / new_primary / secondary_nodes，内部日志已保留 old_primary 与切换点字段。';

-- 纯 C Raft 节点间 RPC 端点（RequestVote / AppendEntries）。
-- 由对端 BGWorker 经 libpq 调用，在普通 backend 中执行，仅读写共享内存。
-- Peer sessions must first prove the same immutable cluster UUID and genesis
-- voter list. Shared postgres credentials do not authenticate malicious peers.
CREATE OR REPLACE FUNCTION pg_raft_peer_hello(p_cluster_uuid bytea, p_genesis integer[],
                                              p_sender integer, p_target integer)
    RETURNS boolean LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_peer_hello';
REVOKE ALL ON FUNCTION pg_raft_peer_hello(bytea, integer[], integer, integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION pg_raft_peer_hello_v2(
    p_cluster_uuid bytea, p_genesis integer[], p_sender integer, p_target integer,
    p_node_certificate bytea, p_sender_system_identifier text, p_sender_incarnation bytea)
    RETURNS text LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_peer_hello_v2';
REVOKE ALL ON FUNCTION pg_raft_peer_hello_v2(bytea, integer[], integer, integer, bytea, text, bytea) FROM PUBLIC;

CREATE OR REPLACE FUNCTION pg_raft_rpc(p_msg text)
    RETURNS text LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_rpc';

COMMENT ON FUNCTION pg_raft_rpc(text) IS
    'Raft RPC 端点：处理 "RV <term> <cand> <last_idx> <last_term>" 和 "AE <term> <leader>" 消息。';

CREATE OR REPLACE FUNCTION pg_raft_append_entries(
    p_term bigint,
    p_leader_id integer,
    p_prev_log_index bigint,
    p_prev_log_term bigint,
    p_leader_commit bigint,
    p_entry_index bigint DEFAULT NULL,
    p_entry_term bigint DEFAULT NULL,
    p_entry_op text DEFAULT NULL,
    p_entry_payload text DEFAULT NULL,
    p_group_id bigint DEFAULT 0,
    p_entry_data bytea DEFAULT NULL
) RETURNS text LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_append_entries';

COMMENT ON FUNCTION pg_raft_append_entries IS
    'Raft AppendEntries RPC：向 follower 复制日志条目或发送心跳。';

-- P7-N41（2026-10-03）：心跳按对端合并。req = "gid term prev_idx prev_term commit;..."，
-- 回执每组一行 "gid term ok"。BGW tick 每个对端只发这一条，替代逐组逐对端的 AppendEntries 心跳。
CREATE OR REPLACE FUNCTION pg_raft_heartbeat_multi(p_leader_id integer, p_req text)
    RETURNS text LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_heartbeat_multi';

COMMENT ON FUNCTION pg_raft_heartbeat_multi(integer, text) IS
    'P7-N41 合并心跳：一条 RPC 携带本节点作为 leader 的全部组对该 follower 的心跳。';

-- P7-N41（2026-10-03）：数据组 group commit 的接收端 —— 一批连续 OP_PARWAL 条目，全批落盘后一次 fsync 再 ack。
CREATE OR REPLACE FUNCTION pg_raft_append_entries_batch(
    p_term bigint, p_leader_id integer, p_prev_log_index bigint, p_prev_log_term bigint,
    p_leader_commit bigint, p_group_id bigint, p_entry_index bigint[], p_entry_term bigint,
    p_entry_payload text[], p_entry_data_hex text[])
    RETURNS text LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_append_entries_batch';

COMMENT ON FUNCTION pg_raft_append_entries_batch(bigint, integer, bigint, bigint, bigint, bigint, bigint[], bigint, text[], text[]) IS
    'P7-N41 批量 AppendEntries：数据组一批 parwal 记录一条 RPC、对端一次 fsync。';

REVOKE ALL ON FUNCTION pg_raft_rpc(text),
    pg_raft_append_entries(bigint, integer, bigint, bigint, bigint, bigint, bigint, text, text, bigint, bytea),
    pg_raft_heartbeat_multi(integer, text),
    pg_raft_append_entries_batch(bigint, integer, bigint, bigint, bigint, bigint, bigint[], bigint, text[], text[])
    FROM PUBLIC;

CREATE OR REPLACE FUNCTION pg_raft_apply_committed()
    RETURNS boolean LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_apply_committed';

COMMENT ON FUNCTION pg_raft_apply_committed() IS
    '将所有已提交但尚未 apply 的 Raft 日志应用到 partdist 元数据表。';


-- ---- P1：分区级 Raft 组管理接口 ----

CREATE OR REPLACE FUNCTION pg_raft_group_create_internal(
    p_group_id bigint, p_members integer[]
) RETURNS boolean LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_create';

CREATE OR REPLACE FUNCTION pg_raft_group_drop_internal(p_group_id bigint)
    RETURNS boolean LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_drop';

-- 受控切主（2026-09-18）：本节点在下一个 tick 对**这一个组**发起选举，别的组不受影响。
-- 取代"旧主 heartbeat_ms 调大 + 目标 election_timeout 调小"这种作用于全节点所有组的做法。
CREATE OR REPLACE FUNCTION pg_raft_group_campaign(p_group_id bigint)
    RETURNS boolean LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_campaign';

-- ★ P7-N94/N102（2026-10-17）：计划内领导权转交，在**现任主**上调用：拿住本组复制认领位（新提交排队）
-- → 把目标追平到本节点日志末尾 → 请目标竞选 → 等本节点被新任期替下。目标是否能顶上由调用方先核对。
CREATE OR REPLACE FUNCTION pg_raft_group_transfer_leader(
    p_group_id bigint, p_target integer, p_timeout_ms integer DEFAULT 10000
) RETURNS text LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_transfer_leader';

-- Capability is backed by the loaded C library, not an extension version
-- string. The staged control protocol and data admission have distinct entry points.
CREATE OR REPLACE FUNCTION pg_raft_group_membership_change_supported(p_group_id bigint)
    RETURNS boolean LANGUAGE c STRICT STABLE PARALLEL SAFE
    AS 'MODULE_PATHNAME', 'pg_raft_group_membership_change_supported';

COMMENT ON FUNCTION pg_raft_group_membership_change_supported(bigint) IS
    'Control-group staged membership capability. Data groups use the UUID-bound learner, admission, promotion and finalization APIs. The legacy single-step voter change stays disabled.';

-- Fail closed while CONFIG quorum accounting and recovery are unsafe.
CREATE OR REPLACE FUNCTION pg_raft_group_change_member(
    p_group_id bigint, p_node_id integer, p_add boolean DEFAULT true
) RETURNS text LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_change_member';

COMMENT ON FUNCTION pg_raft_group_change_member(bigint, integer, boolean) IS
    'Currently disabled with SQLSTATE 0A000 for valid membership changes; quorum accounting and crash recovery require repair.';

CREATE OR REPLACE FUNCTION pg_raft_group_propose(
    p_group_id bigint, p_op_type text, p_payload text
) RETURNS bigint LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_propose';

CREATE OR REPLACE FUNCTION pg_raft_group_status()
    RETURNS TABLE(
        group_id       bigint,
        state          text,
        current_term   bigint,
        leader_node_id integer,
        last_log_index bigint,
        commit_index   bigint,
        last_applied   bigint,
        cluster_size   integer,
        base_index     bigint,
        base_term      bigint
    ) LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_status';

-- 建组：先落注册表（重启可恢复），再建 shmem 状态机。
CREATE OR REPLACE FUNCTION pg_raft_group_create(
    p_group_id bigint, p_members integer[] DEFAULT NULL
) RETURNS boolean LANGUAGE plpgsql VOLATILE
    SET search_path = partdist, pg_catalog
AS $fn$
DECLARE
    v_members integer[] := p_members;
    v_existing integer[];
BEGIN
    IF p_group_id IS NULL OR p_group_id <= 0 THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='pg_raft: group_id must be positive';
    END IF;
    IF v_members IS NULL OR cardinality(v_members)=0 THEN
        SELECT ARRAY[m.primary_node] || coalesce(m.secondary_nodes, ARRAY[]::integer[])
          INTO v_members FROM partdist.partition_map m
         WHERE m.partition_id::bigint=p_group_id AND m.primary_node > 0;
    END IF;
    IF v_members IS NULL OR cardinality(v_members)=0 OR cardinality(v_members)>32 OR
       array_position(v_members, NULL) IS NOT NULL OR
       EXISTS (SELECT 1 FROM unnest(v_members) AS x WHERE x <= 0 OR x >= 65535) OR
       cardinality(v_members) <> (SELECT count(DISTINCT x) FROM unnest(v_members) AS x) THEN
        RAISE EXCEPTION USING ERRCODE='22023',
            MESSAGE='pg_raft: group members must be 1..32 unique valid node IDs',
            HINT='For implicit membership, partition_map must already contain a valid, complete voter set.';
    END IF;
    INSERT INTO partdist.raft_group (group_id, members)
    VALUES (p_group_id, v_members) ON CONFLICT (group_id) DO NOTHING;
    SELECT members INTO v_existing FROM partdist.raft_group WHERE group_id=p_group_id FOR UPDATE;
    IF v_existing IS NULL OR cardinality(v_existing)=0 OR
       cardinality(v_existing)<>cardinality(v_members) OR
       NOT (v_existing @> v_members AND v_members @> v_existing) THEN
        RAISE EXCEPTION USING ERRCODE='0A000',
            MESSAGE=format('pg_raft: cannot replace or infer members of existing group %s',p_group_id),
            HINT='Re-register the same voter set or use the staged membership protocol to change it.';
    END IF;
    IF NOT partdist.pg_raft_group_create_internal(p_group_id, v_members) THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='pg_raft: could not create or restore group';
    END IF;
    RETURN true;
END;
$fn$;

CREATE OR REPLACE FUNCTION pg_raft_group_drop(p_group_id bigint)
    RETURNS boolean LANGUAGE plpgsql VOLATILE
    SET search_path = partdist, pg_catalog
AS $fn$
BEGIN
    DELETE FROM partdist.raft_group WHERE group_id = p_group_id;
    DELETE FROM partdist.raft_log   WHERE group_id = p_group_id;
    RETURN partdist.pg_raft_group_drop_internal(p_group_id);
END;
$fn$;

-- ★ P7-N110（2026-10-20）：按组号删 hardstate 文件，不要求组在内存里（组还在内存里的、组 0 跳过）。
-- 删表清理 / 迁移副本清理源节点拆完组后调用：拆组和核对只看内存，看不到被写回来的文件。返回删掉的文件数
CREATE OR REPLACE FUNCTION pg_raft_hardstate_purge(p_group_ids bigint[])
    RETURNS integer LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_hardstate_purge';
COMMENT ON FUNCTION pg_raft_hardstate_purge(bigint[]) IS
    'P7-N110：删这些已拆组的 pg_raft_hardstate.<组号> 文件（组还在内存里的、组 0 跳过），返回删掉的个数。只用于确定已删掉的分片。';

COMMENT ON FUNCTION pg_raft_group_create(bigint, integer[]) IS
    '创建一个数据面 Raft 组（group_id 建议取 Citus shardid）；members 为空表示全体 peers。';
-- ★ P7-N35：本节点 raft 日志里已提交的最大数据位点（OP_PARWAL 的 partition_lsn）。
-- 升主追平的上界要取它与 applied_part_lsn 的大者：applied 是"本地 apply 到哪"，会落后，
-- 落后的那截里若有提交标记，升主不回放它 ⇒ 认领把那笔已确认的提交判成 ABORTED。
CREATE OR REPLACE FUNCTION pg_raft_group_committed_plsn(p_group_id bigint)
    RETURNS bigint LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_committed_plsn';

COMMENT ON FUNCTION pg_raft_group_committed_plsn(bigint) IS
    'P7-N35：本节点已提交的最大数据位点（OP_PARWAL partition_lsn）；升主追平上界用它兜住 applied_part_lsn 的滞后。';

CREATE OR REPLACE FUNCTION pg_raft_group_flow_stats()
    RETURNS TABLE(
        group_id        bigint,
        ring_depth      bigint,   -- last_log_index - last_applied
        ring_capacity   integer,
        ring_full_waits bigint,   -- 因环满而背压等待的次数（>0 正常）
        ring_full_drops bigint,   -- 背压超时后被丢弃的提案数（>0 = 可能已分叉）
        quorum_drops    bigint,   -- 多数派不足被丢弃的条目数（>0 = 可能已分叉）
        last_drop_plsn  bigint    -- 最近一次被丢弃的数据条目 partition_lsn
    ) LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_flow_stats';

COMMENT ON FUNCTION pg_raft_group_flow_stats() IS
'每个 Raft 组的背压/丢弃计数（FRD §13 约束 13）。ring_full_drops 或 quorum_drops '
'非零意味着有提案被丢弃 —— 数据组上这等于副本可能与 leader 永久分叉（leader 的'
'物理变更如 VACUUM 尾部截断不随事务回滚），需要重做物理基线。';

-- P7-W6（2026-09-15）：多数派存活探测，给分叉标记自动修复当前置判据
CREATE OR REPLACE FUNCTION pg_raft_group_quorum_alive(p_group_id bigint)
    RETURNS boolean LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_quorum_alive';

COMMENT ON FUNCTION pg_raft_group_quorum_alive(bigint) IS
'本节点是该组 leader，且"自己 + 最近 2 个选举超时内应答过 AppendEntries 的成员"够多数派'
'时为 true。partdist.repair_diverged_shards() 据此决定此刻发不发物理基线（多数派缺失时'
'发必败，且每次被拒两次提案）。';

CREATE OR REPLACE FUNCTION pg_raft_group_quorum_alive_excl(p_group_id bigint, p_exclude_node integer)
    RETURNS boolean LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_quorum_alive_excl';

COMMENT ON FUNCTION pg_raft_group_quorum_alive_excl(bigint, integer) IS
    '2026-10-12：同 pg_raft_group_quorum_alive，但不把 p_exclude_node 算作存活。自动归队给某成员重供基线前用：除它以外凑不齐多数派就先不发（否则基线提案拿不到票、独占复制认领位挡住写入）。';

COMMENT ON FUNCTION pg_raft_group_status() IS
    '列出本节点全部活跃 Raft 组的角色/term/日志游标；group_id=0 为控制面组。'
    'base_index/base_term 是日志压缩基点（快照 last_included_*），0 表示从未压缩过；'
    'index <= base_index 的条目已被快照取代并从 raft_log 删除。';

-- ---- P2：数据组以 parwal 记录为 Raft entry ----

CREATE OR REPLACE FUNCTION pg_raft_data_propose(
    p_group_id bigint, p_partition_lsn bigint
) RETURNS bigint LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_data_propose';

COMMENT ON FUNCTION pg_raft_data_propose(bigint, bigint) IS
    '在数据组 leader 上把本节点 pg_parwal 的第 partition_lsn 条记录作为 Raft entry 提交；'
    '返回 Raft log index（0=失败）。提交成功即多数派已 fsync 落盘且 applied_part_lsn 已推进。';

CREATE OR REPLACE FUNCTION pg_raft_install_snapshot(
    p_term bigint, p_leader_id integer,
    p_last_included_index bigint, p_last_included_term bigint,
    p_node_map text, p_partition_map text
) RETURNS text LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_install_snapshot';
REVOKE ALL ON FUNCTION pg_raft_install_snapshot(bigint, integer, bigint, bigint, text, text) FROM PUBLIC;

COMMENT ON FUNCTION pg_raft_install_snapshot(bigint, integer, bigint, bigint, text, text) IS
    'InstallSnapshot RPC（仅控制面/组 0）：用快照整体替换 node_map/partition_map、同步路由层、'
    '把日志压缩基点推进到 last_included_index。返回 "term flag"（flag=1 表示已安装）。'
    '日志被压缩掉的那一段只能靠它传输——落后成员的 nextIndex 落到基点及更早时由 leader 自动调用。';

CREATE OR REPLACE FUNCTION pg_raft_catchup()
    RETURNS bigint LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_catchup';

COMMENT ON FUNCTION pg_raft_catchup() IS
    '后台追平通道：对本节点为 leader 的每个组，把落后成员按 nextIndex 逐条补齐，返回补发条数。'
    '只补发已存在的条目，不产生新提案，提交点仍按多数派推进。必须在 client backend 里跑'
    '（要 SPI 读 parwal 字节与环外条目），由 TopologyMonitor 按 pg_raft.catchup_interval_ms 自连触发。';

CREATE OR REPLACE FUNCTION pg_raft_group_reset_internal()
    RETURNS integer LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_raft_group_reset';

-- Bulk reset is fenced before touching transactional rows or local files.
CREATE OR REPLACE FUNCTION pg_raft_group_reset()
    RETURNS integer LANGUAGE plpgsql VOLATILE
    SET search_path = partdist, pg_catalog
AS $fn$
BEGIN
    RAISE EXCEPTION USING ERRCODE='0A000',
        MESSAGE='pg_raft: bulk group reset is disabled',
        HINT='Preserve existing groups and files; safe group lifecycle and recovery are not yet implemented.';
END;
$fn$;

COMMENT ON FUNCTION pg_raft_group_reset() IS
    'Temporarily disabled: bulk reset cannot safely coordinate transactional registry and nontransactional group files.';

-- ------------------------------------------------------------------
-- 升主前置：与惰性回放 promotion 路径合流（DTX_2PC_DESIGN.md §0.0 第 6 步 a）
-- ------------------------------------------------------------------
--
-- 数据组自治选举胜出之后、**向控制面上报之前**调用（调用点在
-- raft_consensus.c 的 data_group_try_report）。返回 false 表示"还不能上报"，
-- 调用方保留 report_pending、下个 tick 重试。
--
-- 为什么放在上报之前而不是 group 0 的 apply 里：
--   a) apply 里做追平会**阻塞整个控制面** —— 惰性回放平时一条 redo 都不做，
--      升主时的积压可能很大，group 0 是串行 apply 的，一卡全卡；
--   b) 放在上报前，"追不平就不上报"天然等价于"追不平就不翻 pg_dist_placement"，
--      而路由正是在 apply 里紧跟着登记翻的（raft_apply.c）。顺序天生正确。
--
-- 每次调用只推进最多 p_timeout_ms 毫秒（BGW tick 还要发心跳，不能久占），
-- 没追平就返回 false 等下一 tick 继续 —— 分片切成小片，心跳不受影响。
CREATE OR REPLACE FUNCTION pg_raft_promote_prepare_ex(
    p_group_id BIGINT,
    p_timeout_ms INTEGER,
    p_force BOOLEAN)
    RETURNS INTEGER
    LANGUAGE plpgsql VOLATILE
AS $promox$
DECLARE
    loid    OID;
    is_armed BOOLEAN;
    app     BIGINT;
    bound   BIGINT;
    got     BIGINT;
    cur_app BIGINT;              -- P7-N70：这一片追完之后的实际回放进度
    ndiv    BIGINT;
    caught_up BOOLEAN := true;   -- P7-N30：本次升主是否真的追平（兜底放行时为假）
    noop_idx  BIGINT;
BEGIN
    -- 1 = 物理恢复和事务收尾已验证；0 = 等待重试；-1 = 需要恢复并让位。
    -- p_force 只能促使没有进展的节点让位，不能代替任何持久化或回放证据。
    loid := partdist.local_partition_for_shard(p_group_id);
    IF loid IS NULL OR loid = 0 THEN
        -- ★★ R-P7-1（批次 #9）：这里原本无条件 RETURN 1，注释写"本节点没有该
        -- 分片，无事可做"。**那个假设是错的**：本函数的入参就是**这个组自己的**
        -- 分片，拿不到本地 OID 只有一个含义 —— **本节点根本没有这个分片的副本**。
        -- 放行等于把一个**没有任何数据**的节点选成主。
        --
        -- 它比 R-P4-15 拦的那一格更糟：R-P4-15 是"读到旧数据"，这是"读到空表"。
        -- 而 R-P4-15 的判据（get_follower_applied_part_lsn > 0）恰恰挡不住它 ——
        -- 从没被供给过的成员连字节都收不到（没有壳表 ⇒ shard_identity 里没有
        -- 本地 OID ⇒ 字节归不了档），那个值恒为 0，守卫判否直接放行。
        -- 实测：三成员组只供给了一个 follower，杀掉 leader 后选中的正是那个
        -- 从未被供给的陪跑节点，新主上连表都不存在。
        --
        -- 返回 -1（永不放行）而不是 0（重试）：没有副本不会自己长出来，重试只是
        -- 空转到 deadline 再被兜底放行 —— 缺陷原样回来，只是晚了一分钟。
        -- 正解是先供给（partdist.provision_shard_replica）再让它参选。
        -- 可用性：只排除这一个节点，同组其余**有副本**的成员照常可当选。
        RAISE WARNING 'pg_raft: 分片 (组 %) 拒绝升主：本节点没有该分片的本地副本 '
                      '（shard_identity 里查不到本地 OID）。从未被供给的成员当选 '
                      '= 新主上连表都没有。请先 partdist.provision_shard_replica() '
                      '把副本建起来再参选。', p_group_id;
        RETURN -1;
    END IF;
--
    -- ★ 第 6 步 b（§9.5）：快路径分叉的归队规则。
    --
    -- 必须排在 armed 判断**之前**：分叉的旧 leader 上，该分片是真表而不是
    -- 副本壳表，多半压根没有回放槽位 —— 若先判 armed 就会直接 RETURN 1 放行，
    -- 分叉检查形同虚设。
    ndiv := partdist.pg_raft_check_fastpath_divergence(loid);
    -- ★ P7-N111：NULL = 段流里有本机写的提交标记、那笔事务还在本机提交途中（标记先于本地提交，正常时序）。
    --   不是分叉，但也还不能判"无分叉"：返回 0，下一轮再查；兜底（p_force）也不放行，等它提交完。
    IF ndiv IS NULL THEN
        RAISE LOG 'pg_raft: 分片 % (组 %) 段流里有本机提交途中的事务（标记已写、本地提交未落），升主前置稍后再查（P7-N111）',
                  loid, p_group_id;
        -- The native participant may need a different leader to complete
        -- delivery. At the normal deadline yield without disarming replay.
        IF p_force THEN RETURN -1; END IF;
        RETURN 0;
    END IF;
    IF ndiv > 0 THEN
        RAISE WARNING 'pg_raft: 分片 % (组 %) 检测到快路径分叉：段流里有 % 条本节点写的 '
                      'COMMIT 标记，其事务在本地 CLOG 却不是 committed。'
                      '本节点拒绝升主，该分片须重做物理基线后才能重新参选。',
                      loid, p_group_id, ndiv;
        -- 顺手把回放槽位下电（若有），避免它以"看似正常"的姿态继续参与。
        BEGIN
            PERFORM partdist.replay_disable(loid::regclass);
        EXCEPTION WHEN OTHERS THEN
            NULL;               -- 没有槽位/已下电：无所谓
        END;
        RETURN -1;
    END IF;
--
    -- The independent committed journal is the only replay boundary. The
    -- SQL follower projection can be empty or stale after restart/rollback;
    -- zero there is never evidence that this replica has no foreign history.
    BEGIN
        noop_idx := partdist.pg_raft_group_propose(p_group_id, 'OP_NOOP', '{}');
    EXCEPTION WHEN OTHERS THEN
        RAISE WARNING 'pg_raft: group % current-term barrier is pending: %', p_group_id, SQLERRM;
        RETURN 0;
    END;
    IF coalesce(noop_idx,0)<=0 THEN RETURN 0; END IF;
    bound := partdist.pg_raft_group_committed_plsn(p_group_id);
    IF bound IS NULL OR bound<0 THEN RETURN 0; END IF;

    SELECT s.armed, s.applied INTO is_armed, app
      FROM partdist.replay_status() s WHERE s.shard = loid;
    IF NOT FOUND OR is_armed IS NOT TRUE THEN
        IF partdist.pg_raft_group_local_primary_ready(p_group_id,loid,bound) IS DISTINCT FROM true THEN
            RAISE WARNING 'pg_raft: shard % (group %) cannot promote without a replay slot or verified local physical history at committed PLSN %', loid,p_group_id,bound;
            RETURN -1;
        END IF;
        -- Native initial replicas still execute WAL/transaction/allocator
        -- recovery below. A missing slot must not skip that cleanup either.
        app := bound;
    END IF;
    IF app IS NULL OR app<0 THEN RETURN 0; END IF;

    IF bound > app AND partdist.pg_raft_group_local_primary_ready(p_group_id,loid,bound) THEN
        RAISE LOG 'pg_raft: 分片 % (组 %) 已验证持久物理检查点与本机写入历史，'
                  '无需按外部流重复回放 (%, %]',
                  loid, p_group_id, app, bound;
        app := bound;
    END IF;

    IF bound > app THEN
        -- A previous physical-primary marker survives a normal restart.
        -- If the independent local-history proof above cannot account for
        -- the unreplayed tail, replay correctly refuses to overwrite a
        -- promoted relation. Yield this election so the existing verified
        -- follower-demotion/replay path can restore it. Do not wait forever
        -- as leader, clear a role marker here, or waive the physical proof.
        IF partdist.route_status(loid) LIKE 'role=promoted %' THEN
            RAISE LOG 'pg_raft: shard % (group %) retains a previous primary role with an unverified unreplayed tail (applied=%, committed=%); yielding for verified follower recovery',
                      loid,p_group_id,app,bound;
            RETURN -1;
        END IF;
        BEGIN
            got := partdist.replay_catchup(loid::regclass, bound, p_timeout_ms);
        EXCEPTION WHEN OTHERS THEN
            RAISE WARNING 'pg_raft: 升主追平 shard % (组 %) 失败: %',
                          loid, p_group_id, SQLERRM;
            -- ★ P7-N32（2026-09-18，P0 丢数据）：流内空洞是**永久**性的——等多久都补不上，
            --   兜底放行就是拿明知残缺的本地数据登记成主。实测（N25 回归）：原始主 A 重供后
            --   空洞追不上，被切回、60 s 后 force 登记，协调者从此只读到 120 行（应为 180），
            --   随后在册主 A 的心跳修复把这份残缺基线推给了健康的 B/C，丢失落地。
            --   返回 -1 ⇒ BGW 主动让位（P7-N14），由追平了的成员当选；新主的自动归队
            --   （P7-N25）会把回放 failed 的本节点重供基线。
            IF SQLERRM LIKE '%流内空洞%' THEN
                RAISE WARNING 'pg_raft: 分片 % (组 %) 回放流有空洞、永久追不上，拒绝升主'
                              '（兜底也不放行：否则登记的是残缺数据，P7-N32）', loid, p_group_id;
                RETURN -1;
            END IF;
            got := NULL;
        END;
        IF got IS NULL OR got < bound THEN
            -- ★ P7-N70（2026-10-05，P0 丢数据）：**追不平就不放行**，兜底轮也一样。
            --
            --   原兜底（N4/N6）过了截止期就以"可用性优先"放行：追平没完成也照常认领、上报、对外服务。
            --   确定性复现（截止期 1 ms + 冻结候选者回放进程）：①没回放的尾巴里那笔**已确认提交**
            --   读不到（读不一致）；②认领把它的分片 xid 当无主 RUNNING 改判；③升主后回放仍在跑，
            --   把旧主的整页镜像盖到新主正在用的页上 —— 旧主尾巴里的提交（51 号 = 515151）和升主后
            --   新写入的提交（17 号 = 171717，分片 xid 32768 在 clog 里是已提交、元组却已不存在）
            --   都永久丢失。惰性回放让副本积压整个任期的流，生产规模下追平超过 60 s 是常态。
            --
            --   现在：没追平一律返回 0，下个 tick 接着追（BGW 保持 leader，后台回放也在继续）；
            --   兜底轮里这一片**毫无进展**（回放卡死：结构栅栏、回放进程异常等）才返回 -1 让位，
            --   让别的成员去试 —— 不让一个永远追不上的节点死占 leader。
            --   另一种取舍（保留放行但跳过认领、拒绝写入直到追平）记在 P7 文档 N70，留待后续。
            -- 进度按回放槽位的实际 applied 量（超时是以异常抛出的，got 那时为 NULL，不能拿它判）
            SELECT s.applied INTO cur_app FROM partdist.replay_status() s WHERE s.shard = loid;
            IF p_force AND coalesce(cur_app, 0) <= coalesce(app, 0) THEN
                RAISE WARNING 'pg_raft: 分片 % (组 %) 过了追平截止期、这一片毫无进展（applied=% → %，目标=%），'
                              '本节点让位（P7-N70：追不平不放行）', loid, p_group_id, app, cur_app, bound;
                RETURN -1;
            END IF;
            RETURN 0;           -- 这一片没追完，下个 tick 接着追（兜底轮也不放行）
        END IF;
    END IF;

    -- ★ P7-N16（2026-09-18）：追平之后若该分片仍处在"全量物理基线半程"（收到
    --   FULL_BASELINE 截空了本地文件、还没收到 BASELINE_END 把 FPI 灌完），本地就是
    --   索引 0 字节的空壳，绝不能升主（升主即整片不可读、丢数据）。RETURN 0（不放行、
    --   继续等/追）而不是 -1：FPI 已提交则追平会把它连同 BASELINE_END 一起 apply、
    --   下一轮 pending 转假即放行；FPI 未提交则本就没有节点持有该数据，等待即正确。
    --   force 兜底也不许绕过——空壳主比暂时无主坏得多。
    --
    -- ★ P7-N63（2026-10-04）：过了追平截止期（p_force）仍未收尾 ⇒ 返回 -1 让位。
    --   上面"FPI 未提交则本就没有节点持有该数据"不成立的情形：供副本**中途**本节点被断电，
    --   基线流断了，而前任主手里有完整数据 —— 本节点等多久都等不来 FPI，却赢了选举、
    --   占着 leader 不让（实测组 106976 占了 10 分钟，路由停在前任主上，读写全被拒）。
    --   让位后由有完整数据的成员当选；截止期内仍返回 0 等待（保留 N16 的原意）。
    -- ★ P7-N64：先看磁盘事实。索引文件 0 字节 = 基线没灌完（重启会丢掉内存里的半程标记），
    --   等多久都不会好 —— 不等截止期，直接 -1 让位，由完整的成员当选、新主重供本节点。
    IF NOT partdist.shard_baseline_pending(loid) AND partdist.shard_local_copy_broken(loid) THEN
        RAISE WARNING 'pg_raft: 分片 % (组 %) 本地副本残缺（索引文件 0 字节，基线未灌完），'
                      '拒绝升主并让位（P7-N64）', loid, p_group_id;
        RETURN -1;
    END IF;
    IF partdist.shard_baseline_pending(loid) THEN
        IF p_force THEN
            RAISE WARNING 'pg_raft: 分片 % (组 %) 全量物理基线过了追平截止期仍未收尾，'
                          '本节点让位（P7-N63）', loid, p_group_id;
            RETURN -1;
        END IF;
        RAISE LOG 'pg_raft: 分片 % (组 %) 全量物理基线未收尾（FPI 未到齐），暂不升主',
                  loid, p_group_id;
        RETURN 0;
    END IF;
--
    -- Recheck baseline provenance and the committed physical prefix after
    -- catchup. Neither an armed shared slot nor reaching a numeric cursor
    -- replaces the RLI/FULL/END/mapping/checkpoint evidence.
    IF partdist.pg_raft_group_local_primary_ready(p_group_id,loid,bound) IS DISTINCT FROM true THEN
        RAISE WARNING 'pg_raft: shard % (group %) physical recovery proof is pending at committed PLSN %',loid,p_group_id,bound;
        RETURN 0;
    END IF;

    -- ★★ T6.3b（解冻批次 #6）：推进本地 WAL 插入位点，越过 max_orig_lsn。
    --
    -- 必须排在追平**之后**（max_orig_lsn 这时才是终值），也必须排在下面任何
    -- 本地写**之前**。不做的后果不是性能问题而是丢数据：物理回放出来的页
    -- 带的是 leader 坐标的 LSN，升主后这些页改由本地 XLogInsert 保护；本地
    -- 插入位点若还低于页面现有 LSN，新记录的 LSN 就小于页 LSN，本地崩溃恢复
    -- 时 `lsn <= PageGetLSN(page)` 会把新记录当成"页面已经更新过"直接跳过。
    --
    -- 失败必须等待下次恢复：小于外来页 LSN 的新 PG WAL 不能保护这些页。
    BEGIN
        PERFORM partdist.advance_wal_past_shard(loid::regclass);
    EXCEPTION WHEN OTHERS THEN
        RAISE WARNING 'pg_raft: 升主推进 WAL 插入位点 shard % (组 %) 失败: %',
                      loid, p_group_id, SQLERRM;
        RETURN 0;
    END;
--
    -- 追平之后才闭合 in-doubt：判决要按已回放到位的流来求，顺序不能反。
    -- 闭合失败保留原决议/事务，恢复守护与后续升主检查继续重试。
    BEGIN
        PERFORM partdist.dtx_close_indoubt(loid::oid);
    EXCEPTION WHEN OTHERS THEN
        RAISE WARNING 'pg_raft: 升主闭合 in-doubt shard % (组 %) 失败: %',
                      loid, p_group_id, SQLERRM;
        RETURN 0;
    END;
--
    -- ★ 批次 #9：升主顺带修一次分叉标记。
    --
    -- 分叉标记是复制挂钩失败时就地写下的（§13 约束 13 的检测面，批次 #8），
    -- 修复动作是重做物理基线。此刻是个安全的自动触发点：追平刚做完、本节点
    -- 是组 leader（基线要走 raft 写路径）、且还没对外服务。
    -- 尽力而为：修不动不挡升主（多数派可能还没回来），标记留着下次再修。
    -- ★ P7-N30（2026-09-18，P0 丢数据）：上面那句"追平刚做完"在兜底放行时**不成立**。
    --   修复 = 以本地数据为准发全量物理基线、让其余副本截断重建；本地没追平时，那等于拿
    --   陈旧数据覆盖健康副本。实测（N25 回归）：原始主 A 流内空洞追不上，当选后 60 s 兜底，
    --   force 这一轮顺带修复发出基线（plsn 221），副本 C 截空后按 A 的 120 行重建；随后 C
    --   当选登记，B 任期内写的 60 行已提交数据从此不可见。没追平就不修，标记留给当上
    --   在册主之后的心跳自动修复（repair_diverged_shards 自己也只让在册主发基线）。
    IF caught_up THEN
        BEGIN
            -- ★ P7-N66：只修本分片；别的分片交给心跳自动修复，不让升主互相串等
            PERFORM partdist.repair_diverged_shards(loid::oid);
        EXCEPTION WHEN OTHERS THEN
            RAISE WARNING 'pg_raft: 升主顺带修复分叉标记 shard % (组 %) 失败: %',
                          loid, p_group_id, SQLERRM;
        END;
    ELSE
        RAISE LOG 'pg_raft: 分片 % (组 %) 兜底放行、本地未追平，跳过升主顺带的分叉修复'
                  '（从落后数据发基线会覆盖健康副本，P7-N30）', loid, p_group_id;
    END IF;
--
    -- ★★ T6.4（解冻批次 #6）：§6.6 第三支，切主认领。
    --
    -- 顺序要害：**必须排在 dtx_close_indoubt 之后**。认领的判据是"流里没有
    -- 提交标记 ⇒ 从未提交过 ⇒ 改 ABORTED"，而未决的 2PC 分片 xid 在
    -- follower 上是 TXN_PREPARED（回放的 XLOG_XACT_PREPARE 分支写的），
    -- 认领本身不动 PREPARED；先闭合是为了让**有决议的**先落成终局，
    -- 剩下的才交给认领兜底。反过来做，语义上仍不会误伤（PREPARED 受保护），
    -- 但会把本可立刻定案的事务多晾一轮。
    --
    -- 吸收和认领失败时不发布服务路由，下轮按同一持久历史续做。
    BEGIN
        -- ★ P7-N18（之二）：认领之前先把"已复制、未 apply 的尾巴"里出现过的分片 xid 吸收进水位。
        -- 双重快切 + 可用性放行时 applied 远落后于 flush，那截 DATA 记录的分片 xid 既不在水位、
        -- 也不在影子（还没 redo）⇒ 不吸收就会重发旧号、老元组复活成重复行（N18 实测账户被复读）。
        -- 仅扫描已提交边界；本地 flush 不能授权消费未提交尾部。认领紧随其后，把这些
        -- 号里没有提交标记的一并改判 ABORTED。
        BEGIN
            PERFORM partdist.shard_absorb_tail_xids(
                        loid,
                        LEAST(partdist.get_follower_applied_part_lsn(loid),
                              coalesce((SELECT s.applied FROM partdist.replay_status() s
                                          WHERE s.shard = loid), 0)),
                        bound);
        EXCEPTION WHEN OTHERS THEN
            RAISE WARNING 'pg_raft: 升主吸收尾巴分片 xid shard % (组 %) 失败: %',
                          loid, p_group_id, SQLERRM;
        RETURN 0;
        END;
        PERFORM partdist.shard_claim_on_promote(loid::oid);
    EXCEPTION WHEN OTHERS THEN
        RAISE WARNING 'pg_raft: 升主认领无主 RUNNING shard % (组 %) 失败: %',
                      loid, p_group_id, SQLERRM;
        RETURN 0;
    END;
--
    -- ★ P7-N31：即将上报登记。标记"升主在途"，让读闸门在本地登记 apply 之前等一等而不是拒读。
    BEGIN
        PERFORM partdist.shard_mark_promotion_pending(loid::oid);
    EXCEPTION WHEN OTHERS THEN
        RETURN 0;
    END;
    RETURN 1;
END
$promox$;

COMMENT ON FUNCTION pg_raft_promote_prepare_ex(BIGINT, INTEGER, BOOLEAN) IS
    '升主前置（P7-N4 起 BGW 调这个）。p_force=false 与 pg_raft_promote_prepare 相同：没追平返回 0。p_force=true 由 BGW 在超过 pg_raft.promote_catchup_deadline_ms 后传入：仍尽力追一片，但不再以追平为前提，推进 WAL 位点/闭合 in-doubt/修分叉/认领照做，然后返回 1（可用性优先放行）；分叉或无副本仍返回 -1，兜底绕不过。';

CREATE OR REPLACE FUNCTION pg_raft_promote_prepare(
    p_group_id BIGINT,
    p_timeout_ms INTEGER DEFAULT 2000)
    RETURNS INTEGER
    LANGUAGE sql VOLATILE
AS $promow$
    -- P7-N4：逻辑搬进 pg_raft_promote_prepare_ex；保留原签名供运维与旧用例调用（不兜底）
    SELECT partdist.pg_raft_promote_prepare_ex(p_group_id, p_timeout_ms, false);
$promow$;

COMMENT ON FUNCTION pg_raft_promote_prepare(BIGINT, INTEGER) IS
    '升主前置：先查快路径分叉，再确认"无槽位"不是"带陈旧数据的旧主回归"（R-P4-15），然后把本节点该分片的物理回放追平到 Raft 已提交位点；追平后依次推进本地 WAL 插入位点越过 max_orig_lsn（T6.3b，不做则升主后写入会在一次本地崩溃后被 lsn<=PageGetLSN 跳过而消失）、闭合 in-doubt 分布式事务、认领无主 RUNNING 改判 ABORTED（T6.4，§6.6 第三支）。后三步均尽力而为、失败只 WARNING 不挡升主。返回 1=可上报，0=尚未就绪（可重试，超时后按可用性优先放行），-1=分叉或收到了却回放不了（永不放行，须重做物理基线）。';

-- ------------------------------------------------------------------
-- 快路径分叉检测（DTX_2PC_DESIGN.md §9.5，第 6 步 b）
-- ------------------------------------------------------------------
--
-- **要检测的窗口**：单分区（快路径）事务沿用 `[A] → quorum → [B]` 时序 ——
-- 记录与 COMMIT 标记先达组内多数派，leader 本地的 [B]（pg_wal 提交记录 fsync）
-- 之后才发生。leader 在这两步之间崩溃 ⇒ **组内认为已提交、leader 本地事务却
-- 中止** ⇒ 旧 leader 与自己的组分叉。
--
-- **怎么检测**：段流里的 COMMIT 标记是"本组认为这笔事务提交了"的凭据，
-- 而本地 CLOG 是"本节点认为它提交了没有"的凭据。两者对同一个 xid 给出相反
-- 答案，就是分叉的**直接证据**，不需要比对页面。
--
-- 只查**本节点写的**标记（gxid 高 16 位 = 本节点 Citus group id）：别的节点
-- 写的标记，其 xid 在本地 CLOG 里根本没有意义。
--
-- **从流尾往回扫，遇到第一个"本地确实提交了"的标记就停**：那笔事务的 [B]
-- 已经完成，比它更早的事务不可能停在 [A]-[B] 之间。所以扫描量与分叉深度同阶，
-- 正常情况下第一条就停。p_max_scan 只是防御性上限。
CREATE OR REPLACE FUNCTION pg_raft_check_fastpath_divergence(
    p_loid OID,
    p_max_scan INTEGER DEFAULT 200)
    RETURNS BIGINT
    LANGUAGE plpgsql VOLATILE    -- P7-N111：要等 prepared 事务、读的是实时事务状态
AS $div$
DECLARE
    tip      BIGINT;
    self_gid INTEGER;
    i        BIGINT;
    scanned  INTEGER := 0;
    ndiv     BIGINT  := 0;
    rec      RECORD;
    nid      INTEGER;
    lo       BIGINT;
    st       TEXT;
    cur_full BIGINT;
    full_xid BIGINT;
    is_prep  BOOLEAN;
    managed_prepare BOOLEAN;
    undecided BOOLEAN := false;  -- P7-N111：有标记的事务还在本机提交途中
    k        INTEGER;
BEGIN
    SELECT groupid INTO self_gid FROM pg_dist_local_group;
    IF self_gid IS NULL THEN RETURN 0; END IF;

    -- pg_xact_status 接的是 **xid8**（64 位 full xid），而 gxid 低位存的是
    -- 32 位 TransactionId。要按当前 epoch 还原，不能硬转：epoch 边界上
    -- 硬转会查到隔了一整个 epoch 的另一笔事务的判决。
    cur_full := pg_current_xact_id()::text::bigint;

    tip := partdist.get_partition_flush_lsn(p_loid);
    IF tip IS NULL OR tip <= 0 THEN RETURN 0; END IF;

    i := tip;
    WHILE i >= 1 AND scanned < p_max_scan LOOP
        scanned := scanned + 1;
        BEGIN
            SELECT r.flags, r.info, r.gxid, r.data INTO rec
              FROM partdist.partwal_read_record(p_loid, i) r;
        EXCEPTION WHEN OTHERS THEN
            EXIT;                       -- 读不出来（截断/损坏）：不再往前
        END;

        -- ★★ T7.14（P7-E3）2026-09-11：遇到**物理基线**即停 —— 它之前的记录
        --   已被基线取代，不可能再造成分叉。
        --
        --   为什么非加不可：此前本函数只管从流尾往前扫，**完全不看基线**。
        --   于是快路径分叉一旦发生就**没有任何归队路径** —— 重做物理基线之后
        --   判据依然是 1、promote_prepare 依然返回 -1（永不放行），该副本被
        --   永久判死，等于那个分片从此少一个副本。实测：基线发射成功
        --   （base_plsn=35）而 d 仍为 1。
        --   计划里"分叉是既成事实，**只有重做物理基线才行**"这句话，在本次
        --   实装前是**不成立**的 —— 基线做了也不消除。现在才名副其实。
        --
        --   判据是 FILESET_UPDATE(opcode=0x01) 且载荷 flags 含 FULL_BASELINE
        --   (0x0002)；载荷布局见 PartWALCtrlFilesetUpdate：nrels(4B) + flags(2B)，
        --   故 flags 在偏移 4 的两字节小端。基线之后 follower 从新游标起放，
        --   陈旧 COMMIT 标记永远不会被重放，所以"基线之前"确实与分叉无关。
        IF rec.flags = 4 AND rec.info = 1
           AND rec.data IS NOT NULL AND length(rec.data) >= 6
           AND ((get_byte(rec.data, 5) << 8) | get_byte(rec.data, 4)) & 2 <> 0 THEN
            EXIT;
        END IF;

        -- flags=2 MARKER, info=0 XLOG_XACT_COMMIT
        IF rec.flags = 2 AND rec.info = 0 THEN
            nid := (rec.gxid >> 48)::int;
            lo  := rec.gxid & ((1::bigint << 48) - 1);
            IF nid = self_gid AND lo > 0 THEN
                full_xid := cur_full - (cur_full % 4294967296) + lo;
                IF full_xid > cur_full THEN
                    full_xid := full_xid - 4294967296;   -- 属上一个 epoch
                END IF;
                BEGIN
                    st := pg_xact_status(full_xid::text::xid8);
                EXCEPTION WHEN OTHERS THEN
                    st := NULL;         -- xid 已过 CLOG 截断点：无从判定，跳过
                END;
                -- Read the original GXACT and its registration in the same
                -- snapshot. Native close may remove both between two SQL reads.
                is_prep := false;
                managed_prepare := false;
                IF st = 'in progress' THEN
                    SELECT count(*) > 0, coalesce(bool_or(
                        x.database = current_database() AND EXISTS (
                            SELECT FROM partdist.dtx_participant p
                            JOIN partdist.shard_identity s ON s.local_oid = p_loid
                                AND s.global_shard_id = ANY(p.gsids)
                            WHERE p.gid = x.gid AND p.dtxid > 0 AND p.coord_gsid > 0
                              AND p.gid ~ format('^shardpg_fc_%s_%s_[1-9][0-9]*$',
                                                 p.dtxid, p.coord_gsid)
                        )), false)
                    INTO is_prep, managed_prepare
                    FROM pg_catalog.pg_prepared_xacts x
                    WHERE x.transaction::text = lo::text;
                    IF is_prep AND NOT managed_prepare THEN
                        FOR k IN 1..15 LOOP
                            PERFORM pg_sleep(0.02);
                            st := pg_xact_status(full_xid::text::xid8);
                            EXIT WHEN st <> 'in progress';
                        END LOOP;
                    END IF;
                END IF;
                IF st IS NULL THEN
                    NULL;
                ELSIF st = 'committed' THEN
                    EXIT;               -- [B] 已完成，更早的不可能分叉
                -- An original first-shard participant may already have
                -- published its shard marker while native close is waiting
                -- for another shard. The registration identifies outstanding
                -- recovery work only; promotion still needs a terminal CLOG.
                ELSIF st = 'in progress' AND (NOT is_prep OR managed_prepare) THEN
                    undecided := true;  -- 本机事务提交途中：不计分叉，继续往前查更早的标记
                ELSE
                    ndiv := ndiv + 1;   -- 流说提交、本地说没有 ⇒ 分叉
                END IF;
            END IF;
        END IF;
        i := i - 1;
    END LOOP;

    -- ★ P7-N111：没有确凿的分叉、但有标记的事务还在本机提交途中 ⇒ NULL（尚未判定，调用方稍后再查）
    IF ndiv = 0 AND undecided THEN
        RETURN NULL;
    END IF;
    RETURN ndiv;
END
$div$;

COMMENT ON FUNCTION pg_raft_check_fastpath_divergence(OID, INTEGER) IS
    '检测快路径分叉：段流里本节点写的 COMMIT 标记，其 xid 在本地 CLOG 却不是 committed。返回分叉条数。0 表示检查通过。NULL 表示本机事务正在提交或已登记的原生分支仍在等待收尾，升主必须重试。';

-- BEGIN first_shard_decision.sql (keep in sync with standalone upgrade)
-- Run on every node after deploying the new pg_raft library, before enabling
-- first-shard coordination. The replicated index is installed by pg_partdist.
CREATE OR REPLACE FUNCTION partdist.dtx_choose_commit(
    p_coord_gsid bigint, p_dtxid bigint, p_participants bigint[]
) RETURNS integer LANGUAGE c STRICT VOLATILE
AS '$libdir/pg_raft', 'pg_raft_dtx_choose_commit';
CREATE OR REPLACE FUNCTION partdist.dtx_refresh(bigint)
RETURNS boolean LANGUAGE c STRICT VOLATILE
AS '$libdir/pg_raft', 'pg_raft_dtx_refresh';
REVOKE ALL ON FUNCTION partdist.dtx_refresh(bigint) FROM PUBLIC;
-- Foreground callers must not accept the best-effort refresh's false/busy result.
CREATE OR REPLACE FUNCTION partdist.dtx_refresh_required(bigint)
RETURNS boolean LANGUAGE c STRICT VOLATILE
AS '$libdir/pg_raft', 'pg_raft_dtx_refresh_required';
REVOKE ALL ON FUNCTION partdist.dtx_refresh_required(bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.dtx_choose_commit(bigint,bigint,bigint[]) FROM PUBLIC;
COMMENT ON FUNCTION partdist.dtx_choose_commit(bigint,bigint,bigint[]) IS
    'Replicate irrevocable COMMIT before requesting commit_ts. Returns 1 for COMMIT, 2 for an existing ABORT, NULL on a non-leader. No visibility is published until the timestamped decision is replicated.';
-- END first_shard_decision.sql
-- Projection of committed control-group allocation entries. This SQL table
-- does not itself grant a vote: group creation must revalidate the exact
-- index/term against the independent, committed control journal.
CREATE TABLE IF NOT EXISTS partdist.raft_group_genesis (
    group_id bigint PRIMARY KEY CHECK (group_id > 0),
    cluster_uuid uuid NOT NULL,
    generation numeric(20,0) NOT NULL CHECK (generation > 0),
    placement_node integer NOT NULL CHECK (placement_node BETWEEN 1 AND 65534),
    change_id uuid NOT NULL UNIQUE,
    control_index bigint NOT NULL UNIQUE CHECK (control_index > 0),
    control_term bigint NOT NULL CHECK (control_term > 0),
    state text NOT NULL DEFAULT 'allocated' CHECK (state IN ('allocated','deleted')),
    created_at timestamptz NOT NULL DEFAULT now(),
    deleted_at timestamptz,
    tombstone_index bigint,
    tombstone_term bigint,
    CHECK (generation = group_id::numeric + 1),
    CHECK ((state='allocated' AND deleted_at IS NULL AND tombstone_index IS NULL AND tombstone_term IS NULL)
        OR (state='deleted' AND deleted_at IS NOT NULL AND tombstone_index > control_index AND tombstone_term > 0))
);

COMMENT ON TABLE partdist.raft_group_genesis IS
    'Committed control-group allocation projection; verify independent Raft journal before voter/learner bootstrap.';

CREATE OR REPLACE FUNCTION partdist.raft_apply_group_allocate(
    p_payload jsonb, p_index bigint, p_term bigint)
RETURNS boolean LANGUAGE plpgsql AS $fn$
DECLARE
    v_keys integer;
    v_allowed boolean;
    v_gid bigint;
    v_uuid uuid;
    v_generation numeric(20,0);
    v_placement integer;
    v_change uuid;
    v_seen integer;
BEGIN
    IF p_index <= 0 OR p_term <= 0 OR jsonb_typeof(p_payload) IS DISTINCT FROM 'object' THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='invalid committed group allocation envelope';
    END IF;
    SELECT count(*), bool_and(k=ANY(ARRAY['group_id','cluster_uuid','generation','placement_node','change_id']))
      INTO v_keys,v_allowed FROM jsonb_object_keys(p_payload) AS keys(k);
    IF v_keys<>5 OR v_allowed IS DISTINCT FROM true OR
       (p_payload->>'group_id') !~ '^[1-9][0-9]*$' OR
       (p_payload->>'generation') !~ '^[1-9][0-9]*$' OR
       (p_payload->>'placement_node') !~ '^[1-9][0-9]*$' OR
       (p_payload->>'cluster_uuid') IS NULL OR
       (p_payload->>'change_id') IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='group allocation has missing or extra fields';
    END IF;
    v_gid := (p_payload->>'group_id')::bigint;
    v_generation := (p_payload->>'generation')::numeric(20,0);
    v_uuid := (p_payload->>'cluster_uuid')::uuid;
    v_placement := (p_payload->>'placement_node')::integer;
    v_change := (p_payload->>'change_id')::uuid;
    -- A historical allocation must replay even if its placement is now down
    -- or removed. Liveness/eligibility belongs to the proposer and later
    -- membership state, not to this deterministic state-machine projection.
    IF v_gid <= 0 OR v_generation <> v_gid::numeric+1 OR
       v_uuid::text <> partdist.pg_raft_cluster_uuid() OR
       v_change = '00000000-0000-0000-0000-000000000000'::uuid OR
       v_placement NOT BETWEEN 1 AND 65534 THEN
        RAISE EXCEPTION USING ERRCODE='22023',
            MESSAGE='group allocation identity, placement, or generation is invalid';
    END IF;
    -- Reconciliation scans the committed journal repeatedly. An exact
    -- projection needs no UPDATE, WAL traffic, or row lock each round.
    IF EXISTS (
        SELECT 1 FROM partdist.raft_group_genesis g
        WHERE g.group_id=v_gid AND g.cluster_uuid=v_uuid
          AND g.generation=v_generation AND g.placement_node=v_placement
          AND g.change_id=v_change AND g.control_index=p_index
          AND g.control_term=p_term AND g.state='allocated'
    ) THEN
        RETURN true;
    END IF;
    INSERT INTO partdist.raft_group_genesis
        (group_id,cluster_uuid,generation,placement_node,change_id,control_index,control_term)
    VALUES (v_gid,v_uuid,v_generation,v_placement,v_change,p_index,p_term)
    ON CONFLICT (group_id) DO UPDATE SET group_id=EXCLUDED.group_id
    WHERE raft_group_genesis.cluster_uuid=EXCLUDED.cluster_uuid
      AND raft_group_genesis.generation=EXCLUDED.generation
      AND raft_group_genesis.placement_node=EXCLUDED.placement_node
      AND raft_group_genesis.change_id=EXCLUDED.change_id
      AND raft_group_genesis.control_index=EXCLUDED.control_index
      AND raft_group_genesis.control_term=EXCLUDED.control_term
      AND raft_group_genesis.state='allocated';
    GET DIAGNOSTICS v_seen=ROW_COUNT;
    IF v_seen<>1 THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='conflicting committed group allocation; refusing to replace genesis';
    END IF;
    RETURN true;
END $fn$;

REVOKE ALL ON FUNCTION partdist.raft_apply_group_allocate(jsonb,bigint,bigint) FROM PUBLIC;

-- Evidence only: this does not authorize group bootstrap or voting.
CREATE OR REPLACE FUNCTION partdist.pg_raft_verify_group_allocation(p_group_id bigint)
RETURNS boolean AS '$libdir/pg_raft', 'pg_raft_verify_group_allocation'
LANGUAGE C STRICT;
REVOKE ALL ON FUNCTION partdist.pg_raft_verify_group_allocation(bigint) FROM PUBLIC;

-- Leader request and worker-local status for a committed allocation. The
-- client owns the UUID and must reuse it after a timeout or unknown result.
CREATE OR REPLACE FUNCTION partdist.pg_raft_request_group_allocation(
    p_group_id bigint, p_placement_node integer, p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_request_group_allocation'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_allocation_status(
    p_group_id bigint, p_placement_node integer, p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_allocation_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_request_group_allocation(bigint,integer,uuid),
              partdist.pg_raft_group_allocation_status(bigint,integer,uuid) FROM PUBLIC;

-- Standalone worker-local setup for the placement named by an exact committed
-- control allocation. It verifies an initially empty physical shard and
-- creates RLI, baseline, descriptor and hardstate evidence. The result is
-- deliberately nonvoting; learners, member promotion and DDL remain gated.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_bootstrap_allocated(p_group_id bigint)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_bootstrap_allocated'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_bootstrap_allocated(bigint) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_bootstrap_allocated(bigint) IS
    'Prepare only the allocation-designated empty local placement durably; no voting or route admission.';

-- Run in a separate autocommit maintenance session; this does not grant votes.
CREATE OR REPLACE FUNCTION partdist.pg_raft_reconcile_group_allocations(p_limit integer)
RETURNS integer AS '$libdir/pg_raft', 'pg_raft_reconcile_group_allocations'
LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.pg_raft_reconcile_group_allocations(integer) FROM PUBLIC;

-- Local durable-file evidence only. Committed configuration and physical
-- baseline are separate prerequisites; this function grants no membership.
CREATE OR REPLACE FUNCTION partdist.pg_raft_local_incarnation_status(p_group_id bigint)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_local_incarnation_status'
LANGUAGE C STRICT STABLE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_local_incarnation_status(bigint) FROM PUBLIC;
-- Read-only control genesis evidence; no learner readiness or vote grant.
CREATE OR REPLACE FUNCTION partdist.pg_raft_membership_status(p_group_id bigint)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_membership_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_membership_status(bigint) FROM PUBLIC;
-- Returns the locally durable CONFIG index; commitment/readiness must be
-- observed separately. A retry must reuse the same request UUID.
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_add_learner(p_node integer, p_request uuid)
RETURNS bigint AS '$libdir/pg_raft', 'pg_raft_control_add_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_add_learner(integer,uuid) FROM PUBLIC;
-- Diagnostic/rebuildable projection only. A vote must NEVER be granted from
-- these rows: authorization requires the same identity transition from the
-- durably committed control RDL and a validated common genesis certificate.
CREATE TABLE IF NOT EXISTS partdist.raft_node_identity_meta (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    cluster_uuid uuid NOT NULL,
    genesis jsonb NOT NULL,
    last_index bigint NOT NULL DEFAULT 0 CHECK (last_index >= 0),
    last_term bigint NOT NULL DEFAULT 0 CHECK (last_term >= 0),
    CHECK ((last_index = 0) = (last_term = 0))
);
CREATE TABLE IF NOT EXISTS partdist.raft_node_identity_current (
    node_id integer PRIMARY KEY CHECK (node_id BETWEEN 1 AND 65534),
    cluster_uuid uuid NOT NULL,
    system_identifier numeric(20,0) NOT NULL CHECK (system_identifier BETWEEN 1 AND 18446744073709551615),
    incarnation uuid NOT NULL CHECK (incarnation <> '00000000-0000-0000-0000-000000000000'::uuid),
    state text NOT NULL CHECK (state IN ('staging','active','retired')),
    last_index bigint NOT NULL CHECK (last_index >= 0),
    last_term bigint NOT NULL CHECK (last_term >= 0),
    CHECK ((last_index = 0) = (last_term = 0))
);
CREATE TABLE IF NOT EXISTS partdist.raft_node_identity_used (
    incarnation uuid PRIMARY KEY,
    system_identifier numeric(20,0) NOT NULL UNIQUE,
    node_id integer NOT NULL,
    first_index bigint NOT NULL CHECK (first_index >= 0)
);
CREATE TABLE IF NOT EXISTS partdist.raft_node_identity_events (
    request_id uuid PRIMARY KEY,
    control_index bigint NOT NULL UNIQUE CHECK (control_index > 0),
    control_term bigint NOT NULL CHECK (control_term > 0),
    payload jsonb NOT NULL
);
REVOKE ALL ON partdist.raft_node_identity_meta, partdist.raft_node_identity_current,
              partdist.raft_node_identity_used, partdist.raft_node_identity_events FROM PUBLIC;

-- Invoker must derive p_nodes from a separately verified common certificate.
-- This function cannot verify that certificate or authorize a peer.
CREATE OR REPLACE FUNCTION partdist.raft_seed_node_identity_projection(p_cluster uuid, p_nodes jsonb)
RETURNS boolean LANGUAGE plpgsql AS $fn$
DECLARE
    item jsonb;
    node integer;
    sid numeric;
    incarnation_id uuid;
    previous integer := 0;
    ids text := '';
    existing partdist.raft_node_identity_meta%ROWTYPE;
BEGIN
    IF p_cluster IS NULL OR p_cluster::text <> partdist.pg_raft_cluster_uuid()
       OR jsonb_typeof(p_nodes) <> 'array' OR jsonb_array_length(p_nodes) NOT BETWEEN 1 AND 32 THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='invalid node-identity genesis projection';
    END IF;
    SELECT * INTO existing FROM partdist.raft_node_identity_meta WHERE singleton FOR UPDATE;
    IF FOUND THEN
        IF existing.cluster_uuid=p_cluster AND existing.genesis=p_nodes THEN RETURN true; END IF;
        RAISE EXCEPTION USING ERRCODE='23505', MESSAGE='conflicting node-identity genesis projection';
    END IF;
    INSERT INTO partdist.raft_node_identity_meta(singleton,cluster_uuid,genesis)
    VALUES(true,p_cluster,p_nodes);
    FOR item IN SELECT value FROM jsonb_array_elements(p_nodes) LOOP
        IF jsonb_typeof(item) <> 'object' OR (SELECT count(*) FROM jsonb_object_keys(item)) <> 3
           OR coalesce(item->>'node_id','') !~ '^[1-9][0-9]{0,4}$'
           OR coalesce(item->>'system_identifier','') !~ '^[1-9][0-9]{0,19}$' THEN
            RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='invalid genesis node identity';
        END IF;
        node := (item->>'node_id')::integer;
        sid := (item->>'system_identifier')::numeric;
        incarnation_id := (item->>'incarnation')::uuid;
        IF node NOT BETWEEN 1 AND 65534 OR node <= previous OR sid > 18446744073709551615
           OR incarnation_id IS NULL OR incarnation_id='00000000-0000-0000-0000-000000000000'::uuid THEN
            RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='invalid, duplicate or unordered genesis node identity';
        END IF;
        previous:=node; ids:=ids || CASE WHEN ids='' THEN '' ELSE ',' END || node::text;
        INSERT INTO partdist.raft_node_identity_used VALUES (incarnation_id,sid,node,0);
        INSERT INTO partdist.raft_node_identity_current(node_id,cluster_uuid,system_identifier,incarnation,state,last_index,last_term) VALUES (node,p_cluster,sid,incarnation_id,'active',0,0);
    END LOOP;
    IF ids <> partdist.pg_raft_bootstrap_voters() THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='genesis identities do not match immutable bootstrap voter IDs';
    END IF;
    RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.raft_seed_node_identity_projection(uuid,jsonb) FROM PUBLIC;

ALTER TABLE partdist.raft_node_identity_current ADD COLUMN IF NOT EXISTS hostname text;
ALTER TABLE partdist.raft_node_identity_current ADD COLUMN IF NOT EXISTS port integer;

-- Called only for committed OP_NODE_IDENTITY entries with exact RDL index and
-- term. Authorization and event ordering must be proved against the journal;
-- transactional visibility of this projection is never a quorum certificate.
CREATE OR REPLACE FUNCTION partdist.raft_apply_node_identity(p jsonb, p_index bigint, p_term bigint)
RETURNS boolean LANGUAGE plpgsql AS $fn$
DECLARE
    meta partdist.raft_node_identity_meta%ROWTYPE;
    current_node partdist.raft_node_identity_current%ROWTYPE;
    previous partdist.raft_node_identity_events%ROWTYPE;
    node integer;
    sid numeric;
    incarnation_id uuid;
    v_request_id uuid;
    cluster_id uuid;
    event_kind text;
    active_count integer;
BEGIN
    IF p IS NULL OR p_index IS NULL OR p_term IS NULL OR p_index<=0 OR p_term<=0 OR jsonb_typeof(p)<>'object'
       OR (SELECT count(*) FROM jsonb_object_keys(p))<>(CASE WHEN p->>'kind'='address' THEN 8 ELSE 6 END)
       OR coalesce(p->>'node_id','') !~ '^[1-9][0-9]{0,4}$'
       OR coalesce(p->>'system_identifier','') !~ '^[1-9][0-9]{0,19}$' THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='invalid node-identity event';
    END IF;
    node:=(p->>'node_id')::integer;sid:=(p->>'system_identifier')::numeric;
    cluster_id:=(p->>'cluster_uuid')::uuid;incarnation_id:=(p->>'incarnation')::uuid;
    v_request_id:=(p->>'request_id')::uuid;event_kind:=p->>'kind';
    IF node NOT BETWEEN 1 AND 65534 OR sid>18446744073709551615 OR cluster_id IS NULL
       OR incarnation_id IS NULL OR v_request_id IS NULL
       OR incarnation_id='00000000-0000-0000-0000-000000000000'::uuid
       OR v_request_id='00000000-0000-0000-0000-000000000000'::uuid
       OR event_kind NOT IN ('stage','activate','retire','address') OR event_kind IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='invalid node-identity event fields';
    END IF;
    SELECT * INTO meta FROM partdist.raft_node_identity_meta WHERE singleton FOR UPDATE;
    IF NOT FOUND OR meta.cluster_uuid<>cluster_id OR cluster_id::text<>partdist.pg_raft_cluster_uuid() THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='verified node-identity genesis projection is unavailable';
    END IF;
    SELECT * INTO previous FROM partdist.raft_node_identity_events e WHERE e.request_id=v_request_id;
    IF FOUND THEN
        IF previous.control_index=p_index AND previous.control_term=p_term AND previous.payload=p THEN RETURN true; END IF;
        RAISE EXCEPTION USING ERRCODE='23505', MESSAGE='node-identity request UUID was reused';
    END IF;
    IF p_index<=meta.last_index OR p_term<meta.last_term THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='node-identity event is out of committed-log order';
    END IF;
    SELECT * INTO current_node FROM partdist.raft_node_identity_current WHERE node_id=node FOR UPDATE;
    IF event_kind='stage' THEN
        IF FOUND AND current_node.state<>'retired' THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='node ID is not retired';
        END IF;
        SELECT count(*) INTO active_count FROM partdist.raft_node_identity_current WHERE state<>'retired';
        IF active_count>=32 THEN
            RAISE EXCEPTION USING ERRCODE='54000', MESSAGE='node identity capacity exhausted';
        END IF;
        INSERT INTO partdist.raft_node_identity_used VALUES (incarnation_id,sid,node,p_index);
        INSERT INTO partdist.raft_node_identity_current(node_id,cluster_uuid,system_identifier,incarnation,state,last_index,last_term) VALUES (node,cluster_id,sid,incarnation_id,'staging',p_index,p_term)
        ON CONFLICT (node_id) DO UPDATE SET cluster_uuid=EXCLUDED.cluster_uuid,
            system_identifier=EXCLUDED.system_identifier,incarnation=EXCLUDED.incarnation,
            state=EXCLUDED.state,last_index=EXCLUDED.last_index,last_term=EXCLUDED.last_term,
            hostname=NULL,port=NULL;
    ELSIF event_kind='address' THEN
        IF NOT FOUND OR (current_node.state<>'staging' AND NOT
               (current_node.state='active' AND current_node.last_index=0 AND current_node.last_term=0))
           OR current_node.cluster_uuid<>cluster_id
           OR current_node.system_identifier<>sid OR current_node.incarnation<>incarnation_id
           OR current_node.hostname IS NOT NULL OR current_node.port IS NOT NULL
           OR coalesce(p->>'hostname','') !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
           OR coalesce(p->>'port','') !~ '^[1-9][0-9]{0,4}$'
           OR (p->>'port')::integer>65535 THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='node address does not match an unaddressed staged or initial genesis identity';
        END IF;
        IF EXISTS (SELECT 1 FROM partdist.raft_node_identity_current n
                   WHERE n.hostname=p->>'hostname' AND n.port=(p->>'port')::integer) THEN
            RAISE EXCEPTION USING ERRCODE='23505', MESSAGE='node endpoint is already reserved';
        END IF;
        UPDATE partdist.raft_node_identity_current
        SET hostname=p->>'hostname',port=(p->>'port')::integer,last_index=p_index,last_term=p_term
        WHERE node_id=node;
    ELSE
        IF NOT FOUND OR current_node.cluster_uuid<>cluster_id OR current_node.system_identifier<>sid
           OR current_node.incarnation<>incarnation_id OR current_node.state='retired'
           OR (event_kind='activate' AND current_node.state<>'staging') THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='node-identity transition does not match the current incarnation';
        END IF;
        UPDATE partdist.raft_node_identity_current SET state=CASE WHEN event_kind='activate' THEN 'active' ELSE 'retired' END,
            last_index=p_index,last_term=p_term WHERE node_id=node;
    END IF;
    INSERT INTO partdist.raft_node_identity_events VALUES(v_request_id,p_index,p_term,p);
    UPDATE partdist.raft_node_identity_meta SET last_index=p_index,last_term=p_term WHERE singleton;
    RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.raft_apply_node_identity(jsonb,bigint,bigint) FROM PUBLIC;

-- Install only with the matching binary and explicitly initialized local identity.
CREATE OR REPLACE FUNCTION partdist.pg_raft_node_identity_status()
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_raft_node_identity_status'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_node_identity_status() FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_stage_node_identity(integer,text,uuid,uuid)
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_raft_stage_node_identity'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_stage_node_identity(integer,text,uuid,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_register_node_address(integer,text,uuid,text,integer,uuid)
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_raft_register_node_address'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_register_node_address(integer,text,uuid,text,integer,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_activate_node_identity(integer,text,uuid,uuid)
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_raft_activate_node_identity'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_activate_node_identity(integer,text,uuid,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_control_promote_learner(p_node integer, p_request uuid)
RETURNS bigint AS 'MODULE_PATHNAME', 'pg_raft_control_promote_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_promote_learner(integer,uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_remove_voter(p_node integer, p_request uuid)
RETURNS bigint AS 'MODULE_PATHNAME', 'pg_raft_control_remove_voter'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_remove_voter(integer,uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_finalize(p_request uuid)
RETURNS bigint AS 'MODULE_PATHNAME', 'pg_raft_control_finalize'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_finalize(uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_control_membership_request_status(p_request uuid)
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_raft_control_membership_request_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_membership_request_status(uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_membership_request_status(p_group_id bigint, p_request uuid)
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_raft_group_membership_request_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_membership_request_status(bigint,uuid) FROM PUBLIC;
-- Diagnostic only: a committed data fence does not authorize source deletion
-- until the cross-group routing and source receipt protocol is established.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_cleanup_fence_status(p_group_id bigint, p_request text)
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_raft_group_cleanup_fence_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_cleanup_fence_status(bigint,text) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_replication_protocol()
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_raft_replication_protocol'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_replication_protocol() FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_local_history_observation(p_sequence bigint DEFAULT NULL)
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_raft_local_history_observation'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_local_history_observation(bigint) FROM PUBLIC;
-- The caller must first stop all old postmasters and business traffic. This
-- node-local marker does not itself prove that the group was quiescent.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_cleanup_fence_capability(
 p_group_id bigint, p_generation bigint, p_config_index bigint,
 p_config_term bigint, p_postmaster_start timestamptz, p_enable boolean)
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_raft_group_cleanup_fence_capability'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_cleanup_fence_capability(bigint,bigint,bigint,bigint,timestamptz,boolean) FROM PUBLIC;
-- Local durable format marker only; it does not authorize a DTX driver.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_dtx_driver_capability(
 p_group_id bigint, p_generation bigint, p_config_index bigint,
 p_config_term bigint, p_postmaster_start timestamptz)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_dtx_driver_capability'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_dtx_driver_capability(bigint,bigint,bigint,bigint,timestamptz) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_anchor_capability(
 p_config_index bigint, p_config_term bigint, p_postmaster_start timestamptz, p_enable boolean)
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_raft_control_anchor_capability'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_anchor_capability(bigint,bigint,timestamptz,boolean) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_cleanup_fence_voters(p_group_id bigint)
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_raft_group_cleanup_fence_voters'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_cleanup_fence_voters(bigint) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_verify_committed_parwal(
 p_partition oid, p_plsn bigint, p_orig_lsn pg_lsn, p_rmid integer, p_info integer,
 p_flags integer, p_gxid bigint, p_data bytea)
RETURNS bigint AS 'MODULE_PATHNAME', 'pg_raft_verify_committed_parwal'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_verify_committed_parwal(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_add_learner(p_group_id bigint, p_node integer, p_request uuid)
RETURNS bigint AS 'MODULE_PATHNAME', 'pg_raft_group_add_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_add_learner(bigint,integer,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_service_connectivity()
RETURNS jsonb AS 'MODULE_PATHNAME', 'pg_raft_service_connectivity'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_service_connectivity() FROM PUBLIC;

-- Install with the matching binary. This discovers existing, authorized
-- local replica slots; the result is not voter admission or data readiness.
CREATE OR REPLACE FUNCTION partdist.pg_raft_restore_local_replicas()
RETURNS integer AS '$libdir/pg_raft', 'pg_raft_restore_local_replicas'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_restore_local_replicas() FROM PUBLIC;

-- Read-only lifetime diagnostics, installed with the matching binary.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_lifetime_status(bigint)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_lifetime_status'
LANGUAGE C VOLATILE STRICT PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_lifetime_status(bigint) FROM PUBLIC;

-- Expected-term retry: positive means committed; zero means unconfirmed.
-- This NOOP barrier does not grant membership or prove fresh quorum liveness.
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_term_barrier(bigint)
RETURNS bigint AS '$libdir/pg_raft', 'pg_raft_control_term_barrier'
LANGUAGE C VOLATILE STRICT PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_term_barrier(bigint) FROM PUBLIC;

-- Positive means a current-term committed read floor and a majority replying
-- to this call in the same effective configuration. Zero is unconfirmed.
-- This is a point-in-time barrier, not a lease or physical recovery proof.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_read_barrier(bigint,bigint)
RETURNS bigint AS '$libdir/pg_raft', 'pg_raft_group_read_barrier'
LANGUAGE C VOLATILE STRICT PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_read_barrier(bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_control_accept_prefix(
    certificate bytea, sender integer, target integer, term bigint, prefix bytea)
RETURNS text LANGUAGE c VOLATILE
AS '$libdir/pg_raft', 'pg_raft_control_accept_prefix';
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_prefix_evidence()
RETURNS bytea LANGUAGE c VOLATILE
AS '$libdir/pg_raft', 'pg_raft_control_prefix_evidence';
REVOKE ALL ON FUNCTION partdist.pg_raft_control_accept_prefix(bytea, integer, integer, bigint, bytea),
    partdist.pg_raft_control_prefix_evidence() FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_control_state_image()
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_control_state_image'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_state_image() FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_control_state_image() IS
'Capture the committed control request receipts, membership and routing, allocation and activation projections at one applied boundary. Capture does not compact a log or install a data replica.';

CREATE OR REPLACE FUNCTION partdist.pg_raft_control_state_snapshot()
RETURNS bytea AS '$libdir/pg_raft','pg_raft_control_state_snapshot'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_state_snapshot() FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_control_state_snapshot() IS
'Capture a control projection and its native identity checkpoint at one committed cut.';

CREATE OR REPLACE FUNCTION partdist.pg_raft_control_state_snapshot_matches(candidate bytea)
RETURNS boolean AS '$libdir/pg_raft','pg_raft_control_state_snapshot_matches'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_state_snapshot_matches(bytea) FROM PUBLIC;

-- One receiver-owned, WAL-logged staging slot. Publishing or replacing this
-- row never advances Raft, truncates the old prefix, or grants a vote.
CREATE TABLE IF NOT EXISTS partdist.control_snapshot_stage (
    singleton boolean PRIMARY KEY CHECK (singleton),
    cluster_uuid uuid NOT NULL,
    receiver_node integer NOT NULL,
    receiver_incarnation uuid NOT NULL,
    system_identifier text NOT NULL,
    database_oid oid NOT NULL,
    included_index bigint NOT NULL CHECK (included_index > 0),
    included_term bigint NOT NULL CHECK (included_term > 0),
    image bytea NOT NULL
);
REVOKE ALL ON TABLE partdist.control_snapshot_stage FROM PUBLIC;
CREATE TABLE IF NOT EXISTS partdist.control_snapshot_active
    (LIKE partdist.control_snapshot_stage INCLUDING ALL);
REVOKE ALL ON TABLE partdist.control_snapshot_active FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_activate_control_snapshot(candidate bytea)
RETURNS bigint AS '$libdir/pg_raft','pg_raft_activate_control_snapshot'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_activate_control_snapshot(bytea) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_activate_control_snapshot(bytea) IS
'Activate an independently committed, locally matched control snapshot on its receiving management database. Retry the same bytes to confirm the current installed cut.';
CREATE OR REPLACE FUNCTION partdist.pg_raft_stage_control_snapshot(candidate bytea)
RETURNS bigint AS '$libdir/pg_raft','pg_raft_stage_control_snapshot'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_stage_control_snapshot(bytea) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_stage_control_snapshot(bytea) IS
'Return the staged control index after local validation. The staging row is durable on standalone transaction commit and does not activate the snapshot.';


CREATE OR REPLACE FUNCTION partdist.pg_raft_group_admit_initial(p_group_id bigint)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_admit_initial'
LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_admit_initial(bigint) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_admit_initial(bigint) IS
'Explicit, idempotent admission of the allocated never-voted empty initial placement; verifies physical baseline/RLI/allocation and independently persists admission before voting. Not a learner-rejoin API.';

CREATE OR REPLACE FUNCTION partdist.pg_raft_data_prefix_evidence(p_group_id bigint, p_target integer, p_invitation uuid)
RETURNS bytea AS '$libdir/pg_raft', 'pg_raft_data_prefix_evidence'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_data_prefix_evidence(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_data_prefix_evidence(bigint,integer,uuid) IS
'Exact committed retained data-log prefix for the latest learner invitation, bound to group generation/source/target/current term. Includes captured ParWAL bytes only; not PG WAL or a physical snapshot. Does not activate target storage or grant voting rights. Maximum 16 MiB and 65536 entries.';

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_stage_learner(p_group_id bigint, p_source integer, p_invitation uuid)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_stage_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_stage_learner(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_stage_learner(bigint,integer,uuid) IS
'Authenticated target-side pull of the exact committed learner invitation and RDL/ParWAL prefix. Durably records STAGING intent and immutable prefix receipt with idempotent retry. Does not create or activate a physical replica, vote, route, or authorize cleanup.';

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_import_learner(bigint,integer,uuid)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_import_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_import_learner(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_import_learner(bigint,integer,uuid) IS
'Import an authenticated committed source prefix into a never-voted STAGING learner with previously committed schema origin; independently persists RDL and exact physical ParWAL bytes. No physical baseline/apply, activation, voting or cleanup claim. Retry the same invitation after an unknown result.';

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_prepare_learner_baseline(bigint,integer,uuid)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_prepare_learner_baseline'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_prepare_learner_baseline(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_prepare_learner_baseline(bigint,integer,uuid) IS
'On the current data leader, verify the exact learner invitation and emit a targeted maintenance-lock physical baseline if its first complete FULL/END is not yet committed. Repeat alone with the same UUID to verify completion; lost replies require status/retry, not cleanup. Source emission alone grants no target admission or voting.';

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_learner_admission_status(bigint,integer,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_learner_admission_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_learner_admission_status(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_learner_admission_status(bigint,integer,uuid) IS
'Observe the independently persisted admission receipt under the original incarnation and invitation. A recorded receipt requires resuming admission, not reimporting a baseline. This observation alone grants no activation, vote, route or cleanup authority.';
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_admit_learner(bigint,integer,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_admit_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_admit_learner(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_admit_learner(bigint,integer,uuid) IS
'Admit the exact never-voted learner only after its independently durable descriptor/ParWAL prefix, physical FULL/END baseline, replay checkpoint and relation mapping agree. Persist activation receipt, historical participation and initial nonvoting hardstate before ACTIVE publication; same-invitation retry preserves unknown outcomes. This does not promote membership, change routing or permit source cleanup.';

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_learner_readiness(bigint,integer,bigint,bigint,bigint,bigint,bigint)
RETURNS jsonb AS 'MODULE_PATHNAME','pg_raft_group_learner_readiness'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_learner_readiness(bigint,integer,bigint,bigint,bigint,bigint,bigint) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_verify_learner(bigint,integer)
RETURNS jsonb AS 'MODULE_PATHNAME','pg_raft_group_verify_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_verify_learner(bigint,integer) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_verify_learner(bigint,integer) IS
'Fresh authenticated fixed-prefix ACK plus target baseline, ParWAL, RDL, configuration, SQL apply and durable physical replay verification; source term/configuration/prefix are rechecked after the remote call. This observation grants no votes or cleanup authority and must be repeated by an actual membership transition.';

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_promote_learner(bigint,integer,uuid)
RETURNS bigint AS 'MODULE_PATHNAME','pg_raft_group_promote_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_promote_learner(bigint,integer,uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_remove_voter(bigint,integer,uuid)
RETURNS bigint AS 'MODULE_PATHNAME','pg_raft_group_remove_voter'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_remove_voter(bigint,integer,uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_finalize(bigint,uuid)
RETURNS bigint AS 'MODULE_PATHNAME','pg_raft_group_finalize'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_finalize(bigint,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_promote_learner(bigint,integer,uuid) IS
'Append a request-bound JOINT only after fresh authenticated fixed-prefix learner ACK, baseline/ParWAL/RDL/replay proof, and unchanged source term/configuration/target incarnation. Positive index is committed; zero is unknown. Finalize with the same UUID. Does not change business routing or authorize source deletion.';

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_local_primary_ready(bigint,oid,bigint)
RETURNS boolean AS '$libdir/pg_raft','pg_raft_group_local_primary_ready'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_local_primary_ready(bigint,oid,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_registered_node_identity(integer)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_registered_node_identity'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_registered_node_identity(integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_replica_readiness(bigint,integer,bigint,bigint,bigint,bigint,bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_replica_readiness'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_replica_readiness(bigint,integer,bigint,bigint,bigint,bigint,bigint) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_verify_replicas(bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_verify_replicas'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_verify_replicas(bigint) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_verify_replicas(bigint) IS
'Fresh fixed-prefix physical recovery verification for all committed voting replicas. This observation changes no membership, routing or source storage; callers must serialize and revalidate before subsequent transitions.';

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_prepare_original_baseline(bigint,integer,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_prepare_original_baseline'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_prepare_original_baseline(bigint,integer,uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_original_replay_plan(bigint,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_original_replay_plan'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_original_replay_plan(bigint,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_original_replay_status(bigint,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_original_replay_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_original_replay_status(bigint,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_replay_follower_batch(bigint)
RETURNS integer AS '$libdir/pg_raft','pg_raft_replay_follower_batch' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.pg_raft_replay_follower_batch(bigint) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_replay_follower_batch(bigint,integer)
RETURNS bigint[] AS '$libdir/pg_raft','pg_raft_follower_batch_report' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.pg_raft_replay_follower_batch(bigint,integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_local_recovery_status(bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_local_recovery_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_local_recovery_status(bigint) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_local_recovery_status(bigint) IS
'Local recovery observation using the actual voting-admission physical verifier: committed incarnation/baseline, RDL/ParWAL, configuration and durable replay or local leader epoch. Requires standalone autocommit; removed replicas cannot certify readiness. Grants neither membership nor cleanup authorization.';

-- Runtime fence only: committed FINAL removal, durable incarnation retirement,
-- holder drain and slot release. Physical files and history remain intact.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_retire_removed(bigint,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_retire_removed'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_retire_removed(bigint,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_node_retirement_status()
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_node_retirement_status'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_node_retirement_status() FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_retire_removed(uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_control_retire_removed'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_retire_removed(uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_reconcile_handover_warning(bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_reconcile_handover_warning'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_reconcile_handover_warning(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_retire_node_identity(integer,text,uuid,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_retire_node_identity'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_retire_node_identity(integer,text,uuid,uuid) FROM PUBLIC;

-- Read only the identity-validated, CRC-checked committed RDL prefix.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_committed_data(bigint,bigint,bigint)
RETURNS TABLE(plsn bigint,info integer,flags integer,record_hex text)
AS '$libdir/pg_raft','pg_raft_group_committed_data'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_committed_data(bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_committed_records(bigint,bigint,bigint)
RETURNS TABLE(plsn bigint,info integer,flags integer,record_hex text,descriptor jsonb)
AS '$libdir/pg_raft','pg_raft_group_committed_records'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_committed_records(bigint,bigint,bigint) FROM PUBLIC;

-- Exact original physical writer; full durable-prefix validation is retained.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_committed_writer_records(bigint,bigint,bigint,bigint)
RETURNS TABLE(plsn bigint,info integer,flags integer,record_hex text,descriptor jsonb)
AS '$libdir/pg_raft','pg_raft_group_committed_writer_records'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_committed_writer_records(bigint,bigint,bigint,bigint) FROM PUBLIC;

-- Only a post-validation output filter; selected records still require
-- exact physical ParWAL and canonical transaction decision verification.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_committed_prepare_candidates(bigint,bigint,bigint)
RETURNS TABLE(plsn bigint,info integer,flags integer,record_hex text,descriptor jsonb)
AS '$libdir/pg_raft','pg_raft_group_committed_prepare_candidates'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_committed_prepare_candidates(bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_committed_dtx(bigint,bigint,bigint)
RETURNS TABLE(plsn bigint,info integer,flags integer,record_hex text)
AS '$libdir/pg_raft','pg_raft_group_committed_dtx'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_committed_dtx(bigint,bigint,bigint) FROM PUBLIC;

-- Read-only observation or proof-bearing warning archival; never grants membership.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_reconcile_handover_warning_from_peer(bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_reconcile_handover_warning_from_peer'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_reconcile_handover_warning_from_peer(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_repair_abort_metadata(bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_repair_abort_metadata'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_repair_abort_metadata(bigint) FROM PUBLIC;

-- Complete node inventory from one verified committed identity prefix.
CREATE OR REPLACE FUNCTION partdist.pg_raft_registered_node_identities()
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_registered_node_identities'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_registered_node_identities() FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_service_ready(bigint)
RETURNS boolean AS '$libdir/pg_raft','pg_raft_group_service_ready'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_service_ready(bigint) FROM PUBLIC;

-- Re-enable only an established follower whose physical state can be derived
-- from its authenticated retained log. Keeps the old checkpoint and warning.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_resume_verified_replay(bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_resume_verified_replay'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_resume_verified_replay(bigint) FROM PUBLIC;

-- Connection authentication facts alone never prove a node's current
-- authorization or freshness of the local control-group prefix.
CREATE OR REPLACE FUNCTION partdist.pg_raft_connection_auth_observation()
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_connection_auth_observation'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_connection_auth_observation() FROM PUBLIC;

-- Matching binary required on every control voter. This is initial metadata
-- enrollment, not existing-data upgrade, worker activation or data readiness.
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_database_format(
 p_config_index bigint,p_config_term bigint,p_postmaster_start timestamptz,p_enable boolean)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_control_database_format'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_raft_database_bind_probe(p_request uuid,p_database uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_database_bind_probe'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_raft_database_bind_probe_end(p_request uuid)
RETURNS void AS '$libdir/pg_raft','pg_raft_database_bind_probe_end'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_bind_database(p_node integer,p_database uuid,p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_control_bind_database'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_database_format(bigint,bigint,timestamptz,boolean) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_database_bind_probe(uuid,uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_database_bind_probe_end(uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_bind_database(integer,uuid,uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_database_binding(p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_database_binding'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_database_binding(uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_catchup(p_node integer)
RETURNS bigint AS '$libdir/pg_raft','pg_raft_control_catchup'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_catchup(integer) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_recovery_database_binding()
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_recovery_database_binding'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_recovery_database_binding() FROM PUBLIC;
-- Exact native DB_BIND/RLI identity classification used by Citus itself.
-- This observation never authorizes a creation task or grants disabled mode.
CREATE OR REPLACE FUNCTION partdist.pg_raft_citus_database_state(oid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_citus_database_state'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_citus_database_state(oid) FROM PUBLIC;
-- Install with the matching binary on every control voter and data worker.
-- History publication is metadata only; staging grants no physical CREATE,
-- data-group membership, write/read service or replica-cleanup permission.
CREATE OR REPLACE FUNCTION partdist.pg_raft_local_history_probe(p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_local_history_probe'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_anchor_local_history(p_node integer,p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_control_anchor_local_history'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_stage_allocated(p_group bigint,p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_stage_allocated'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_local_history_probe(uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_anchor_local_history(integer,uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_stage_allocated(bigint,uuid) FROM PUBLIC;

-- Internal first-shard manifest producer and read-only reader checks.
-- A seal records the complete original executed connection inventory. It
-- does not prepare the driver, create a vote or choose a transaction outcome.
CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_driver_seal(
 p_coord bigint,p_xid bigint,p_driver_node integer,p_driver_gid text,
 p_driver_shards bigint[],p_local_nonshard boolean,p_remote_branches jsonb,p_request uuid)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_driver_seal';
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_driver_format(
 p_group bigint,p_generation bigint,p_config_index bigint,p_config_term bigint,
 p_node integer,p_system_identifier text,p_incarnation uuid,p_cluster uuid,p_database uuid,p_database_oid oid)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_group_driver_format';
CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_driver_is_sealed(bigint,bigint)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_driver_is_sealed';
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_driver_seal(bigint,bigint,integer,text,bigint[],boolean,jsonb,uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_driver_format(bigint,bigint,bigint,bigint,integer,text,uuid,uuid,uuid,oid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_driver_is_sealed(bigint,bigint) FROM PUBLIC;

-- The driver branch is one vote in the complete manifest, not the whole vote
-- set. Native source evidence is obtained on its own held verifier connection.
CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_driver_vote(bigint,bigint,uuid)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_driver_vote';
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_driver_vote(bigint,bigint,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_branch_vote(bigint,bigint,text,uuid)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_branch_vote';
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_branch_vote(bigint,bigint,text,uuid) FROM PUBLIC;

-- Native history supplies the complete receipts, choice and immutable final
-- outcome. Callers cannot provide a timestamp, evidence or encoded record.
-- Writing FINAL does not itself complete any native prepared transaction.
CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_driver_choose_commit(bigint,bigint,uuid)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_driver_choose_commit';
CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_driver_final(bigint,bigint,integer,uuid)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_driver_final';
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_driver_choose_commit(bigint,bigint,uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_driver_final(bigint,bigint,integer,uuid) FROM PUBLIC;

-- Fresh native coordinator command; legacy SQL phase is considered only
-- after the original committed prefix proves there is no sealed manifest.
CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_branch_command(bigint,text)
RETURNS text LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_branch_command';
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_branch_command(bigint,text) FROM PUBLIC;

-- Positive local committed history; NULL is unknown, never an ABORT proof.
CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_driver_history(bigint,bigint)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_driver_history';
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_driver_history(bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_data_state_snapshot(bigint, uuid)
RETURNS bytea AS '$libdir/pg_raft','pg_raft_data_state_snapshot'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_data_state_snapshot(bigint, uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_activate_data_snapshot(bytea)
RETURNS bigint AS '$libdir/pg_raft','pg_raft_activate_data_snapshot'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_activate_data_snapshot(bytea) FROM PUBLIC;
