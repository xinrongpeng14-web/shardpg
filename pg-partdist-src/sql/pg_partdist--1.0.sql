-- pg_partdist 1.0 installation script
-- complain if script is sourced in psql, rather than via CREATE EXTENSION
\echo Use "CREATE EXTENSION pg_partdist" to load this file. \quit

-- Note: PostgreSQL sets search_path to the extension schema ('partdist') for
-- the duration of this script when 'schema = partdist' is in the control file.
-- All unqualified CREATE statements therefore land in the partdist schema.

-- ----------------------------------------------------------------
-- Core metadata tables
-- ----------------------------------------------------------------

-- partition_map: maps each partition OID to its primary node and
-- an array of secondary node IDs.
CREATE TABLE partition_map (
    partition_id    OID         NOT NULL,
    primary_node    INTEGER     NOT NULL,
    secondary_nodes INTEGER[]   NOT NULL DEFAULT '{}',
    version         BIGINT      NOT NULL DEFAULT 1,
    updated_at      TIMESTAMPTZ          DEFAULT now(),
    -- 数据组自治选举出的主副本任期（任期栅栏：apply 只接受不回退的更新）。
    -- 0 = 尚无数据组管理（历史/合成分区，仍走旧"控制面指定"通道）。
    primary_term    BIGINT      NOT NULL DEFAULT 0,
    -- TX-TSO-MVCC（T2.7）：本分区是否启用分片级 xid 打标（P2 起）。
    -- 由 partdist_set_shard_mvcc() 翻转；既有行默认 false 保 438 基线。
    shard_mvcc      BOOLEAN     NOT NULL DEFAULT false,
    CONSTRAINT pk_partition_map PRIMARY KEY (partition_id)
);

COMMENT ON TABLE partition_map IS
    'Maps partition OIDs to their primary/secondary node assignments.';
COMMENT ON COLUMN partition_map.primary_term IS
    '分区 raft 组自治选举的主副本任期；0 表示尚未由数据组接管。迟到/重复的登记被 apply 的任期栅栏拦下。';

-- node_map: tracks every node in the pg_partdist cluster.
CREATE TABLE node_map (
    node_id        INTEGER     NOT NULL,
    hostname       TEXT        NOT NULL,
    port           INTEGER     NOT NULL CHECK (port BETWEEN 1 AND 65535),
    display_name   TEXT        UNIQUE
                               CHECK (display_name ~ '^[A-Za-z][A-Za-z0-9_.-]{0,62}$'),
    status         TEXT        NOT NULL DEFAULT 'active'
                               CHECK (status IN ('active', 'down', 'syncing')),
    last_heartbeat TIMESTAMPTZ,
    CONSTRAINT pk_node_map PRIMARY KEY (node_id)
);

COMMENT ON TABLE node_map IS
    'Tracks every node participating in the pg_partdist cluster.';

-- ----------------------------------------------------------------
-- Trigger: auto-bump version on partition_map changes
-- ----------------------------------------------------------------

CREATE OR REPLACE FUNCTION partition_map_version_bump()
    RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.version    := OLD.version + 1;
    NEW.updated_at := now();
    RETURN NEW;
END;
$$;

CREATE TRIGGER trg_partition_map_version
    BEFORE UPDATE ON partition_map
    FOR EACH ROW
    EXECUTE FUNCTION partition_map_version_bump();

-- ----------------------------------------------------------------
-- C-backed functions (MODULE_PATHNAME = pg_partdist.so)
-- ----------------------------------------------------------------

CREATE OR REPLACE FUNCTION pg_partdist_version()
    RETURNS text
    LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_partdist_version';

COMMENT ON FUNCTION pg_partdist_version() IS
    'Returns the pg_partdist extension version string.';

-- Look up the primary node for a partition (hits the shared-memory cache).
CREATE OR REPLACE FUNCTION pg_partdist_get_primary(partition_id OID)
    RETURNS integer
    LANGUAGE c CALLED ON NULL INPUT STABLE
    AS 'MODULE_PATHNAME', 'pg_partdist_get_primary';

COMMENT ON FUNCTION pg_partdist_get_primary(OID) IS
    'Returns the primary node ID for the given partition OID, or NULL if not registered.';

-- Invalidate the entire shared-memory cache by bumping the generation counter.
CREATE OR REPLACE FUNCTION pg_partdist_cache_invalidate()
    RETURNS void
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_cache_invalidate';

COMMENT ON FUNCTION pg_partdist_cache_invalidate() IS
    'Invalidates the pg_partdist shared-memory metadata cache.';

-- Manually bump the metadata generation (useful in tests or after bulk loads).
CREATE OR REPLACE FUNCTION pg_partdist_bump_metadata_version()
    RETURNS void
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_bump_metadata_version';

COMMENT ON FUNCTION pg_partdist_bump_metadata_version() IS
    'Increments the global metadata generation counter, forcing cache re-population.';

-- Return cache statistics from shared memory.
CREATE OR REPLACE FUNCTION pg_partdist_cache_stats(
    OUT partition_hits      BIGINT,
    OUT partition_misses    BIGINT,
    OUT node_hits           BIGINT,
    OUT node_misses         BIGINT,
    OUT metadata_generation BIGINT
)
    RETURNS record
    LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_partdist_cache_stats';

COMMENT ON FUNCTION pg_partdist_cache_stats() IS
    'Returns cache hit/miss counters and the current metadata generation.';

-- Evaluate the routing decision for a write to partition_id.
CREATE OR REPLACE FUNCTION pg_partdist_route_write(partition_id OID)
    RETURNS text
    LANGUAGE c CALLED ON NULL INPUT STABLE
    AS 'MODULE_PATHNAME', 'pg_partdist_route_write';

COMMENT ON FUNCTION pg_partdist_route_write(OID) IS
    'Returns the routing decision for a write to the given partition: '
    'local | remote | not_found | node_down.';

-- ----------------------------------------------------------------
-- Milestone 2.1 — partition WAL directory management & record format
-- ----------------------------------------------------------------

-- Create pg_parwal/<partition_id>/ directory under DataDir.
CREATE OR REPLACE FUNCTION init_partition_wal(partition_id OID)
    RETURNS void
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_init_partition_wal';

COMMENT ON FUNCTION init_partition_wal(OID) IS
    'Create pg_parwal/<partition_id>/ under DataDir (idempotent).';

-- Return true if pg_parwal/<partition_id>/ exists and is a directory.
CREATE OR REPLACE FUNCTION partition_wal_exists(partition_id OID)
    RETURNS boolean
    LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_partdist_partition_wal_exists';

COMMENT ON FUNCTION partition_wal_exists(OID) IS
    'Return true if the pg_parwal directory for partition_id exists.';

-- Return the relative path of the WAL segment file for a given segment number.
CREATE OR REPLACE FUNCTION partition_wal_path(partition_id OID, segno BIGINT)
    RETURNS text
    LANGUAGE c STRICT IMMUTABLE
    AS 'MODULE_PATHNAME', 'pg_partdist_partition_wal_path';

COMMENT ON FUNCTION partition_wal_path(OID, BIGINT) IS
    'Return pg_parwal/<partition_id>/<segname> for the given segment number.';

-- Remove segment files in pg_parwal/<partition_id>/ below keep_lsn.
CREATE OR REPLACE FUNCTION cleanup_partition_wal(partition_id OID, keep_lsn PG_LSN)
    RETURNS void
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_cleanup_partition_wal';

COMMENT ON FUNCTION cleanup_partition_wal(OID, PG_LSN) IS
    'Remove pg_parwal segment files whose end-LSN is at or below keep_lsn.';

-- Allocate the next per-partition WAL sequence number (for testing/inspection).
CREATE OR REPLACE FUNCTION alloc_partition_lsn(partition_id OID)
    RETURNS bigint
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_alloc_partition_lsn';

COMMENT ON FUNCTION alloc_partition_lsn(OID) IS
    'Return and increment the per-partition WAL LSN counter (1-based).';

-- Write a PartWALHeader record to the WAL and to pg_parwal/<partition_id>/.
-- Returns the global WAL LSN of the written record.
CREATE OR REPLACE FUNCTION write_partition_wal_record(
    partition_id OID,
    flags        INTEGER DEFAULT 1
)
    RETURNS pg_lsn
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_write_partition_wal_record';

COMMENT ON FUNCTION write_partition_wal_record(OID, INTEGER) IS
    'Write a PartWALHeader WAL record for partition_id; return the assigned LSN.';

-- Scan pg_parwal/<partition_id>/ and return all PartWALHeader records.
CREATE OR REPLACE FUNCTION check_partition_wal(partition_id OID)
    RETURNS TABLE(
        partition_lsn   BIGINT,
        orig_node_lsn   PG_LSN,
        flags           INTEGER,
        is_valid        BOOLEAN
    )
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_check_partition_wal';

COMMENT ON FUNCTION check_partition_wal(OID) IS
    'Return all PartWALHeader records from pg_parwal/<partition_id>/.';

-- Verify that partition_lsn is strictly monotone and all records have valid magic.
CREATE OR REPLACE FUNCTION verify_partition_wal(partition_id OID)
    RETURNS boolean
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_verify_partition_wal';

COMMENT ON FUNCTION verify_partition_wal(OID) IS
    'Return true if all pg_parwal records for partition_id are internally consistent.';

-- Reset pg_parwal files + shmem LSN counter for one partition (regression tests only).
CREATE OR REPLACE FUNCTION reset_partition_wal_state(partition_id OID)
    RETURNS void
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_reset_partition_wal_state';

COMMENT ON FUNCTION reset_partition_wal_state(OID) IS
    'Delete all pg_parwal segment files for partition_id and reset its LSN counter to 0.';

-- ----------------------------------------------------------------
-- Milestone 2.2 — Demux Worker and auxiliary functions
-- ----------------------------------------------------------------

-- Count all PartWALHeader records stored in pg_parwal/<partition_id>/.
CREATE OR REPLACE FUNCTION count_parwal_records(partition_id OID)
    RETURNS bigint
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_count_parwal_records';

COMMENT ON FUNCTION count_parwal_records(OID) IS
    'Return the total number of PartWALHeader records on disk for the given partition.';

-- Returns true once the one-shot crash-recovery BGW has finished.
-- Test scripts poll this instead of checking ps (BGW exits after recovery).
CREATE OR REPLACE FUNCTION demux_is_ready()
    RETURNS boolean
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_demux_is_ready';

COMMENT ON FUNCTION demux_is_ready() IS
    'Returns true once the crash-recovery background worker has completed and the synchronous write path is active.';

CREATE OR REPLACE FUNCTION node_recovery_ready()
    RETURNS boolean LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_node_recovery_ready';

-- Read Demux Worker progress from shared memory.
CREATE OR REPLACE FUNCTION demux_progress(
    OUT node_name          TEXT,
    OUT last_processed_lsn PG_LSN
)
    RETURNS record
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_demux_progress';

COMMENT ON FUNCTION demux_progress() IS
    'Return the last WAL LSN processed by the Demux Worker on this node.';

-- Read rolling processing-latency statistics from the Demux Worker.
CREATE OR REPLACE FUNCTION demux_latency_stats(
    OUT p50_ms FLOAT,
    OUT p99_ms FLOAT,
    OUT avg_ms FLOAT
)
    RETURNS record
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_demux_latency_stats';

COMMENT ON FUNCTION demux_latency_stats() IS
    'Return p50/p99/avg Demux processing latency in milliseconds (NULL if no samples).';

-- Scan all pg_parwal/<partition_id>/ records and return partition_lsn + orig_node_lsn.
CREATE OR REPLACE FUNCTION read_all_headers(partition_id OID)
    RETURNS TABLE(
        partition_lsn   BIGINT,
        orig_node_lsn   PG_LSN
    )
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_read_all_headers';

COMMENT ON FUNCTION read_all_headers(OID) IS
    'Return (partition_lsn, orig_node_lsn) for every record in pg_parwal/<partition_id>/.';

-- Block until the Demux Worker has processed all WAL to the current position.
-- Regression tests that write records and immediately read back pg_parwal content
-- must call this to ensure the Demux Worker has had time to process.
CREATE OR REPLACE FUNCTION demux_flush()
    RETURNS void
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_demux_flush';

COMMENT ON FUNCTION demux_flush() IS
    'Block until the Demux Worker has processed WAL to the current flush LSN (30 s timeout).';

-- ----------------------------------------------------------------
-- Follower replay support
-- ----------------------------------------------------------------

-- follower_partition_map: tracks the mapping from logical partition_id
-- (the primary's OID, used as directory name in pg_parwal/) to the
-- follower's local table name, plus replay progress.
--
-- applied_part_lsn is updated atomically with each SPI apply batch so
-- that a follower crash during replay is safe to resume from this offset.
CREATE TABLE IF NOT EXISTS follower_partition_map (
    partition_id      OID     NOT NULL,
    local_relname     TEXT    NOT NULL,
    applied_part_lsn  BIGINT  NOT NULL DEFAULT 0,
    CONSTRAINT pk_follower_partition_map PRIMARY KEY (partition_id)
);

COMMENT ON TABLE follower_partition_map IS
    'Maps primary partition OIDs to local table names for follower lazy replay. '
    'applied_part_lsn records the last successfully committed PartWAL record.';

-- ----------------------------------------------------------------
-- P0: Global shard identity (阶段 4 / §11 前置)
--
-- 全局分片身份:以 Citus 的 shardid 作为跨节点一致的 global_shard_id
-- (分片表命名为 <rel>_<shardid>,pg_dist_shard 在所有节点同步),建立
-- global_shard_id <-> 本节点 (local_oid, relfilenode, relname) 的映射。
-- 目的:让"一个分区 = 一个 Raft 组"的成员寻址,以及跨节点
-- applied_part_lsn 比较,拥有一个良定义、各节点一致的键。
-- global_shard_id 在承载同一逻辑分片副本的每个节点上都相同;
-- local_oid 是每节点独立分配的,即 pg_parwal/<oid>/ 的目录名 (== partition_id)。
-- ----------------------------------------------------------------
CREATE TABLE IF NOT EXISTS shard_identity (
    global_shard_id  BIGINT      NOT NULL,   -- Citus shardid, 集群全局唯一
    local_oid        OID         NOT NULL,   -- 本节点分片表 OID (== partition_id)
    relfilenode      OID         NOT NULL,   -- 本节点分片表 relfilenode
    local_relname    TEXT        NOT NULL,   -- 本节点分片表名 <rel>_<shardid>
    logical_relid    OID,                    -- 本节点分布表(逻辑表)OID
    registered_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT pk_shard_identity PRIMARY KEY (global_shard_id)
);
CREATE UNIQUE INDEX IF NOT EXISTS idx_shard_identity_local_oid
    ON shard_identity(local_oid);

COMMENT ON TABLE shard_identity IS
    'Maps the cluster-global Citus shardid (global_shard_id) to this node''s local '
    'shard-table identity (local_oid/relfilenode/relname). global_shard_id is identical '
    'on every node hosting a replica of the same logical shard; local_oid is node-specific. '
    'P0 prerequisite for per-partition Raft groups and cross-node applied_part_lsn comparison.';

-- follower_partition_map 增加 global_shard_id 维度(可空,由 rebuild_shard_identity 回填)。
ALTER TABLE follower_partition_map
    ADD COLUMN IF NOT EXISTS global_shard_id BIGINT;

-- 从系统目录权威解析某分片表 OID 的全局 shardid(非本节点 Citus 分片返回 NULL)。
-- 不解析表名后缀,直接用 Citus shard_name() 反查,避免命名边界问题。
-- 用 plpgsql:LANGUAGE sql 会在 CREATE 时对函数体做计划分析,而 Citus 在 worker 上
-- 会对涉及 pg_dist_shard/shard_name 的计划报 "operation is not allowed on this node";
-- 该查询在 worker 上运行时是允许的,plpgsql 体不在建函数时被计划,故可安全创建。
CREATE OR REPLACE FUNCTION shard_global_id(p_local_oid OID)
    RETURNS BIGINT
    LANGUAGE plpgsql STABLE
    SET search_path = partdist, pg_catalog, public
AS $$
DECLARE
    gid BIGINT;
BEGIN
    SELECT s.shardid INTO gid
    FROM pg_catalog.pg_dist_shard s
    WHERE pg_catalog.to_regclass(pg_catalog.shard_name(s.logicalrelid, s.shardid))::oid
          = p_local_oid
    LIMIT 1;
    RETURN gid;
END;
$$;

COMMENT ON FUNCTION shard_global_id(OID) IS
    'Resolve the cluster-global Citus shardid for a local shard-table OID, or NULL.';

-- 扫描本节点所有物理存在的 Citus 分片表,(重新)填充 shard_identity,
-- 并回填 follower_partition_map.global_shard_id。返回写入/更新的行数。
-- 幂等:可反复调用。to_regclass(shard_name(...)) 仅对本节点物理存在的分片非空,
-- 因此协调节点(无分片副本)执行时通常写入 0 行。
-- override_table_visibility=false:Citus 默认对普通连接的 pg_class 扫描隐藏分片表,
-- 隐藏后 JOIN pg_class 取不到分片行(to_regclass 不受影响但拿不到 relfilenode/relname)。
CREATE OR REPLACE FUNCTION rebuild_shard_identity()
    RETURNS INTEGER
    LANGUAGE plpgsql VOLATILE
    SET search_path = partdist, pg_catalog, public
    SET citus.override_table_visibility = 'false'
AS $$
DECLARE
    n INTEGER := 0;
BEGIN
    INSERT INTO shard_identity
        (global_shard_id, local_oid, relfilenode, local_relname, logical_relid)
    SELECT s.shardid,
           cls.oid,
           cls.relfilenode,
           cls.relname,
           s.logicalrelid
    -- T4.5 加固 v2：悬空的 pg_dist_shard 行（logicalrelid 已被删）会让
    -- shard_name() 直接抛错，整个身份重建报废。过滤必须**先于** JOIN 的
    -- shard_name 求值——SQL 不保证 WHERE 先于 JOIN ON，故用 OFFSET 0
    -- 优化栅栏把过滤钉死在子查询里（v1 只加 WHERE，实测 planner 仍先
    -- 求值 shard_name 而炸，worker 上身份重建整体报废）。
    FROM (SELECT * FROM pg_catalog.pg_dist_shard ds
           WHERE ds.logicalrelid::oid IN (SELECT oid FROM pg_catalog.pg_class)
           OFFSET 0) s
    JOIN pg_catalog.pg_class cls
      ON cls.oid = pg_catalog.to_regclass(
                       pg_catalog.shard_name(s.logicalrelid, s.shardid))::oid
    ON CONFLICT (global_shard_id) DO UPDATE
       SET local_oid     = EXCLUDED.local_oid,
           relfilenode   = EXCLUDED.relfilenode,
           local_relname = EXCLUDED.local_relname,
           logical_relid = EXCLUDED.logical_relid,
           registered_at = now();
    GET DIAGNOSTICS n = ROW_COUNT;

    -- 清理已不在本节点的分片(表被删/迁走);to_regclass 不受分片隐藏影响。
    --
    -- ★ 2026-08-18：本条**漏了 INSERT 分支同款的悬空过滤**，实测因此报废。
    -- 悬空的 pg_dist_shard 行（logicalrelid 指向的逻辑表已被删）会让
    -- shard_name() 抛 "object_name does not reference a valid relation"，
    -- 而它在 NOT EXISTS 子查询里对**每一行** pg_dist_shard 求值 ⇒ 整个
    -- rebuild_shard_identity() 报废 ⇒ shard_identity 建不出来 ⇒
    -- local_partition_for_shard() 返回空 ⇒ 下游连锁（实测 pagecmp_p1 7 条、
    -- dtx_convergence_p4 11 条同源失败）。
    -- 修法与 INSERT 分支一致：先用 OFFSET 0 优化栅栏把悬空行滤掉，再让
    -- shard_name 求值。**只加 WHERE 不够** —— planner 仍可能先求值 shard_name
    -- （INSERT 分支的 v1 就栽在这里，注释已记）。
    DELETE FROM shard_identity si
     WHERE NOT EXISTS (
         SELECT 1
           FROM (SELECT * FROM pg_catalog.pg_dist_shard ds
                  WHERE ds.logicalrelid::oid IN (SELECT oid FROM pg_catalog.pg_class)
                  OFFSET 0) s
          WHERE pg_catalog.to_regclass(
                    pg_catalog.shard_name(s.logicalrelid, s.shardid))::oid = si.local_oid);

    -- 回填 follower 进度表的全局键
    UPDATE follower_partition_map f
       SET global_shard_id = si.global_shard_id
      FROM shard_identity si
     WHERE si.local_oid = f.partition_id
       AND f.global_shard_id IS DISTINCT FROM si.global_shard_id;

    RETURN n;
END;
$$;

COMMENT ON FUNCTION rebuild_shard_identity() IS
    'Scan locally-present Citus shard tables and (re)populate shard_identity; '
    'backfill follower_partition_map.global_shard_id. Idempotent. Returns rows written.';

-- 注册单个分片(供分片创建路径 / 按需调用);非本节点 Citus 分片返回 NULL。
CREATE OR REPLACE FUNCTION register_shard_identity(p_local_oid OID)
    RETURNS BIGINT
    LANGUAGE plpgsql VOLATILE
    SET search_path = partdist, pg_catalog, public
    SET citus.override_table_visibility = 'false'
AS $$
DECLARE
    gid BIGINT;
BEGIN
    gid := partdist.shard_global_id(p_local_oid);
    IF gid IS NULL THEN
        RETURN NULL;
    END IF;

    INSERT INTO shard_identity
        (global_shard_id, local_oid, relfilenode, local_relname, logical_relid)
    SELECT gid, cls.oid, cls.relfilenode, cls.relname,
           (SELECT s.logicalrelid FROM pg_catalog.pg_dist_shard s
             WHERE s.shardid = gid LIMIT 1)
    FROM pg_catalog.pg_class cls
    WHERE cls.oid = p_local_oid
    ON CONFLICT (global_shard_id) DO UPDATE
       SET local_oid     = EXCLUDED.local_oid,
           relfilenode   = EXCLUDED.relfilenode,
           local_relname = EXCLUDED.local_relname,
           logical_relid = EXCLUDED.logical_relid,
           registered_at = now();
    RETURN gid;
END;
$$;

COMMENT ON FUNCTION register_shard_identity(OID) IS
    'Register/refresh one local shard in shard_identity; returns its global shardid or NULL.';

-- Raft 控制面用:全局分片 id <-> 本节点 partition_id(OID)互查。
-- 本节点不承载该分片时返回 NULL/0,调用方据此判断"本地是否有此分区副本"。
CREATE OR REPLACE FUNCTION local_partition_for_shard(p_global_shard_id BIGINT)
    RETURNS OID
    LANGUAGE sql STABLE
AS $$
    SELECT local_oid FROM partdist.shard_identity WHERE global_shard_id = p_global_shard_id
$$;

COMMENT ON FUNCTION local_partition_for_shard(BIGINT) IS
    'This node''s local partition_id (OID) for a global shardid, or NULL if not hosted here.';

CREATE OR REPLACE FUNCTION global_id_for_partition(p_local_oid OID)
    RETURNS BIGINT
    LANGUAGE sql STABLE
AS $$
    SELECT global_shard_id FROM partdist.shard_identity WHERE local_oid = p_local_oid
$$;

COMMENT ON FUNCTION global_id_for_partition(OID) IS
    'The global Citus shardid for a local partition_id (OID) from shard_identity, or NULL.';

-- ----------------------------------------------------------------
-- Raft control-plane boundary functions (consumed by pg_raft)
-- ----------------------------------------------------------------

-- T5.1（设计 §6.1）：分片级 vacuum 两水位的读写。观测/维护用。
CREATE OR REPLACE FUNCTION shard_vacuum_watermarks(
    p_shard OID,
    OUT clog_truncate_before BIGINT,
    OUT shard_vacuum_xid BIGINT
) RETURNS record LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'partdist_shard_vacuum_watermarks';

COMMENT ON FUNCTION shard_vacuum_watermarks(OID) IS
    'T5.1：读本分片的 vacuum 两水位。clog_truncate_before = clog 实际截断点（隐式 freeze 点、回卷龄基点）；shard_vacuum_xid = 两态恢复标记（== 前者表示无未完成的趟，> 前者表示页面趟已完成、截断待补）。';

CREATE OR REPLACE FUNCTION shard_vacuum_set_watermarks(
    p_shard OID, p_trunc_before BIGINT, p_vacuum_xid BIGINT)
RETURNS void LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_shard_vacuum_set_watermarks';

COMMENT ON FUNCTION shard_vacuum_set_watermarks(OID, BIGINT, BIGINT) IS
    'T5.1：写本分片的 vacuum 两水位并落盘。不变式 clog_truncate_before <= shard_vacuum_xid 在落盘出口强制，违反即 ERROR。';

-- T5.2（设计 §6.3）：前缀扫描算 VacuumTargetXid。从本分片当前的
-- clog_truncate_before 起顺扫至 p_ceiling（不含），返回可安全截断到的**前一条**；
-- 0 = 一条都不能清。stop_reason 回填停因供排障。
CREATE OR REPLACE FUNCTION shard_vacuum_target(
    p_shard OID, p_safe_ts BIGINT, p_ceiling BIGINT,
    OUT target_xid BIGINT,
    OUT stop_reason TEXT
) RETURNS record LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'partdist_shard_vacuum_target';

COMMENT ON FUNCTION shard_vacuum_target(OID, BIGINT, BIGINT) IS
    'T5.2：前缀扫描算 VacuumTargetXid（设计 §6.3）。COMMITTED 且 commit_ts < p_safe_ts 放行，**ABORTED 也放行**（挡住它会让一个中止事务永久钉死截断）；遇 RUNNING / PREPARED / 空洞 / commit_ts 太新即停。停因：scanned-to-ceiling / no-safe-ts / hole-running / commit-ts-too-new / prepared / running。';

-- T5.3a（设计 §6.4 ③）：xmax 消毒。把 xmax < p_trunc_before 且 ABORTED 或
-- lock-only 的 xmax 清成 0，其余原样。**只清不推进水位** —— 顺序铁律要求
-- 页面全部清完才许动 clog，推进由 T5.4 的截断路径统一落。
CREATE OR REPLACE FUNCTION shard_sanitize_xmax(
    p_rel REGCLASS, p_trunc_before BIGINT,
    OUT pages_scanned BIGINT,
    OUT pages_dirtied BIGINT,
    OUT tuples_sanitized BIGINT
) RETURNS record LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_shard_sanitize_xmax';

COMMENT ON FUNCTION shard_sanitize_xmax(REGCLASS, BIGINT) IS
    'T5.3a：分片表 xmax 消毒（设计 §6.4 ③）。p_trunc_before = 本轮打算推进到的截断点（开区间上界，= ShardVacuumComputeTarget 结果 + 1）。截断点以下的 ABORTED / lock-only xmax 清成 0，COMMITTED 不动（留给动作②）；区间内仍未决即 ERROR。页面修改经内核 heap_freeze_execute_prepared 发 XLOG_HEAP2_FREEZE_PAGE，follower 逐字节回放。';

-- T5.3b（设计 §6.4 ①）：删中止 xmin 的元组。不做则截断后该 xmin 落进免查
-- 隐式冻结区、被解释成"已提交全可见"，**中止事务的幽灵行复活**。
-- ★ 必须先跑 shard_sanitize_xmax（③）：中止事务"插入后又更新"留下的 HOT 链，
--   其 HEAP_HOT_UPDATED 位要靠 ③ 清 xmax 才失效；③ 没跑过的那些元组会计进
--   tuples_deferred 留到下一趟。
-- ★ 只对无索引的分片表可用（索引两阶段是 T5.3c）；带索引即 ERROR。
-- pages_skipped > 0 或 tuples_deferred > 0 ⇒ 本趟不完整，不得据此截断。
CREATE OR REPLACE FUNCTION shard_remove_aborted(
    p_rel REGCLASS, p_trunc_before BIGINT,
    OUT pages_scanned BIGINT,
    OUT pages_dirtied BIGINT,
    OUT pages_skipped BIGINT,
    OUT tuples_removed BIGINT,
    OUT tuples_deferred BIGINT
) RETURNS record LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_shard_remove_aborted';

COMMENT ON FUNCTION shard_remove_aborted(REGCLASS, BIGINT) IS
    'T5.3b：删中止 xmin 的元组（设计 §6.4 ①）。判据只看 xmin：clog ABORTED 且 xmin < p_trunc_before 即删。走原生无索引表通路——XLOG_HEAP2_PRUNE 置 LP_DEAD/LP_UNUSED，紧接 XLOG_HEAP2_VACUUM 置 LP_UNUSED 并截行指针数组，页面变换全交内核 heap_page_prune_execute。需先跑 shard_sanitize_xmax；带索引即 ERROR。';

-- T5.3c（设计 §6.4 ②）：删已提交删除的死元组。**判据看 xmax 不看 xmin** ——
-- 没被删过的老行是活的，零页面动作。commit_ts < GlobalSafeTs 由 p_trunc_before
-- 的构造保证（§6.3 只让满足该条件的 COMMITTED 过关）；反命题做成守卫：
-- commit_ts=0 的已提交条目落在截断点以下即 ERROR。
-- ★ 与 ① 不对称：本动作**不推迟**仍挂 HOT 链的 heap-only 元组——已提交的 xmax
--   没有后续动作会清它的 HEAP_HOT_UPDATED，推迟就是永远推迟，会把截断钉死。
-- ★ 索引两阶段尚未实现（带索引即 ERROR），见 DEV PLAN T5.3c 实施记要。
CREATE OR REPLACE FUNCTION shard_remove_dead(
    p_rel REGCLASS, p_trunc_before BIGINT,
    OUT pages_scanned BIGINT,
    OUT pages_dirtied BIGINT,
    OUT pages_skipped BIGINT,
    OUT tuples_removed BIGINT,
    OUT tuples_deferred BIGINT
) RETURNS record LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_shard_remove_dead';

COMMENT ON FUNCTION shard_remove_dead(REGCLASS, BIGINT) IS
    'T5.3c：删已提交删除的死元组（设计 §6.4 ②）。判据只看 xmax：clog COMMITTED 且 xmax < p_trunc_before 即删；xmax 为空/中止/lock-only 一律不动。与 shard_remove_aborted 共用同一条页面通路（PRUNE + VACUUM 两条内核记录），定义域互不相交。带索引即 ERROR（索引两阶段未实现）。';

-- VACU：先验证全局安全前缀，再按 ③→①→②→显式冻结 扫主堆及 TOAST。
-- **只有整趟干净**（pages_skipped=0 且 tuples_deferred=0）才落"趟完"标记
-- shard_vacuum_xid = p_trunc_before —— 这是 shard_clog_truncate 唯一认的凭据。
CREATE OR REPLACE FUNCTION shard_vacuum_sweep(
    p_rel REGCLASS, p_trunc_before BIGINT,
    OUT swept BOOLEAN,
    OUT sanitized BIGINT,
    OUT removed_aborted BIGINT,
    OUT removed_dead BIGINT,
    OUT pages_skipped BIGINT,
    OUT tuples_deferred BIGINT
) RETURNS record LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_shard_vacuum_sweep';

COMMENT ON FUNCTION shard_vacuum_sweep(REGCLASS, BIGINT) IS
    'VACU：GlobalSafeTs 校验通过后，主堆/TOAST 依次执行 xmax 消毒、删中止插入、删死元组、PG 显式 xmin 冻结。冻结保留原始 xmin，读取通过冻结标记跳过旧事务状态。页面 WAL 持久化及复制完成、无跳页/推迟后才落完成标记。';

-- T7.17（P7-V1）：分片 vacuum 自动启动器。
-- 把"到龄了该跑 vacuum"从一条 WARNING 变成真的会跑：逐个到龄分片走
-- 「两态恢复 → 算目标 → 趟页面 → 截断」，单个分片失败只让那一个跳过。
-- 判据与阶段 1 护栏同源（age >= shard_vacuum_max_age），所以不会出现
-- "警告了却不动手"或"没警告却在动手"的错位。
-- p_max_shards <= 0 表示不限（上限仍是 64 个槽位）。
CREATE OR REPLACE FUNCTION shard_vacuum_auto(
    p_max_shards INTEGER DEFAULT 0,
    OUT shards_considered INTEGER,
    OUT shards_swept INTEGER,
    OUT shards_truncated INTEGER,
    OUT detail TEXT
) RETURNS record LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_shard_vacuum_auto';

COMMENT ON FUNCTION shard_vacuum_auto(INTEGER) IS
    'T7.17：分片 vacuum 自动启动器。心跳工作者按 pg_partdist.shard_vacuum_auto 自连触发，也可手工调用。detail 逐分片回填结果：<oid>:<旧截断点>-><新截断点> / recover / gone / not-swept(...) / <停因> / error。取不到 GlobalSafeTs 时一律停在 no-safe-ts —— 少清一轮无害，拿不可信的安全线截断 clog 不可逆。';

-- T5.4：截断本分片 clog。门禁 = 顺序铁律；内部次序 = 先推水位后删文件。
CREATE OR REPLACE FUNCTION shard_clog_truncate(p_shard OID, p_trunc_before BIGINT)
RETURNS INTEGER LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_shard_clog_truncate';

COMMENT ON FUNCTION shard_clog_truncate(OID, BIGINT) IS
    'VACU：先同步复制水位 CTRL，再持久化本地回收边界，最后截断分片 clog 到 p_trunc_before（开区间上界；此后 xid < 该值进入免查隐式冻结区）。要求 p_trunc_before <= shard_vacuum_xid（顺序铁律：页没清完不许动 clog），否则 ERROR。先推水位后删文件——反过来一旦中途崩溃，clog 没了而水位还说要查 clog，已提交数据当场消失。按段整删，返回删掉的段文件数。';

-- T5.5（设计 §6.5）：两态恢复。
--   clog_truncate_before == shard_vacuum_xid ⇒ 无未完成的趟，返回 'nothing'
--       （趟中崩溃落在这一格：整趟重来即可，三类动作各自幂等）；
--   clog_truncate_before <  shard_vacuum_xid ⇒ 趟完未截断，**只补做截断**，
--       返回 'truncated'，绝不重跑页面趟。
CREATE OR REPLACE FUNCTION shard_vacuum_recover(p_shard OID)
RETURNS TEXT LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_shard_vacuum_recover';

COMMENT ON FUNCTION shard_vacuum_recover(OID) IS
    'T5.5：分片 vacuum 的两态恢复（设计 §6.5）。两个水位相等=无未完成的趟（什么都不做）；shard_vacuum_xid 跑在前面=趟完未截断（只补做截断）。幂等：连做两次第二次必回 nothing。';

-- T5.6（设计 §7）：分片级回卷护栏的观测点。
-- 龄 = next_xid - clog_truncate_before。★ 基点是 clog_truncate_before 而**不是**
-- shard_vacuum_xid：歧义边界挂在免查区的解释规则上，而"趟完未截断"窗口里
-- shard_vacuum_xid 跑在前面，拿它算龄会把紧迫度算小，方向不安全。
-- phase 0=正常 / 1=到龄（须尽快 vacuum）/ 2=已停发（该分片进只读）。
CREATE OR REPLACE FUNCTION shard_xid_age(
    p_shard OID,
    OUT age BIGINT,
    OUT phase INTEGER,
    OUT max_age BIGINT,
    OUT stop_age BIGINT
) RETURNS record LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'partdist_shard_xid_age';

COMMENT ON FUNCTION shard_xid_age(OID) IS
    'T5.6：分片 xid 龄与回卷护栏相位（设计 §7）。阈值由 pg_partdist.shard_vacuum_max_age（阶段1，默认 2e8）与 pg_partdist.shard_xid_stop_age（阶段2，默认 2^31-1e6）控制；阶段 2 触发后该分片拒发新号、进只读，护栏是分片粒度不殃及节点与集群。';

-- U-P5-1：本分片下一个待发号。follower 上它由 MARKER 捎来的 leader 发号水位
-- 落盘而来（升主后发号器取 Max(文件 alloc_wm, 影子) 起步，不会重号）。
CREATE OR REPLACE FUNCTION shard_xid_next(p_shard OID)
RETURNS BIGINT LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'partdist_shard_xid_next';

COMMENT ON FUNCTION shard_xid_next(OID) IS
    'U-P5-1：本分片下一个待发号（0 = 取不到）。所有已发号都小于它。';

CREATE OR REPLACE FUNCTION get_partition_flush_lsn(partition_id OID)
    RETURNS BIGINT
    LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_partdist_get_partition_flush_lsn';

COMMENT ON FUNCTION get_partition_flush_lsn(OID) IS
    'Returns the latest partition_lsn durably written in local pg_parwal/<partition_id>/.';

CREATE OR REPLACE FUNCTION get_follower_applied_part_lsn(partition_id OID)
    RETURNS BIGINT
    LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_partdist_get_follower_applied_part_lsn';

COMMENT ON FUNCTION get_follower_applied_part_lsn(OID) IS
    'Returns the local follower applied_part_lsn for partition_id from follower_partition_map, or 0 if absent.';

CREATE OR REPLACE FUNCTION partwal_notify_primary_switch(
    partition_id OID,
    old_primary_node INTEGER,
    new_primary_node INTEGER,
    switch_orig_lsn PG_LSN
)
    RETURNS void
    LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_notify_primary_switch';

COMMENT ON FUNCTION partwal_notify_primary_switch(OID, INTEGER, INTEGER, PG_LSN) IS
    'Notifies pg_partdist that Raft has committed and applied a partition primary switch.';

-- ------------------------------------------------------------------
-- P2 — 数据面 Raft 组的 parwal 边界函数
-- ------------------------------------------------------------------
-- 分区 Raft 组以 parwal 记录为 Raft entry：leader 用 partwal_read_record 取出
-- 记录随 AppendEntries 下发，follower 用 partwal_follower_append 原样落盘后才
-- ack（故"多数派提交"== 多数派字节已 fsync），再由 follower_set_applied_part_lsn
-- 推进进度游标。此阶段不做 redo —— 物理回放是 P3。
--
-- 注意：同一逻辑分片在各节点的本地 OID 不同，调用方必须先用 P0 的
-- local_partition_for_shard(global_shard_id) 把组 id 解析成本节点 partition_id。

-- parwal-3.0：OUT 列表里 xid 换成 gxid（64 位全局事务标识，FRD §9.1）并新增
-- flags（记录类别 DATA/MARKER/CTRL）。改 OUT 参数不能靠 CREATE OR REPLACE ——
-- 输出参数参与函数签名，必须先 DROP，否则升级时留下一个仍按 2.0 列布局解析
-- 的旧入口，而它指向的却是新 .so 的符号。
DROP FUNCTION IF EXISTS partwal_read_record(OID, BIGINT);

CREATE OR REPLACE FUNCTION partwal_read_record(
    p_partition_id OID,
    p_partition_lsn BIGINT,
    OUT orig_lsn PG_LSN,
    OUT rmid INTEGER,
    OUT info INTEGER,
    OUT flags INTEGER,
    OUT gxid BIGINT,
    OUT data BYTEA
) RETURNS record LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_read_record';

COMMENT ON FUNCTION partwal_read_record(OID, BIGINT) IS
    'Leader 侧：按 partition_lsn 从本节点 pg_parwal 读出一条完整 parwal 记录（头部字段 + 原始 WAL 字节）。gxid 高 16 位为来源节点号；读到 2.0 老记录时归一为节点号 0。';

-- p_partition_lsn 是 **leader 指定的**编号，follower 必须按它落盘而非本地自增：
-- 本节点同时是若干分区的 primary、又是另一些分区的 secondary，同一 pg_parwal
-- 目录树下既有本地 demux 写入也有复制流，用本地计数器会让两个编号空间永久错位。
-- 重传时（该编号已落过盘）幂等 no-op；出现空洞则 ERROR，由 leader 回退补齐。
-- 同样必须先 DROP 2.0 的 7 参签名：新增参数会形成**重载**而不是替换，7 参调用
-- 仍会命中旧入口，但它的 C 实现已经按 8 个参数取值 —— 读到的第 8 个参数是越界。
DROP FUNCTION IF EXISTS partwal_follower_append(OID, BIGINT, PG_LSN, INTEGER, INTEGER, BIGINT, BYTEA);

CREATE OR REPLACE FUNCTION partwal_follower_append(
    p_partition_id OID,
    p_partition_lsn BIGINT,
    p_orig_lsn PG_LSN,
    p_rmid INTEGER,
    p_info INTEGER,
    p_flags INTEGER,
    p_gxid BIGINT,
    p_data BYTEA
) RETURNS BIGINT LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_follower_append';

-- T7.24（R-P4-13 根因）：同参数的"新追加"入口。编号已被本地孤儿记录占住时，
-- 只有新追加（条目落在本节点 raft 日志末尾之后）才许截断重写；重传时不一致
-- 则标记分叉、不截断。pg_raft 在新追加时调它，重传时调原入口。
CREATE OR REPLACE FUNCTION partwal_follower_append_fresh(
    p_partition_id OID,
    p_partition_lsn BIGINT,
    p_orig_lsn PG_LSN,
    p_rmid INTEGER,
    p_info INTEGER,
    p_flags INTEGER,
    p_gxid BIGINT,
    p_data BYTEA
) RETURNS BIGINT LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_follower_append_fresh';

-- RDL crash recovery: verify every descriptor against the exact ParWAL
-- header (including gxid) and payload, fsync its segment and checkpoint,
-- or repair only a missing physical tail. Conflicts and gaps fail closed.
CREATE OR REPLACE FUNCTION partwal_initialize_pristine(OID)
RETURNS BOOLEAN LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_initialize_pristine';
REVOKE ALL ON FUNCTION partwal_initialize_pristine(OID) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partwal_verify_and_sync_record(
    p_partition_id OID,
    p_partition_lsn BIGINT,
    p_orig_lsn PG_LSN,
    p_rmid INTEGER,
    p_info INTEGER,
    p_flags INTEGER,
    p_gxid BIGINT,
    p_data BYTEA
) RETURNS BIGINT LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_verify_and_sync_record';

-- Restricted to the in-backend Raft proof callback; SQL identity alone is
-- not sufficient authority to classify a replicated record as foreign.
CREATE OR REPLACE FUNCTION partwal_verify_foreign_and_sync_record(
    OID, BIGINT, PG_LSN, INTEGER, INTEGER, INTEGER, BIGINT, BYTEA
) RETURNS BIGINT LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_verify_foreign_and_sync_record';
CREATE OR REPLACE FUNCTION partwal_foreign_marker_state(OID)
RETURNS BOOLEAN LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_foreign_marker_state';
REVOKE ALL ON FUNCTION partwal_verify_foreign_and_sync_record(
    OID, BIGINT, PG_LSN, INTEGER, INTEGER, INTEGER, BIGINT, BYTEA),
    partwal_foreign_marker_state(OID) FROM PUBLIC;

-- P7-N41（2026-10-03）：group commit —— follower 收一批 AppendEntries 时批内只写不 fsync，
-- 批尾 end 一次 fsync 碰过的段并持久化 checkpoint（失败报错 ⇒ 不 ack）。
CREATE OR REPLACE FUNCTION partwal_defer_sync_begin() RETURNS boolean
    LANGUAGE c VOLATILE AS 'MODULE_PATHNAME', 'pg_partdist_partwal_defer_sync_begin';
CREATE OR REPLACE FUNCTION partwal_defer_sync_end() RETURNS integer
    LANGUAGE c VOLATILE AS 'MODULE_PATHNAME', 'pg_partdist_partwal_defer_sync_end';
REVOKE ALL ON FUNCTION partwal_defer_sync_begin(), partwal_defer_sync_end() FROM PUBLIC;

-- Legacy direct truncation is kept for SQL signature compatibility and now
-- fails 0A000. A physical conflict requires a durable intent and RDL recovery.
CREATE OR REPLACE FUNCTION partwal_truncate_to(
    p_partition_id OID,
    p_keep_upto_part_lsn BIGINT
) RETURNS BOOLEAN LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_truncate_to';

CREATE OR REPLACE FUNCTION partwal_stage_conflict_truncate(
    p_partition_id OID, p_group_id BIGINT, p_conflict_index BIGINT,
    p_keep_plsn BIGINT, p_old_term BIGINT, p_replacement_term BIGINT
) RETURNS JSONB LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_stage_conflict_truncate';

CREATE OR REPLACE FUNCTION partwal_conflict_truncate_status(
    p_partition_id OID
) RETURNS JSONB LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_conflict_truncate_status';

CREATE OR REPLACE FUNCTION partwal_conflict_durable_intent(p_partition_id OID)
RETURNS JSONB LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_conflict_durable_intent';

CREATE OR REPLACE FUNCTION partwal_recovery_demote(oid,bigint,bigint,bigint,bigint,bigint,uuid)
RETURNS boolean LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_recovery_demote';

CREATE OR REPLACE FUNCTION shard_storage_fence(oid)
RETURNS boolean LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_shard_storage_fence';

CREATE OR REPLACE FUNCTION pg_partdist_replication_protocol()
RETURNS JSONB LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_replication_protocol';

CREATE OR REPLACE FUNCTION partwal_verify_prefix_inventory(
    p_partition_id OID, p_keep_plsn BIGINT
) RETURNS JSONB LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_verify_prefix_inventory';

CREATE OR REPLACE FUNCTION partwal_resolve_conflict_truncate(
    p_partition_id OID, p_group_id BIGINT, p_conflict_index BIGINT,
    p_old_term BIGINT, p_replacement_term BIGINT, p_resolution TEXT,
    p_expected_final_plsn BIGINT
) RETURNS JSONB LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_resolve_conflict_truncate';

REVOKE ALL ON FUNCTION partwal_verify_and_sync_record(
    OID, BIGINT, PG_LSN, INTEGER, INTEGER, INTEGER, BIGINT, BYTEA),
    cleanup_partition_wal(OID, PG_LSN),
    alloc_partition_lsn(OID),
    partwal_truncate_to(OID, BIGINT),
    partwal_stage_conflict_truncate(OID, BIGINT, BIGINT, BIGINT, BIGINT, BIGINT),
    partwal_conflict_truncate_status(OID),
    partwal_conflict_durable_intent(OID),
    partwal_recovery_demote(OID,BIGINT,BIGINT,BIGINT,BIGINT,BIGINT,UUID),
    shard_storage_fence(OID),
    partwal_verify_prefix_inventory(OID, BIGINT),
    partwal_resolve_conflict_truncate(OID, BIGINT, BIGINT, BIGINT, BIGINT, TEXT, BIGINT)
    FROM PUBLIC;

REVOKE ALL ON FUNCTION
    partwal_notify_primary_switch(OID, INTEGER, INTEGER, PG_LSN),
    partwal_follower_append(OID, BIGINT, PG_LSN, INTEGER, INTEGER, INTEGER, BIGINT, BYTEA),
    partwal_follower_append_fresh(OID, BIGINT, PG_LSN, INTEGER, INTEGER, INTEGER, BIGINT, BYTEA)
    FROM PUBLIC;

COMMENT ON FUNCTION partwal_follower_append(OID, BIGINT, PG_LSN, INTEGER, INTEGER, INTEGER, BIGINT, BYTEA) IS
    'Follower 侧平凡 apply：按 leader 指定的 partition_lsn 把 parwal 记录原样落盘并 fsync，返回该 partition_lsn。重传幂等，不做 redo。gxid/flags 原样透传，不在此处重新合成 —— 记录的来源节点是 leader，不是本节点。';

-- ------------------------------------------------------------------
-- DTX-2PC 记录（DTX_2PC_DESIGN.md §5）
-- ------------------------------------------------------------------
-- DTX 记录与 DATA 记录共用同一个 partition_lsn 序号空间和同一条复制通道，
-- 靠头部 flags 里的 PARTWAL_FLAG_DTX(8) 区分；子类型放在 info 字段
-- （1=PREPARE 2=DECISION 3=COMMIT 4=ABORT 5=FORGET）。orig_lsn 恒为 0 —— 它不是 WAL
-- 记录，回放侧按 flags 在分派处即被路由走，永不进 rm_redo。
CREATE OR REPLACE FUNCTION partwal_append_dtx_record(
    p_partition_id OID,
    p_kind INTEGER,
    p_dtxid BIGINT,
    p_coord_gsid BIGINT,
    p_commit_ts BIGINT DEFAULT 0,
    p_verdict INTEGER DEFAULT 0,
    p_participants BIGINT[] DEFAULT NULL
) RETURNS BIGINT LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_append_dtx_record';

-- P7-N12：分片 clog 状态的正式 SQL 入口（此前只有测试临时建的包装）。0=RUNNING 1=PREPARED 2=COMMITTED 3=ABORTED
-- P7-N16：该分片是否处在全量物理基线半程（收到 FULL_BASELINE 截空、未收到 BASELINE_END）。
-- 升主前置据此拒绝放行"空壳主"（索引 0 字节、整片不可读）。
-- P7-N18（之二）：升主前把 (from_plsn, upto_plsn] 这截已复制、可能未 apply 的流里出现过的
-- 分片 xid 全部吸收进发号水位（DATA 记录的 xmin/xmax + MARKER 尾块），挡住新主重发旧号。
CREATE OR REPLACE FUNCTION shard_absorb_tail_xids(p_shard OID, p_from BIGINT, p_upto BIGINT)
    RETURNS integer LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_shard_absorb_tail_xids';

COMMENT ON FUNCTION shard_absorb_tail_xids(OID, BIGINT, BIGINT) IS
    '扫 (p_from, p_upto] 的分区流，把 DATA/MARKER 里出现过的分片 xid 抬进发号水位；升主前置调用以防重号。';

CREATE OR REPLACE FUNCTION shard_baseline_pending(p_shard OID)
    RETURNS boolean LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_shard_baseline_pending';

CREATE OR REPLACE FUNCTION shard_baseline_status(p_shard OID)
    RETURNS jsonb LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_shard_baseline_status';
COMMENT ON FUNCTION shard_baseline_status(OID) IS
    'Local physical-baseline marker: open is synced before destructive truncate; end_seen precedes page/CLOG/checkpoint sync; complete is published only after the durable replay cursor covers END. This is baseline evidence only, not Raft membership or source-cleanup authorization.';

CREATE OR REPLACE FUNCTION shard_fileset_status(p_shard OID)
    RETURNS jsonb LANGUAGE c STRICT VOLATILE PARALLEL UNSAFE
    AS 'MODULE_PATHNAME', 'pg_partdist_shard_fileset_status';
REVOKE ALL ON FUNCTION shard_fileset_status(OID) FROM PUBLIC;
COMMENT ON FUNCTION shard_fileset_status(OID) IS
    'Compare the current local relation fileset to the durable fileset used after restart; not a Raft or cleanup proof.';
-- Local, read-only recovery evidence for one global shard. The independent
-- Citus shard catalog, local identity row and on-disk fileset must all name
-- the same physical relation. A complete baseline, durable apply checkpoint
-- and uncompacted ParWAL prefix are checked together. The Raft RDL/config
-- side still needs a separate durable API, so this can never authorize source
-- deletion by itself.
CREATE OR REPLACE FUNCTION partdist.replica_physical_status(p_group_id bigint, p_verify_voters boolean)
RETURNS jsonb LANGUAGE plpgsql VOLATILE
SET search_path = pg_catalog, partdist
SET citus.override_table_visibility=false AS $fn$
DECLARE
    v_identity partdist.shard_identity%ROWTYPE;
    v_node text := current_setting('pg_raft.node_id', true);
    v_cluster text;
    v_rli jsonb;
    v_fileset jsonb;
    v_mapping jsonb;
    v_mapping_ok boolean := false;
    v_baseline jsonb;
    v_prefix jsonb;
    v_replay jsonb;
    v_checkpoint bigint;
    v_end bigint;
    v_replay_durable bigint;
    v_catalog_ok boolean := false;
    v_local_identity_ok boolean := false;
    v_physical_ready boolean := false;
    v_copy_broken boolean;
    v_divergence text;
    v_divergence_checked boolean := false;
    v_catalog_error text;
    v_mapping_error text;
    v_rli_error text;
    v_fileset_error text;
    v_baseline_error text;
    v_replay_error text;
    v_prefix_error text;
    v_copy_error text;
    v_divergence_error text;
    v_recovery jsonb;

BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper) THEN
        RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'replica physical status requires superuser';
    END IF;
    IF p_group_id IS NULL OR p_group_id <= 0 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'replica physical status requires a positive group ID';
    END IF;
    SELECT * INTO v_identity FROM partdist.shard_identity
     WHERE global_shard_id = p_group_id;
    IF NOT FOUND THEN
        RETURN jsonb_build_object('group_id', p_group_id,
            'node_id', v_node, 'postmaster_start_time', pg_catalog.pg_postmaster_start_time(),
            'physical_ready', false, 'baseline_incarnation_verified', false,
            'rdl_config_verified', false,
            'cleanup_eligible', false, 'reason', 'local_shard_identity_missing');
    END IF;

    -- This verifier requires a fresh autocommit statement. A PL/pgSQL
    -- EXCEPTION block is a subtransaction, even when it made no SQL writes.
    -- Call before diagnostic subtransactions; propagate the real failure.
    IF p_verify_voters THEN
        -- Only the current data leader can obtain the voter proof. It includes
        -- the native local recovery result at the same term and log boundary.
        v_recovery := partdist.pg_raft_group_verify_replicas(p_group_id);
    ELSE
        v_recovery := partdist.pg_raft_group_local_recovery_status(p_group_id);
    END IF;

    BEGIN
        SELECT count(*) = 1 INTO v_catalog_ok
          FROM pg_catalog.pg_dist_shard s
          JOIN pg_catalog.pg_class c ON c.oid = v_identity.local_oid
          JOIN pg_catalog.pg_class logical ON logical.oid=s.logicalrelid
          CROSS JOIN LATERAL (SELECT pg_catalog.parse_ident(
              pg_catalog.shard_name(s.logicalrelid,s.shardid),true) AS parts) name
         WHERE s.shardid = p_group_id AND s.logicalrelid = v_identity.logical_relid
           AND c.relnamespace=logical.relnamespace
           AND c.relname=name.parts[array_length(name.parts,1)]
           AND c.relname = v_identity.local_relname
           AND c.relfilenode = v_identity.relfilenode;
    EXCEPTION WHEN OTHERS THEN
        v_catalog_error := left(SQLERRM, 240);
    END;
    BEGIN
        v_fileset := partdist.shard_fileset_status(v_identity.local_oid);
    EXCEPTION WHEN OTHERS THEN
        v_fileset_error := left(SQLERRM, 240);
    END;
    BEGIN
        -- Followers recover through locmap, not the leader-only WAL capture
        -- fileset. Compare every local role/ordinal/locator, then the C proof
        -- below also binds the remote half to committed RDL mapping history.
        v_mapping := partdist.replay_mapping_status(v_identity.local_oid);
        SELECT (SELECT jsonb_agg(jsonb_build_array(role,ord,spc::bigint,db::bigint,relnum::bigint) ORDER BY role,ord)
                  FROM partdist.shard_fileset(v_identity.local_oid::regclass))
               IS NOT DISTINCT FROM
               (SELECT jsonb_agg(jsonb_build_array(role,ord,local_spc,local_db,local_relnum) ORDER BY role,ord)
                  FROM jsonb_to_recordset(v_mapping->'fileset')
                    m(role integer,ord integer,local_spc bigint,local_db bigint,local_relnum bigint))
          INTO v_mapping_ok;
    EXCEPTION WHEN OTHERS THEN
        v_mapping_error := left(SQLERRM,500);
    END;
    BEGIN
        v_baseline := partdist.shard_baseline_status(v_identity.local_oid);
        v_checkpoint := (v_baseline->>'checkpoint_durable')::bigint;
        v_end := (v_baseline->>'end_plsn')::bigint;
    EXCEPTION WHEN OTHERS THEN
        v_baseline_error := left(SQLERRM, 240);
        v_checkpoint := NULL;
        v_end := NULL;
    END;
    BEGIN
        v_copy_broken := partdist.shard_local_copy_broken(v_identity.local_oid);
    EXCEPTION WHEN OTHERS THEN
        v_copy_error := left(SQLERRM, 240);
    END;
    BEGIN
        v_divergence := partdist.shard_divergence(v_identity.local_oid);
        v_divergence_checked := true;
    EXCEPTION WHEN OTHERS THEN
        v_divergence_error := left(SQLERRM, 240);
    END;
    BEGIN
        SELECT to_jsonb(s) INTO v_replay FROM partdist.replay_status() s
         WHERE s.shard = v_identity.local_oid;
    EXCEPTION WHEN OTHERS THEN
        v_replay_error := left(SQLERRM, 240);
    END;
    BEGIN
        v_replay_durable := (v_replay->>'durable')::bigint;
    EXCEPTION WHEN OTHERS THEN
        v_replay_durable := NULL;
    END;
    IF v_end IS NOT NULL AND v_end > 0 AND v_checkpoint >= v_end THEN
        BEGIN
            v_prefix := partdist.partwal_verify_prefix_inventory(
                v_identity.local_oid, v_checkpoint);
        EXCEPTION WHEN OTHERS THEN
            v_prefix_error := left(SQLERRM, 240);
        END;
    END IF;

    IF to_regprocedure('partdist.pg_raft_cluster_uuid()') IS NOT NULL THEN
        BEGIN
            EXECUTE 'SELECT partdist.pg_raft_cluster_uuid()::text' INTO v_cluster;
        EXCEPTION WHEN OTHERS THEN
            v_rli_error := left(SQLERRM, 240);
        END;
    END IF;
    IF to_regprocedure('partdist.pg_raft_local_incarnation_status(bigint)') IS NOT NULL THEN
        BEGIN
            EXECUTE 'SELECT partdist.pg_raft_local_incarnation_status($1)'
               INTO v_rli USING p_group_id;
        EXCEPTION WHEN OTHERS THEN
            v_rli_error := left(SQLERRM, 240);
        END;
    END IF;
    v_local_identity_ok := v_node ~ '^[1-9][0-9]*$'
        AND v_rli->>'status' = 'present'
        AND v_rli->>'state' IN ('staging', 'active')
        AND v_rli->>'group_id' = p_group_id::text
        AND v_rli->>'node_id' = v_node
        AND v_rli->>'cluster_uuid' = v_cluster
        AND v_rli->>'group_generation' ~ '^[1-9][0-9]*$'
        AND v_rli->>'local_incarnation' ~ '^[1-9][0-9]*$'
        AND v_rli->>'authorization_group_id' IN ('0', p_group_id::text)
        AND v_rli->>'authorization_index' ~ '^[1-9][0-9]*$';
    -- Original placements are authorized by group 0; dynamic replicas by
    -- their committed learner invitation. The C verifier checks the exact
    -- independent receipt/RLI, complete RDL/ParWAL, mapping, replay checkpoint
    -- and current configuration. The SQL identity row is not that proof.
    v_physical_ready := coalesce(v_catalog_ok, false)
        AND coalesce(v_local_identity_ok, false)
        AND coalesce(v_fileset->>'relation_exists' = 'true', false)
        AND ((v_recovery->>'role'='leader'
              AND coalesce(v_fileset->>'persisted_fsync_verified'='true',false)
              AND coalesce(v_fileset->>'persisted_match'='true',false))
             OR (v_recovery->>'role'='follower'
                 AND coalesce(v_mapping->>'state'='present',false)
                 AND coalesce(v_mapping->>'durable_verified'='true',false)
                 AND coalesce(v_mapping_ok,false)
                 AND v_mapping->>'base_plsn'=v_baseline->>'base_plsn'))
        AND v_fileset->>'main_relfilenode' = v_identity.relfilenode::text
        AND coalesce(v_baseline->>'baseline_durable' = 'true', false)
        AND v_copy_broken IS FALSE AND v_divergence_checked AND v_divergence IS NULL
        AND v_checkpoint >= v_end
        AND coalesce(v_prefix->>'verified_through_plsn' = v_checkpoint::text, false)
        AND coalesce(v_recovery->>'local_recovery_verified' = 'true', false)
        AND v_recovery->>'group_id' = p_group_id::text
        AND v_recovery->>'local_node' = v_node
        AND v_recovery->>'cluster_uuid' = v_cluster
        AND (v_recovery->>'physical_plsn')::bigint >= v_checkpoint
        AND (v_recovery->>'role' = 'leader' OR
             (coalesce(v_replay->>'armed' = 'true', false)
              AND coalesce(v_replay->>'state' <> 'failed', false)
              AND v_replay_durable >= v_checkpoint));

    RETURN jsonb_build_object(
        'group_id', p_group_id, 'node_id', v_node, 'cluster_uuid', v_cluster,
        'postmaster_start_time', pg_catalog.pg_postmaster_start_time(),
        'local_oid', v_identity.local_oid, 'registered_relfilenode', v_identity.relfilenode,
        'catalog_identity_ok', coalesce(v_catalog_ok, false),
        'local_incarnation_ok', coalesce(v_local_identity_ok, false),
        'local_copy_broken', v_copy_broken, 'divergence', v_divergence,
        'fileset', v_fileset, 'replay_mapping',v_mapping,'replay_mapping_matches_catalog',v_mapping_ok,
        'baseline', v_baseline, 'parwal_prefix', v_prefix,
        'replay', v_replay, 'local_incarnation', v_rli,
        'physical_ready', coalesce(v_physical_ready, false),
        'baseline_incarnation_verified', coalesce(v_recovery->>'baseline_incarnation_verified' = 'true', false),
        'rdl_config_verified', coalesce(v_recovery->>'rdl_config_verified' = 'true', false),
        'recovery_proof', v_recovery, 'cleanup_eligible', false,
        'errors', jsonb_build_object('catalog', v_catalog_error, 'local_incarnation', v_rli_error,
                                     'fileset', v_fileset_error, 'baseline', v_baseline_error,
                                     'parwal_prefix', v_prefix_error, 'replay', v_replay_error,
                                     'local_copy', v_copy_error, 'divergence', v_divergence_error,
                                     'mapping', v_mapping_error));
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_physical_status(bigint,boolean) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_physical_status(p_group_id bigint)
RETURNS jsonb LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
 SELECT partdist.replica_physical_status(p_group_id,false)
$fn$;
REVOKE ALL ON FUNCTION partdist.replica_physical_status(bigint) FROM PUBLIC;
COMMENT ON FUNCTION partdist.replica_physical_status(bigint) IS
    'Current local physical recovery proof, including the independently durable baseline/incarnation, RDL/ParWAL, configuration and replay boundary. An observation cannot authorize source cleanup or a later membership change.';

-- ★ P7-N64（2026-10-05）：本地这份分片副本是否残缺（不可升主、需要重供）。
-- 旧版“基线半程”只在共享内存里，节点重启就丢 —— 实测供副本中途被断电的成员重启后
-- 标记没了。现在还核对持久基线 marker 与 checkpoint；下述零字节索引检查是另一道物理栅栏：
-- 分片任何一个索引文件是 0 字节（btree / hash / gin 都至少有一个元页）⇒ 基线没灌完。
CREATE OR REPLACE FUNCTION shard_local_copy_broken(p_shard OID)
    RETURNS boolean LANGUAGE sql VOLATILE
AS $fn$
    SELECT partdist.shard_baseline_pending(p_shard)
        OR EXISTS (SELECT 1 FROM pg_catalog.pg_index i
                    WHERE i.indrelid = p_shard
                      AND pg_catalog.pg_relation_size(i.indexrelid) = 0)
$fn$;

COMMENT ON FUNCTION shard_baseline_pending(OID) IS
    'FULL_BASELINE 截断前同步 OPEN marker；只有 END、页面/CLOG、持久 checkpoint 和 locmap 一致才解除半程栅栏。重启时从本地文件恢复，损坏或缺失必要 marker 时拒绝升主。';

CREATE OR REPLACE FUNCTION shard_mark_promotion_pending(p_shard OID)
    RETURNS void LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_shard_mark_promotion_pending';

COMMENT ON FUNCTION shard_mark_promotion_pending(OID) IS
    'P7-N31：升主前置返回 1 时调，标记该分片"即将登记为主"15 s；读闸门见此标记会等本地登记 apply 跟上而不是立即拒读。';

CREATE OR REPLACE FUNCTION shard_promoted_selfheld(p_shard OID)
    RETURNS boolean LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_shard_promoted_selfheld';

COMMENT ON FUNCTION shard_promoted_selfheld(OID) IS
    'P7-N23：本节点对该分片仍持「已升主」身份，且（本进程生命期内）升主以来没收到过他人写的 DATA/MARKER；为真时本地流未回放的尾巴全是自己当主时写的，再次升主可跳过追平。';

CREATE OR REPLACE FUNCTION shard_clog_status(p_shard OID, p_xid BIGINT)
    RETURNS integer LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'partdist_shard_clog_read';

COMMENT ON FUNCTION shard_clog_status(OID, BIGINT) IS
    '读本节点分片 clog 里一个分片 xid 的状态：0=IN_PROGRESS（含空洞及 prepared 事务）2=COMMITTED 3=ABORTED；2PC 状态独立保存。';

CREATE OR REPLACE FUNCTION shard_clog_status_full(p_shard OID, p_xid BIGINT)
    RETURNS text LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'partdist_shard_clog_read_full';

COMMENT ON FUNCTION shard_clog_status_full(OID, BIGINT) IS
    '读本节点分片 clog 槽的全文："st=<状态> sts=<start_ts> cts=<commit_ts>"。';

-- P7-N12（之二）：升主节点把 in-doubt 决议映射回分片 xid 并落账（见 raft_boundary.c）
CREATE OR REPLACE FUNCTION partwal_prepare_sxid(
    p_partition_id OID,
    p_dtxid BIGINT,
    p_upto BIGINT,
    OUT sxid BIGINT,
    OUT hdr_gxid BIGINT
) RETURNS record LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_prepare_sxid';

-- Recovery already has the first authenticated PREPARE position.
CREATE OR REPLACE FUNCTION partwal_prepare_sxid(
    p_partition_id OID, p_dtxid BIGINT, p_upto BIGINT, p_prepare_plsn BIGINT,
    OUT sxid BIGINT, OUT hdr_gxid BIGINT
) RETURNS record LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_prepare_sxid';

COMMENT ON FUNCTION partwal_prepare_sxid(OID, BIGINT, BIGINT) IS
    '按 dtxid 在本分区流（1..p_upto）里找 DTX_PREPARE 记录的头部 gxid，再取紧随其后同 gxid 的 PREPARE MARKER 尾块里的分片 xid。找不到返回 NULL。';

CREATE OR REPLACE FUNCTION shard_verdict_apply(
    p_partition_id OID,
    p_sxid BIGINT,
    p_hdr_gxid BIGINT,
    p_committed BOOLEAN,
    p_commit_ts BIGINT
) RETURNS boolean LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_shard_verdict_apply';

COMMENT ON FUNCTION shard_verdict_apply(OID, BIGINT, BIGINT, BOOLEAN, BIGINT) IS
    '把一笔 in-doubt 判决落进本地分片 clog（start_ts 取 PREPARED 槽），并追加带分片 xid 的判决 MARKER 复制给副本（与 leader 侧 dtx_replicate_verdict 同构）。本地已落账即返回，复制失败返回 false。';

COMMENT ON FUNCTION partwal_append_dtx_record(OID, INTEGER, BIGINT, BIGINT, BIGINT, INTEGER, BIGINT[]) IS
    '在本节点该分区的 parwal 流追加一条 DTX 记录并 fsync，返回分配到的 partition_lsn。participants 仅 DECISION(kind=2) 记录携带。';

-- ------------------------------------------------------------------
-- DTX-2PC 决议索引表（DTX_2PC_DESIGN.md §6.2）
-- ------------------------------------------------------------------
-- DECISION 记录本身是权威（它在协调组的 Raft 日志里，达多数派即为全局提交点），
-- 但按 dtxid 顺序扫段文件太慢。协调组的 **apply 路径**在每个组成员上维护这张
-- 索引表，因此切主后新 leader 手里天然就有全表 —— 这正是"协调权随 Raft 选举
-- 自动转移"的落地形态。
--
-- 决议槽一次性：INSERT ... ON CONFLICT (dtxid) DO NOTHING。第一条进入协调组
-- 日志的决议获胜，后到的同 dtxid 决议被忽略（推定中止与正常提交路径可能并发，
-- 见 §2.2）。
CREATE TABLE IF NOT EXISTS dtx_decision (
    dtxid         BIGINT      PRIMARY KEY,
    coord_gsid    BIGINT      NOT NULL,
    verdict       SMALLINT    NOT NULL,   -- 1=COMMIT, 2=ABORT
    commit_ts     BIGINT      NOT NULL DEFAULT 0,
    participants  BIGINT[]    NOT NULL DEFAULT '{}',
    decided_plsn  BIGINT      NOT NULL,   -- 该 DECISION 记录的 partition_lsn
    acked         BIGINT[]    NOT NULL DEFAULT '{}',  -- 已回执的参与组（GC 用）
    decided_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

COMMENT ON TABLE dtx_decision IS
    'DTX-2PC 决议索引：由协调组的 apply 路径在每个成员上维护，供 dtx_status 快速应答。权威仍是协调组日志里的 DECISION 记录。';

-- ------------------------------------------------------------------
-- dtx_participant：本节点在某笔分布式事务里的参与登记（§9.3 的落地形态）
--
-- 由 worker 自己在 PREPARE TRANSACTION 的接线里、经 libpq **独立事务**写入
-- （写在本事务里就会随事务一起进 prepared，谁也看不见）。两个消费方：
--
--   1) master 侧驱动：收齐 PREPARE 应答后逐节点读 gsids 合并出写集，
--      据此算协调组 coord_gsid、再回写下来；
--   2) 参与者恢复守护：本节点崩溃重启后，pg_prepared_xacts 里的 gid 在这里
--      查到 coord_gsid，才知道该向哪个组要决议。
--
-- ★ coord_gsid 为 NULL 的含义是**推定中止安全**的关键：master 严格先把
--   coord_gsid 写到全部参与者、再调 dtx_decide。因此"本行 coord_gsid 仍为
--   NULL" ⇒ 决议**必然还没做过** ⇒ 超时后回滚是安全的。顺序反过来就会出现
--   "全局已 COMMIT、参与者却查不到协调组"的不可解状态。
--
-- 一笔分布式事务在同一节点上可能有多个 gid（Citus 对同一节点可能开多条
-- 连接，gid 末段的 <conn> 不同），所以主键是 (dtxid, gid)。
CREATE TABLE IF NOT EXISTS dtx_participant (
    dtxid       BIGINT      NOT NULL,
    gid         TEXT        NOT NULL,
    gsids       BIGINT[]    NOT NULL,   -- 本节点在该事务里真正写过的分区组
    coord_gsid  BIGINT,                 -- master 下发；NULL = 决议尚未可能发生
    noted_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT pk_dtx_participant PRIMARY KEY (dtxid, gid)
);
CREATE INDEX IF NOT EXISTS idx_dtx_participant_dtxid ON dtx_participant(dtxid);
CREATE INDEX IF NOT EXISTS idx_dtx_participant_noted ON dtx_participant(noted_at);

COMMENT ON TABLE dtx_participant IS
    'DTX-2PC 参与登记：本节点在某笔分布式事务里写过的分区组，以及 master 下发的协调组。'
    'coord_gsid IS NULL 蕴含"决议尚未做过"（master 保证先下发再决议），推定中止据此成立。';

-- worker 自治登记（由 prepare 接线经 libpq 独立事务调用）。
CREATE OR REPLACE FUNCTION dtx_note_participant(
    p_dtxid BIGINT,
    p_gid TEXT,
    p_gsids BIGINT[]
) RETURNS BOOLEAN
    LANGUAGE sql VOLATILE
AS $$
    INSERT INTO partdist.dtx_participant (dtxid, gid, gsids)
    VALUES (p_dtxid, p_gid, p_gsids)
    ON CONFLICT (dtxid, gid) DO UPDATE
       SET gsids = EXCLUDED.gsids, noted_at = now()
    RETURNING true
$$;

COMMENT ON FUNCTION dtx_note_participant(BIGINT, TEXT, BIGINT[]) IS
    '登记本节点在某笔分布式事务里写过的分区组。必须在独立事务里调用。';

-- master 侧第一轮：本节点在该事务里写过的全部分区组（多个 gid 取并集）。
CREATE OR REPLACE FUNCTION dtx_local_participant(p_dtxid BIGINT)
    RETURNS BIGINT[]
    LANGUAGE sql STABLE
AS $$
    SELECT COALESCE(
        (SELECT array_agg(DISTINCT g ORDER BY g)
           FROM partdist.dtx_participant p, unnest(p.gsids) AS g
          WHERE p.dtxid = p_dtxid),
        '{}'::bigint[])
$$;

COMMENT ON FUNCTION dtx_local_participant(BIGINT) IS
    '本节点在该分布式事务里真正写过的分区组（global_shard_id 升序去重）。空数组 = 只读参与者。';

-- master 侧第二轮：下发协调组。必须在 dtx_decide **之前**完成（见表注释）。
CREATE OR REPLACE FUNCTION dtx_note_coord(p_dtxid BIGINT, p_coord_gsid BIGINT)
    RETURNS INTEGER
    LANGUAGE plpgsql VOLATILE
AS $$
DECLARE
    n INTEGER;
BEGIN
    UPDATE partdist.dtx_participant
       SET coord_gsid = p_coord_gsid
     WHERE dtxid = p_dtxid
       AND coord_gsid IS DISTINCT FROM p_coord_gsid;
    GET DIAGNOSTICS n = ROW_COUNT;

    -- 已经是同一个值时 ROW_COUNT=0，但登记确实在，也算成功
    IF n = 0 AND EXISTS (SELECT 1 FROM partdist.dtx_participant WHERE dtxid = p_dtxid) THEN
        n := 1;
    END IF;
    RETURN n;
END;
$$;

COMMENT ON FUNCTION dtx_note_coord(BIGINT, BIGINT) IS
    '把 master 算出的协调组下发到本节点的参与登记。返回受影响行数，0 = 本节点没有该事务的登记。';

-- 参与者恢复守护用：某个 prepared 事务的 (dtxid, coord_gsid, 本节点写过的组)。
CREATE OR REPLACE FUNCTION dtx_participant_of(
    p_gid TEXT,
    OUT dtxid BIGINT,
    OUT coord_gsid BIGINT,
    OUT gsids BIGINT[]
) RETURNS record
    LANGUAGE sql STABLE
AS $$
    SELECT dtxid, coord_gsid, gsids FROM partdist.dtx_participant WHERE gid = p_gid
$$;

COMMENT ON FUNCTION dtx_participant_of(TEXT) IS
    '按 prepared 事务的 gid 取本节点的参与登记。coord_gsid 为 NULL 表示 master 未下发过协调组（⇒ 决议必然未做过）。';

-- GC：登记行的生命周期比 prepared 事务长一点点（prepare 失败会留下孤儿行）。
-- 只删"已无对应 prepared 事务且超过 age"的行；有 prepared 事务在就绝不删，
-- 那正是恢复守护要用的线索。
CREATE OR REPLACE FUNCTION dtx_gc_participant(p_age_seconds INTEGER DEFAULT 3600)
    RETURNS INTEGER
    LANGUAGE plpgsql VOLATILE
AS $$
DECLARE
    n INTEGER;
BEGIN
    DELETE FROM partdist.dtx_participant p
     WHERE p.noted_at < now() - make_interval(secs => p_age_seconds)
       AND NOT EXISTS (SELECT 1 FROM pg_prepared_xacts x WHERE x.gid = p.gid);
    GET DIAGNOSTICS n = ROW_COUNT;
    RETURN n;
END;
$$;

COMMENT ON FUNCTION dtx_gc_participant(INTEGER) IS
    '清理已无对应 prepared 事务的陈旧参与登记（prepare 失败会留下孤儿行）。有 prepared 事务在的行绝不删。';

CREATE OR REPLACE FUNCTION partwal_read_dtx_record(
    p_partition_id OID,
    p_partition_lsn BIGINT,
    OUT kind INTEGER,
    OUT dtxid BIGINT,
    OUT coord_gsid BIGINT,
    OUT commit_ts BIGINT,
    OUT verdict INTEGER,
    OUT participants BIGINT[]
) RETURNS record LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_partdist_partwal_read_dtx_record';

COMMENT ON FUNCTION partwal_read_dtx_record(OID, BIGINT) IS
    '解析该 partition_lsn 上的 DTX 记录；该位置不是 DTX 记录（flags 无 PARTWAL_FLAG_DTX）时返回 NULL。';

COMMENT ON FUNCTION partwal_truncate_to(OID, BIGINT) IS
    'Raft 日志截断时同步截断本节点 pg_parwal：丢弃 partition_lsn > p_keep_upto_part_lsn 的记录并重写 checkpoint。';

CREATE OR REPLACE FUNCTION follower_set_applied_part_lsn(
    p_partition_id OID,
    p_applied_part_lsn BIGINT
) RETURNS BOOLEAN LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_follower_set_applied_part_lsn';

COMMENT ON FUNCTION follower_set_applied_part_lsn(OID, BIGINT) IS
    '推进 follower_partition_map.applied_part_lsn（单调不回退）。数据面 Raft 组是该列的第一个真实写入方。';

-- ==================================================================
-- R1 惰性回放（follower 物理重放）边界函数（FRD §5/§7/§10）
-- ==================================================================

-- leader 侧：构建 + 注册 + 持久化 shard 的物理文件集合（主堆/索引/TOAST）。
-- DDL 变更 fileset 后必须重新调用（FRD §12）。返回成员数。
CREATE OR REPLACE FUNCTION register_shard_fileset(
    p_shard REGCLASS
) RETURNS INTEGER LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_register_shard_fileset';

COMMENT ON FUNCTION register_shard_fileset(REGCLASS) IS
    'Leader 侧：把 shard 的全部物理文件（主堆/索引/TOAST 堆及其索引）注册进捕获反向映射并持久化，索引与 TOAST 的 WAL 记录随主堆进入同一 parwal 流。';

-- ------------------------------------------------------------------
-- T6.1（P6）：全量物理基线
-- ------------------------------------------------------------------
--
-- 把该 shard 的**全部字节**重新灌进它自己的分区流（整页 FPI，走的是 §12
-- DDL 变更那条成熟通路），返回这次基线的起点 partition_lsn。
--
-- 用法：在 **leader** 上对分片表调用，把返回值交给 follower 当
-- base_part_lsn —— 从这一条开始重放，之前的记录一律不看。
--
-- 实装的是设计 §13 约束 2 后半句（"拷贝时记下 partition_lsn 静止点"）。
-- 此前只有前半句：locmap 只配对"哪个文件对哪个文件"，从不配对"从哪个游标
-- 开始"，缺省游标 0 等于沉默地断言"本地文件 == leader 在流起点时的文件"。
DROP FUNCTION IF EXISTS shard_baseline_emit(REGCLASS);

CREATE OR REPLACE FUNCTION shard_baseline_emit(p_shard REGCLASS)
    RETURNS BIGINT
    LANGUAGE c STRICT
    AS 'MODULE_PATHNAME', 'pg_partdist_shard_baseline_emit';

-- ★ P7-N69：定向基线 —— 只有 p_target_node 截断重建，其余 follower 照常回放 FPI、不截断
CREATE OR REPLACE FUNCTION shard_baseline_emit(p_shard REGCLASS, p_target_node INTEGER)
    RETURNS BIGINT
    LANGUAGE c STRICT
    AS 'MODULE_PATHNAME', 'pg_partdist_shard_baseline_emit';

COMMENT ON FUNCTION shard_baseline_emit(REGCLASS) IS
    '发射该 shard 的全量物理基线（整页 FPI 进本分区流），返回基线起点 partition_lsn。取得 AccessExclusiveLock 并最多等待 30 秒，持锁到调用事务结束；源分叉标记保留为待目标验证，END 本身不证明目标已恢复。';

-- fileset 导出：follower 侧 replay_set_locmap 的输入。
CREATE OR REPLACE FUNCTION shard_fileset(
    p_shard REGCLASS,
    OUT role INTEGER,
    OUT ord INTEGER,
    OUT spc OID,
    OUT db OID,
    OUT relnum OID
) RETURNS SETOF record LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_shard_fileset';

COMMENT ON FUNCTION shard_fileset(REGCLASS) IS
    '导出 shard 的物理文件集合描述（role: 0=主堆 1=索引 2=TOAST堆 3=TOAST索引；ord=同 role 内定义序）。';

-- follower 侧：按 (role, ord) 把 leader fileset 与本地 shell 表配对成 loc_map，
-- 持久化到 pg_parwal/<oid>/locmap，并登记补丁 0002 的刷脏豁免。
--
-- ★ T6.2 新增第 7 参 p_base_part_lsn —— **本配对的起效游标**，实装设计
--   §13 约束 2 的后半句（"拷贝时记下 partition_lsn 静止点"）。
--     >0 = 由 partdist.shard_baseline_emit() 给出，自那条全量基线起重放；
--      0 = 显式声明"这条流从关系的出生点开始"。这是**断言**不是缺省值，
--          函数会核对本地关系确为空，不为空即报错。
--
-- ★ 必须先 DROP 旧的 6 参签名再建 7 参版本：只 CREATE OR REPLACE 会留下一个
--   **重载**，而那个 6 参声明仍指向同一个 C 符号 —— 它会去读并不存在的第 7 个
--   参数。带 DEFAULT 的 7 参版本对既有 6 参调用点完全兼容。
DROP FUNCTION IF EXISTS replay_set_locmap(REGCLASS, INTEGER[], INTEGER[], OID[], OID[], OID[]);

CREATE OR REPLACE FUNCTION replay_set_locmap(
    p_local_shard REGCLASS,
    p_roles INTEGER[],
    p_ords INTEGER[],
    p_spcs OID[],
    p_dbs OID[],
    p_relnums OID[],
    p_base_part_lsn BIGINT DEFAULT 0
) RETURNS INTEGER LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_replay_set_locmap';

COMMENT ON FUNCTION replay_set_locmap(REGCLASS, INTEGER[], INTEGER[], OID[], OID[], OID[], BIGINT) IS
    'Follower 侧：建立 leader→本地 文件号映射（loc_map）+ 本配对的起效游标。两侧索引/TOAST 结构必须一致（同源物理基线，FRD §13.2）。p_base_part_lsn>0 取自 shard_baseline_emit()；=0 是"从流起点开始"的断言，函数会核对本地关系为空。';

-- follower 侧当前生效的 loc_map。leader 一次 VACUUM FULL/REINDEX/TRUNCATE
-- 就会经 CTRL:FILESET_UPDATE 把 leader_relnum 整体换掉（FRD §12），
-- 「控制记录应用了没有」要能直接查，而不是从页面比对通没通去反推。
CREATE OR REPLACE FUNCTION replay_locmap(
    p_local_shard REGCLASS,
    OUT role INTEGER,
    OUT ord INTEGER,
    OUT leader_spc OID,
    OUT leader_db OID,
    OUT leader_relnum OID,
    OUT local_relnum OID
) RETURNS SETOF record LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_replay_locmap';

COMMENT ON FUNCTION replay_locmap(REGCLASS) IS
    'Follower 侧当前生效的 leader→本地 文件号映射（含 role/ord 配对键）。';

-- 启停该 shard 的物理回放（启用标记持久化，节点重启后自动恢复）。
CREATE OR REPLACE FUNCTION replay_enable(
    p_local_shard REGCLASS
) RETURNS BOOLEAN LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_replay_enable';

CREATE OR REPLACE FUNCTION replay_disable(
    p_local_shard REGCLASS
) RETURNS BOOLEAN LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_replay_disable';

COMMENT ON FUNCTION replay_enable(REGCLASS) IS
    '允许该本地 shard 副本被触发回放（前提：已 replay_set_locmap）。注意惰性语义：本函数只是 arm，不会开始回放，真正的回放由 replay_catchup 触发。';
COMMENT ON FUNCTION replay_disable(REGCLASS) IS
    '解除该本地 shard 副本的 armed 状态，此后 replay_catchup 会被拒绝。';

-- 回放状态观测。
CREATE OR REPLACE FUNCTION replay_status(
    OUT shard OID,
    OUT armed BOOLEAN,
    OUT state TEXT,
    OUT claimed_by INTEGER,
    OUT applied BIGINT,
    OUT target BIGINT,
    OUT durable BIGINT,
    OUT max_orig PG_LSN
) RETURNS SETOF record LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_replay_status';

COMMENT ON FUNCTION replay_status() IS
    '各回放槽位状态：armed=是否允许被触发（惰性：armed 不等于在回放），state=idle/catching_up/failed，applied=已回放到的 partition_lsn，target=当前触发目标，durable=apply_checkpoint 落盘游标。';

-- ==================================================================
-- 惰性回放触发入口（L1）
-- ==================================================================

-- 升主和显式恢复在这里等待物理回放，并提交冻结账目。
-- p_upto 是本分片已提交的 ParWAL PLSN。生产调用方须从该组的 Raft
-- 提交证据取得这个上界。NULL 仅在 replay_trust_local_segments 开启时可用。
-- 健康副本的普通写入另由本机维护进程核验后分批交给回放池。
CREATE OR REPLACE FUNCTION replay_catchup(
    p_local_shard REGCLASS,
    p_upto BIGINT DEFAULT NULL,
    p_timeout_ms INTEGER DEFAULT 300000
) RETURNS BIGINT LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_replay_catchup';

COMMENT ON FUNCTION replay_catchup(REGCLASS, BIGINT, INTEGER) IS
    '惰性回放触发入口：把该副本追平到 p_upto（NULL=本地全部字节；升主时传 Raft commit_index），同步等待完成，返回追平后的 applied_part_lsn。';

-- ------------------------------------------------------------------
-- T6.3b：升主时保持本机 WAL 链连续，并使下一个页面更新的 LSN 超过原主坐标。
-- ------------------------------------------------------------------
CREATE OR REPLACE FUNCTION advance_wal_past_shard(
    p_local_shard REGCLASS
) RETURNS PG_LSN LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_advance_wal_past_shard';

CREATE OR REPLACE FUNCTION advance_wal_to(
    p_target PG_LSN
) RETURNS PG_LSN LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_advance_wal_to';

COMMENT ON FUNCTION advance_wal_to(PG_LSN) IS
    '限超级用户。升主时，通过本机 WAL 记录及正常的 WAL 段切换，将持久写入位置推进到目标 LSN 之后。恢复栅栏关闭或所需跨度超过配置预算时，请核对节点恢复日志及目标 LSN 后重试。';

CREATE OR REPLACE FUNCTION shard_xid_raise_watermark(
    p_shard OID,
    p_watermark BIGINT
) RETURNS void LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_shard_xid_raise_watermark';

COMMENT ON FUNCTION shard_xid_raise_watermark(OID, BIGINT) IS
    '把本分片的发号水位抬到 p_watermark（只升不降）。供给副本时由 leader 把自己的水位带过去：纯靠物理基线建出来的副本，元组里带的是分片 xid，却没有任何 MARKER 教它水位——水位为 0 会让 T6.3c 的读闸门把它误当成遗留副本放行，也会让 T6.4 的切主认领区间为空。';

CREATE OR REPLACE FUNCTION shard_divergence(p_shard OID)
    RETURNS TEXT LANGUAGE c STABLE
    AS 'MODULE_PATHNAME', 'partdist_shard_divergence';

COMMENT ON FUNCTION shard_divergence(OID) IS
    '分片副本可能分叉的非事务性持久标记：返回时刻与原因，无标记返回 NULL。发射物理基线不会清标；必须逐个证明目标的基线、ParWAL、Raft、回放进度和重启恢复后再完成修复。';

-- R3 读路径取证（FOLLOWER_REPLAY_DESIGN.md §9.4）：把"两跳"摊开。
--   role       本关系在本节点的角色：native_leader / replica / promoted
--   watermark  升主水位 W（promoted 才有意义）
--   nxidmap    本后端缓存的 xid_map 条目数
--   gxid       该 xid 翻出来的全局事务号；NULL = 不属于回放宇宙
--   status     gclog 里的判决：running/prepared/committed/aborted，
--              或 not_replayed（gxid 解不出来）
CREATE OR REPLACE FUNCTION route_resolve(
    p_rel OID,
    p_xid BIGINT,
    OUT role TEXT,
    OUT watermark BIGINT,
    OUT nxidmap INTEGER,
    OUT gxid BIGINT,
    OUT status TEXT
) RETURNS record LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'partdist_route_resolve';

COMMENT ON FUNCTION route_resolve(OID, BIGINT) IS
    'R3 读路径取证：本关系的路由角色/升主水位/xid_map 规模，以及给定 xid 翻成的 gxid 与 gclog 判决。';

CREATE OR REPLACE FUNCTION route_status(p_shard OID)
    RETURNS TEXT LANGUAGE c STABLE
    AS 'MODULE_PATHNAME', 'partdist_route_status';

COMMENT ON FUNCTION route_status(OID) IS
    'FRD §11 步骤 5 的观测面：该分片在**本节点**上的角色（promoted / replica_or_plain）、写入会不会被 wal_insert_hook 捕获、fileset 成员数、分配器水位。此前这三件事分散在 replay_status() / 文件系统 / shard_xid_next()，交接出问题时最需要的恰恰是这一句。';

-- T7.27（P7-W2）：捕获环观测面
CREATE OR REPLACE FUNCTION partwal_ring_stats(
    OUT capacity INTEGER,
    OUT unconsumed INTEGER,
    OUT overwrites BIGINT,
    OUT backpressure_flushes BIGINT,
    OUT diverged_pending BOOLEAN
) RETURNS record LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_partwal_ring_stats';

COMMENT ON FUNCTION partwal_ring_stats() IS
    'T7.27/P7-W2：全节点共享捕获环的容量、未消费槽位数、累计覆盖次数（>0 即有记录没进分区流、副本缺记录）、写路径背压排空次数、是否有待自动修复的分叉标记。';

CREATE OR REPLACE FUNCTION repair_diverged_shards()
    RETURNS TEXT LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_repair_diverged_shards';

-- ★ P7-N66：只修指定分片（升主前置用，避免一个组的升主替别的组发基线、串成跨组等待链）
CREATE OR REPLACE FUNCTION repair_diverged_shards(p_only OID)
    RETURNS TEXT LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_repair_diverged_shards';

COMMENT ON FUNCTION repair_diverged_shards() IS
    '扫描带分叉标记的分片；能发射基线的只返回 emitted_pending_validation 并保留标记，不能以发射成功推断目标已持久恢复。发不出去的计入 skipped。限超级用户；旧自动修复尚无目标证明闭环。';

CREATE OR REPLACE FUNCTION shard_clear_divergence(p_shard OID)
    RETURNS void LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_shard_clear_divergence';

COMMENT ON FUNCTION shard_clear_divergence(OID) IS
    '无目标持久恢复证明的旧清标入口已禁止，返回 0A000。保留标记直到实现逐目标基线、ParWAL、Raft、重启与路由证明的 finalize。';

-- ------------------------------------------------------------------
-- 批次 #7：副本供给（在 leader 上调用，向目标节点推）
-- ------------------------------------------------------------------
CREATE OR REPLACE FUNCTION provision_shard_replica(
    p_global_shard_id BIGINT,
    p_target_node     INTEGER
) RETURNS TEXT LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_provision_shard_replica';

-- P7-N25：新主登记后由一次性工作者调用；也可人工调。在本节点（须是该组 leader）上判定前任主 p_target
-- 有无 armed 回放槽位，没有就 provision_shard_replica(p_gsid, p_target)。返回 not_leader / not_needed / done: … / retry: …
CREATE OR REPLACE FUNCTION reprovision_demoted(p_gsid BIGINT, p_target INTEGER)
    RETURNS TEXT LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_reprovision_demoted';

-- 2026-10-12：自动归队的兜底扫尾。pg_raft maintenance 进程每 60 s 经常驻连接调一次。
CREATE OR REPLACE FUNCTION reprovision_sweep()
    RETURNS INTEGER LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_reprovision_sweep';

COMMENT ON FUNCTION reprovision_sweep() IS
    '对本节点此刻是 leader 且持已升主记号的数据组，逐对端批量核对成员副本是否健康（armed、未 failed、不残缺、无分叉），连续两轮不健康的排自动重供。补的是归队请求撞 not_leader 被丢、此后再没人替它重供的洞。返回本轮排上的重供数。';

COMMENT ON FUNCTION provision_shard_replica(BIGINT, INTEGER) IS
    '把「给分片 X 在节点 N 上建一个副本」做成一个入口：本地登记 fileset → 发物理基线（§13 约束 2 的静止点）→ 到目标节点建壳表、按该基线的 partition_lsn 配 locmap、arm 回放。此前 register_shard_fileset/replay_set_locmap/replay_enable 在产品代码里没有任何调用方，副本只能靠人手建。须在该分片的 leader 上、由超级用户调用。';

-- ------------------------------------------------------------------
-- T6.4：§6.6 第三支，切主认领
-- ------------------------------------------------------------------
CREATE OR REPLACE FUNCTION shard_claim_on_promote(
    p_shard OID
) RETURNS INTEGER LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_shard_claim_on_promote';

COMMENT ON FUNCTION shard_claim_on_promote(OID) IS
    '升主收尾：把该分片 [claim_wm, watermark) 区间内仍是 RUNNING（含空洞）的分片 xid 一律改判 ABORTED——新主追平后流里没有提交标记即从未提交过。PREPARED 不动（§6.6 第二支），调用方须先 dtx_close_indoubt。与 T2.4 的挂槽认领不同：升主的 follower 上槽位一定已存在（回放推水位时就挂了），那条路径一条都不认领，所以切主必须有自己的入口。返回改判条数。';

COMMENT ON FUNCTION advance_wal_past_shard(REGCLASS) IS
    '升主前置：把本地 WAL 插入位点推进到该分片 max_orig_lsn（已应用的最大 leader 坐标 LSN）之后。不做的后果是升主后写入的数据在一次本地崩溃后消失——新记录 LSN 小于页面携带的 leader LSN，恢复时被 lsn <= PageGetLSN 当作"已更新过"跳过。返回推进后的插入位点；本节点没有该分片回放游标时返回 NULL。';

-- ==================================================================
-- 增强型 CLOG（pg_gclog）核账入口（R2-d）
-- ==================================================================

-- 回放引入的 xid 是**别的节点**分配的，本地原生 clog 对它们一无所知
-- （nextXid 被推进但从未 ExtendCLOG）。判决落在 pg_gclog/<node_id>/ 里，
-- 键是 gxid = (node_id << 48) | local_xid。
--
-- 从未写过的槽返回 running —— 稀疏文件空洞语义，等价"未决 = 不可见"，
-- 是安全的默认值。
CREATE OR REPLACE FUNCTION gclog_status(
    p_node_id INTEGER,
    p_local_xid BIGINT,
    OUT status TEXT,
    OUT start_ts BIGINT,
    OUT commit_ts BIGINT
) RETURNS record LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'pg_partdist_gclog_status';

COMMENT ON FUNCTION gclog_status(INTEGER, BIGINT) IS
    '查增强型 CLOG 里某个全局事务的判决：status = running/prepared/committed/aborted，commit_ts 在 aborted 时为 0。running 也表示"从未记过账"。';

-- ==================================================================
-- 副本壳表的冻结账目暴露面（R2-e，FRD §13 约束 5）
-- ==================================================================

-- 副本壳表的 relfrozenxid **不由本地 vacuum 维护** —— 冻结是靠回放 leader 的
-- freeze 记录实现的，元组物理上确实被冻了，但 pg_class.relfrozenxid 这个
-- **目录字段**没人更新，于是它的 age() 会一直涨。
--
-- 光靠建表时的 autovacuum_enabled=off **挡不住**：内核 autovacuum.c 里写着
--     if (!av_enabled && !force_vacuum)   /* But ignore if at risk */
-- 一旦 relfrozenxid 落后超过 autovacuum_freeze_max_age，force_vacuum 为真，
-- autovacuum_enabled=off 就被忽略，副本壳表会被强制 anti-wraparound vacuum
-- 扫到 —— 而它的元组带的是**外来节点的 xid**，本地 clog 要么没有对应页
-- （报 "could not access status of transaction"），要么给出张冠李戴的答案。
--
-- 同时这些表还会把库级 datfrozenxid 压住，阻塞 clog 截断。
--
-- 本函数只做**观测**：把每个副本壳表离强制阈值还有多远摆出来。
-- 真正的处置（同步 leader 的 relfrozenxid，或显式推进本地值）需要 CTRL
-- 记录通道（§12），属后续工作。
CREATE OR REPLACE FUNCTION replay_freeze_status(
    OUT shard REGCLASS,
    OUT relfrozenxid_age BIGINT,
    OUT force_threshold BIGINT,
    OUT pct_to_force NUMERIC,
    OUT autovacuum_off BOOLEAN
) RETURNS SETOF record LANGUAGE sql STABLE AS $$
    SELECT c.oid::regclass,
           age(c.relfrozenxid)::bigint,
           current_setting('autovacuum_freeze_max_age')::bigint,
           round(100.0 * age(c.relfrozenxid)
                 / current_setting('autovacuum_freeze_max_age')::numeric, 2),
           -- 布尔 reloption 存的是 off/false/no/0 等多种写法，别只匹配一种
           coalesce(array_to_string(c.reloptions, ',')
                    ~* 'autovacuum_enabled=(off|false|no|0)(,|$)', false)
    FROM pg_class c
    WHERE c.relkind = 'r'
      AND EXISTS (SELECT 1 FROM partdist.replay_status() s WHERE s.shard = c.oid)
    ORDER BY age(c.relfrozenxid) DESC
$$;

COMMENT ON FUNCTION replay_freeze_status() IS
    '副本壳表的冻结账目暴露面（FRD §13 约束 5）：pct_to_force 达到 100% 时内核会忽略 autovacuum_enabled=off 强制回卷 vacuum，而副本元组带的是外来 xid，本地无法解释。';

-- ------------------------------------------------------------------
-- 陈旧回放槽位与 pg_parwal 目录的回收
-- ------------------------------------------------------------------
--
-- 槽位上限 REPLAY_MAX_SHARDS(64)，而壳表 DROP 之后槽位不会自动释放、
-- pg_parwal/<oid>/ 也不会删 —— launcher 重启还会从这些目录把槽位重建出来。
-- 反复建/删副本的环境会先攒满目录（实测一天密集测试后每节点 143–148 个），
-- 再撞上"回放槽位已满"，此后新副本一个都建不了。
--
-- 判据只有一条：**目录名那个 OID 在 pg_class 里已经不存在**。目录名就是本地
-- shard（或副本壳表）的 OID，关系还在就说明这份流仍有主，一律不碰；关系没了，
-- 流就是垃圾 —— 无论本节点对该分片是 primary 还是 secondary，判据都一样。
--
-- 被活着的 worker 认领的槽位一律不动（它可能正在其上回放）。
-- replay_set_locmap() 会在建槽之前自动调一次，所以正常路径无需手工执行；
-- 本函数供运维在"目录攒太多但暂时不建新副本"时主动清理。
CREATE OR REPLACE FUNCTION replay_reclaim_stale(
    p_grace_seconds INTEGER DEFAULT 300,
    OUT slots_freed INTEGER,
    OUT dirs_removed INTEGER)
    RETURNS record LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'pg_partdist_replay_reclaim_stale';

COMMENT ON FUNCTION replay_reclaim_stale(INTEGER) IS
    '检查可能遗留的回放槽位和 pg_parwal 目录；缺少身份和清理证明时保留现场并给出诊断。已退休副本应重试原有已验证清理请求。';

-- TX-TSO-MVCC（T2.7）：把既有 partition_map 分区登记为分片打标表。
-- P2 只支持登记不支持撤销（DROP TABLE 即全清）；需超级用户、建议自动提交。
CREATE OR REPLACE FUNCTION partdist_set_shard_mvcc(rel regclass,
                                                   enable boolean DEFAULT true)
RETURNS void
AS 'MODULE_PATHNAME', 'partdist_set_shard_mvcc'
LANGUAGE C STRICT;

-- T7.30（P7-V4）：按全局分片号在**本节点**登记打标（placement 上调用；副本壳表、非空表拒绝）。
-- 分布表请用协调者上的 set_table_shard_mvcc(regclass)，它逐 placement 下发本函数。
-- ★ P7-N40：清掉本节点的孤儿打标登记（pg_shard_xid/<oid> 还在、OID 已无对应表）。
-- 返回清掉几个。孤儿的来路见 shard_xid.c 里的注释；DROP 判据已修，这个函数是给存量用的。
CREATE OR REPLACE FUNCTION shard_mvcc_gc_orphans()
    RETURNS integer LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_shard_mvcc_gc_orphans';

COMMENT ON FUNCTION shard_mvcc_gc_orphans() IS
    'P7-N40：清掉本节点 pg_shard_xid/ 里 OID 已无对应表的孤儿登记（连同 pg_shard_clog 目录、共享内存登记、分配器槽位）。';

CREATE OR REPLACE FUNCTION shard_mvcc_register(p_shardid bigint)
RETURNS text
AS 'MODULE_PATHNAME', 'partdist_shard_mvcc_register'
LANGUAGE C STRICT VOLATILE;

-- T7.30 观测点："registered=yes|no evidence=yes|no replica=yes|no"
CREATE OR REPLACE FUNCTION shard_mvcc_status(p_rel oid)
RETURNS text
AS 'MODULE_PATHNAME', 'partdist_shard_mvcc_status'
LANGUAGE C STRICT STABLE;

-- T7.30（P7-V4）：**协调者上一次调用**，把一张分布表的全部分片登记为打标表。
-- 取代"组内每个成员各自 ALTER SYSTEM SET pg_partdist.shard_relids = '<本节点 OID 列表>'"
-- 的手工做法。时机：建表（含索引 —— 打标后禁 CREATE INDEX）之后、写入数据之前。
-- 副本不登记：身份随 CTRL SHARD_MVCC / 物理基线落成证据目录，升主时继承（T7.4）。
-- 每行一个 placement；status 以 registered/already 开头为成功，其余为失败原因。幂等，可重跑。
CREATE OR REPLACE FUNCTION set_table_shard_mvcc(p_table regclass)
RETURNS TABLE(shardid bigint, node_port integer, status text)
LANGUAGE plpgsql VOLATILE
SET search_path = partdist, pg_catalog
AS $fn$
DECLARE
    v       record;
    v_ok    boolean;
    v_res   text;
    v_n     integer := 0;
    v_bad   integer := 0;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_dist_partition d
                    WHERE d.logicalrelid = p_table AND d.partmethod <> 'n') THEN
        RAISE EXCEPTION 'set_table_shard_mvcc: % 不是（非引用表的）分布表', p_table;
    END IF;

    -- ⓪ 分片身份（shard_identity）：建表之后没人自动填，登记靠它把 shardid 翻成本地 OID。
    --   每个涉及的节点跑一次，幂等（与 raft_replicate_table_shards 同款前置）。
    FOR v IN
        SELECT DISTINCT n.nodename, n.nodeport
          FROM pg_catalog.pg_dist_shard s
          JOIN pg_catalog.pg_dist_placement p ON p.shardid = s.shardid
          JOIN pg_catalog.pg_dist_node n ON n.groupid = p.groupid AND n.noderole = 'primary'
         WHERE s.logicalrelid = p_table
    LOOP
        SELECT r.success, r.result INTO v_ok, v_res
          FROM pg_catalog.master_run_on_worker(ARRAY[v.nodename], ARRAY[v.nodeport],
               ARRAY['SELECT partdist.rebuild_shard_identity()'], false) r;
        IF NOT v_ok THEN
            RAISE EXCEPTION 'set_table_shard_mvcc: %:% 上重建分片身份失败（%）',
                v.nodename, v.nodeport, v_res;
        END IF;
    END LOOP;

    FOR v IN
        SELECT s.shardid AS sid, n.nodename, n.nodeport
          FROM pg_catalog.pg_dist_shard s
          JOIN pg_catalog.pg_dist_placement p ON p.shardid = s.shardid
          JOIN pg_catalog.pg_dist_node n ON n.groupid = p.groupid AND n.noderole = 'primary'
         WHERE s.logicalrelid = p_table
         ORDER BY s.shardid, n.nodeport
    LOOP
        v_n := v_n + 1;
        SELECT r.success, r.result INTO v_ok, v_res
          FROM pg_catalog.master_run_on_worker(ARRAY[v.nodename], ARRAY[v.nodeport],
               ARRAY[format('SELECT partdist.shard_mvcc_register(%s)', v.sid)], false) r;
        shardid   := v.sid;
        node_port := v.nodeport;
        status    := CASE WHEN v_ok THEN v_res ELSE 'FAILED: ' || v_res END;
        IF status !~ '^(registered|already) ' THEN
            v_bad := v_bad + 1;
        END IF;
        RETURN NEXT;
    END LOOP;

    IF v_n = 0 THEN
        RAISE EXCEPTION 'set_table_shard_mvcc: % 没有任何 placement', p_table;
    END IF;
    IF v_bad > 0 THEN
        RAISE WARNING 'set_table_shard_mvcc: % 个 placement 中 % 个登记失败，见 status 列；修正后可重跑（幂等）',
            v_n, v_bad;
    END IF;
END
$fn$;

-- TX-TSO-MVCC（T3.1）：TSO 服务入口（v1 = master 内存计数器，设计 §2.4）。
-- 只有 pg_partdist.tso_master=on 的节点服务；worker 经 libpq 调用（T3.2）。
CREATE OR REPLACE FUNCTION partdist_tso_start_ts(node int, oldest bigint)
RETURNS bigint AS 'MODULE_PATHNAME', 'partdist_tso_start_ts' LANGUAGE C STRICT;
CREATE OR REPLACE FUNCTION partdist_tso_commit_ts()
RETURNS bigint AS 'MODULE_PATHNAME', 'partdist_tso_commit_ts' LANGUAGE C STRICT;
CREATE OR REPLACE FUNCTION partdist_tso_status()
RETURNS text AS 'MODULE_PATHNAME', 'partdist_tso_status' LANGUAGE C STRICT;

-- TX-TSO-MVCC（T3.2）：worker 取号通路的调试/验收入口（内部 C API 为正道）。
CREATE OR REPLACE FUNCTION partdist_tso_client_start_ts()
RETURNS bigint AS 'MODULE_PATHNAME', 'partdist_tso_client_start_ts' LANGUAGE C STRICT;
CREATE OR REPLACE FUNCTION partdist_tso_client_commit_ts()
RETURNS bigint AS 'MODULE_PATHNAME', 'partdist_tso_client_commit_ts' LANGUAGE C STRICT;

-- TX-TSO-MVCC（T3.5）：GlobalSafeTs——心跳续租（worker bgworker 调用）与读出。
CREATE OR REPLACE FUNCTION partdist_tso_heartbeat(node int, oldest bigint)
RETURNS bigint AS 'MODULE_PATHNAME', 'partdist_tso_heartbeat' LANGUAGE C STRICT;
CREATE OR REPLACE FUNCTION partdist_global_safe_ts()
RETURNS bigint AS 'MODULE_PATHNAME', 'partdist_global_safe_ts' LANGUAGE C STRICT;

-- TX-TSO-MVCC（T4.1）：连接加入协议与 globalXID 分配器。
CREATE OR REPLACE FUNCTION partdist_join_global_txn(gxid bigint, start_ts bigint,
                                                    coord_gsid bigint DEFAULT 0)
RETURNS void AS 'MODULE_PATHNAME', 'partdist_join_global_txn' LANGUAGE C STRICT;
CREATE OR REPLACE FUNCTION partdist_gxid_next()
RETURNS bigint AS 'MODULE_PATHNAME', 'partdist_gxid_next' LANGUAGE C STRICT;

-- ------------------------------------------------------------------
-- T4.5：未决 2PC 决议收敛（TX_TSO_MVCC_DESING.md §3.3/§4.2）
-- ------------------------------------------------------------------

-- 只读决议窥视：在协调组 leader 上答该 dtxid 的判决；非 leader 或无决议
-- 返回 0 行。与 dtx_status 的本质区别：**绝不写推定中止**——这是读者与
-- 清扫的问询口，"首决胜出"的 ABORT 安装只属于恢复守护（dtx_status）。
CREATE OR REPLACE FUNCTION dtx_peek(
    p_coord_gsid bigint,
    p_dtxid bigint
) RETURNS TABLE(verdict integer, commit_ts bigint)
LANGUAGE plpgsql VOLATILE AS $fn$
-- 改 plpgsql 的**唯一理由**见下面 R-P4-16：补读必须另起一条语句。
DECLARE
    v_is_leader boolean;
    v_verdict   integer;
    v_cts       bigint;
BEGIN
    -- R-P4-12：应答前先把**自己**的 apply 积压排空。新当选的 leader 可能
    -- 正是尚未 apply 该决议的成员（决议在多数派上、选举合法），不追平就
    -- 读本地表 ⇒ 谁都问不到判决（实测 90s 不收敛）。drain 幂等、非 leader
    -- 或无该组时返回 -1，不影响下面的门控语义。
    PERFORM partdist.pg_raft_group_drain_apply(p_coord_gsid);

    SELECT EXISTS (SELECT 1 FROM partdist.pg_raft_group_status() s
                    WHERE s.group_id = p_coord_gsid AND s.state = 'leader')
      INTO v_is_leader;

    -- ① 本地答案：仍受 leader 门控（follower 有 apply 滞后会答错）。
    IF v_is_leader THEN
        SELECT d.verdict::integer, d.commit_ts::bigint
          INTO v_verdict, v_cts
          FROM partdist.dtx_decision d WHERE d.dtxid = p_dtxid;
        IF FOUND THEN
            verdict := v_verdict; commit_ts := v_cts;
            RETURN NEXT; RETURN;
        END IF;
    END IF;

    -- ② 本地无答案 ⇒ 转问组内成员（R-P4-13 绕行 + R-P4-14 去门控）。
    -- 决议是一次性的正向事实（写下不再改），从谁那里读到都等价；本步只读，
    -- 不写推定中止。拉到即幂等补进本地表，下次无需再远程问。
    v_verdict := partdist.pg_raft_group_peer_decision(p_coord_gsid, p_dtxid);
    IF v_verdict IS NULL OR v_verdict NOT IN (1, 2) THEN
        -- ★ P7-N52（之三）：leader 排空 apply 后本地与组内都查无决议 ⇒ 这是**权威的"未决"**，
        --   返回一行 verdict=0；非 leader 仍返回 0 行（"不知道"）。问询方据此区分
        --   "确实还没决议"（读者按未提交）与"没问到"（读者报可重试错误）。
        -- ★ P7-N65（2026-10-05）：leader 还没提交过本任期的条目时，前任期留下的决议
        --   可能还在它日志的未提交尾巴里、谁都没 apply —— 这时说"没有"不算数，答"不知道"。
        IF v_is_leader AND partdist.pg_raft_group_leader_settled(p_coord_gsid) THEN
            verdict := 0; commit_ts := 0;
            RETURN NEXT;
        END IF;
        RETURN;
    END IF;

    -- ★ R-P4-16（2026-08-17，修的是 R-P4-13 绕行自身的缺陷）：
    -- 上一步已把决议幂等补进本地表，但**必须另起一条语句**再读才拿得到
    -- commit_ts —— 首版把补读写成同一条 SQL 里的 LEFT JOIN，那个 JOIN 用的
    -- 是语句开始时的快照，看不到函数刚插进去的行，于是答出
    -- "verdict=1 而 commit_ts=0"。实测取证：5433 答 `1@0`，而组内两个成员
    -- 都是 `1@22`。
    SELECT d.commit_ts::bigint INTO v_cts
      FROM partdist.dtx_decision d WHERE d.dtxid = p_dtxid;

    -- ★ 守卫：COMMIT 判决必须带有效 commit_ts，否则宁可答"无从判定"让调用方
    -- 重试，**绝不能把 cts=0 发出去**。参与方拿到 `1@0` 只有两种下场，实测
    -- 两种都出现过：拒收 ⇒ 落 ABORTED 并注销登记（清扫再无东西可扫，Q3 必然
    -- 60s 超时，取证见 st=3 sts=20 cts=0）；或收下 ⇒ 落一个时间戳错误的
    -- COMMITTED，破坏 SI（M1 取证见 st=2 sts=4 cts=0）。
    -- ABORT 判决与 commit_ts 无关，0 是正常值。
    IF v_verdict = 1 AND coalesce(v_cts, 0) <= 0 THEN
        RETURN;                 -- 答不全就不答
    END IF;

    verdict := v_verdict; commit_ts := coalesce(v_cts, 0);
    RETURN NEXT;
END
$fn$;

COMMENT ON FUNCTION dtx_peek(bigint, bigint) IS
    '只读决议窥视（T4.5）：leader 查无决议时返回一行 verdict=0（权威未决，P7-N52），非 leader 问不到返回 0 行；本地答案受 leader 门控（follower 有 apply 滞后会答错）；本地无答案时转问组内成员（R-P4-13/14）并另起语句补读 commit_ts（R-P4-16）；COMMIT 判决缺有效 commit_ts 时宁可返回 0 行，绝不写推定中止、绝不答半个判决。';

-- 问询核心：SPI 解析协调组 leader 地址（partition_map→node_map）+ 远程
-- dtx_peek。verdict 0=无从判定 1=COMMIT 2=ABORT。
-- 注意：单行复合返回（OUT + RETURNS record，proretset=false）。写成
-- RETURNS TABLE 会被标记为集合返回函数，与 C 侧的单行返回协议不符，
-- SQL 调用即报 "set-valued function called in context ..."（读者③首轮
-- 静默失败的根因——清扫通道直调 C 核心不经 SQL，故只有读者路径中招）。
CREATE OR REPLACE FUNCTION dtx_inquire(
    p_coord_gsid bigint,
    p_dtxid bigint,
    OUT verdict integer,
    OUT commit_ts bigint
) RETURNS record
LANGUAGE c VOLATILE AS 'MODULE_PATHNAME', 'partdist_dtx_inquire';

-- 清扫一轮本节点未决 2PC 登记（心跳工作者自连周期触发；测试可手动调），
-- 返回收敛笔数。
CREATE OR REPLACE FUNCTION dtx_pending_sweep()
    RETURNS integer LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_dtx_pending_sweep';

CREATE OR REPLACE FUNCTION dtx_pending_count()
    RETURNS integer LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_dtx_pending_count';

-- T4.5②：决议广播的接收端。按 dtxid 找本节点未决登记并幂等落分片 clog，
-- 返回落账笔数（0 = 本节点没参与 / 已收敛）。推送是优化，拉取（dtx_inquire
-- / dtx_pending_sweep）仍是兜底真相源。
CREATE OR REPLACE FUNCTION dtx_apply_decision(
    p_dtxid bigint,
    p_verdict integer,
    p_commit_ts bigint
) RETURNS integer LANGUAGE c VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_dtx_apply_decision';

-- ------------------------------------------------------------------
-- T7.23（P7-R2）：给一张分布表的**全部分片**建组 + 供副本（在协调者上调用）
-- ------------------------------------------------------------------
-- 在此之前，每个分片都要人手走一遍：在 placement 节点建组 → 等它当选 →
-- Version 0 means the legacy local group-create / drop-and-retry sequence is
-- fenced.  A future version may be advertised only after the control group
-- commits a trusted data-group genesis and onboarding uses learner catch-up
-- plus committed membership changes.  The CREATE hook checks this before
-- Citus commits an empty table's placement metadata.
CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_protocol_version()
RETURNS integer LANGUAGE sql STABLE AS $$ SELECT 0 $$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_protocol_version() FROM PUBLIC;

-- 在各副本节点建组 → 回 leader 上 provision_shard_replica。一张 32 分片的表
-- 就是上百条命令，而这几步的**顺序**是踩出来的（见 test_clog_hole_c4 的
-- P7-T1：先铺副本再建组、或者建完发现主不对就推倒重来，都会让选举把 Citus
-- placement 迁到一个没有数据的节点上）。本函数把那条已验证的顺序固化下来：
--
--   ① placement 节点先建组、领先几秒（有数据的节点先当主）；
--   ② 再让副本节点入组，等 placement 当选 —— 落到副本上就只拆这个组重来；
--   ③ 再确认组主仍在 placement，由它逐个 provision_shard_replica（它自己会
--      发物理基线、建壳表、配 locmap、arm 回放）。
--
-- 单个分片失败不拖累其余：逐分片返回一行状态，调用方据此重试失败的那几个。
-- 副本节点按 pg_dist_node 里 worker 的顺序、从 placement 之后轮转挑选，
-- 让副本在 worker 之间摊开，而不是全挤到头几个节点上。
CREATE OR REPLACE FUNCTION raft_replicate_table_shards(
    p_table    regclass,
    p_replicas integer DEFAULT 1,
    p_leader_timeout_s integer DEFAULT 60
) RETURNS TABLE(shardid bigint, leader_port integer, replica_ports integer[], status text)
LANGUAGE plpgsql VOLATILE
SET search_path = partdist, pg_catalog
AS $fn$
DECLARE
    v_workers   record;
    v_hosts     text[]    := '{}';
    v_ports     integer[] := '{}';
    v_nodeids   integer[] := '{}';
    v_n         integer;
    v_shard     record;
    v_pidx      integer;
    v_members   integer[];
    v_rports    integer[];
    v_rhosts    text[];
    v_i         integer;
    v_k         integer;
    v_ok        boolean;
    v_res       text;
    v_state     text;
    v_t0        timestamptz;
    v_fail      text;
    v_round     integer;
BEGIN
    IF partdist.shardpg_onboarding_protocol_version() <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '0A000',
            MESSAGE = 'legacy data-group onboarding is unsafe with trusted group history',
            HINT = 'Install the trusted control-group genesis, placement-only voter bootstrap, learner baseline/catch-up and committed promotion protocol before creating a SHARD KEY table.';
    END IF;
    IF p_replicas < 1 THEN
        RAISE EXCEPTION 'raft_replicate_table_shards: p_replicas 必须 >= 1';
    END IF;

    -- 全部 primary worker，以及它们各自的 raft 节点号（逐个问，不猜映射）
    FOR v_workers IN
        SELECT n.nodename, n.nodeport
          FROM pg_catalog.pg_dist_node n
         WHERE n.noderole = 'primary' AND n.groupid <> 0 AND n.isactive
         ORDER BY n.groupid
    LOOP
        SELECT r.success, r.result INTO v_ok, v_res
          FROM pg_catalog.master_run_on_worker(ARRAY[v_workers.nodename],
                                               ARRAY[v_workers.nodeport],
                                               ARRAY['SHOW pg_raft.node_id'], false) r;
        IF NOT v_ok OR v_res !~ '^[0-9]+$' THEN
            RAISE EXCEPTION 'raft_replicate_table_shards: 取不到 %:% 的 pg_raft.node_id（%）',
                v_workers.nodename, v_workers.nodeport, v_res;
        END IF;
        v_hosts   := v_hosts   || v_workers.nodename;
        v_ports   := v_ports   || v_workers.nodeport;
        v_nodeids := v_nodeids || v_res::integer;

        -- ⓪ 分片身份登记（shard_identity）：provision_shard_replica 第一步就按它
        --   认"本节点是不是这个分片的主"，建表之后没人自动填（P7-V4 同源的手工缺口）。
        --   首版漏了这步，4 个分片全报「本节点没有分片」。幂等，每个 worker 跑一次。
        SELECT r.success, r.result INTO v_ok, v_res
          FROM pg_catalog.master_run_on_worker(ARRAY[v_workers.nodename],
                                               ARRAY[v_workers.nodeport],
                                               ARRAY['SELECT partdist.rebuild_shard_identity()'], false) r;
        IF NOT v_ok THEN
            RAISE EXCEPTION 'raft_replicate_table_shards: %:% 上重建分片身份失败（%）',
                v_workers.nodename, v_workers.nodeport, v_res;
        END IF;
    END LOOP;
    v_n := coalesce(array_length(v_ports, 1), 0);

    IF p_replicas > v_n - 1 THEN
        RAISE EXCEPTION 'raft_replicate_table_shards: 要 % 个副本，但除 placement 外只有 % 个 worker',
            p_replicas, v_n - 1;
    END IF;

    FOR v_shard IN
        SELECT s.shardid AS sid, n.nodename AS phost, n.nodeport AS pport
          FROM pg_catalog.pg_dist_shard s
          JOIN pg_catalog.pg_dist_placement p ON p.shardid = s.shardid
          JOIN pg_catalog.pg_dist_node n ON n.groupid = p.groupid AND n.noderole = 'primary'
         WHERE s.logicalrelid = p_table
         ORDER BY s.shardid
    LOOP
        shardid := v_shard.sid;
        leader_port := v_shard.pport;
        v_fail := NULL;

        v_pidx := array_position(v_ports, v_shard.pport);
        IF v_pidx IS NULL THEN
            replica_ports := NULL; status := 'placement 节点不在 worker 列表里';
            RETURN NEXT; CONTINUE;
        END IF;

        -- 副本：从 placement 之后轮转挑 p_replicas 个
        v_rports := '{}'; v_rhosts := '{}'; v_members := ARRAY[v_nodeids[v_pidx]];
        FOR v_k IN 1..p_replicas LOOP
            v_i := ((v_pidx - 1 + v_k) % v_n) + 1;
            v_rports  := v_rports  || v_ports[v_i];
            v_rhosts  := v_rhosts  || v_hosts[v_i];
            v_members := v_members || v_nodeids[v_i];
        END LOOP;
        replica_ports := v_rports;

        -- ①② placement 先建组、领先几秒，再让副本入组，然后等 placement 当选。
        --   不能"等 placement 当选之后再让副本入组"：配置里已经有副本，单独一个
        --   placement 凑不够多数派，永远选不上（首版就这么写的，逐分片超时）。
        --   选举落到副本上（副本还没有数据）⇒ 只拆**这个组**重来，不能用
        --   pg_raft_group_reset（它清的是节点上的全部数据组，会把前面已经
        --   供好的分片一起拆掉）。
        v_state := 'none';
        FOR v_round IN 1..3 LOOP
            SELECT r.success, r.result INTO v_ok, v_res
              FROM pg_catalog.master_run_on_worker(ARRAY[v_shard.phost], ARRAY[v_shard.pport],
                   ARRAY[format('SELECT partdist.pg_raft_group_create(%s, %L::integer[])',
                                v_shard.sid, v_members)], false) r;
            IF NOT v_ok OR v_res <> 't' THEN
                v_fail := '在 placement 上建组失败：' || v_res; EXIT;
            END IF;
            PERFORM pg_catalog.pg_sleep(3);

            FOR v_k IN 1..p_replicas LOOP
                SELECT r.success, r.result INTO v_ok, v_res
                  FROM pg_catalog.master_run_on_worker(ARRAY[v_rhosts[v_k]], ARRAY[v_rports[v_k]],
                       ARRAY[format('SELECT partdist.pg_raft_group_create(%s, %L::integer[])',
                                    v_shard.sid, v_members)], false) r;
                IF NOT v_ok OR v_res <> 't' THEN
                    v_fail := format('副本 :%s 入组失败：%s', v_rports[v_k], v_res); EXIT;
                END IF;
            END LOOP;
            EXIT WHEN v_fail IS NOT NULL;

            v_t0 := clock_timestamp();
            LOOP
                SELECT r.result INTO v_state
                  FROM pg_catalog.master_run_on_worker(ARRAY[v_shard.phost], ARRAY[v_shard.pport],
                       ARRAY[format('SELECT coalesce((SELECT state FROM partdist.pg_raft_group_status() '
                                    'WHERE group_id = %s), %L)', v_shard.sid, 'none')], false) r;
                EXIT WHEN v_state = 'leader'
                       OR clock_timestamp() - v_t0 > make_interval(secs => greatest(p_leader_timeout_s / 3, 10));
                PERFORM pg_catalog.pg_sleep(1);
            END LOOP;
            EXIT WHEN v_state = 'leader';

            RAISE NOTICE 'raft_replicate_table_shards: 分片 % 第 % 轮组主没落在 placement（state=%），拆组重来',
                v_shard.sid, v_round, v_state;
            PERFORM pg_catalog.master_run_on_worker(v_rhosts || v_shard.phost, v_rports || v_shard.pport,
                    array_fill(format('SELECT partdist.pg_raft_group_drop(%s)', v_shard.sid),
                               ARRAY[p_replicas + 1]), true);
            PERFORM pg_catalog.pg_sleep(2);
        END LOOP;
        IF v_fail IS NULL AND v_state <> 'leader' THEN
            v_fail := format('三轮都没让 placement 当选（最后 state=%s）', v_state);
        END IF;
        IF v_fail IS NOT NULL THEN
            status := v_fail; RETURN NEXT; CONTINUE;
        END IF;

        -- ③ 由 leader 逐个供给。每次供给前**再确认一次**组主仍在 placement：
        --   基线发射走 raft 写路径，写栅栏看的是"此刻是不是 leader"。
        FOR v_k IN 1..p_replicas LOOP
            v_t0 := clock_timestamp();
            LOOP
                SELECT r.result INTO v_state
                  FROM pg_catalog.master_run_on_worker(ARRAY[v_shard.phost], ARRAY[v_shard.pport],
                       ARRAY[format('SELECT coalesce((SELECT state FROM partdist.pg_raft_group_status() '
                                    'WHERE group_id = %s), %L)', v_shard.sid, 'none')], false) r;
                EXIT WHEN v_state = 'leader'
                       OR clock_timestamp() - v_t0 > make_interval(secs => p_leader_timeout_s);
                PERFORM pg_catalog.pg_sleep(1);
            END LOOP;
            IF v_state <> 'leader' THEN
                v_fail := format('供给 :%s 前组主已离开 placement（state=%s）', v_rports[v_k], v_state); EXIT;
            END IF;
            SELECT r.success, r.result INTO v_ok, v_res
              FROM pg_catalog.master_run_on_worker(ARRAY[v_shard.phost], ARRAY[v_shard.pport],
                   ARRAY[format('SELECT partdist.provision_shard_replica(%s, %s)',
                                v_shard.sid, v_nodeids[array_position(v_ports, v_rports[v_k])])], false) r;
            IF NOT v_ok OR v_res NOT LIKE 'shard=%' THEN
                v_fail := format('向 :%s 供给失败：%s', v_rports[v_k], v_res); EXIT;
            END IF;
        END LOOP;

        status := coalesce(v_fail, 'ok');
        RETURN NEXT;
    END LOOP;
END;
$fn$;
-- ------------------------------------------------------------------
-- ★ 2026-10-03：raft_replicate_table_shards 的并行版（上百个分片组用）
-- ------------------------------------------------------------------
-- raft_replicate_table_shards 逐分片串行：每片"建组 → 领先 3 s → 副本入组 → 等当选 →
-- 逐个供副本"，实测约 28 s/片，128 个分片就是一个小时。本函数沿用同一套已验证的顺序与
-- 同一条成员轮转规则（placement 之后按 groupid 轮转挑 p_replicas 个），但**所有分片一起推进**：
--
--   ⓪ 各 worker 重建分片身份（并行）；
--   ① 每台 worker 一条命令，把它当 placement 的那些组一次建完（4 台并行）；
--   ② 等 3 s（placement 领先），再每台一条命令让它当副本的那些组入组（并行）；
--   ③ 轮询各 worker 的组状态，等每个分片的 placement 当选；超时没落到 placement 的
--      分片拆组重来（最多 p_rounds 轮）—— 与原函数同一处置；
--   ④ 供副本：每台 leader 一轮发一个 provision_shard_replica，4 台并行（同一台上仍串行，
--      避免同一 leader 上多个基线互相抢复制认领位）；失败的最后再补供一遍。
--
-- 每个 provision 仍是独立事务（与原函数一致）。返回每个分片一行状态。
DROP FUNCTION IF EXISTS raft_replicate_table_shards_bulk(regclass, integer, integer, integer);
-- p_shards：只处理这些分片（NULL = 全部）。2026-10-04：上百个分片一次全上会把控制面打满
-- （登记风暴，P7-N58），调用方可以按批（如每批 32 个）分几次调。
CREATE OR REPLACE FUNCTION raft_replicate_table_shards_bulk(
    p_table    regclass,
    p_replicas integer DEFAULT 2,
    p_elect_timeout_s integer DEFAULT 180,
    p_rounds   integer DEFAULT 3,
    p_shards   bigint[] DEFAULT NULL
) RETURNS TABLE(shardid bigint, leader_port integer, replica_ports integer[], status text)
LANGUAGE plpgsql VOLATILE
SET search_path = partdist, pg_catalog
AS $fn$
DECLARE
    w           record;
    v_hosts     text[]    := '{}';
    v_ports     integer[] := '{}';
    v_nids      integer[] := '{}';
    v_n         integer;
    v_cmds      text[];
    v_h         text[];
    v_p         integer[];
    v_i         integer;
    v_k         integer;
    v_round     integer;
    v_t0        timestamptz;
    v_last_note timestamptz;
    v_total     integer;
    v_done      integer;
    v_pending   integer;
    v_res_cmd   text;
    v_armed     integer;
    r           record;
BEGIN
    IF partdist.shardpg_onboarding_protocol_version() <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '0A000',
            MESSAGE = 'legacy bulk data-group onboarding is unsafe with trusted group history',
            HINT = 'No group was created. Install the trusted genesis and learner promotion protocol before retrying.';
    END IF;
    IF p_replicas < 1 THEN
        RAISE EXCEPTION 'raft_replicate_table_shards_bulk: p_replicas 必须 >= 1';
    END IF;

    -- ⓪ worker 清单与 raft 节点号
    FOR w IN SELECT n.nodename, n.nodeport FROM pg_catalog.pg_dist_node n
              WHERE n.noderole = 'primary' AND n.groupid <> 0 AND n.isactive ORDER BY n.groupid
    LOOP
        v_hosts := v_hosts || w.nodename::text;
        v_ports := v_ports || w.nodeport;
    END LOOP;
    v_n := coalesce(array_length(v_ports, 1), 0);
    IF p_replicas > v_n - 1 THEN
        RAISE EXCEPTION 'raft_replicate_table_shards_bulk: 要 % 个副本，但除 placement 外只有 % 个 worker',
            p_replicas, v_n - 1;
    END IF;
    v_cmds := array_fill('SHOW pg_raft.node_id'::text, ARRAY[v_n]);
    FOR r IN SELECT * FROM pg_catalog.master_run_on_worker(v_hosts, v_ports, v_cmds, true) LOOP
        IF NOT r.success OR r.result !~ '^[0-9]+$' THEN
            RAISE EXCEPTION 'raft_replicate_table_shards_bulk: 取不到 %:% 的 pg_raft.node_id（%）',
                r.node_name, r.node_port, r.result;
        END IF;
        v_nids[array_position(v_ports, r.node_port)] := r.result::integer;
    END LOOP;
    v_cmds := array_fill('SELECT partdist.rebuild_shard_identity()::text'::text, ARRAY[v_n]);
    FOR r IN SELECT * FROM pg_catalog.master_run_on_worker(v_hosts, v_ports, v_cmds, true) LOOP
        IF NOT r.success THEN
            RAISE EXCEPTION 'raft_replicate_table_shards_bulk: %:% 上重建分片身份失败（%）',
                r.node_name, r.node_port, r.result;
        END IF;
    END LOOP;

    -- 每个分片：placement 下标、成员（raft 节点号）、副本下标
    DROP TABLE IF EXISTS pg_temp._rtsb;
    CREATE TEMP TABLE _rtsb (sid bigint PRIMARY KEY, pidx int, members int[], ridx int[],
                             elected bool DEFAULT false, prov_ok int DEFAULT 0, st text);
    INSERT INTO _rtsb (sid, pidx, members, ridx)
    SELECT s.shardid, x.pidx,
           ARRAY[v_nids[x.pidx]] || ARRAY(SELECT v_nids[((x.pidx - 1 + k) % v_n) + 1] FROM generate_series(1, p_replicas) k ORDER BY k),
           ARRAY(SELECT ((x.pidx - 1 + k) % v_n) + 1 FROM generate_series(1, p_replicas) k ORDER BY k)
      FROM pg_catalog.pg_dist_shard s
      JOIN pg_catalog.pg_dist_placement p ON p.shardid = s.shardid
      JOIN pg_catalog.pg_dist_node n ON n.groupid = p.groupid AND n.noderole = 'primary'
      CROSS JOIN LATERAL (SELECT array_position(v_ports, n.nodeport) AS pidx) x
     WHERE s.logicalrelid = p_table
       AND (p_shards IS NULL OR s.shardid = ANY (p_shards));
    SELECT count(*) INTO v_total FROM _rtsb;
    IF v_total = 0 THEN
        RAISE EXCEPTION 'raft_replicate_table_shards_bulk: % 没有任何分片', p_table;
    END IF;
    UPDATE _rtsb SET st = 'placement 节点不在 worker 列表里' WHERE pidx IS NULL;

    FOR v_round IN 1..p_rounds LOOP
        -- ① placement 建组（每台一条批量命令，并行）
        v_cmds := '{}'; v_h := '{}'; v_p := '{}';
        FOR v_i IN 1..v_n LOOP
            SELECT 'SELECT count(*) FILTER (WHERE partdist.pg_raft_group_create(g, m))::text FROM (VALUES '
                   || string_agg(format('(%s::bigint, %L::integer[])', sid, members), ',') || ') v(g, m)'
              INTO v_res_cmd FROM _rtsb WHERE pidx = v_i AND NOT elected AND st IS NULL;
            IF v_res_cmd IS NOT NULL THEN
                v_cmds := v_cmds || v_res_cmd; v_h := v_h || v_hosts[v_i]; v_p := v_p || v_ports[v_i];
            END IF;
        END LOOP;
        EXIT WHEN coalesce(array_length(v_cmds, 1), 0) = 0;
        PERFORM * FROM pg_catalog.master_run_on_worker(v_h, v_p, v_cmds, true);
        PERFORM pg_catalog.pg_sleep(1);

        -- ③ 等 placement 当选（轮询各 worker 的 leader 组清单）
        v_t0 := clock_timestamp(); v_last_note := v_t0;
        LOOP
            v_cmds := array_fill('SELECT coalesce(string_agg(group_id::text, '',''), '''') FROM partdist.pg_raft_group_status() WHERE state = ''leader'' AND group_id <> 0'::text, ARRAY[v_n]);
            FOR r IN SELECT * FROM pg_catalog.master_run_on_worker(v_hosts, v_ports, v_cmds, true) LOOP
                IF r.success AND r.result <> '' THEN
                    UPDATE _rtsb SET elected = true
                     WHERE NOT elected AND pidx = array_position(v_ports, r.node_port)
                       AND sid = ANY (string_to_array(r.result, ',')::bigint[]);
                END IF;
            END LOOP;
            SELECT count(*) FILTER (WHERE elected) INTO v_done FROM _rtsb;
            EXIT WHEN v_done + (SELECT count(*) FROM _rtsb WHERE st IS NOT NULL AND NOT elected) >= v_total;
            EXIT WHEN clock_timestamp() - v_t0 > make_interval(secs => p_elect_timeout_s);
            IF clock_timestamp() - v_last_note > interval '10 seconds' THEN
                RAISE NOTICE 'raft_replicate_table_shards_bulk: 第 % 轮，已有 %/% 个分片由 placement 当选', v_round, v_done, v_total;
                v_last_note := clock_timestamp();
            END IF;
            PERFORM pg_catalog.pg_sleep(2);
        END LOOP;
        SELECT count(*) INTO v_pending FROM _rtsb WHERE NOT elected AND st IS NULL;
        EXIT WHEN v_pending = 0;
        RAISE NOTICE 'raft_replicate_table_shards_bulk: 第 % 轮结束仍有 % 个分片的主没落在 placement，拆组重来', v_round, v_pending;
        -- 拆这些组（在全部成员上），下一轮重建
        v_cmds := '{}'; v_h := '{}'; v_p := '{}';
        FOR v_i IN 1..v_n LOOP
            SELECT 'SELECT count(partdist.pg_raft_group_drop(g))::text FROM unnest(ARRAY['
                   || string_agg(sid::text, ',') || ']::bigint[]) g'
              INTO v_res_cmd FROM _rtsb WHERE NOT elected AND st IS NULL AND (pidx = v_i OR v_i = ANY (ridx));
            IF v_res_cmd IS NOT NULL THEN
                v_cmds := v_cmds || v_res_cmd; v_h := v_h || v_hosts[v_i]; v_p := v_p || v_ports[v_i];
            END IF;
        END LOOP;
        IF coalesce(array_length(v_cmds, 1), 0) > 0 THEN
            PERFORM * FROM pg_catalog.master_run_on_worker(v_h, v_p, v_cmds, true);
        END IF;
        PERFORM pg_catalog.pg_sleep(2);
    END LOOP;
    UPDATE _rtsb SET st = format('%s 轮后组主仍未落在 placement', p_rounds) WHERE NOT elected AND st IS NULL;

    -- ② 副本入组（每台一条批量命令，并行）—— **在 placement 当选之后**才做。
    --    2026-10-03：原来建完 placement 组 sleep 3 s 就入组；选举超时 15 s 时 placement 还没来得及竞选，
    --    已知成员集的副本可能先超时、先当选（它没有数据），之后要靠升主前置 -1 让位 —— 每节点的升主前置
    --    是串行的，几十个组排队一百多秒，供副本那一步正撞上"主在没数据的成员上"（实测 32 个分片失败）。
    --    入组之前副本那边只有 hearsay 建出的组：照常投票、但成员集未知不会主动竞选。
    v_cmds := '{}'; v_h := '{}'; v_p := '{}';
    FOR v_i IN 1..v_n LOOP
        SELECT 'SELECT count(*) FILTER (WHERE partdist.pg_raft_group_create(g, m))::text FROM (VALUES '
               || string_agg(format('(%s::bigint, %L::integer[])', sid, members), ',') || ') v(g, m)'
          INTO v_res_cmd FROM _rtsb WHERE v_i = ANY (ridx) AND elected AND st IS NULL;
        IF v_res_cmd IS NOT NULL THEN
            v_cmds := v_cmds || v_res_cmd; v_h := v_h || v_hosts[v_i]; v_p := v_p || v_ports[v_i];
        END IF;
    END LOOP;
    IF coalesce(array_length(v_cmds, 1), 0) > 0 THEN
        PERFORM * FROM pg_catalog.master_run_on_worker(v_h, v_p, v_cmds, true);
    END IF;


    -- ④ 供副本。每一遍先**重新读**每个组当前的主、以及哪些成员已经有 armed 的回放槽位，
    --    只给"不是当前主、又还没 armed"的成员供，从**当前主**发起：
    --    CPU 饱和时组主可能在建组之后漂到别的成员（2026-10-03 实测 128 组时 44 个分片因此失败，
    --    "provision_shard_replica: 本节点不是分片的主"）。当选的成员一定持有数据（没有数据的成员
    --    当选会被升主前置拒绝并让位），所以从它供是对的；被替下来的原主同样要重新供成副本。
    --    第 k 轮每台 leader 发它的第 k 个（各台并行，同台串行），最多 p_rounds 遍。
    DROP TABLE IF EXISTS pg_temp._rtsb_prov;
    CREATE TEMP TABLE _rtsb_prov (sid bigint, lidx int, target int, seq int, result text, ok bool DEFAULT false);
    ALTER TABLE _rtsb ADD COLUMN lidx int;
    ALTER TABLE _rtsb ADD COLUMN armed int[] DEFAULT '{}';
    ALTER TABLE _rtsb ADD COLUMN prov_err text;
    -- 时间预算按"有没有进展"算：p_elect_timeout_s * 5 秒内没有任何一个副本新 armed 才放弃
    -- （组主刚换时要等它向控制面登记完才能供；128 组的登记风暴里登记本身可能排十几分钟，见 P7-N58）
    -- （128 组在 2 vCPU 上供 256 个副本要十来分钟，按总时长算会在进行中途收手）。
    v_t0 := clock_timestamp();
    v_armed := -1;
    FOR v_round IN 1..1000 LOOP
        EXIT WHEN clock_timestamp() - v_t0 > make_interval(secs => p_elect_timeout_s * 5);
        -- 当前主（下标）
        UPDATE _rtsb SET lidx = NULL;
        v_cmds := array_fill('SELECT coalesce(string_agg(group_id::text, '',''), '''') FROM partdist.pg_raft_group_status() WHERE state = ''leader'' AND group_id <> 0'::text, ARRAY[v_n]);
        FOR r IN SELECT * FROM pg_catalog.master_run_on_worker(v_hosts, v_ports, v_cmds, true) LOOP
            IF r.success AND r.result <> '' THEN
                UPDATE _rtsb SET lidx = array_position(v_ports, r.node_port)
                 WHERE sid = ANY (string_to_array(r.result, ',')::bigint[]);
            END IF;
        END LOOP;
        -- 已 armed 的副本（raft 节点号）；有新增就重置进展计时
        UPDATE _rtsb SET armed = '{}';
        v_cmds := array_fill('SELECT coalesce(string_agg(partdist.global_id_for_partition(shard)::text, '',''), '''') FROM partdist.replay_status() WHERE armed'::text, ARRAY[v_n]);
        FOR r IN SELECT * FROM pg_catalog.master_run_on_worker(v_hosts, v_ports, v_cmds, true) LOOP
            IF r.success AND r.result <> '' THEN
                UPDATE _rtsb SET armed = armed || v_nids[array_position(v_ports, r.node_port)]
                 WHERE sid = ANY (string_to_array(r.result, ',')::bigint[]);
            END IF;
        END LOOP;

        IF (SELECT coalesce(sum(cardinality(armed)), 0) FROM _rtsb) > v_armed THEN
            v_armed := (SELECT coalesce(sum(cardinality(armed)), 0) FROM _rtsb);
            v_t0 := clock_timestamp();
        END IF;
        TRUNCATE _rtsb_prov;
        -- 只从**有数据**的主发起：placement 本身，或回放槽位已 armed 的成员。没数据的成员当选（入组那一刻
        -- 它的"最近一次收到 leader 心跳"被清零，预选拦不住）会在升主前置里让位，这一遍先跳过、等它让位。
        INSERT INTO _rtsb_prov (sid, lidx, target)
        SELECT b.sid, b.lidx, m
          FROM _rtsb b CROSS JOIN LATERAL unnest(b.members) m
         WHERE b.elected AND b.st IS NULL AND b.lidx IS NOT NULL
           AND (b.lidx = b.pidx OR v_nids[b.lidx] = ANY (b.armed)
                OR EXISTS (SELECT 1 FROM partdist.partition_map pm      -- 已登记 = 升主前置验过有数据
                            WHERE pm.partition_id = b.sid AND pm.primary_node = v_nids[b.lidx]))
           AND m <> v_nids[b.lidx] AND NOT (m = ANY (b.armed));
        IF NOT EXISTS (SELECT 1 FROM _rtsb_prov) THEN
            -- 没有可发的：要么全部供完，要么剩下的都在等"没数据的主"让位
            EXIT WHEN NOT EXISTS (
                SELECT 1 FROM _rtsb b CROSS JOIN LATERAL unnest(b.members) m
                 WHERE b.elected AND b.st IS NULL
                   AND (b.lidx IS NULL OR m <> v_nids[b.lidx]) AND NOT (m = ANY (b.armed)));
            PERFORM pg_catalog.pg_sleep(5);
            CONTINUE;
        END IF;
        IF v_round > 1 THEN
            RAISE NOTICE 'raft_replicate_table_shards_bulk: 第 % 遍补供 % 个副本（含组主漂移后从新主重供）',
                v_round, (SELECT count(*) FROM _rtsb_prov);
        END IF;
        UPDATE _rtsb_prov q SET seq = x.rn
          FROM (SELECT sid, target, row_number() OVER (PARTITION BY lidx ORDER BY sid, target) rn FROM _rtsb_prov) x
         WHERE q.sid = x.sid AND q.target = x.target;

        FOR v_k IN 1..coalesce((SELECT max(seq) FROM _rtsb_prov), 0) LOOP
            v_cmds := '{}'; v_h := '{}'; v_p := '{}';
            FOR r IN SELECT sid, lidx, target FROM _rtsb_prov WHERE seq = v_k LOOP
                v_cmds := v_cmds || format('SELECT partdist.provision_shard_replica(%s::bigint, %s)', r.sid, r.target);
                v_h := v_h || v_hosts[r.lidx]; v_p := v_p || v_ports[r.lidx];
            END LOOP;
            CONTINUE WHEN coalesce(array_length(v_cmds, 1), 0) = 0;
            FOR r IN SELECT * FROM pg_catalog.master_run_on_worker(v_h, v_p, v_cmds, true) LOOP
                -- 同一台一轮只有一条，用端口对回去
                UPDATE _rtsb_prov SET result = r.result, ok = (r.success AND r.result LIKE 'shard=%')
                 WHERE seq = v_k AND lidx = array_position(v_ports, r.node_port);
            END LOOP;
        END LOOP;
        UPDATE _rtsb b SET prov_err = (SELECT string_agg(format(':%s→节点%s %s', v_ports[q.lidx], q.target, left(q.result, 120)), '；')
                                         FROM _rtsb_prov q WHERE q.sid = b.sid AND NOT q.ok);
        EXIT WHEN NOT EXISTS (SELECT 1 FROM _rtsb_prov WHERE NOT ok);
        PERFORM pg_catalog.pg_sleep(2);
    END LOOP;

    FOR r IN SELECT b.* FROM _rtsb b ORDER BY b.sid LOOP
        shardid := r.sid;
        leader_port := v_ports[coalesce(r.lidx, r.pidx)];
        replica_ports := ARRAY(SELECT v_ports[array_position(v_nids, m)] FROM unnest(r.members) m
                                WHERE m <> v_nids[coalesce(r.lidx, r.pidx)]);
        status := coalesce(r.st,
                           CASE WHEN r.lidx IS NULL THEN '组当前无主'
                                WHEN EXISTS (SELECT 1 FROM unnest(r.members) m
                                              WHERE m <> v_nids[r.lidx] AND NOT (m = ANY (r.armed)))
                                     AND NOT (r.lidx = r.pidx OR v_nids[r.lidx] = ANY (r.armed)
                                              OR EXISTS (SELECT 1 FROM partdist.partition_map pm
                                                          WHERE pm.partition_id = r.sid AND pm.primary_node = v_nids[r.lidx]))
                                     THEN '组主落在没有数据的成员上，等它让位超时'
                                WHEN EXISTS (SELECT 1 FROM _rtsb_prov q WHERE q.sid = r.sid AND NOT q.ok)
                                     THEN '供副本失败：' || coalesce(r.prov_err, '?')
                                ELSE 'ok' END);
        RETURN NEXT;
    END LOOP;

    -- ★ P7-N109：两张临时表用完就删。不删的话它们一直留在调用者的会话里
    -- （SHARD KEY 建表就是在用户自己的会话里调本函数），删完业务表再 \dt 会列出 pg_temp_N._rtsb / _rtsb_prov。
    -- 返回的行已经由 RETURN NEXT 收进结果集，这里删表不影响调用方。
    DROP TABLE IF EXISTS pg_temp._rtsb_prov, pg_temp._rtsb;
END
$fn$;

-- 2026-10-03（P7-N53）：路由对账。把 Citus 路由（pg_dist_placement）拨到控制面登记（partition_map）的主上。
-- 正常情况下每条主权登记 apply 时就拨了；但控制面快照安装那一刻偶有漏拨（实测 128 组建组时 2 个分片
-- 漏拨、之后再无人纠正：打标打到了已经是副本壳表的旧节点上）。由 topology monitor 每轮追平时顺带调用。
CREATE OR REPLACE FUNCTION reconcile_routing() RETURNS integer
LANGUAGE plpgsql VOLATILE
SET search_path = partdist, pg_catalog
AS $fn$
DECLARE n integer := 0;
BEGIN
    IF to_regclass('pg_catalog.pg_dist_placement') IS NULL THEN
        RETURN 0;
    END IF;
    WITH fix AS (
        UPDATE pg_catalog.pg_dist_placement p SET groupid = dn.groupid
          FROM partdist.partition_map pm, partdist.node_map m, pg_catalog.pg_dist_node dn
         WHERE pm.partition_id = p.shardid AND m.node_id = pm.primary_node
           AND dn.nodeport = m.port AND dn.noderole = 'primary'
           AND p.groupid <> dn.groupid
           AND (SELECT count(*) FROM pg_catalog.pg_dist_placement q WHERE q.shardid = p.shardid) = 1
        RETURNING p.shardid, dn.nodeport)
    SELECT count(*) INTO n FROM fix;
    IF n > 0 THEN
        RAISE LOG 'pg_partdist: 路由对账把 % 个分片的 pg_dist_placement 拨到了控制面登记的主上', n;
    END IF;
    RETURN n;
END
$fn$;

COMMENT ON FUNCTION raft_replicate_table_shards_bulk(regclass, integer, integer, integer, bigint[]) IS
    '2026-10-03：raft_replicate_table_shards 的并行版 —— 同样的顺序与成员轮转（副本因子 = 1 + p_replicas），'
    '所有分片一起推进：建组/入组每台一条批量命令、4 台并行；供副本每台 leader 一轮一个、4 台并行。'
    '上百个分片组时用它（串行版约 28 s/片）。';


COMMENT ON FUNCTION raft_replicate_table_shards(regclass, integer, integer) IS
    'T7.23/P7-R2：在协调者上一条命令给分布表的全部分片建 Raft 组并供副本。顺序固化为「placement 先建组并当选 → 副本入组 → leader 逐个 provision_shard_replica」；逐分片返回状态，单个失败不拖累其余。';

-- ------------------------------------------------------------------
-- T7.25（P7-R4）：DDL 自动跟随（副本侧）
-- ------------------------------------------------------------------
CREATE OR REPLACE FUNCTION replay_pending_follow(
    p_shard OID,
    OUT ddl_hint TEXT,
    OUT roles INTEGER[], OUT ords INTEGER[],
    OUT spcs OID[], OUT dbs OID[], OUT relnums OID[]
) RETURNS record LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_replay_pending_follow';

CREATE OR REPLACE FUNCTION replay_pending_follow_clear(p_shard OID)
    RETURNS INTEGER LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_replay_pending_follow_clear';

CREATE OR REPLACE FUNCTION replay_pending_base(p_shard OID)
    RETURNS BIGINT LANGUAGE c STRICT VOLATILE
    AS 'MODULE_PATHNAME', 'partdist_replay_pending_base';

COMMENT ON FUNCTION replay_pending_base(OID) IS
    'T7.25：副本撞结构栅栏时记下的重配起效游标 = max(配对起效游标, 已落 checkpoint 游标)。补齐结构后重跑 replay_set_locmap() 须把它作第 7 参传入 —— 缺省的 0 是"从流起点开始"的断言，本地非空即被拒。无待办时为 NULL。';

CREATE OR REPLACE FUNCTION indexdef_string(p_index OID)
    RETURNS TEXT LANGUAGE c STRICT STABLE
    AS 'MODULE_PATHNAME', 'partdist_indexdef_string';

-- 对账：让本地壳表的索引集合与 leader 的定义清单一致（按去掉索引名之后的
-- 定义文本比较，多重集语义），再按 leader 的新 fileset 重配 locmap。
--
-- ★ 顺序必须是"先删后建、按清单顺序建"：fileset 的 ord 是 RelationGetIndexList
--   的 OID 升序，新建的索引拿到的 OID 天然大于所有幸存者，于是按清单顺序建出来的
--   索引与 leader 一侧落在同样的 ord 上 —— 这是配对能按 (role, ord) 对上的前提。
-- ★ 删掉的若是约束背后的索引（主键/唯一约束），必须 DROP CONSTRAINT，直接
--   DROP INDEX 会被拒。
CREATE OR REPLACE FUNCTION replay_auto_follow(p_shard OID)
RETURNS TEXT LANGUAGE plpgsql VOLATILE
SET search_path = partdist, pg_catalog
AS $fn$
DECLARE
    v        record;
    v_tbl    regclass;
    v_want   text[];
    v_norm   text[];
    v_used   boolean[];
    v_have   record;
    v_n      text;
    v_pos    integer;
    v_i      integer;
    v_drop   integer := 0;
    v_make   integer := 0;
    v_pairs  integer;
    v_have_norm text[];
    v_base   bigint;
BEGIN
    SELECT * INTO v FROM partdist.replay_pending_follow(p_shard);
    IF v.roles IS NULL THEN
        RETURN 'nothing';
    END IF;
    IF v.ddl_hint IS NULL THEN
        RETURN 'no-hint：栅栏不是由带结构提示的 DDL 引起的，需人工补结构';
    END IF;

    v_tbl  := p_shard::regclass;
    v_want := CASE WHEN v.ddl_hint = '' THEN '{}'::text[]
                   ELSE string_to_array(v.ddl_hint, E'\n') END;
    v_norm := '{}'; v_used := '{}';
    FOR v_i IN 1..coalesce(array_length(v_want, 1), 0) LOOP
        v_norm := v_norm || regexp_replace(v_want[v_i], '^(CREATE (UNIQUE )?INDEX )\S+ ON ', '\1ON ');
        v_used := v_used || false;
    END LOOP;

    PERFORM set_config('citus.enable_ddl_propagation', 'off', true);

    -- ① 删：本地有、清单里没有（多重集：每条清单只抵消一个本地索引）
    FOR v_have IN
        SELECT i.indexrelid,
               partdist.indexdef_string(i.indexrelid) AS def,
               c.conname
          FROM pg_catalog.pg_index i
          LEFT JOIN pg_catalog.pg_constraint c
                 ON c.conindid = i.indexrelid AND c.conrelid = i.indrelid
         WHERE i.indrelid = p_shard
         ORDER BY i.indexrelid
    LOOP
        v_n := regexp_replace(v_have.def, '^(CREATE (UNIQUE )?INDEX )\S+ ON ', '\1ON ');
        v_pos := NULL;
        FOR v_i IN 1..coalesce(array_length(v_norm, 1), 0) LOOP
            IF NOT v_used[v_i] AND v_norm[v_i] = v_n THEN
                v_pos := v_i; EXIT;
            END IF;
        END LOOP;
        IF v_pos IS NULL THEN
            IF v_have.conname IS NOT NULL THEN
                EXECUTE format('ALTER TABLE %s DROP CONSTRAINT %I', v_tbl, v_have.conname);
            ELSE
                EXECUTE format('DROP INDEX %s', v_have.indexrelid::regclass);
            END IF;
            v_drop := v_drop + 1;
        ELSE
            v_used[v_pos] := true;
        END IF;
    END LOOP;

    -- ② 建：清单里有、本地没有，按清单顺序
    FOR v_i IN 1..coalesce(array_length(v_want, 1), 0) LOOP
        IF NOT v_used[v_i] THEN
            EXECUTE v_want[v_i];
            v_make := v_make + 1;
        END IF;
    END LOOP;

    -- ③ 核对：locmap 按 (role, ord) 配对，ord 是 RelationGetIndexList 的 OID 顺序。
    --   对账只保证"集合相等"，**顺序**相等靠的是"新建的 OID 一定比留下的大、
    --   且 leader 那边同样如此"。OID 回卷、或者 leader 与本地的历史不对称时，
    --   这个前提会破 —— 那时按 ord 配对就是把 A 索引的页回放进 B 索引的文件，
    --   **静默物理损坏**。所以配对之前按本地真实顺序再比一次，不一致宁可
    --   整个回滚、留在栅栏里等人工，也不去猜。
    SELECT coalesce(array_agg(regexp_replace(partdist.indexdef_string(i.indexrelid),
                                             '^(CREATE (UNIQUE )?INDEX )\S+ ON ', '\1ON ')
                              ORDER BY i.indexrelid), '{}')
      INTO v_have_norm
      FROM pg_catalog.pg_index i
     WHERE i.indrelid = p_shard;
    IF v_have_norm IS DISTINCT FROM v_norm THEN
        RAISE EXCEPTION 'replay_auto_follow: 对账后本地索引顺序与 leader 不一致，拒绝按 ord 配对（本地 %，leader %）',
            v_have_norm, v_norm;
    END IF;

    -- ④ 按 leader 的新 fileset 重配。起效游标必须带上（见 replay_pending_base 的注释）：
    --   缺省 0 是"从流起点开始"的断言，副本上一有数据就被拒 —— 首版就栽在这。
    v_base := partdist.replay_pending_base(p_shard);
    IF v_base IS NULL THEN
        RAISE EXCEPTION 'replay_auto_follow: shard % 缺重配起效游标（pending_base），不猜，留在栅栏', p_shard;
    END IF;
    v_pairs := partdist.replay_set_locmap(v_tbl, v.roles, v.ords, v.spcs, v.dbs, v.relnums, v_base);

    PERFORM partdist.replay_pending_follow_clear(p_shard);
    RETURN format('followed：删 %s 个索引、建 %s 个，locmap 重配 %s 对', v_drop, v_make, v_pairs);
END;
$fn$;

COMMENT ON FUNCTION replay_auto_follow(OID) IS
    'T7.25/P7-R4：副本撞上 DDL 结构栅栏后的自动跟随 —— 按 leader 随流发来的索引定义清单对账本地壳表（缺的建、多的删），再按 leader 新 fileset 重配 locmap。回放启动器会自动调它；也可手工调用。';

-- ============================================================================
-- P7-N87 / N88 / N89：ShardPG 建表 / 删表一条龙 + shardpg 模式
--
--   CREATE TABLE t (..., SHARD KEY (列) [SHARDS n] [REPLICAS n] [COLOCATE WITH 表]);
--       内核补丁 0016 解析，src/shardpg_ddl.c 执行：建表 + 分布 → 提交 →
--       partdist.shardpg_onboard()（建 Raft 组、选主、供副本、打标）
--   DROP TABLE t;
--       src/shardpg_ddl.c 把分片记进 partdist.shardpg_drop_queue 与 DROP 同一事务提交，
--       之后 partdist.shardpg_cleanup_dropped() 拆组、删副本表、删登记
--   SELECT * FROM shardpg.shards;           每个分片的主、从、哈希范围、任期（WHERE table_name IN ('t1', 't2')）
--   SELECT shardpg.cleanup_dropped();       事务块里删的表，提交后手工清
--   一个事务写多个分片（分布式事务）：自动加入全局事务，不需要额外操作（P7-N91，Citus 补丁 citus-0002）
-- ============================================================================

CREATE TABLE IF NOT EXISTS partdist.shardpg_drop_queue (
    shardid     bigint PRIMARY KEY,
    shard_name  text NOT NULL,          -- shard_name(表, 分片号)：worker 上的物理表名（已按需加引号/模式）
    rel_name    text,
    dropped_at  timestamptz NOT NULL DEFAULT now()
);
COMMENT ON TABLE partdist.shardpg_drop_queue IS
    'P7-N88：已 DROP、待清理 Raft 组 / 副本表 / 登记的分片。与 DROP 同一事务写入，清理干净后删行。';

-- 路由对齐控制面登记；出错不影响调用方（DROP 前的预备动作）
CREATE OR REPLACE FUNCTION partdist.shardpg_reconcile_quiet()
RETURNS integer LANGUAGE plpgsql AS $fn$
BEGIN
    RETURN partdist.reconcile_routing();
EXCEPTION WHEN OTHERS THEN
    RAISE LOG 'shardpg_reconcile_quiet: %', SQLERRM;
    RETURN -1;
END $fn$;

-- 建组、选主、供副本、打标。不抛错：成功返回 'ok'，失败返回原因（调用方据此回退建表）
CREATE OR REPLACE FUNCTION partdist.shardpg_onboard(p_tbl regclass, p_replicas integer)
RETURNS text LANGUAGE plpgsql AS $fn$
DECLARE
    t0      timestamptz := clock_timestamp();
    sids    bigint[];
    todo    bigint[];
    failed  bigint[];
    r       record;
    i       int;
    bad     int := 0;
    detail  text := '';
    v_cmm   text;
BEGIN
    SELECT array_agg(shardid ORDER BY shardid) INTO sids
      FROM pg_catalog.pg_dist_shard WHERE logicalrelid = p_tbl;
    IF sids IS NULL THEN
        RETURN format('%s 没有分片', p_tbl);
    END IF;

    -- P7-N95：主分片关 autovacuum（副本由 provision_shard_replica 关）。打标表的硬盾不许 autovacuum 碰它，
    -- 不关的话 autovacuum 每分钟撞一次盾、日志刷 ERROR。Citus 把 ALTER 传到每个分片；此时还没建组、没打标
    EXECUTE format('ALTER TABLE %s SET (autovacuum_enabled = off, toast.autovacuum_enabled = off)', p_tbl);

    -- 建组 + 选主 + 供副本：placement 先当选、副本再入组、逐个供；每批 32 个，没过的单独重跑（最多 4 轮）
    -- 内部过程的 NOTICE（第几轮、临时表）对建表的人没用，先压到 WARNING，出函数前还原
    v_cmm := current_setting('client_min_messages');
    PERFORM set_config('client_min_messages', 'warning', true);
    todo := sids;
    FOR i IN 1..4 LOOP
        bad := 0; detail := ''; failed := '{}';
        FOR r IN SELECT b.*
                   FROM generate_series(0, (coalesce(array_length(todo, 1), 0) - 1) / 32) wv(k),
                        LATERAL partdist.raft_replicate_table_shards_bulk(
                            p_tbl, p_replicas, 180, 3, (todo)[wv.k * 32 + 1 : wv.k * 32 + 32]) b
        LOOP
            IF r.status <> 'ok' THEN
                bad := bad + 1;
                failed := failed || r.shardid;
                detail := detail || format('分片 %s：%s；', r.shardid, left(r.status, 200));
            END IF;
        END LOOP;
        EXIT WHEN bad = 0;
        RAISE WARNING '建组：% 个分片没就绪，单独再跑一轮（第 % 轮）', bad, i;
        todo := failed;
    END LOOP;
    PERFORM set_config('client_min_messages', v_cmm, true);
    IF bad > 0 THEN
        RETURN format('建组 / 供副本失败 %s 个分片：%s', bad, detail);
    END IF;
    RAISE NOTICE '建组：每个分片 1 主 % 从，选主、供副本完成（% s）',
        p_replicas, round(extract(epoch FROM clock_timestamp() - t0));

    -- 打标：分片级 xid / clog / TSO 时间戳。组主刚漂移、路由还没跟上时 placement 会拒，重试到 90 s
    PERFORM set_config('client_min_messages', 'warning', true);
    FOR i IN 1..30 LOOP
        bad := 0; detail := '';
        PERFORM partdist.shardpg_reconcile_quiet();
        FOR r IN SELECT * FROM partdist.set_table_shard_mvcc(p_tbl) LOOP
            IF r.status !~ '^(registered|already)' THEN
                bad := bad + 1;
                detail := detail || format('分片 %s（:%s）：%s；', r.shardid, r.node_port, r.status);
            END IF;
        END LOOP;
        EXIT WHEN bad = 0;
        PERFORM pg_sleep(3);
    END LOOP;
    PERFORM set_config('client_min_messages', v_cmm, true);
    IF bad > 0 THEN
        RETURN format('打标失败 %s 个分片：%s', bad, detail);
    END IF;
    RAISE NOTICE '打标：% 个分片已接入分布式事务', array_length(sids, 1);

    -- ★ P7-N108：等 master 的 partition_map 登记好每个分片的主和 n 个从再返回。组主是后台向控制面（组 0）登记的，
    --   单机多端口时赶在建表返回之前，三台实验机上晚 2–8 s ⇒ 紧接着 COLOCATE WITH 这张表报「没有登记从副本」，
    --   \dt / shardpg.shards 也只有主没有从。最多等 5 分钟（128 组登记风暴见 P7-N58）；超时只警告：组和数据都已就绪
    FOR i IN 1..150 LOOP
        SELECT count(*) INTO bad FROM unnest(sids) s
         WHERE NOT EXISTS (SELECT 1 FROM partdist.partition_map pm
                            WHERE pm.partition_id = s::oid AND pm.primary_node > 0
                              AND cardinality(pm.secondary_nodes) >= p_replicas);
        EXIT WHEN bad = 0;
        PERFORM pg_sleep(2);
    END LOOP;
    IF bad > 0 THEN
        RAISE WARNING '登记：还有 % 个分片的主从没写进控制面（已等 5 分钟），稍后用 shardpg.shards 核对后再 COLOCATE WITH 这张表', bad;
    END IF;
    RETURN 'ok';
EXCEPTION WHEN OTHERS THEN
    IF v_cmm IS NOT NULL THEN
        PERFORM set_config('client_min_messages', v_cmm, true);
    END IF;
    RETURN 'error: ' || SQLERRM;
END $fn$;

-- P7-N98：删掉本节点 follower_partition_map 里本地表已经不在的行（删表、重供基线换了表之后留下的）。
-- 按 OID 查 pg_class，并在函数里关掉 Citus 的分片表隐藏（N86 就是被它藏起分片表、误删活账）。返回删除行数。
CREATE OR REPLACE FUNCTION partdist.follower_map_gc_orphans()
RETURNS integer LANGUAGE sql
SET citus.override_table_visibility = off
AS $fn$
    WITH d AS (
        DELETE FROM partdist.follower_partition_map f
         WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class c WHERE c.oid = f.partition_id)
        RETURNING 1)
    SELECT count(*)::integer FROM d
$fn$;

-- 清理已删表留下的 Raft 组、副本表、主从登记、副本回放登记。不抛错，返回摘要。
-- 只处理已经不在 pg_dist_shard 里的分片 —— 重复执行、在删表提交前执行都不会误伤。
-- ★ P7-N112（2026-10-20）：删分区登记走控制面日志（OP_PARTITION_DROP），各节点按日志序删本地的行。
-- 登记是经组 0 日志写进各节点 partition_map 的；原来删表清理在 master 和各 worker 上直接 DELETE，删除没进日志，
-- 之后有节点装快照、重放日志时这些行会被写回来（实测 pg-test master 40 行、worker1 37 行残留）。
-- 提给组 0 的 leader，必须等全部登记节点应用该条并确认精确缺席。
CREATE OR REPLACE FUNCTION partdist.partition_map_unregister(p_ids bigint[])
RETURNS integer LANGUAGE plpgsql AS $fn$
DECLARE
    v_g0 integer;
    v_idx bigint;
    v_ids bigint[];
    v_batch bigint[];
    v_payload jsonb;
    v_key text;
    v_ticket jsonb;
    v_raw text;
    v_unverified text;
    v_first integer;
    i integer;
    r record;
BEGIN
    IF p_ids IS NULL OR cardinality(p_ids) = 0 THEN
        RETURN 0;
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true) THEN
        RAISE EXCEPTION USING ERRCODE = '42501',
            MESSAGE = 'partition registration cleanup requires the Citus coordinator superuser';
    END IF;
    IF array_position(p_ids, NULL) IS NOT NULL
       OR EXISTS (SELECT 1 FROM unnest(p_ids) AS x(id) WHERE id NOT BETWEEN 1 AND 4294967295) THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid shard IDs for partition registration cleanup';
    END IF;
    SELECT array_agg(DISTINCT id ORDER BY id) INTO v_ids FROM unnest(p_ids) AS x(id);
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_dist_shard WHERE shardid = ANY(v_ids)) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'cannot unregister a shard still present in Citus',
            HINT = 'Complete the table drop and verify pg_dist_shard before cleaning control registrations.';
    END IF;
    -- P7-N117: RaftLogEntry.payload has 768 bytes, including the terminator.
    -- Stable sorted batches give the same intent key after an interrupted call.
    FOR v_first IN SELECT generate_series(1, cardinality(v_ids), 32) LOOP
        v_batch := v_ids[v_first:v_first + 31];
        v_payload := jsonb_build_object('partition_ids', to_jsonb(v_batch));
        v_key := 'partition-drop:' || md5(v_payload::text);
        v_idx := 0;
        FOR i IN 1..20 LOOP
            SELECT leader_node_id INTO v_g0 FROM partdist.pg_raft_group_status() WHERE group_id = 0;
            EXIT WHEN coalesce(v_g0, 0) > 0;
            PERFORM pg_catalog.pg_sleep(1);
        END LOOP;
        IF coalesce(v_g0, 0) <= 0 THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = 'control group has no leader for partition registration cleanup';
        END IF;
        v_ticket := partdist.control_proposal_reserve_remote(v_key, 'OP_PARTITION_DROP', v_payload);
        IF v_ticket->>'fresh' = 'true' THEN
            BEGIN
                v_raw := partdist.node_exec(v_g0, format(
                    'SELECT partdist.pg_raft_group_propose(0, ''OP_PARTITION_DROP'', %L)',
                    v_payload::text));
            EXCEPTION WHEN OTHERS THEN
                v_raw := NULL;
            END;
            IF coalesce(v_raw ~ '^[1-9][0-9]*$', false) THEN
                v_idx := v_raw::bigint;
                PERFORM partdist.control_proposal_observe_remote(
                    v_key, 'OP_PARTITION_DROP', v_payload, v_idx, false);
            END IF;
        ELSE
            v_raw := v_ticket->>'journal_index';
            IF coalesce(v_raw ~ '^[1-9][0-9]*$', false) THEN
                v_idx := v_raw::bigint;
            END IF;
        END IF;
        IF v_idx <= 0 THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = 'partition-drop control proposal outcome is unknown',
                DETAIL = format('intent key=%s; no committed index is recorded', v_key),
                HINT = 'Preserve the intent and inspect the durable control log. A repeat with the same shard set will not append this batch again.';
        END IF;
        FOR i IN 1..30 LOOP
            v_unverified := NULL;
            FOR r IN SELECT node_id, hostname, port, status FROM partdist.node_map ORDER BY node_id LOOP
                IF r.status IS DISTINCT FROM 'active' THEN
                    v_unverified := concat_ws(',', v_unverified, r.node_id::text);
                    CONTINUE;
                END IF;
                v_raw := partdist.addr_exec(r.hostname, r.port, format(
                    'SELECT (EXISTS (SELECT 1 FROM partdist.pg_raft_group_status() '
                    'WHERE group_id = 0 AND last_applied >= %s) '
                    'AND NOT EXISTS (SELECT 1 FROM partdist.partition_map '
                    'WHERE partition_id::bigint = ANY(%L::bigint[])))::text',
                    v_idx, v_batch), false);
                IF v_raw IS DISTINCT FROM 'true' THEN
                    v_unverified := concat_ws(',', v_unverified, r.node_id::text);
                END IF;
            END LOOP;
            EXIT WHEN v_unverified IS NULL;
            PERFORM pg_catalog.pg_sleep(1);
        END LOOP;
        IF v_unverified IS NOT NULL THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = 'partition-drop control proposal is committed but its SQL projection is pending',
                DETAIL = format('index=%s; batch=%s; unverified nodes=%s', v_idx, v_batch, v_unverified),
                HINT = 'Keep the operation pending. Check each node last_applied and partition_map, then retry the same shard set.';
        END IF;
        PERFORM partdist.control_proposal_observe_remote(
            v_key, 'OP_PARTITION_DROP', v_payload, v_idx, true,
            jsonb_build_object('partition_ids', v_batch, 'control_index', v_idx));
    END LOOP;
    RETURN 0;
END $fn$;
COMMENT ON FUNCTION partdist.partition_map_unregister(bigint[]) IS
    '经组 0 日志删除已从 Citus 移除分片的主从登记；每个批次持久记录意图和索引，等待所有登记节点应用并核对缺席，结果未知时保持待核查。';

-- ★ P7-N110 / N112（2026-10-20）：清旧残留 —— 已删分片（组号不在 pg_dist_shard 里）的主从登记和 hardstate 文件。
-- 清的是修复之前删表留下的（修复后正常删表不会再留）。在 master 上执行；主从登记经控制面日志删（各节点一致，
-- 快照重放也不会回来），hardstate 文件逐台按组号删（组还在内存里的跳过）。返回每类每处删掉的个数
CREATE OR REPLACE FUNCTION partdist.residue_gc()
RETURNS TABLE (item text, node text, removed integer) LANGUAGE plpgsql AS $fn$
DECLARE
    v_live bigint[];
    v_ids  bigint[];
    r      record;
BEGIN
    SELECT coalesce(array_agg(shardid), '{}') INTO v_live FROM (
        SELECT shardid FROM pg_catalog.pg_dist_shard
        UNION SELECT q.shardid FROM partdist.shardpg_drop_queue q
              JOIN partdist.shardpg_onboarding_shard s ON s.shard_id=q.shardid
    ) retained_or_live;
    SELECT array_agg(DISTINCT t.x ORDER BY t.x) INTO v_ids FROM (
        SELECT m.partition_id::bigint AS x FROM partdist.partition_map m
        UNION
        SELECT unnest(string_to_array(w.result, ','))::bigint
          FROM pg_catalog.run_command_on_workers(
                 $q$SELECT coalesce(string_agg(partition_id::bigint::text, ','), '') FROM partdist.partition_map$q$) w
         WHERE w.success AND w.result <> ''
    ) t WHERE NOT t.x = ANY (v_live);
    item := '主从登记（partition_map）';
    node := '全部节点，经控制面日志';
    removed := coalesce(cardinality(v_ids), 0);
    IF removed > 0 THEN
        PERFORM partdist.partition_map_unregister(v_ids);
    END IF;
    RETURN NEXT;
    FOR r IN SELECT n.name, w.success, w.result FROM pg_catalog.run_command_on_workers(format($q$
        SELECT partdist.pg_raft_hardstate_purge(coalesce(array_agg(substr(f, 19)::bigint), '{}'))
          FROM pg_catalog.pg_ls_dir('.') f
         WHERE f ~ '^pg_raft_hardstate\.[0-9]+$' AND NOT substr(f, 19)::bigint = ANY (%L::bigint[])$q$, v_live)) w
        JOIN shardpg.nodes n ON n.port = w.nodeport ORDER BY n.node_id
    LOOP
        item := 'hardstate 文件';
        node := r.name;
        removed := CASE WHEN r.success AND r.result ~ '^[0-9]+$' THEN r.result::integer END;
        RETURN NEXT;
    END LOOP;
END $fn$;
COMMENT ON FUNCTION partdist.residue_gc() IS
    'P7-N110/N112：清修复之前删表留下的残留 —— 已删分片的主从登记（经控制面日志）和各 worker 上的 hardstate 文件。在 master 上执行。';

CREATE OR REPLACE FUNCTION partdist.shardpg_cleanup_dropped()
RETURNS text LANGUAGE plpgsql AS $fn$
DECLARE
    v_ids    bigint[];
    retained bigint[];
    v_names  text[];
    v_list   text;
    v_n      int;
    v_groups int := 0;
    v_round  int;
    v_left   text;
    r        record;
BEGIN
    -- Native shard history includes terminal transaction receipts. Direct
    -- group removal cannot retire these replicas or discard their history.
    SELECT array_agg(q.shardid ORDER BY q.shardid) INTO retained
      FROM partdist.shardpg_drop_queue q
     WHERE EXISTS (SELECT FROM partdist.shardpg_onboarding_shard s WHERE s.shard_id=q.shardid)
       AND NOT EXISTS (SELECT FROM pg_catalog.pg_dist_shard s WHERE s.shardid=q.shardid);
    IF retained IS NOT NULL THEN
        RAISE NOTICE 'native shards % retained pending verified Raft retirement', retained;
    END IF;

    SELECT array_agg(q.shardid ORDER BY q.shardid), array_agg(q.shard_name ORDER BY q.shardid), count(*)
      INTO v_ids, v_names, v_n
      FROM partdist.shardpg_drop_queue q
     WHERE NOT EXISTS (SELECT 1 FROM pg_catalog.pg_dist_shard s WHERE s.shardid = q.shardid)
       AND NOT EXISTS (SELECT FROM partdist.shardpg_onboarding_shard s WHERE s.shard_id=q.shardid);
    IF v_n = 0 THEN
        RETURN CASE WHEN retained IS NULL THEN '没有待清理的分片' ELSE format('retirement pending: %s',retained) END;
    END IF;
    v_list := array_to_string(v_ids, ',');

    FOR v_round IN 1..4 LOOP
        -- ① 关回放槽，再拆 Raft 组；拆组时在途的消息会把组建回来，隔 3 秒再拆一遍
        PERFORM pg_catalog.run_command_on_workers(format(
            $q$SELECT count(partdist.replay_disable(pg_catalog.to_regclass(t)))
                 FROM unnest(%L::text[]) t WHERE pg_catalog.to_regclass(t) IS NOT NULL$q$, v_names));
        FOR r IN SELECT * FROM pg_catalog.run_command_on_workers(format(
            'SELECT count(partdist.pg_raft_group_drop(group_id)) FROM partdist.pg_raft_group_status() WHERE group_id IN (%s)',
            v_list)) LOOP
            IF r.success AND v_round = 1 THEN v_groups := v_groups + r.result::int; END IF;
        END LOOP;
        PERFORM pg_sleep(3);
        PERFORM pg_catalog.run_command_on_workers(format(
            'SELECT count(partdist.pg_raft_group_drop(group_id)) FROM partdist.pg_raft_group_status() WHERE group_id IN (%s)',
            v_list));
        -- ★ P7-N110：再按组号删 hardstate 文件（不要求组在内存里：兜住拆组时被写回来的、这台当时不在线的）
        PERFORM pg_catalog.run_command_on_workers(format(
            'SELECT partdist.pg_raft_hardstate_purge(ARRAY[%s]::bigint[])', v_list));
        IF v_round = 1 THEN
            IF v_groups > 0 THEN
                RAISE NOTICE '清理：已拆除 % 个分片的 Raft 组', v_n;
            ELSE
                RAISE NOTICE '清理：% 个分片没有残留的 Raft 组', v_n;
            END IF;
        END IF;

        -- ② 删各节点上的副本表（副本是本地表，Citus 不会跟着删）；逐张删，删不掉的下一轮再试
        PERFORM pg_catalog.run_command_on_workers(format(
            $o$DO $$ DECLARE t text; BEGIN
                 FOREACH t IN ARRAY %L::text[] LOOP
                   BEGIN
                     IF pg_catalog.to_regclass(t) IS NOT NULL THEN
                       EXECUTE 'DROP TABLE IF EXISTS ' || t;
                     END IF;
                   EXCEPTION WHEN OTHERS THEN NULL;
                   END;
                 END LOOP; END $$$o$, v_names));
        IF v_round = 1 THEN
            RAISE NOTICE '清理：已删除各节点上的副本表';
        END IF;

        -- ③ 删主从登记（★ P7-N112：经控制面日志，master 与各 worker 按日志序删；原来各节点直接 DELETE，
        --    装快照重放后会被写回来）、副本回放登记（P7-N98），回收打标登记与回放槽位
        PERFORM partdist.partition_map_unregister(v_ids);
        PERFORM pg_catalog.run_command_on_workers(format(
            'DELETE FROM partdist.follower_partition_map WHERE global_shard_id IN (%s)', v_list));
        PERFORM pg_catalog.run_command_on_workers('SELECT partdist.follower_map_gc_orphans()');
        PERFORM pg_catalog.run_command_on_workers('SELECT partdist.shard_mvcc_gc_orphans()');
        PERFORM pg_catalog.run_command_on_workers('SELECT slots_freed FROM partdist.replay_reclaim_stale(0)');
        IF v_round = 1 THEN
            RAISE NOTICE '清理：已删除主从登记，回收残留';
        END IF;

        -- ④ 核对：每台 worker 上 Raft 组 / 物理表 / 登记 / 副本回放登记都应为 0
        v_left := '';
        FOR r IN SELECT nodeport, success, result FROM pg_catalog.run_command_on_workers(format(
            $q$SELECT (SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id IN (%1$s)) || '|' ||
                      (SELECT count(*) FROM unnest(%2$L::text[]) t WHERE pg_catalog.to_regclass(t) IS NOT NULL) || '|' ||
                      (SELECT count(*) FROM partdist.partition_map WHERE partition_id::bigint IN (%1$s)) || '|' ||
                      (SELECT count(*) FROM partdist.follower_partition_map WHERE global_shard_id IN (%1$s)) || '|' ||
                      (SELECT count(*) FROM pg_catalog.pg_ls_dir('.') f
                        WHERE f IN (SELECT 'pg_raft_hardstate.' || x FROM unnest(ARRAY[%1$s]) x))$q$,
            v_list, v_names)) ORDER BY 1
        LOOP
            IF NOT r.success OR r.result <> '0|0|0|0|0' THEN
                v_left := v_left || format(' :%s(%s)', r.nodeport,
                                           CASE WHEN r.success THEN '组|表|登记|副本登记|hardstate=' || r.result ELSE '连不上' END);
            END IF;
        END LOOP;
        EXIT WHEN v_left = '';
        PERFORM pg_sleep(3);
    END LOOP;

    IF v_left = '' THEN
        DELETE FROM partdist.shardpg_drop_queue WHERE shardid = ANY (v_ids);
        RETURN format('已清理 %s 个分片', v_n);
    END IF;
    RAISE WARNING '清理：还有残留%（稍后再执行 SELECT shardpg.cleanup_dropped();）', v_left;
    RETURN 'residue:' || v_left;
EXCEPTION WHEN OTHERS THEN
    RAISE WARNING '清理中断：%（稍后再执行 SELECT shardpg.cleanup_dropped();）', SQLERRM;
    RETURN 'error: ' || SQLERRM;
END $fn$;

-- ---- 面向用户的 shardpg 模式 ----
CREATE SCHEMA IF NOT EXISTS shardpg;

-- Explicit display names are kept in the replicated node_map. Older rows
-- retain the historical master/workerN spelling until a name is assigned.
CREATE OR REPLACE FUNCTION shardpg.node_name(p_node_id integer)
RETURNS text LANGUAGE sql STABLE PARALLEL SAFE AS
$$ SELECT coalesce((SELECT display_name FROM partdist.node_map WHERE node_id = p_node_id),
                  CASE WHEN p_node_id = 1 THEN 'master' ELSE 'worker' || (p_node_id - 1) END) $$;
COMMENT ON FUNCTION shardpg.node_name(integer) IS
    'Explicit display name from replicated node_map; legacy rows fall back to master/worker<node_id-1>.';

-- 本机的节点名。放进分布式查询的 SELECT 列表里，求值的是实际执行这一行的 worker
CREATE OR REPLACE FUNCTION shardpg.node_name()
RETURNS text LANGUAGE sql STABLE PARALLEL SAFE AS
$$ SELECT shardpg.node_name(pg_catalog.current_setting('pg_raft.node_id', true)::integer) $$;
COMMENT ON FUNCTION shardpg.node_name() IS
    'P7-N107：本机的节点名；SELECT shardpg.node_name() AS worker FROM 分布表 … 显示每一行由哪台 worker 返回。';

CREATE OR REPLACE VIEW shardpg.nodes AS
SELECT shardpg.node_name(nm.node_id) AS name, nm.node_id, nm.hostname AS host, nm.port, nm.status
  FROM partdist.node_map nm
 ORDER BY nm.node_id;
COMMENT ON VIEW shardpg.nodes IS
    'P7-N107：节点名与地址的对照 —— \dt、shardpg.shards 里的 worker1… 是哪个 host:port（连库、停节点用）。';

CREATE OR REPLACE VIEW shardpg.shards AS
SELECT s.logicalrelid AS table_name,
       pg_catalog.shard_name(s.logicalrelid, s.shardid) AS shard_name,
       pg_catalog.column_to_column_name(p.logicalrelid, p.partkey) AS shard_key,
       '[' || s.shardminvalue || ', ' || s.shardmaxvalue || ']' AS hash_range,
       COALESCE((SELECT shardpg.node_name(nm.node_id) FROM partdist.node_map nm WHERE nm.node_id = m.primary_node),
                -- 没有主从登记的分片：Citus 放置节点，按地址到 node_map 里找名字，找不到才显示地址
                (SELECT COALESCE((SELECT shardpg.node_name(nm.node_id) FROM partdist.node_map nm
                                   WHERE nm.port = nd.nodeport
                                     AND (nm.hostname = nd.nodename
                                          OR (nm.hostname IN ('localhost', '127.0.0.1') AND nd.nodename IN ('localhost', '127.0.0.1')))
                                   LIMIT 1),
                                 nd.nodename || ':' || nd.nodeport)
                   FROM pg_catalog.pg_dist_placement pl
                   JOIN pg_catalog.pg_dist_node nd ON nd.groupid = pl.groupid AND nd.noderole = 'primary'
                  WHERE pl.shardid = s.shardid ORDER BY nd.nodeport LIMIT 1)) AS "primary",
       (SELECT string_agg(shardpg.node_name(nm.node_id), ',' ORDER BY nm.node_id)
          FROM partdist.node_map nm WHERE nm.node_id = ANY (m.secondary_nodes)) AS replicas,
       m.primary_term AS term
  FROM pg_catalog.pg_dist_shard s
  JOIN pg_catalog.pg_dist_partition p ON p.logicalrelid = s.logicalrelid AND p.partmethod = 'h'
  LEFT JOIN partdist.partition_map m ON m.partition_id::bigint = s.shardid
 ORDER BY s.logicalrelid::text, s.shardminvalue::int;
COMMENT ON VIEW shardpg.shards IS
    'P7-N89：每个分片的物理表名、分片键、哈希范围、主、从、任期（主从取控制面登记，没登记的取 Citus 放置节点）。';

CREATE OR REPLACE FUNCTION shardpg.cleanup_dropped()
RETURNS text LANGUAGE sql AS $fn$
    SELECT partdist.shardpg_cleanup_dropped()
$fn$;
COMMENT ON FUNCTION shardpg.cleanup_dropped() IS
    'P7-N88：清理已删分片表留下的 Raft 组、副本表、主从登记（在事务块里 DROP 的表提交后执行；自动清理没清干净时再执行）。';

-- ============================================================================
-- P7-N94 / P7-N102（2026-10-17）：共置分片对齐主、在线加节点、副本迁移、计划内切主
--
--   SELECT * FROM shardpg.add_node('127.0.0.1', 5437);
--       新 worker 入簇：各节点 pg_raft.peers 热加载追加它（不重启任何节点）→ 控制面登记地址 →
--       等它追上控制面日志 → Citus citus_add_node。新节点的操作系统层准备（initdb、配置、
--       建扩展、启动）见 scripts/new_worker_node.sh
--   SELECT * FROM shardpg.move_replica('customer_111208', 5434, 5437);
--       把分片的一份副本从 :5434 搬到 :5437；同一哈希段的共置分片（orders_111212 …）一起搬
--   SELECT shardpg.move_primary('customer_111208', 5435);
--       计划内切主，共置分片一起切
--   partdist.align_colocated_leaders()
--       master 的 pg_raft maintenance 每 5 s 调一次：共置分片的主不在同一台时，
--       把领导权转交到锚分片（该哈希段分片号最小的那个）的主上（P7-N94）
-- ============================================================================

-- 在指定地址的节点上执行一条 SQL：经 Citus 的 master_run_on_worker 单开连接、自动提交
-- （ALTER SYSTEM 这类不能进事务块的命令也能执行）。返回结果文本；失败时 p_strict 抛错，否则返回 NULL
CREATE OR REPLACE FUNCTION partdist.addr_exec(p_host text, p_port integer, p_cmd text, p_strict boolean DEFAULT true)
RETURNS text LANGUAGE plpgsql AS $fn$
DECLARE
    r record;
BEGIN
    SELECT * INTO r FROM pg_catalog.master_run_on_worker(ARRAY[p_host], ARRAY[p_port], ARRAY[p_cmd], false);
    IF r.success THEN
        RETURN r.result;
    END IF;
    IF p_strict THEN
        RAISE EXCEPTION '%:% 上执行失败：%', p_host, p_port, r.result;
    END IF;
    RETURN NULL;
END $fn$;

-- 同上，按 Raft 节点号（地址取 partdist.node_map）
CREATE OR REPLACE FUNCTION partdist.node_exec(p_node integer, p_cmd text, p_strict boolean DEFAULT true)
RETURNS text LANGUAGE plpgsql AS $fn$
DECLARE
    h text;
    p integer;
BEGIN
    SELECT hostname, port INTO h, p FROM partdist.node_map WHERE node_id = p_node;
    IF h IS NULL THEN
        IF p_strict THEN
            RAISE EXCEPTION 'node_map 里没有节点 %', p_node;
        END IF;
        RETURN NULL;
    END IF;
    RETURN partdist.addr_exec(h, p, p_cmd, p_strict);
END $fn$;

CREATE TABLE IF NOT EXISTS partdist.reprovision_hold (
    group_id bigint PRIMARY KEY,
    until    timestamptz NOT NULL,
    reason   text
);
COMMENT ON TABLE partdist.reprovision_hold IS
    'P7-N102：登记在这里（until 之前）的组暂停自动重供 —— 归队扫尾与新主登记后的 P7-N25 归队都跳过。shardpg.move_replica 迁移期间在各节点登记、结束删除；until 是函数中途死掉时的兜底。';

CREATE OR REPLACE FUNCTION partdist.replica_warmup(p_gid bigint, p_timeout_ms integer DEFAULT 5000)
RETURNS text LANGUAGE plpgsql AS $fn$
DECLARE
    loc   oid;
    ok    boolean;
    app   bigint;
    bound bigint;
BEGIN
    loc := partdist.local_partition_for_shard(p_gid);
    IF loc IS NULL THEN
        RETURN 'no_local_shard';
    END IF;
    SELECT armed AND state <> 'failed', applied INTO ok, app FROM partdist.replay_status() WHERE shard = loc;
    IF NOT coalesce(ok, false) THEN
        RETURN 'replica_not_armed';
    END IF;
    IF partdist.shard_divergence(loc) IS NOT NULL THEN
        RETURN 'diverged';
    END IF;
    bound := partdist.pg_raft_group_committed_plsn(p_gid);
    IF coalesce(bound, 0) > coalesce(app, 0)
       OR partdist.shard_baseline_pending(loc) THEN
        BEGIN
            PERFORM partdist.replay_catchup(loc::regclass, bound, p_timeout_ms);
        EXCEPTION WHEN OTHERS THEN
            RETURN 'replaying: ' || left(SQLERRM, 160);
        END;
    END IF;
    IF partdist.shard_baseline_pending(loc) THEN
        RETURN 'baseline_pending';
    END IF;
    IF (partdist.shard_baseline_status(loc)->>'baseline_durable') IS DISTINCT FROM 'true' THEN
        RETURN 'baseline_not_durable';
    END IF;
    IF partdist.shard_local_copy_broken(loc) THEN
        RETURN 'copy_broken';
    END IF;
    RETURN 'ready';
END $fn$;

-- 节点 p_node 上组 p_gid 的一列状态（pg_raft_group_status 的列名）；没有这个组 / 连不上返回 NULL
CREATE OR REPLACE FUNCTION partdist.node_group_status(p_node integer, p_gid bigint, p_col text)
RETURNS text LANGUAGE sql AS $fn$
    SELECT nullif(partdist.node_exec(p_node, format(
        'SELECT %I::text FROM partdist.pg_raft_group_status() WHERE group_id = %s', p_col, p_gid), false), '')
$fn$;

-- 组 p_gid 现在的 Raft leader（节点号）：先问 partition_map 登记的主，再问其余成员；都不是返回 NULL
CREATE OR REPLACE FUNCTION partdist.group_leader_now(p_gid bigint, p_extra integer[] DEFAULT '{}')
RETURNS integer LANGUAGE plpgsql AS $fn$
DECLARE
    m record;
    n integer;
BEGIN
    SELECT primary_node, secondary_nodes INTO m FROM partdist.partition_map WHERE partition_id = p_gid::oid;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    FOREACH n IN ARRAY (ARRAY[m.primary_node] || m.secondary_nodes || p_extra) LOOP
        IF partdist.node_group_status(n, p_gid, 'state') = 'leader' THEN
            RETURN n;
        END IF;
    END LOOP;
    RETURN NULL;
END $fn$;

-- 一个分片（名字或分片号）所在的共置哈希段：共置组号、哈希下界、段内全部分片号与分片表名
CREATE OR REPLACE FUNCTION partdist.colocated_bucket(p_shard text,
    OUT colocationid integer, OUT minv integer, OUT sids bigint[], OUT names text[])
LANGUAGE sql STABLE AS $fn$
    WITH me AS (
        SELECT s.shardid, p.colocationid, s.shardminvalue
          FROM pg_catalog.pg_dist_shard s
          JOIN pg_catalog.pg_dist_partition p ON p.logicalrelid = s.logicalrelid AND p.partmethod = 'h'
         WHERE s.shardid::text = p_shard
            OR pg_catalog.shard_name(s.logicalrelid, s.shardid) = p_shard
         LIMIT 1)
    SELECT me.colocationid::integer, me.shardminvalue::integer,
           array_agg(s.shardid ORDER BY s.shardid),
           array_agg(pg_catalog.shard_name(s.logicalrelid, s.shardid) ORDER BY s.shardid)
      FROM me
      JOIN pg_catalog.pg_dist_partition p ON p.colocationid = me.colocationid AND p.partmethod = 'h'
      JOIN pg_catalog.pg_dist_shard s ON s.logicalrelid = p.logicalrelid AND s.shardminvalue = me.shardminvalue
     GROUP BY me.colocationid, me.shardminvalue
$fn$;

-- 在组 p_gid 的 leader 上做一次成员变更（加 / 减一个节点）。leader 刚换、或上一个变更还没提交时重试，最多 p_timeout_s 秒
CREATE OR REPLACE FUNCTION partdist.group_change_member(p_gid bigint, p_node integer, p_add boolean,
                                                        p_extra integer[] DEFAULT '{}', p_timeout_s integer DEFAULT 60)
RETURNS text LANGUAGE plpgsql AS $fn$
DECLARE
    t0       timestamptz := clock_timestamp();
    v_leader integer;
    v_res    text;
    v_err    text := '';
BEGIN
    LOOP
        v_leader := partdist.group_leader_now(p_gid, p_extra);
        IF v_leader IS NOT NULL THEN
            BEGIN
                v_res := partdist.node_exec(v_leader, format(
                    'SELECT partdist.pg_raft_group_change_member(%s, %s, %s)', p_gid, p_node,
                    CASE WHEN p_add THEN 'true' ELSE 'false' END));
                IF v_res LIKE 'group %' THEN
                    RETURN v_res;
                END IF;
                v_err := v_res;
            EXCEPTION WHEN OTHERS THEN
                v_err := SQLERRM;
            END;
        END IF;
        IF clock_timestamp() - t0 > make_interval(secs => p_timeout_s) THEN
            RAISE EXCEPTION '组 % %节点 % 失败：%', p_gid, CASE WHEN p_add THEN '加入' ELSE '移出' END, p_node, v_err;
        END IF;
        PERFORM pg_catalog.pg_sleep(1);
    END LOOP;
END $fn$;

-- 本节点（须是该组 leader）到节点 p_node 的组 p_gid 是否就绪：日志不短于 p_min_index、回放槽位 armed、未 failed、无分叉
CREATE OR REPLACE FUNCTION partdist.node_replica_ready(p_node integer, p_gid bigint, p_min_index bigint)
RETURNS boolean LANGUAGE sql AS $fn$
    SELECT coalesce(partdist.node_exec(p_node, format($q$
        SELECT coalesce((SELECT last_log_index >= %2$s FROM partdist.pg_raft_group_status() WHERE group_id = %1$s), false)
           AND coalesce((SELECT armed AND state <> 'failed' AND partdist.shard_divergence(shard) IS NULL
                           FROM partdist.replay_status()
                          WHERE shard = partdist.local_partition_for_shard(%1$s)), false)$q$,
        p_gid, p_min_index), false), 'f') = 't'
$fn$;

-- 节点 p_node 上组 p_gid 的副本预热回放后能不能顶上（partdist.replica_warmup 返回 ready）
CREATE OR REPLACE FUNCTION partdist.node_replica_warm(p_node integer, p_gid bigint)
RETURNS text LANGUAGE sql AS $fn$
    SELECT coalesce(partdist.node_exec(p_node, format('SELECT partdist.replica_warmup(%s, 5000)', p_gid), false), '连不上')
$fn$;

-- 计划内把组 p_gid 的主交给节点 p_target：先在目标上预热回放（基线收尾、能顶上才行），再请现任主
-- 转交领导权（pg_raft_group_transfer_leader：挡住新提交、把目标追平、请它竞选、等自己被替下）。
-- 不用"在目标上强制竞选"：持续写入时目标的日志总比主短一点，选不上还会把主拉下来、整组重选。
-- 返回 transferred… / already_leader / 没转成的原因
CREATE OR REPLACE FUNCTION partdist.raft_transfer_leader(p_gid bigint, p_target integer)
RETURNS text LANGUAGE plpgsql AS $fn$
DECLARE
    v        text;
    v_leader integer;
BEGIN
    v_leader := partdist.group_leader_now(p_gid, ARRAY[p_target]);
    IF v_leader IS NULL THEN
        RETURN 'no_leader';
    END IF;
    IF v_leader = p_target THEN
        RETURN 'already_leader';
    END IF;
    v := partdist.node_replica_warm(p_target, p_gid);
    IF v <> 'ready' THEN
        RETURN v;
    END IF;
    RETURN coalesce(partdist.node_exec(v_leader, format(
        'SELECT partdist.pg_raft_group_transfer_leader(%s, %s, 10000)', p_gid, p_target), false), 'leader_unreachable');
END $fn$;

-- 在各 worker 上登记 / 撤销这些组的"暂停自动重供"（partdist.reprovision_hold，30 分钟兜底过期）
CREATE OR REPLACE FUNCTION partdist.reprovision_hold_set(p_sids bigint[], p_on boolean, p_reason text DEFAULT NULL)
RETURNS void LANGUAGE plpgsql AS $fn$
DECLARE
    r record;
BEGIN
    FOR r IN SELECT node_id FROM partdist.node_map
              WHERE node_id <> current_setting('pg_raft.coordinator_node_id')::integer LOOP
        IF p_on THEN
            PERFORM partdist.node_exec(r.node_id, format(
                'INSERT INTO partdist.reprovision_hold (group_id, until, reason) '
                'SELECT g, now() + interval ''30 minutes'', %L FROM unnest(%L::bigint[]) g '
                'ON CONFLICT (group_id) DO UPDATE SET until = EXCLUDED.until, reason = EXCLUDED.reason',
                p_reason, p_sids), false);
        ELSE
            PERFORM partdist.node_exec(r.node_id, format(
                'DELETE FROM partdist.reprovision_hold WHERE group_id = ANY (%L::bigint[])', p_sids), false);
        END IF;
    END LOOP;
END $fn$;

-- 把一组共置分片的主切到节点 p_target：逐个请现任主转交领导权（partdist.raft_transfer_leader），
-- 再等控制面登记全部指向目标（新主先把积压回放进表再登记）
CREATE OR REPLACE FUNCTION partdist.move_bucket_primary(p_sids bigint[], p_target integer, p_timeout_s integer DEFAULT 180)
RETURNS text LANGUAGE plpgsql AS $fn$
DECLARE
    t0       timestamptz := clock_timestamp();
    sid      bigint;
    v_left   integer;
    v_state  text;
    v_res    text;
    v_note   text := '';
BEGIN
    LOOP
        v_left := 0;
        FOREACH sid IN ARRAY p_sids LOOP
            v_state := partdist.node_group_status(p_target, sid, 'state');
            CONTINUE WHEN v_state = 'leader' AND
                (SELECT primary_node FROM partdist.partition_map WHERE partition_id = sid::oid) = p_target;
            v_left := v_left + 1;
            CONTINUE WHEN v_state = 'leader';           -- 已当选，等它回放完、登记
            v_res := partdist.raft_transfer_leader(sid, p_target);
            v_note := format('分片 %s：%s', sid, v_res);
        END LOOP;
        EXIT WHEN v_left = 0;
        IF clock_timestamp() - t0 > make_interval(secs => p_timeout_s) THEN
            RAISE EXCEPTION '切主超时（% s）：还有 % 个分片的主没到 %（最近一次：%）', p_timeout_s, v_left,
                shardpg.node_name(p_target), v_note;
        END IF;
        PERFORM pg_catalog.pg_sleep(2);
    END LOOP;
    RETURN format('primary of %s shard(s) now on %s (%s s)', cardinality(p_sids), shardpg.node_name(p_target),
                  round(extract(epoch FROM clock_timestamp() - t0)));
END $fn$;

-- 组 p_gid 当前（已提交）的 Raft 成员集：leader 本地 raft_group.members（成员变更提交时落盘）；问不到就用 partition_map 登记
CREATE OR REPLACE FUNCTION partdist.group_raft_members(p_gid bigint, p_extra integer[] DEFAULT '{}')
RETURNS integer[] LANGUAGE plpgsql AS $fn$
DECLARE
    v_leader integer := partdist.group_leader_now(p_gid, p_extra);
    v        text;
BEGIN
    IF v_leader IS NOT NULL THEN
        v := partdist.node_exec(v_leader, format(
            'SELECT members::text FROM partdist.raft_group WHERE group_id = %s AND cardinality(members) > 0', p_gid), false);
        IF coalesce(v, '') <> '' THEN
            RETURN v::integer[];
        END IF;
    END IF;
    RETURN (SELECT ARRAY[primary_node] || secondary_nodes FROM partdist.partition_map WHERE partition_id = p_gid::oid);
END $fn$;

-- 删掉节点 p_node 上这些分片的副本：关回放槽、拆 Raft 组（拆两遍，在途消息会把组建回来）、删副本表、
-- 删副本回放登记 / 分片身份 / 打标登记、回收回放槽位。调用前该节点须已移出这些组（成员变更已提交）。
-- 返回残留（组|表|副本登记|hardstate 文件），'0|0|0|0' = 干净。shardpg.move_replica 的最后一步；中途失败时可单独重跑
CREATE OR REPLACE FUNCTION partdist.drop_local_replicas(p_node integer, p_sids bigint[], p_names text[])
RETURNS text LANGUAGE plpgsql AS $fn$
DECLARE
    v_list text := array_to_string(p_sids, ',');
    v_left text;
    i      integer;
BEGIN
    RAISE EXCEPTION USING ERRCODE = '0A000',
        MESSAGE = 'legacy local replica cleanup is unsafe',
        HINT = 'This helper drops Raft group and hardstate before a fenced local-retire/rejoin protocol exists. Preserve the source copy and use the future verified migration cleanup path.';
    FOR i IN 1..5 LOOP
        PERFORM partdist.node_exec(p_node, format(
            $q$SELECT count(partdist.replay_disable(pg_catalog.to_regclass(t)))
                 FROM unnest(%L::text[]) t WHERE pg_catalog.to_regclass(t) IS NOT NULL$q$, p_names), false);
        PERFORM partdist.node_exec(p_node, format(
            'SELECT count(partdist.pg_raft_group_drop(group_id)) FROM partdist.pg_raft_group_status() WHERE group_id IN (%s)', v_list), false);
        PERFORM pg_catalog.pg_sleep(3);
        PERFORM partdist.node_exec(p_node, format(
            'SELECT count(partdist.pg_raft_group_drop(group_id)) FROM partdist.pg_raft_group_status() WHERE group_id IN (%s)', v_list), false);
        -- ★ P7-N110：按组号删 hardstate 文件（拆组时被写回来的也删掉）
        PERFORM partdist.node_exec(p_node, format(
            'SELECT partdist.pg_raft_hardstate_purge(ARRAY[%s]::bigint[])', v_list), false);
        -- 副本表名是 Citus 的分片名，worker 上 Citus 把它当分片、不许直接删：本语句内放开
        PERFORM partdist.node_exec(p_node, format(
            $o$DO $$ DECLARE t text; BEGIN
                 PERFORM set_config('citus.enable_ddl_propagation', 'off', true);
                 PERFORM set_config('citus.enable_manual_changes_to_shards', 'on', true);
                 FOREACH t IN ARRAY %L::text[] LOOP
                   BEGIN
                     IF pg_catalog.to_regclass(t) IS NOT NULL THEN
                       EXECUTE 'DROP TABLE IF EXISTS ' || t;
                     END IF;
                   EXCEPTION WHEN OTHERS THEN
                     RAISE WARNING 'drop_local_replicas：删 %% 失败：%%', t, SQLERRM;
                   END;
                 END LOOP; END $$$o$, p_names), false);
        PERFORM partdist.node_exec(p_node, format(
            'DELETE FROM partdist.follower_partition_map WHERE global_shard_id IN (%s)', v_list), false);
        PERFORM partdist.node_exec(p_node, format(
            'DELETE FROM partdist.shard_identity WHERE global_shard_id IN (%s)', v_list), false);
        PERFORM partdist.node_exec(p_node, 'SELECT partdist.follower_map_gc_orphans()', false);
        PERFORM partdist.node_exec(p_node, 'SELECT partdist.shard_mvcc_gc_orphans()', false);
        PERFORM partdist.node_exec(p_node, 'SELECT slots_freed FROM partdist.replay_reclaim_stale(0)', false);
        v_left := partdist.node_exec(p_node, format(
            $q$SELECT (SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id IN (%1$s)) || '|' ||
                      (SELECT count(*) FROM unnest(%2$L::text[]) t WHERE pg_catalog.to_regclass(t) IS NOT NULL) || '|' ||
                      (SELECT count(*) FROM partdist.follower_partition_map WHERE global_shard_id IN (%1$s)) || '|' ||
                      (SELECT count(*) FROM pg_catalog.pg_ls_dir('.') f
                        WHERE f IN (SELECT 'pg_raft_hardstate.' || x FROM unnest(ARRAY[%1$s]) x))$q$,
            v_list, p_names), false);
        EXIT WHEN v_left = '0|0|0|0';
        PERFORM pg_catalog.pg_sleep(3);
    END LOOP;
    RETURN coalesce(v_left, '连不上');
END $fn$;

-- ---- P7-N94：共置分片对齐主 ----
CREATE TABLE IF NOT EXISTS partdist.colocation_align_attempt (
    shardid      bigint PRIMARY KEY,
    target       integer,
    attempted_at timestamptz,
    result       text
);
COMMENT ON TABLE partdist.colocation_align_attempt IS
    'P7-N94：共置对齐最近一次对某分片的尝试（限流：转交成功的 60 s 内不再试，没转成的 10 s 后再试）。只在 master 上有内容。';

CREATE OR REPLACE FUNCTION partdist.align_colocated_leaders()
RETURNS integer LANGUAGE plpgsql AS $fn$
DECLARE
    r      record;
    v_res  text;
    n      integer := 0;
BEGIN
    FOR r IN
        WITH sh AS (
            SELECT s.shardid, p.colocationid, s.shardminvalue::integer AS minv,
                   m.primary_node, m.secondary_nodes, m.updated_at
              FROM pg_catalog.pg_dist_shard s
              JOIN pg_catalog.pg_dist_partition p ON p.logicalrelid = s.logicalrelid AND p.partmethod = 'h'
              JOIN partdist.partition_map m ON m.partition_id::bigint = s.shardid
             WHERE m.primary_term > 0
        ), b AS (
            SELECT colocationid, minv,
                   (array_agg(shardid ORDER BY shardid))[1] AS anchor,
                   (array_agg(primary_node ORDER BY shardid))[1] AS anchor_primary,
                   count(DISTINCT primary_node) AS nprim,
                   max(updated_at) AS last_change
              FROM sh GROUP BY colocationid, minv HAVING count(*) > 1
        )
        SELECT sh.shardid, sh.primary_node, b.anchor, b.anchor_primary, b.colocationid, b.minv
          FROM b JOIN sh USING (colocationid, minv)
         WHERE b.nprim > 1
           AND sh.primary_node <> b.anchor_primary
           AND b.anchor_primary = ANY (sh.secondary_nodes)          -- 锚的主也是它的成员（共置组成员相同）
           AND b.last_change < now() - interval '15 seconds'         -- 这一段的登记已稳定 15 s（刚切主的别急着动）
           AND NOT EXISTS (SELECT 1 FROM partdist.colocation_align_attempt a
                            WHERE a.shardid = sh.shardid
                              AND a.attempted_at > now() - CASE WHEN a.result LIKE 'transferred%'
                                                                THEN interval '60 seconds'
                                                                ELSE interval '10 seconds' END)
         ORDER BY sh.shardid
    LOOP
        -- 迁移 / 手动切主正在处理这一段（持有段锁）就不插手
        CONTINUE WHEN NOT pg_catalog.pg_try_advisory_xact_lock(r.colocationid, r.minv);
        v_res := partdist.raft_transfer_leader(r.shardid, r.anchor_primary);
        INSERT INTO partdist.colocation_align_attempt AS a (shardid, target, attempted_at, result)
        VALUES (r.shardid, r.anchor_primary, now(), v_res)
        ON CONFLICT (shardid) DO UPDATE SET target = EXCLUDED.target, attempted_at = EXCLUDED.attempted_at,
                                            result = EXCLUDED.result;
        IF v_res LIKE 'transferred%' THEN
            n := n + 1;
            RAISE LOG 'shardpg: 共置对齐 —— 分片 % 的主由节点 % 交给节点 %（与锚分片 % 同机，P7-N94）',
                r.shardid, r.primary_node, r.anchor_primary, r.anchor;
        END IF;
    END LOOP;
    RETURN n;
END $fn$;
COMMENT ON FUNCTION partdist.align_colocated_leaders() IS
    'P7-N94：共置分片的主不在同一台时（各组各自选主的结果），请其余分片的现任主把领导权转交给锚分片（同一哈希段里分片号最小的）的主所在节点；目标先预热回放、基线收尾才转。master 的 pg_raft maintenance 每 5 s 调一次。返回本轮转交成功的个数。';

-- ---- 面向用户的入口 ----

CREATE OR REPLACE FUNCTION shardpg.move_primary(p_shard text, p_to_port integer)
RETURNS text LANGUAGE plpgsql AS $fn$
DECLARE
    b    record;
    v_to integer;
    sid  bigint;
BEGIN
    SELECT * INTO b FROM partdist.colocated_bucket(p_shard);
    IF b.sids IS NULL THEN
        RAISE EXCEPTION '找不到分片 %', p_shard;
    END IF;
    SELECT node_id INTO v_to FROM partdist.node_map WHERE port = p_to_port;
    IF v_to IS NULL THEN
        RAISE EXCEPTION 'node_map 里没有端口 % 的节点', p_to_port;
    END IF;
    FOREACH sid IN ARRAY b.sids LOOP
        IF NOT EXISTS (SELECT 1 FROM partdist.partition_map
                        WHERE partition_id = sid::oid AND v_to = ANY (ARRAY[primary_node] || secondary_nodes)) THEN
            RAISE EXCEPTION '%（:%）上没有分片 % 的副本，不能当它的主', shardpg.node_name(v_to), p_to_port, sid;
        END IF;
    END LOOP;
    PERFORM pg_catalog.pg_advisory_xact_lock(b.colocationid, b.minv);
    RETURN array_to_string(b.names, ', ') || ': ' || partdist.move_bucket_primary(b.sids, v_to, 180);
END $fn$;
COMMENT ON FUNCTION shardpg.move_primary(text, integer) IS
    'P7-N94/N102：计划内切主 —— 把分片（及同一哈希段的共置分片）的主切到指定端口的 worker（它必须已有副本）。';

-- Read committed Citus metadata through fresh connections. A single active
-- row on the coordinator is not sufficient to establish that metadata nodes
-- finished their native prepared transactions. This is a conservative
-- point-in-time check; it is not a checksum of all distributed table shells.
CREATE OR REPLACE FUNCTION partdist.assert_citus_node_converged(
    p_host text, p_port integer, p_target_id integer, p_expected_peers text, p_min_control_index bigint)
RETURNS void LANGUAGE plpgsql AS $fn$
DECLARE
    v_coord_host text;
    v_coord_port integer;
    v_node_id integer := current_setting('pg_raft.node_id')::integer;
    v_coord_id integer := current_setting('pg_raft.coordinator_node_id')::integer;
    v_doc jsonb;
    v_final_doc jsonb;
    v_raft_doc jsonb;
    v_group jsonb;
    v_raw text;
    v_coord_sql text;
    v_target_id text;
    v_target_group text;
    v_target_hasmetadata text;
    v_target_synced text;
    v_n integer;
    v_g0_leader text;
    v_g0_leader_count integer := 0;
    r record;
BEGIN
    IF p_host IS NULL OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535
       OR p_target_id IS NULL OR p_target_id NOT BETWEEN 1 AND 65534
       OR p_expected_peers IS NULL OR p_expected_peers = ''
       OR p_min_control_index < 0 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid node or control-group convergence check parameters';
    END IF;
    SELECT hostname, port INTO v_coord_host, v_coord_port
      FROM partdist.node_map WHERE node_id = v_node_id AND node_id = v_coord_id AND status = 'active';
    IF v_coord_host IS NULL OR v_coord_port IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'cannot identify the active coordinator for Citus metadata verification';
    END IF;
    v_coord_sql := 'SELECT jsonb_build_object('
            ' ''user'', current_user::text, ''database'', current_database()::text,'
            ' ''superuser'', EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname=current_user AND rolsuper),'
            ' ''coordinator'', coalesce(pg_catalog.citus_is_coordinator(),false),'
            ' ''raft_id'', current_setting(''pg_raft.node_id'',true),'
            ' ''coordinator_id'', current_setting(''pg_raft.coordinator_node_id'',true),'
            ' ''nodes'', coalesce((SELECT jsonb_agg(jsonb_build_object('
            '   ''id'', nodeid, ''group'', groupid, ''host'', nodename, ''port'', nodeport,'
            '   ''role'', noderole::text, ''active'', isactive, ''hasmetadata'', hasmetadata,'
            '   ''synced'', metadatasynced) ORDER BY nodeid) FROM pg_catalog.pg_dist_node), ''[]''::jsonb))::text';
    BEGIN
        v_raw := partdist.addr_exec(v_coord_host, v_coord_port, v_coord_sql, false);
        v_doc := v_raw::jsonb;
    EXCEPTION WHEN OTHERS THEN
        v_doc := NULL;
    END;
    IF v_doc IS NULL OR jsonb_typeof(v_doc->'nodes') IS DISTINCT FROM 'array'
       OR v_doc->>'user' IS DISTINCT FROM current_user::text
       OR v_doc->>'database' IS DISTINCT FROM current_database()::text
       OR v_doc->>'superuser' IS DISTINCT FROM 'true'
       OR v_doc->>'coordinator' IS DISTINCT FROM 'true'
       OR v_doc->>'raft_id' IS DISTINCT FROM v_node_id::text
       OR v_doc->>'coordinator_id' IS DISTINCT FROM v_coord_id::text THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'cannot verify the coordinator identity and fresh Citus metadata snapshot',
            HINT = 'Check the management endpoint, matching superuser authentication, and coordinator logs; the registration may already be committed.';
    END IF;
    SELECT count(*), min(j->>'id'), min(j->>'group'), min(j->>'hasmetadata'), min(j->>'synced')
      INTO v_n, v_target_id, v_target_group, v_target_hasmetadata, v_target_synced
      FROM jsonb_array_elements(v_doc->'nodes') AS x(j)
     WHERE j->>'host' = p_host AND j->>'port' = p_port::text
       AND j->>'role' = 'primary' AND j->>'active' = 'true';
    IF v_n <> 1 OR v_target_id IS NULL OR v_target_group IS NULL
       OR v_target_hasmetadata IS NULL OR v_target_synced IS NULL
       OR v_target_id !~ '^[0-9]+$' OR v_target_group !~ '^[0-9]+$'
       OR v_target_hasmetadata NOT IN ('true','false') OR v_target_synced NOT IN ('true','false') THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'target does not have exactly one valid active primary Citus registration',
            HINT = 'Inspect nodeid, groupid, host, port and active primary status before retrying.';
    END IF;
    SELECT count(*) INTO v_n FROM jsonb_array_elements(v_doc->'nodes') AS x(j)
     WHERE j->>'host' = p_host AND j->>'port' = p_port::text;
    IF v_n <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'Citus node registration has an ambiguous target endpoint';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM jsonb_array_elements(v_doc->'nodes') AS x(j)
                    WHERE j->>'host' = v_coord_host AND j->>'port' = v_coord_port::text
                      AND j->>'group' = '0' AND j->>'role' = 'primary'
                      AND j->>'active' = 'true' AND j->>'hasmetadata' = 'true' AND j->>'synced' = 'true') THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'Citus coordinator is missing from the active metadata-node list';
    END IF;
    IF EXISTS (SELECT 1 FROM jsonb_array_elements(v_doc->'nodes') AS x(j)
                WHERE j->>'hasmetadata' = 'true' AND
                      (j->>'active' IS DISTINCT FROM 'true' OR j->>'synced' IS DISTINCT FROM 'true')) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'a Citus metadata node is inactive or not marked synchronized',
            HINT = 'Restore and synchronize all metadata nodes before declaring node addition complete.';
    END IF;
    -- All known Raft nodes must be reachable with the same administrator and
    -- have no native prepared transactions, including nodes without metadata.
    FOR r IN SELECT node_id, hostname, port, status FROM partdist.node_map ORDER BY node_id LOOP
        IF r.status IS DISTINCT FROM 'active' THEN
            RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = format('node %s is not active', r.node_id);
        END IF;
        BEGIN
            v_raw := partdist.addr_exec(r.hostname, r.port, format(
                'SELECT (current_user::text = %L AND current_database()::text = %L '
                'AND EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname=current_user AND rolsuper) '
                'AND current_setting(''pg_raft.node_id'',true) = %L '
                'AND (SELECT count(*) FROM pg_catalog.pg_prepared_xacts) = 0)::text',
                current_user::text, current_database()::text, r.node_id::text), false);
        EXCEPTION WHEN OTHERS THEN
            v_raw := NULL;
        END;
        IF v_raw IS DISTINCT FROM 'true' THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot confirm zero native prepared transactions on node %s (%s:%s)', r.node_id, r.hostname, r.port),
                HINT = 'Check reachability, the same administrator role, node identity and pg_prepared_xacts; do not assume the management transaction rolled back.';
        END IF;
        -- A committed OP_NODE_STATUS can lag on followers even after it is
        -- visible on the coordinator. Observe each node's local registration,
        -- actual group-0 state and apply index, not only SQL GUC reload.
        BEGIN
            v_raw := partdist.addr_exec(r.hostname, r.port, format(
                'SELECT jsonb_build_object('
                ' ''node_id'', current_setting(''pg_raft.node_id'',true),'
                ' ''peers'', current_setting(''pg_raft.peers'',true),'
                ' ''target_entries'', (SELECT count(*) FROM partdist.node_map WHERE node_id = %s AND hostname = %L AND port = %s AND status = ''active''),'
                ' ''endpoint_entries'', (SELECT count(*) FROM partdist.node_map WHERE hostname = %L AND port = %s),'
                ' ''group0'', coalesce((SELECT jsonb_agg(jsonb_build_object('
                '   ''state'', state, ''leader'', leader_node_id, ''size'', cluster_size, ''applied'', last_applied)) '
                '   FROM partdist.pg_raft_group_status() WHERE group_id = 0), ''[]''::jsonb))::text',
                p_target_id, p_host, p_port, p_host, p_port), false);
            v_raft_doc := v_raw::jsonb;
        EXCEPTION WHEN OTHERS THEN
            v_raft_doc := NULL;
        END;
        IF v_raft_doc IS NULL OR v_raft_doc->>'node_id' IS DISTINCT FROM r.node_id::text
           OR v_raft_doc->>'peers' IS DISTINCT FROM p_expected_peers THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot confirm Raft node identity and peers on %s:%s', r.hostname, r.port),
                HINT = 'Check the node, loaded peer list and logs; the Citus registration may already be committed.';
        END IF;
        IF v_raft_doc->>'target_entries' IS DISTINCT FROM '1' OR v_raft_doc->>'endpoint_entries' IS DISTINCT FROM '1' THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('target Raft node registration has not converged on %s:%s', r.hostname, r.port),
                HINT = 'Wait for group 0 to apply the node registration, then inspect node_map on every node before retrying.';
        END IF;
        IF jsonb_typeof(v_raft_doc->'group0') IS DISTINCT FROM 'array' THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot observe group-0 state on %s:%s', r.hostname, r.port);
        END IF;
        IF jsonb_array_length(v_raft_doc->'group0') <> 1 THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot observe exactly one group-0 state on %s:%s', r.hostname, r.port);
        END IF;
        v_group := v_raft_doc->'group0'->0;
        IF coalesce(v_group->>'state','') NOT IN ('leader','follower')
           OR coalesce(v_group->>'leader','') !~ '^[1-9][0-9]*$'
           OR coalesce(v_group->>'size','') !~ '^[0-9]+$'
           OR coalesce(v_group->>'applied','') !~ '^[0-9]+$' THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('group 0 is not in a verifiable leader/follower state on %s:%s', r.hostname, r.port),
                HINT = 'Wait for a stable group-0 leader and inspect the node state.';
        END IF;
        IF (v_group->>'leader')::numeric NOT BETWEEN 1 AND 65534
           OR NOT EXISTS (SELECT 1 FROM partdist.node_map WHERE node_id::text = v_group->>'leader' AND status = 'active') THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('group 0 reports an unknown leader on %s:%s', r.hostname, r.port),
                HINT = 'Wait for a stable leader among the active Raft nodes.';
        END IF;
        IF v_g0_leader IS NULL THEN
            v_g0_leader := v_group->>'leader';
        ELSIF v_g0_leader IS DISTINCT FROM v_group->>'leader' THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('group-0 leader reports differ on node %s:%s', r.hostname, r.port),
                DETAIL = format('previously observed %s; this node reports %s', v_g0_leader, v_group->>'leader'),
                HINT = 'Wait for the election to converge on all nodes before declaring registration complete.';
        END IF;
        IF v_group->>'state' = 'leader' THEN
            IF v_group->>'leader' IS DISTINCT FROM r.node_id::text THEN
                RAISE EXCEPTION USING ERRCODE = '55000',
                    MESSAGE = format('group-0 leader identity is inconsistent on %s:%s', r.hostname, r.port);
            END IF;
            v_g0_leader_count := v_g0_leader_count + 1;
        END IF;
        IF (v_group->>'size')::numeric <> cardinality(string_to_array(p_expected_peers, ',')) THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('group-0 member count has not converged on %s:%s', r.hostname, r.port),
                DETAIL = format('expected %s; reported %s', cardinality(string_to_array(p_expected_peers, ',')), v_group->>'size');
        END IF;
        IF p_min_control_index IS NOT NULL AND (v_group->>'applied')::numeric < p_min_control_index THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('group 0 has not applied the target registration on %s:%s', r.hostname, r.port),
                DETAIL = format('last_applied=%s; required index=%s', v_group->>'applied', p_min_control_index),
                HINT = 'Wait for group-0 catch-up and inspect every node before retrying.';
        END IF;
    END LOOP;
    IF v_g0_leader_count <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('group 0 has %s observed leaders; expected exactly one', v_g0_leader_count),
            HINT = 'Wait for a stable election and recheck every Raft node.';
    END IF;
    -- Verify the target identity in each active metadata node's own snapshot.
    FOR r IN SELECT j->>'host' AS host, j->>'port' AS port, j->>'group' AS group_id
               FROM jsonb_array_elements(v_doc->'nodes') AS x(j)
              WHERE j->>'hasmetadata' = 'true' ORDER BY (j->>'id')::integer LOOP
        IF r.port !~ '^[0-9]+$' OR r.group_id !~ '^[0-9]+$' OR NOT EXISTS (
               SELECT 1 FROM partdist.node_map WHERE hostname = r.host AND port = r.port::integer AND status = 'active') THEN
            RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = format('metadata node %s:%s is not a known active Raft node', r.host, r.port);
        END IF;
        BEGIN
            v_raw := partdist.addr_exec(r.host, r.port::integer, format(
                'SELECT (current_user::text = %L AND current_database()::text = %L '
                'AND EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname=current_user AND rolsuper) '
                'AND (SELECT count(*) FROM pg_catalog.pg_prepared_xacts) = 0 '
                'AND (SELECT count(*) FROM pg_catalog.pg_dist_local_group WHERE groupid = %s) = 1 '
                'AND count(*) FILTER (WHERE nodeid = %s AND groupid = %s AND nodename = %L AND nodeport = %s '
                'AND noderole = ''primary'' AND isactive AND hasmetadata = %L::boolean AND metadatasynced = %L::boolean) = 1 '
                'AND count(*) FILTER (WHERE nodename = %L AND nodeport = %s) = 1)::text FROM pg_catalog.pg_dist_node',
                current_user::text, current_database()::text, r.group_id, v_target_id,
                v_target_group, p_host, p_port, v_target_hasmetadata, v_target_synced, p_host, p_port), false);
        EXCEPTION WHEN OTHERS THEN
            v_raw := NULL;
        END;
        IF v_raw IS DISTINCT FROM 'true' THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('Citus target registration or prepared state is not confirmed on metadata node %s:%s', r.host, r.port),
                HINT = 'Inspect pg_dist_node, pg_dist_local_group and pg_prepared_xacts on every metadata node; registration may already be committed.';
        END IF;
    END LOOP;
    BEGIN
        v_raw := partdist.addr_exec(v_coord_host, v_coord_port, v_coord_sql, false);
        v_final_doc := v_raw::jsonb;
    EXCEPTION WHEN OTHERS THEN
        v_final_doc := NULL;
    END;
    IF v_final_doc IS DISTINCT FROM v_doc THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'Citus coordinator metadata changed or became unavailable during verification',
            HINT = 'Run in a controlled maintenance window, inspect all metadata nodes and prepared transactions, then retry.';
    END IF;
END $fn$;
REVOKE ALL ON FUNCTION partdist.assert_citus_node_converged(text, integer, integer, text, bigint) FROM PUBLIC;

-- A coordinator-local journal records management observations only. Its rows
-- are never evidence for member promotion, routing or destructive cleanup;
-- those decisions must be rechecked against Raft and the target replica.
CREATE TABLE IF NOT EXISTS partdist.scale_operation (
    operation_key text PRIMARY KEY,
    operation_kind text NOT NULL CHECK (operation_kind IN ('add_node', 'move_replica', 'remove_node')),
    source_node integer,
    target_node integer NOT NULL,
    shard_ids bigint[] NOT NULL DEFAULT '{}',
    confirmed_stage text NOT NULL DEFAULT 'none',
    attempted_stage text NOT NULL,
    outcome text NOT NULL CHECK (outcome IN ('confirmed', 'unknown', 'failed')),
    evidence jsonb NOT NULL DEFAULT '{}'::jsonb,
    attempts integer NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (length(operation_key) BETWEEN 1 AND 256),
    CHECK (target_node BETWEEN 1 AND 65534),
    CHECK (source_node IS NULL OR source_node BETWEEN 1 AND 65534),
    CHECK (jsonb_typeof(evidence) = 'object')
);
REVOKE ALL ON partdist.scale_operation FROM PUBLIC;
COMMENT ON TABLE partdist.scale_operation IS
    'Coordinator-local management observations. A recorded stage never authorizes membership, routing or source cleanup without fresh Raft and replica evidence.';

CREATE TABLE IF NOT EXISTS partdist.scale_operation_event (
    event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    operation_key text NOT NULL REFERENCES partdist.scale_operation(operation_key),
    attempted_stage text NOT NULL,
    outcome text NOT NULL,
    evidence jsonb NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS scale_operation_event_key_idx
    ON partdist.scale_operation_event(operation_key, event_id);
REVOKE ALL ON partdist.scale_operation_event FROM PUBLIC;

-- Every external Raft reconfiguration step gets a stable UUID before the
-- request is sent. A lost reply must reuse this UUID and query live status.
CREATE TABLE IF NOT EXISTS partdist.scale_operation_change (
    operation_key text NOT NULL REFERENCES partdist.scale_operation(operation_key),
    group_id bigint NOT NULL,
    change_action text NOT NULL,
    change_id uuid NOT NULL DEFAULT pg_catalog.gen_random_uuid(),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (operation_key, group_id, change_action),
    UNIQUE (change_id),
    CHECK (change_action IN ('learner_add', 'learner_promote', 'member_remove'))
);
REVOKE ALL ON partdist.scale_operation_change FROM PUBLIC;

-- A pre/post observation is durably recorded on the coordinator before an
-- operator stops the target and after it returns. It records matching local
-- observations under a later postmaster instance. Clean-stop evidence,
-- baseline-incarnation binding and data-group RDL/config remain separate.
CREATE TABLE IF NOT EXISTS partdist.replica_restart_evidence (
    operation_key text NOT NULL REFERENCES partdist.scale_operation(operation_key),
    group_id bigint NOT NULL CHECK (group_id > 0),
    target_node integer NOT NULL CHECK (target_node BETWEEN 1 AND 65534),
    pre_observation jsonb NOT NULL CHECK (jsonb_typeof(pre_observation) = 'object'),
    post_observation jsonb CHECK (post_observation IS NULL OR jsonb_typeof(post_observation) = 'object'),
    state text NOT NULL CHECK (state IN ('pre_recorded', 'restarted_observed')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (operation_key, group_id),
    CHECK ((state = 'pre_recorded' AND post_observation IS NULL) OR
           (state = 'restarted_observed' AND post_observation IS NOT NULL))
);
REVOKE ALL ON partdist.replica_restart_evidence FROM PUBLIC;
COMMENT ON TABLE partdist.replica_restart_evidence IS
    'Coordinator-local pre/post physical observations; a later boot time does not prove a clean stop, baseline-incarnation binding, committed Raft configuration or source-cleanup safety.';

CREATE OR REPLACE FUNCTION partdist.scale_operation_note(
    p_key text, p_kind text, p_source integer, p_target integer,
    p_shards bigint[], p_stage text, p_outcome text, p_evidence jsonb DEFAULT '{}'::jsonb)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_stages text[];
    v_next_rank integer;
    v_old_rank integer;
    v_old partdist.scale_operation%ROWTYPE;
    v_row partdist.scale_operation%ROWTYPE;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true)
       OR (SELECT count(*) FROM pg_catalog.pg_dist_local_group WHERE groupid = 0) <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '42501',
            MESSAGE = 'scale operation notes require the coordinator superuser';
    END IF;
    IF p_key IS NULL OR length(p_key) NOT BETWEEN 1 AND 256
       OR p_kind NOT IN ('add_node', 'move_replica', 'remove_node')
       OR p_target IS NULL OR p_target NOT BETWEEN 1 AND 65534
       OR p_source IS NOT NULL AND p_source NOT BETWEEN 1 AND 65534
       OR p_shards IS NULL OR array_position(p_shards, NULL) IS NOT NULL
       OR p_outcome NOT IN ('confirmed', 'unknown', 'failed')
       OR p_evidence IS NULL OR jsonb_typeof(p_evidence) <> 'object'
       OR octet_length(p_evidence::text) > 4096 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid scale operation note';
    END IF;
    v_stages := CASE p_kind
        WHEN 'add_node' THEN ARRAY['intent', 'address_registered', 'learner_ready',
                                   'membership_committed', 'citus_registered', 'complete']
        WHEN 'move_replica' THEN ARRAY['intent', 'target_prepared', 'baseline_replayed',
                                        'restart_verified', 'learner_ready', 'membership_committed',
                                        'route_committed', 'source_cleaned', 'complete']
        ELSE ARRAY['intent', 'drained', 'membership_committed', 'citus_removed', 'complete'] END;
    v_next_rank := array_position(v_stages, p_stage);
    IF v_next_rank IS NULL OR (p_kind = 'move_replica' AND
         (p_source IS NULL OR p_source = p_target OR cardinality(p_shards) = 0))
       OR (p_kind <> 'move_replica' AND cardinality(p_shards) <> 0) THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid operation stage or identity';
    END IF;
    IF current_setting('fsync') IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'scale management journal requires fsync=on';
    END IF;
    -- Remote callers use an independent connection. Its commit must flush
    -- this coordinator-local journal before a reply can be treated as durable.
    PERFORM pg_catalog.set_config('synchronous_commit', 'on', true);
    INSERT INTO partdist.scale_operation(operation_key, operation_kind, source_node,
                                         target_node, shard_ids, attempted_stage, outcome, evidence)
    VALUES (p_key, p_kind, p_source, p_target, p_shards, p_stage, p_outcome, p_evidence)
    ON CONFLICT (operation_key) DO NOTHING;
    SELECT * INTO v_old FROM partdist.scale_operation WHERE operation_key = p_key FOR UPDATE;
    IF v_old.operation_kind IS DISTINCT FROM p_kind
       OR v_old.source_node IS DISTINCT FROM p_source
       OR v_old.target_node IS DISTINCT FROM p_target
       OR v_old.shard_ids IS DISTINCT FROM p_shards THEN
        RAISE EXCEPTION USING ERRCODE = '23505',
            MESSAGE = 'scale operation key already belongs to a different operation';
    END IF;
    -- The phase/outcome/evidence tuple is the idempotency key for an
    -- observation. A lost reply may be retried after a later observation;
    -- never append the same event again or overwrite the newer status.
    IF EXISTS (SELECT 1 FROM partdist.scale_operation_event
                WHERE operation_key = p_key AND attempted_stage = p_stage
                  AND outcome = p_outcome AND evidence = p_evidence) THEN
        v_row := v_old;
    ELSE
        v_old_rank := coalesce(array_position(v_stages, v_old.confirmed_stage), 0);
        IF p_outcome = 'confirmed' AND v_next_rank > v_old_rank + 1 THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot confirm scale stage %s before the preceding stages', p_stage),
                DETAIL = format('highest confirmed stage is %s', v_old.confirmed_stage),
                HINT = 'Recheck live cluster state and record each missing stage in order; a journal row is not migration proof.';
        END IF;
        -- A late reply may describe an earlier phase. Never regress the
        -- highest confirmed phase or turn an uncertain result into success.
        UPDATE partdist.scale_operation
           SET confirmed_stage = CASE WHEN p_outcome = 'confirmed' AND v_next_rank > v_old_rank
                                      THEN p_stage ELSE v_old.confirmed_stage END,
               attempted_stage = p_stage, outcome = p_outcome, evidence = p_evidence,
               attempts = v_old.attempts + CASE WHEN v_old.attempted_stage = p_stage
                                                  AND v_old.outcome = p_outcome
                                                  AND v_old.evidence = p_evidence THEN 0 ELSE 1 END,
               updated_at = clock_timestamp()
         WHERE operation_key = p_key RETURNING * INTO v_row;
        INSERT INTO partdist.scale_operation_event(operation_key, attempted_stage, outcome, evidence)
        VALUES (p_key, p_stage, p_outcome, p_evidence);
    END IF;
    RETURN jsonb_build_object('operation_key', v_row.operation_key,
                              'confirmed_stage', v_row.confirmed_stage,
                              'attempted_stage', v_row.attempted_stage,
                              'outcome', v_row.outcome, 'attempts', v_row.attempts);
END $fn$;
REVOKE ALL ON FUNCTION partdist.scale_operation_note(text, text, integer, integer, bigint[], text, text, jsonb) FROM PUBLIC;

-- The remote wrapper calls this on a fresh connection to read back an exact
-- committed observation after a lost reply. A direct call in an open
-- transaction may still see that transaction's uncommitted rows. This never
-- proves a Raft transition, target restart, route or cleanup eligibility.
-- An observation of the coordinator's durable management journal. This does
-- not contact replicas, recover a Raft group, or authorize the next operation.
-- In particular it remains usable while business transactions are unresolved.
CREATE OR REPLACE FUNCTION partdist.scale_operation_status(p_key text)
RETURNS jsonb LANGUAGE plpgsql STABLE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; changes jsonb; events jsonb; restarts jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT coalesce(citus_is_coordinator(),false)
    OR current_setting('pg_raft.node_id',true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id',true)
    OR (SELECT count(*) FROM pg_dist_local_group WHERE groupid=0)<>1 THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='operation status requires the coordinator superuser',
   HINT='Connect to the Citus coordinator management endpoint; the command may run on any management machine.';
 END IF;
 IF p_key IS NULL OR length(p_key) NOT BETWEEN 1 AND 256 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='operation status requires the original operation key (1 to 256 characters)';
 END IF;
 SELECT * INTO op FROM partdist.scale_operation WHERE operation_key=p_key;
 IF NOT FOUND THEN
  RETURN jsonb_build_object('version',1,'state','not_observed','operation_key',p_key,
   'scope','coordinator_management_journal','current_consensus_checked',false,
   'source_cleanup_authorized',false,'operation',NULL,'changes','[]'::jsonb,
   'recent_events','[]'::jsonb,'restart_observations','[]'::jsonb);
 END IF;
 SELECT coalesce(jsonb_agg(to_jsonb(c) ORDER BY c.group_id,c.change_action),'[]'::jsonb)
  INTO changes FROM partdist.scale_operation_change c WHERE c.operation_key=p_key;
 SELECT coalesce(jsonb_agg(to_jsonb(e) ORDER BY e.event_id DESC),'[]'::jsonb)
  INTO events FROM (SELECT * FROM partdist.scale_operation_event WHERE operation_key=p_key
                    ORDER BY event_id DESC LIMIT 20) e;
 SELECT coalesce(jsonb_agg(jsonb_build_object('group_id',r.group_id,'target_node',r.target_node,
  'state',r.state,'created_at',r.created_at,'updated_at',r.updated_at,
  'pre_postmaster_start_time',r.pre_observation->'postmaster_start_time',
  'post_postmaster_start_time',r.post_observation->'postmaster_start_time') ORDER BY r.group_id),'[]'::jsonb)
  INTO restarts FROM partdist.replica_restart_evidence r WHERE r.operation_key=p_key;
 RETURN jsonb_build_object('version',1,'state','recorded','operation_key',p_key,
  'scope','coordinator_management_journal','current_consensus_checked',false,
  'source_cleanup_authorized',false,'operation',to_jsonb(op),'changes',changes,
  'recent_events',events,'restart_observations',restarts);
END $fn$;
REVOKE ALL ON FUNCTION partdist.scale_operation_status(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.scale_operation_observe(
    p_key text, p_kind text, p_source integer, p_target integer,
    p_shards bigint[], p_stage text, p_outcome text, p_evidence jsonb DEFAULT '{}'::jsonb)
RETURNS jsonb LANGUAGE plpgsql STABLE AS $fn$
DECLARE
    v_row partdist.scale_operation%ROWTYPE;
    v_event_id bigint;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true)
       OR (SELECT count(*) FROM pg_catalog.pg_dist_local_group WHERE groupid = 0) <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '42501',
            MESSAGE = 'scale operation observations require the coordinator superuser';
    END IF;
    SELECT * INTO v_row FROM partdist.scale_operation WHERE operation_key = p_key;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    IF v_row.operation_kind IS DISTINCT FROM p_kind
       OR v_row.source_node IS DISTINCT FROM p_source
       OR v_row.target_node IS DISTINCT FROM p_target
       OR v_row.shard_ids IS DISTINCT FROM p_shards THEN
        RAISE EXCEPTION USING ERRCODE = '23505',
            MESSAGE = 'scale operation key already belongs to a different operation';
    END IF;
    SELECT max(event_id) INTO v_event_id FROM partdist.scale_operation_event
     WHERE operation_key = p_key AND attempted_stage = p_stage
       AND outcome = p_outcome AND evidence = p_evidence;
    IF v_event_id IS NULL THEN
        RETURN NULL;
    END IF;
    RETURN jsonb_build_object('operation_key', v_row.operation_key,
                              'confirmed_stage', v_row.confirmed_stage,
                              'attempted_stage', v_row.attempted_stage,
                              'outcome', v_row.outcome, 'attempts', v_row.attempts,
                              'observed_event_id', v_event_id);
END $fn$;
REVOKE ALL ON FUNCTION partdist.scale_operation_observe(text, text, integer, integer, bigint[], text, text, jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.scale_operation_note_remote(
    p_key text, p_kind text, p_source integer, p_target integer,
    p_shards bigint[], p_stage text, p_outcome text, p_evidence jsonb DEFAULT '{}'::jsonb)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_host text;
    v_port integer;
    v_raw text;
    v_write_error text;
    v_read_error text;
BEGIN
    IF NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'scale management journal requires the Citus coordinator';
    END IF;
    IF p_target IS NULL OR p_target NOT BETWEEN 1 AND 65534 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid target node for scale operation note';
    END IF;
    SELECT hostname, port INTO v_host, v_port FROM partdist.node_map
     WHERE node_id = current_setting('pg_raft.coordinator_node_id')::integer AND status = 'active';
    IF v_host IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'cannot find active coordinator address for scale management journal';
    END IF;
    -- This separate connection commits only a short coordinator-local
    -- management row. It never carries user data, ParWAL or a Citus mutation.
    BEGIN
        v_raw := partdist.addr_exec(v_host, v_port, format(
            'SELECT partdist.scale_operation_note(%L,%L,%s,%s,%L::bigint[],%L,%L,%L::jsonb)::text',
            p_key, p_kind, coalesce(p_source::text, 'NULL'), p_target,
            p_shards, p_stage, p_outcome, p_evidence::text));
        IF v_raw IS NOT NULL AND v_raw <> '' THEN
            RETURN v_raw::jsonb;
        END IF;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_write_error = MESSAGE_TEXT;
        v_raw := NULL;
    END;
    -- The first connection may have committed even when its reply vanished.
    -- An exact readback is safe; a second note could otherwise overwrite a
    -- later phase or make the caller mistake an unresolved write for failure.
    BEGIN
        v_raw := partdist.addr_exec(v_host, v_port, format(
            'SELECT partdist.scale_operation_observe(%L,%L,%s,%s,%L::bigint[],%L,%L,%L::jsonb)::text',
            p_key, p_kind, coalesce(p_source::text, 'NULL'), p_target,
            p_shards, p_stage, p_outcome, p_evidence::text));
        IF v_raw IS NOT NULL AND v_raw <> '' THEN
            RETURN v_raw::jsonb;
        END IF;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_read_error = MESSAGE_TEXT;
        v_raw := NULL;
    END;
    RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'scale management journal reply is unknown',
        DETAIL = format('write: %s; exact readback: %s',
                        coalesce(left(v_write_error, 500), 'no result'),
                        coalesce(left(v_read_error, 500), 'no matching committed event')),
        HINT = 'The write may have committed. Inspect the coordinator journal and live cluster state, then retry the same operation key and stage.';
END $fn$;
REVOKE ALL ON FUNCTION partdist.scale_operation_note_remote(text, text, integer, integer, bigint[], text, text, jsonb) FROM PUBLIC;
-- A separate coordinator connection makes this physical observation survive
-- rollback of the management caller. Both phases are keyed identically, so a
-- lost reply can be read back without repeating a physical operation.
CREATE OR REPLACE FUNCTION partdist.replica_restart_record(
    p_key text, p_group_id bigint, p_phase text)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_op partdist.scale_operation%ROWTYPE;
    v_row partdist.replica_restart_evidence%ROWTYPE;
    v_raw text;
    v_doc jsonb;
    v_before jsonb;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true)
       OR (SELECT count(*) FROM pg_catalog.pg_dist_local_group WHERE groupid = 0) <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '42501',
            MESSAGE = 'restart evidence requires the coordinator superuser';
    END IF;
    IF p_phase IS NULL OR p_phase NOT IN ('pre', 'post') OR p_group_id IS NULL OR p_group_id <= 0
       OR p_key IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid restart evidence identity or phase';
    END IF;
    IF current_setting('fsync') IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'restart evidence requires fsync=on';
    END IF;
    PERFORM pg_catalog.set_config('synchronous_commit', 'on', true);
    SELECT * INTO v_op FROM partdist.scale_operation
     WHERE operation_key = p_key FOR UPDATE;
    IF NOT FOUND OR v_op.operation_kind <> 'move_replica'
       OR p_group_id <> ALL(v_op.shard_ids)
       OR v_op.target_node IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'restart evidence does not match a recorded replica move';
    END IF;
    SELECT * INTO v_row FROM partdist.replica_restart_evidence
     WHERE operation_key = p_key AND group_id = p_group_id FOR UPDATE;
    IF FOUND THEN
        IF v_row.target_node <> v_op.target_node THEN
            RAISE EXCEPTION USING ERRCODE = '23505',
                MESSAGE = 'restart evidence target differs from the operation target';
        END IF;
        IF p_phase = 'pre' OR v_row.state = 'restarted_observed' THEN
            RETURN jsonb_build_object('operation_key', p_key, 'group_id', p_group_id,
                'target_node', v_row.target_node, 'state', v_row.state,
                'pre_boot', v_row.pre_observation->>'postmaster_start_time',
                'post_boot', v_row.post_observation->>'postmaster_start_time',
                'readback_only', true, 'cleanup_eligible', false);
        END IF;
    ELSIF p_phase = 'post' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'restart post-observation has no durable pre-observation',
            HINT = 'Record the target physical status before its controlled stop, then restart it.';
    END IF;
    IF p_phase = 'pre' AND v_op.confirmed_stage NOT IN
       ('baseline_replayed', 'restart_verified', 'learner_ready',
        'membership_committed', 'route_committed', 'source_cleaned', 'complete') THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'baseline replay has not been recorded before restart observation',
            HINT = 'Check the target physical state and record the baseline_replayed phase first; journal state alone is not proof.';
    END IF;
    v_raw := partdist.node_exec(v_op.target_node,
        format('SELECT partdist.replica_physical_status(%s)::text', p_group_id));
    IF v_raw IS NULL OR v_raw = '' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'target physical recovery status is unavailable';
    END IF;
    v_doc := v_raw::jsonb;
    IF v_doc->>'group_id' IS DISTINCT FROM p_group_id::text
       OR v_doc->>'node_id' IS DISTINCT FROM v_op.target_node::text
       OR v_doc->>'physical_ready' IS DISTINCT FROM 'true'
       OR v_doc->>'postmaster_start_time' IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'target physical recovery checks are incomplete',
            DETAIL = left(v_doc::text, 3000),
            HINT = 'Retain the source. Repair the target baseline, identity, fileset, ParWAL prefix or apply checkpoint before retrying.';
    END IF;
    IF p_phase = 'pre' THEN
        INSERT INTO partdist.replica_restart_evidence(
            operation_key, group_id, target_node, pre_observation, state)
        VALUES (p_key, p_group_id, v_op.target_node, v_doc, 'pre_recorded');
        RETURN jsonb_build_object('operation_key', p_key, 'group_id', p_group_id,
            'target_node', v_op.target_node, 'state', 'pre_recorded',
            'pre_boot', v_doc->>'postmaster_start_time',
            'readback_only', false, 'cleanup_eligible', false);
    END IF;
    v_before := v_row.pre_observation;
    IF (v_doc->>'postmaster_start_time')::timestamptz <=
       (v_before->>'postmaster_start_time')::timestamptz
       OR v_doc->>'cluster_uuid' IS DISTINCT FROM v_before->>'cluster_uuid'
       OR v_doc->>'node_id' IS DISTINCT FROM v_before->>'node_id'
       OR v_doc->>'local_oid' IS DISTINCT FROM v_before->>'local_oid'
       OR v_doc->>'registered_relfilenode' IS DISTINCT FROM v_before->>'registered_relfilenode'
       OR v_doc->'baseline'->>'base_plsn' IS DISTINCT FROM v_before->'baseline'->>'base_plsn'
       OR v_doc->'baseline'->>'end_plsn' IS DISTINCT FROM v_before->'baseline'->>'end_plsn'
       OR v_doc->'fileset'->>'live_relations' IS DISTINCT FROM v_before->'fileset'->>'live_relations'
       OR v_doc->'local_incarnation'->>'system_identifier' IS DISTINCT FROM
          v_before->'local_incarnation'->>'system_identifier'
       OR v_doc->'local_incarnation'->>'group_generation' IS DISTINCT FROM
          v_before->'local_incarnation'->>'group_generation'
       OR v_doc->'local_incarnation'->>'local_incarnation' IS DISTINCT FROM
          v_before->'local_incarnation'->>'local_incarnation'
       OR v_doc->'local_incarnation'->>'request_id' IS DISTINCT FROM
          v_before->'local_incarnation'->>'request_id'
       OR (v_doc->'baseline'->>'checkpoint_durable')::bigint <
          (v_before->'baseline'->>'checkpoint_durable')::bigint
       OR (v_doc->'parwal_prefix'->>'verified_through_plsn')::bigint <
          (v_before->'parwal_prefix'->>'verified_through_plsn')::bigint THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'target restart did not preserve the same recoverable replica',
            DETAIL = format('pre boot=%s; current boot=%s; compare identity, baseline and durable cursors',
                            v_before->>'postmaster_start_time', v_doc->>'postmaster_start_time'),
            HINT = 'Retain the source. Inspect both observations and reprovision with a new operation key if the target identity changed.';
    END IF;
    UPDATE partdist.replica_restart_evidence
       SET post_observation = v_doc, state = 'restarted_observed',
           updated_at = clock_timestamp()
     WHERE operation_key = p_key AND group_id = p_group_id;
    RETURN jsonb_build_object('operation_key', p_key, 'group_id', p_group_id,
        'target_node', v_op.target_node, 'state', 'restarted_observed',
        'pre_boot', v_before->>'postmaster_start_time',
        'post_boot', v_doc->>'postmaster_start_time',
        'readback_only', false, 'cleanup_eligible', false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_restart_record(text, bigint, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_restart_observe(
    p_key text, p_group_id bigint, p_phase text)
RETURNS jsonb LANGUAGE plpgsql STABLE AS $fn$
DECLARE
    v_row partdist.replica_restart_evidence%ROWTYPE;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true) THEN
        RAISE EXCEPTION USING ERRCODE = '42501',
            MESSAGE = 'restart evidence readback requires the coordinator superuser';
    END IF;
    SELECT * INTO v_row FROM partdist.replica_restart_evidence
     WHERE operation_key = p_key AND group_id = p_group_id;
    IF NOT FOUND OR p_phase IS NULL OR p_phase NOT IN ('pre', 'post')
       OR (p_phase = 'post' AND v_row.post_observation IS NULL) THEN
        RETURN NULL;
    END IF;
    RETURN jsonb_build_object('operation_key', p_key, 'group_id', p_group_id,
        'target_node', v_row.target_node, 'state', v_row.state,
        'pre_boot', v_row.pre_observation->>'postmaster_start_time',
        'post_boot', v_row.post_observation->>'postmaster_start_time',
        'readback_only', true, 'cleanup_eligible', false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_restart_observe(text, bigint, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_restart_record_remote(
    p_key text, p_group_id bigint, p_phase text)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_host text;
    v_port integer;
    v_raw text;
    v_write_error text;
    v_read_error text;
BEGIN
    IF NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR p_group_id IS NULL OR p_group_id <= 0
       OR p_phase IS NULL OR p_phase NOT IN ('pre', 'post') THEN
        RAISE EXCEPTION USING ERRCODE = '22023',
            MESSAGE = 'restart evidence requires coordinator and valid group/phase';
    END IF;
    SELECT hostname, port INTO v_host, v_port FROM partdist.node_map
     WHERE node_id = current_setting('pg_raft.coordinator_node_id')::integer AND status = 'active';
    IF v_host IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'cannot find coordinator for restart evidence';
    END IF;
    BEGIN
        v_raw := partdist.addr_exec(v_host, v_port, format(
            'SELECT partdist.replica_restart_record(%L,%s,%L)::text',
            p_key, p_group_id, p_phase));
        IF v_raw IS NOT NULL AND v_raw <> '' THEN
            RETURN v_raw::jsonb;
        END IF;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_write_error = MESSAGE_TEXT;
    END;
    BEGIN
        v_raw := partdist.addr_exec(v_host, v_port, format(
            'SELECT partdist.replica_restart_observe(%L,%s,%L)::text',
            p_key, p_group_id, p_phase));
        IF v_raw IS NOT NULL AND v_raw <> '' THEN
            RETURN v_raw::jsonb;
        END IF;
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_read_error = MESSAGE_TEXT;
    END;
    RAISE EXCEPTION USING ERRCODE = '55000',
        MESSAGE = 'restart evidence result is unknown',
        DETAIL = format('record: %s; exact readback: %s',
                        coalesce(left(v_write_error, 500), 'no result'),
                        coalesce(left(v_read_error, 500), 'no matching committed observation')),
        HINT = 'Preserve the source and target. Retry with the same operation key, group and phase after checking the coordinator evidence row.';
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_restart_record_remote(text, bigint, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.scale_operation_change_id(
    p_key text, p_group bigint, p_action text)
RETURNS uuid LANGUAGE plpgsql AS $fn$
DECLARE
    v_op partdist.scale_operation%ROWTYPE;
    v_id uuid;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true) THEN
        RAISE EXCEPTION USING ERRCODE = '42501',
            MESSAGE = 'scale change IDs require the coordinator superuser';
    END IF;
    SELECT * INTO v_op FROM partdist.scale_operation WHERE operation_key = p_key;
    IF v_op.operation_key IS NULL OR p_group IS NULL OR p_group < 0
       OR p_action NOT IN ('learner_add', 'learner_promote', 'member_remove')
       OR (v_op.operation_kind = 'move_replica' AND p_group <> ALL(v_op.shard_ids))
       OR (v_op.operation_kind <> 'move_replica' AND p_group <> 0) THEN
        RAISE EXCEPTION USING ERRCODE = '22023',
            MESSAGE = 'change ID does not match an existing scale operation and group';
    END IF;
    IF current_setting('fsync') IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'scale change ID journal requires fsync=on';
    END IF;
    PERFORM pg_catalog.set_config('synchronous_commit', 'on', true);
    INSERT INTO partdist.scale_operation_change(operation_key, group_id, change_action)
    VALUES (p_key, p_group, p_action) ON CONFLICT DO NOTHING;
    SELECT change_id INTO v_id FROM partdist.scale_operation_change
     WHERE operation_key = p_key AND group_id = p_group AND change_action = p_action;
    RETURN v_id;
END $fn$;
REVOKE ALL ON FUNCTION partdist.scale_operation_change_id(text, bigint, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.scale_operation_change_id_remote(
    p_key text, p_group bigint, p_action text)
RETURNS uuid LANGUAGE plpgsql AS $fn$
DECLARE
    v_host text;
    v_port integer;
    v_raw text;
BEGIN
    IF NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'scale change IDs require the Citus coordinator';
    END IF;
    IF p_group IS NULL OR p_group < 0 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid group for scale change ID';
    END IF;
    SELECT hostname, port INTO v_host, v_port FROM partdist.node_map
     WHERE node_id = current_setting('pg_raft.coordinator_node_id')::integer AND status = 'active';
    IF v_host IS NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'cannot find coordinator for scale change ID';
    END IF;
    v_raw := partdist.addr_exec(v_host, v_port, format(
        'SELECT partdist.scale_operation_change_id(%L,%s,%L)::text', p_key, p_group, p_action));
    IF v_raw IS NULL OR v_raw = '' THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'scale change ID reply is unknown',
            HINT = 'Retry with the same operation key and group; the coordinator will return the same UUID.';
    END IF;
    RETURN v_raw::uuid;
END $fn$;
REVOKE ALL ON FUNCTION partdist.scale_operation_change_id_remote(text, bigint, text) FROM PUBLIC;

-- A control proposal has an independently committed coordinator-local intent
-- before it is sent.  The intent is deliberately not a Raft commit proof: if
-- the reply is lost before its index is recorded, a retry must stop for
-- operator reconciliation rather than append the same mutation again.
CREATE TABLE IF NOT EXISTS partdist.control_proposal_intent (
    operation_key text PRIMARY KEY CHECK (length(operation_key) BETWEEN 1 AND 256),
    operation_type text NOT NULL CHECK (operation_type IN ('OP_NODE_STATUS', 'OP_PARTITION_SECONDARIES', 'OP_PARTITION_DROP')),
    payload jsonb NOT NULL CHECK (jsonb_typeof(payload) = 'object'),
    journal_index bigint CHECK (journal_index > 0),
    applied boolean NOT NULL DEFAULT false,
    evidence jsonb NOT NULL DEFAULT '{}'::jsonb CHECK (jsonb_typeof(evidence) = 'object'),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (NOT applied OR journal_index IS NOT NULL)
);
-- A previous installation of this script may have created the narrower
-- two-operation check. Widen only its type constraint; retain all intents.
ALTER TABLE partdist.control_proposal_intent
    DROP CONSTRAINT IF EXISTS control_proposal_intent_operation_type_check;
ALTER TABLE partdist.control_proposal_intent
    ADD CONSTRAINT control_proposal_intent_operation_type_check
    CHECK (operation_type IN ('OP_NODE_STATUS', 'OP_PARTITION_SECONDARIES', 'OP_PARTITION_DROP'));
REVOKE ALL ON partdist.control_proposal_intent FROM PUBLIC;
COMMENT ON TABLE partdist.control_proposal_intent IS
    'Coordinator-local control proposal intent and observed index. Unknown replies remain pending; rows never replace fresh Raft apply and exact projection checks.';

CREATE OR REPLACE FUNCTION partdist.control_proposal_reserve(
    p_key text, p_type text, p_payload jsonb)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_fresh boolean := false;
    v_row partdist.control_proposal_intent%ROWTYPE;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true) THEN
        RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'control proposal journal requires the coordinator superuser';
    END IF;
    IF p_key IS NULL OR length(p_key) NOT BETWEEN 1 AND 256
       OR p_type NOT IN ('OP_NODE_STATUS', 'OP_PARTITION_SECONDARIES', 'OP_PARTITION_DROP')
       OR p_payload IS NULL OR jsonb_typeof(p_payload) <> 'object'
       OR octet_length(p_payload::text) > 767 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid control proposal identity or payload';
    END IF;
    IF p_type = 'OP_PARTITION_DROP' THEN
        IF jsonb_typeof(p_payload->'partition_ids') IS DISTINCT FROM 'array' THEN
            RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid partition-drop control payload';
        END IF;
        IF jsonb_array_length(p_payload->'partition_ids') NOT BETWEEN 1 AND 32
           OR EXISTS (SELECT 1 FROM jsonb_array_elements_text(p_payload->'partition_ids') AS x(id)
                       WHERE id !~ '^[1-9][0-9]*$') THEN
            RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid partition-drop control payload';
        END IF;
    ELSIF NOT coalesce((CASE p_type WHEN 'OP_NODE_STATUS' THEN p_payload->>'node_id'
                                   ELSE p_payload->>'partition_id' END) ~ '^[1-9][0-9]*$', false) THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid control proposal target identity';
    END IF;
    IF current_setting('fsync') IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'control proposal intent requires fsync=on';
    END IF;
    PERFORM pg_catalog.set_config('synchronous_commit', 'on', true);
    PERFORM pg_catalog.pg_advisory_xact_lock(1936748897,
        pg_catalog.hashtext(p_type || ':' ||
          CASE p_type WHEN 'OP_NODE_STATUS' THEN coalesce(p_payload->>'node_id', '')
                      WHEN 'OP_PARTITION_SECONDARIES' THEN coalesce(p_payload->>'partition_id', '')
                      ELSE 'all' END));
    IF EXISTS (
        SELECT 1 FROM partdist.control_proposal_intent old
         WHERE old.operation_key <> p_key AND NOT old.applied
           AND old.operation_type = p_type
           AND (CASE p_type
                WHEN 'OP_NODE_STATUS' THEN old.payload->>'node_id' = p_payload->>'node_id'
                WHEN 'OP_PARTITION_SECONDARIES' THEN old.payload->>'partition_id' = p_payload->>'partition_id'
                ELSE true END)) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'an earlier control proposal for this node or shard is still pending',
            HINT = 'Inspect the earlier control_proposal_intent row and its durable Raft outcome before proposing a different payload.';
    END IF;
    INSERT INTO partdist.control_proposal_intent(operation_key, operation_type, payload)
    VALUES (p_key, p_type, p_payload) ON CONFLICT DO NOTHING;
    v_fresh := FOUND;
    SELECT * INTO v_row FROM partdist.control_proposal_intent WHERE operation_key = p_key;
    IF v_row.operation_type IS DISTINCT FROM p_type OR v_row.payload IS DISTINCT FROM p_payload THEN
        RAISE EXCEPTION USING ERRCODE = '23505', MESSAGE = 'control proposal key belongs to a different payload';
    END IF;
    RETURN jsonb_build_object('fresh', v_fresh, 'journal_index', v_row.journal_index,
                              'applied', v_row.applied);
END $fn$;
REVOKE ALL ON FUNCTION partdist.control_proposal_reserve(text, text, jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.control_proposal_observe(
    p_key text, p_type text, p_payload jsonb, p_index bigint,
    p_applied boolean, p_evidence jsonb DEFAULT '{}'::jsonb)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_row partdist.control_proposal_intent%ROWTYPE;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true) THEN
        RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'control proposal journal requires the coordinator superuser';
    END IF;
    IF p_index IS NULL OR p_index <= 0 OR p_applied IS NULL
       OR p_evidence IS NULL OR jsonb_typeof(p_evidence) <> 'object'
       OR octet_length(p_evidence::text) > 4096 THEN
        RAISE EXCEPTION USING ERRCODE = '22023', MESSAGE = 'invalid control proposal observation';
    END IF;
    IF current_setting('fsync') IS DISTINCT FROM 'on' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'control proposal observation requires fsync=on';
    END IF;
    PERFORM pg_catalog.set_config('synchronous_commit', 'on', true);
    SELECT * INTO v_row FROM partdist.control_proposal_intent
     WHERE operation_key = p_key FOR UPDATE;
    IF NOT FOUND OR v_row.operation_type IS DISTINCT FROM p_type
       OR v_row.payload IS DISTINCT FROM p_payload
       OR (v_row.journal_index IS NOT NULL AND v_row.journal_index <> p_index) THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'control proposal observation does not match its reserved intent';
    END IF;
    UPDATE partdist.control_proposal_intent
       SET journal_index = p_index, applied = applied OR p_applied,
           evidence = CASE WHEN p_applied THEN p_evidence ELSE evidence END,
           updated_at = clock_timestamp()
     WHERE operation_key = p_key RETURNING * INTO v_row;
    RETURN jsonb_build_object('journal_index', v_row.journal_index, 'applied', v_row.applied);
END $fn$;
REVOKE ALL ON FUNCTION partdist.control_proposal_observe(text, text, jsonb, bigint, boolean, jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.control_proposal_reserve_remote(
    p_key text, p_type text, p_payload jsonb)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_host text;
    v_port integer;
    v_raw text;
BEGIN
    SELECT hostname, port INTO v_host, v_port FROM partdist.node_map
     WHERE node_id = current_setting('pg_raft.coordinator_node_id')::integer AND status = 'active';
    IF v_host IS NULL OR NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'cannot find the coordinator for the control proposal journal';
    END IF;
    v_raw := partdist.addr_exec(v_host, v_port, format(
        'SELECT partdist.control_proposal_reserve(%L,%L,%L::jsonb)::text',
        p_key, p_type, p_payload::text));
    IF v_raw IS NULL OR v_raw = '' THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'control proposal intent reply is unknown',
            HINT = 'Inspect the coordinator control_proposal_intent row; do not send the proposal again until its status is resolved.';
    END IF;
    RETURN v_raw::jsonb;
END $fn$;
REVOKE ALL ON FUNCTION partdist.control_proposal_reserve_remote(text, text, jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.control_proposal_observe_remote(
    p_key text, p_type text, p_payload jsonb, p_index bigint,
    p_applied boolean, p_evidence jsonb DEFAULT '{}'::jsonb)
RETURNS jsonb LANGUAGE plpgsql AS $fn$
DECLARE
    v_host text;
    v_port integer;
    v_raw text;
BEGIN
    SELECT hostname, port INTO v_host, v_port FROM partdist.node_map
     WHERE node_id = current_setting('pg_raft.coordinator_node_id')::integer AND status = 'active';
    IF v_host IS NULL OR NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'cannot find the coordinator for the control proposal journal';
    END IF;
    v_raw := partdist.addr_exec(v_host, v_port, format(
        'SELECT partdist.control_proposal_observe(%L,%L,%L::jsonb,%s,%L::boolean,%L::jsonb)::text',
        p_key, p_type, p_payload::text, p_index, p_applied, p_evidence::text));
    IF v_raw IS NULL OR v_raw = '' THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'control proposal observation reply is unknown',
            HINT = 'Inspect the coordinator control_proposal_intent row and the live control projection before retrying.';
    END IF;
    RETURN v_raw::jsonb;
END $fn$;
REVOKE ALL ON FUNCTION partdist.control_proposal_observe_remote(text, text, jsonb, bigint, boolean, jsonb) FROM PUBLIC;

-- A display name is an attribute of the replicated address-book row, not a
-- Raft voter identity or a Citus nodename. OP_NODE_STATUS carries it through
-- the control log and snapshots. The old workerN rendering remains a fallback.
CREATE OR REPLACE FUNCTION shardpg.set_node_name(p_host text, p_port integer, p_name text)
RETURNS text LANGUAGE plpgsql AS $fn$
DECLARE
    v_id integer;
    v_leader integer;
    v_idx bigint := 0;
    v_read text;
    v_error text;
    v_missing text;
    v_key text;
    v_payload jsonb;
    v_ticket jsonb;
    v_previous partdist.control_proposal_intent%ROWTYPE;
    v_identity jsonb;
    v_request uuid;
    r record;
    i integer;
BEGIN
    PERFORM partdist.dtx_assert_standalone_add();
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname = current_user AND rolsuper)
       OR NOT coalesce(pg_catalog.citus_is_coordinator(), false)
       OR current_setting('pg_raft.node_id', true) IS DISTINCT FROM current_setting('pg_raft.coordinator_node_id', true) THEN
        RAISE EXCEPTION USING ERRCODE = '42501', MESSAGE = 'set_node_name requires the Citus coordinator superuser';
    END IF;
    IF p_name IS NULL OR p_name !~ '^[A-Za-z][A-Za-z0-9_.-]{0,62}$'
       OR p_host IS NULL OR p_host !~ '^[A-Za-z0-9_.-]+$'
       OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
        RAISE EXCEPTION USING ERRCODE = '22023',
            MESSAGE = 'invalid node display name or address',
            HINT = 'Use a 1..63 character ASCII name beginning with a letter, and the registered DNS/IPv4 address and port.';
    END IF;
    -- The Raft proposal commits independently of the caller transaction;
    -- serialize name choices until every active node has applied the result.
    -- Serialize with admission/removal as well as other name changes.
    PERFORM pg_catalog.pg_advisory_xact_lock(1936748897, 1);
    PERFORM pg_catalog.pg_advisory_xact_lock(1936748897, 2);
    SELECT node_id INTO v_id FROM partdist.node_map
     WHERE hostname = p_host AND port = p_port AND status = 'active';
    IF v_id IS NULL OR NOT EXISTS
       (SELECT 1 FROM pg_catalog.pg_dist_node
         WHERE nodename = p_host AND nodeport = p_port AND noderole = 'primary' AND isactive) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'node is not fully registered as an active worker',
            HINT = 'Complete and verify add_node before assigning its display name.';
    END IF;
    IF EXISTS (SELECT 1 FROM partdist.node_map WHERE display_name = p_name AND node_id <> v_id) THEN
        RAISE EXCEPTION USING ERRCODE = '23505', MESSAGE = 'display name is already used by another node';
    END IF;
    -- Cancellation releases the caller's lock but not its durable intent.
    -- Another node must not claim a not-yet-applied name: both log commands
    -- could commit and then permanently conflict with node_map's unique key.
    IF EXISTS (SELECT 1 FROM partdist.control_proposal_intent
                WHERE operation_type = 'OP_NODE_STATUS' AND NOT applied
                  AND payload->>'display_name' = p_name
                  AND payload->>'node_id' <> v_id::text) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'display name is reserved by another node pending request',
            HINT = 'Finish the original set_node_name request with its original endpoint and name; do not delete its intent or propose a conflicting name.';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_prepared_xacts) THEN
        NULL;
    ELSE
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'native prepared transactions are present on the coordinator';
    END IF;
    FOR i IN 1..30 LOOP
        SELECT leader_node_id INTO v_leader FROM partdist.pg_raft_group_status() WHERE group_id = 0;
        EXIT WHEN coalesce(v_leader, 0) > 0;
        PERFORM pg_catalog.pg_sleep(1);
    END LOOP;
    IF coalesce(v_leader, 0) <= 0 THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'no control-group leader for display-name proposal';
    END IF;
    v_identity := partdist.pg_raft_registered_node_identity(v_id);
    IF v_identity->>'state' IS DISTINCT FROM 'active' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'node display name requires the committed active node identity';
    END IF;
    -- Use the latest durable request, not a key derived solely from the name:
    -- A -> B -> A is three changes. The independent reservation survives the
    -- caller's cancellation/rollback, including loss of the reservation reply.
    SELECT * INTO v_previous FROM partdist.control_proposal_intent
     WHERE operation_type = 'OP_NODE_STATUS' AND payload->>'node_id' = v_id::text
       AND payload ? 'display_name'
     ORDER BY applied ASC, journal_index DESC NULLS FIRST, operation_key DESC LIMIT 1;
    IF FOUND AND v_previous.payload->>'display_name' = p_name
       AND v_previous.payload->>'hostname' = p_host
       AND v_previous.payload->>'port' = p_port::text
       AND (NOT (v_previous.payload ? 'incarnation') OR
            (v_previous.payload->>'incarnation' = v_identity->>'incarnation'
             AND v_previous.payload->>'cluster_uuid' = v_identity->>'cluster_uuid')) THEN
        v_key := v_previous.operation_key;
        v_payload := v_previous.payload;
    ELSE
        v_request := pg_catalog.gen_random_uuid();
        v_key := format('node-name:%s:%s', v_id, v_request);
        v_payload := jsonb_build_object('node_id', v_id, 'status', 'active',
                                        'hostname', p_host, 'port', p_port,
                                        'display_name', p_name, 'name_request', v_request,
                                        'cluster_uuid', v_identity->>'cluster_uuid',
                                        'incarnation', v_identity->>'incarnation');
    END IF;
    v_ticket := partdist.control_proposal_reserve_remote(v_key, 'OP_NODE_STATUS', v_payload);
    -- Always reconcile exact bytes against the independent RDL. Neither a
    -- visible name nor an intent index proves that this command committed.
    -- The proposer coalesces committed AND pending copies under its append
    -- transition lock, so an unknown response never creates a second command.
    BEGIN
        v_read := partdist.node_exec(v_leader, format(
            'SELECT partdist.pg_raft_group_propose(0, ''OP_NODE_STATUS'', %L)',
            v_payload::text));
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_error = MESSAGE_TEXT;
        v_read := NULL;
    END;
    IF coalesce(v_read ~ '^[1-9][0-9]*$', false) THEN
        v_idx := v_read::bigint;
        PERFORM partdist.control_proposal_observe_remote(v_key, 'OP_NODE_STATUS', v_payload,
                                                         v_idx, false);
    END IF;
    IF v_idx = 0 THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'node display-name proposal outcome is unknown',
            DETAIL = format('intent key=%s; %s', v_key, coalesce(v_error, 'no committed index was returned')),
            HINT = 'Restore control-group connectivity and retry the same endpoint and name. The original intent and exact RDL command are retained; do not delete or edit the intent.';
    END IF;
    FOR i IN 1..60 LOOP
        v_missing := NULL;
        FOR r IN SELECT node_id FROM partdist.node_map WHERE status = 'active' ORDER BY node_id LOOP
            v_read := partdist.node_exec(r.node_id, format(
                'SELECT (EXISTS(SELECT 1 FROM partdist.node_map WHERE node_id = %s AND hostname = %L AND port = %s AND display_name = %L) '
                'AND EXISTS(SELECT 1 FROM partdist.pg_raft_group_status() WHERE group_id = 0 AND last_applied >= %s))::text',
                v_id, p_host, p_port, p_name, v_idx), false);
            IF v_read IS DISTINCT FROM 'true' THEN
                v_missing := concat_ws(',', v_missing, r.node_id::text);
            END IF;
        END LOOP;
        EXIT WHEN v_missing IS NULL;
        PERFORM pg_catalog.pg_sleep(1);
    END LOOP;
    IF v_missing IS NOT NULL THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'display name has not converged on all active nodes',
            DETAIL = format('nodes still unverified: %s; proposal index: %s', v_missing, v_idx),
            HINT = 'The proposal may already be committed. Inspect each node and retry with the same name.';
    END IF;
    PERFORM partdist.control_proposal_observe_remote(v_key, 'OP_NODE_STATUS', v_payload,
        v_idx, true, jsonb_build_object('node_id', v_id, 'display_name', p_name,
                                        'control_index', v_idx));
    RETURN format('node %s (%s:%s) is named %s at control index %s', v_id, p_host, p_port, p_name, v_idx);
END $fn$;
REVOKE ALL ON FUNCTION shardpg.set_node_name(text, integer, text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION shardpg.add_node(p_host text,p_port integer)
RETURNS TABLE(step text,detail text,secs integer) LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE started timestamptz:=clock_timestamp(); deadline timestamptz; coord record; local_obs jsonb; target jsonb;
 ident jsonb; registered jsonb; intent jsonb; members jsonb; remote_members jsonb; peer jsonb; peer_obs jsonb;
 node integer; voter integer; catchup_leader integer; key text; idx bigint; learner uuid; promote uuid; metadata record;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='add_node must connect to the Citus coordinator as superuser',
   HINT='Run shardpgctl on a management machine with --coordinator-host/--coordinator-port. Logging into the coordinator machine is not required.';
 END IF;
 IF p_host IS NULL OR p_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$' OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='invalid target endpoint',HINT='Use a DNS/IPv4 host of 1..127 ASCII characters and port 1..65535. IPv6 peer syntax is not supported.';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,1);
 SELECT hostname,port INTO STRICT coord FROM partdist.node_map WHERE node_id=current_setting('pg_raft.coordinator_node_id')::integer AND status='active';
 local_obs:=partdist.node_admission_observation();
 PERFORM partdist.node_admission_check_observation(local_obs,local_obs,'coordinator');
 target:=partdist.addr_exec(p_host,p_port,'SELECT partdist.node_admission_observation()::text')::jsonb;
 IF (target->'identity'->>'node_id')::integer > 32767 OR
    current_setting('pg_raft.node_id')::integer > 32767 OR
    EXISTS (SELECT 1 FROM partdist.node_map WHERE node_id > 32767 AND status <> 'removed') THEN
  RAISE EXCEPTION USING ERRCODE='0A000',
   MESSAGE='node IDs above 32767 are not supported by the current VACU transaction and recovery protocol',
   HINT='Choose a new node ID in 1..32767. Preserve existing high-ID nodes and their data until a complete signed-GXID compatibility upgrade is available.';
 END IF;
 PERFORM partdist.node_admission_check_observation(local_obs,target,format('%s:%s',p_host,p_port));
 node:=(target->'identity'->>'node_id')::integer;
 ident:=jsonb_build_object('cluster_uuid',target->'identity'->>'cluster_uuid','node_id',node,
  'system_identifier',target->'identity'->>'system_identifier','incarnation',target->'identity'->>'incarnation');
 IF node NOT BETWEEN 1 AND 65534 OR node=current_setting('pg_raft.coordinator_node_id')::integer
    OR target->'identity'->>'incarnation'=local_obs->'identity'->>'incarnation'
    OR target->'identity'->>'system_identifier'=local_obs->'identity'->>'system_identifier' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='target node number or persistent identity conflicts with coordinator';
 END IF;
 IF EXISTS(SELECT 1 FROM partdist.node_map m WHERE (m.node_id=node AND (m.hostname<>p_host OR m.port<>p_port))
    OR (m.node_id<>node AND m.hostname=p_host AND m.port=p_port)) THEN
  RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='target address conflicts with the existing node map',HINT='Retain the existing identity and use its original endpoint; do not overwrite registration rows.';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity(node);
 IF registered IS NOT NULL AND (registered->>'state'='retired'
    OR (registered - ARRAY['state','hostname','port','last_index','last_term','ledger_commit_index']) IS DISTINCT FROM ident
    OR (coalesce(registered->>'hostname','')<>'' AND (registered->>'hostname'<>p_host OR (registered->>'port')::integer<>p_port))) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='target conflicts with committed identity/address history or requires controlled rejoin';
 END IF;
 IF target->'shards'<>'[]'::jsonb AND NOT EXISTS(SELECT 1 FROM pg_dist_node WHERE nodename=p_host AND nodeport=p_port AND isactive AND noderole='primary') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='unregistered target already has Citus shard metadata',HINT='Do not import an unrelated database. Inspect its cluster provenance and finish the original registration request.';
 END IF;
 members:=partdist.pg_raft_membership_status(0);
 FOR voter IN SELECT value::integer FROM jsonb_array_elements_text(members->'committed_voters') LOOP
  peer:=partdist.pg_raft_registered_node_identity(voter);
  IF peer->>'state' IS DISTINCT FROM 'active' OR coalesce(peer->>'hostname','')='' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('control voter %s lacks a verified active address',voter);
  END IF;
  peer_obs:=partdist.addr_exec(peer->>'hostname',(peer->>'port')::integer,'SELECT partdist.node_admission_observation()::text')::jsonb;
  PERFORM partdist.node_admission_check_observation(local_obs,peer_obs,format('control voter %s',voter));
  IF peer_obs->'identity'->>'node_id' IS DISTINCT FROM voter::text
     OR peer_obs->'identity'->>'incarnation' IS DISTINCT FROM peer->>'incarnation'
     OR peer_obs->'identity'->>'system_identifier' IS DISTINCT FROM peer->>'system_identifier' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('control voter %s endpoint identity mismatch',voter);
  END IF;
 END LOOP;
 key:=format('add:%s:%s:%s',ident->>'cluster_uuid',node,ident->>'incarnation');
 PERFORM partdist.scale_operation_note_remote(key,'add_node',NULL,node,'{}','intent','confirmed',jsonb_build_object('identity',ident,'host',p_host,'port',p_port));
 intent:=partdist.addr_exec(coord.hostname,coord.port,format('SELECT partdist.node_admission_reserve(%L,%L::jsonb,%L,%s)::text',key,ident::text,p_host,p_port))::jsonb;
 IF intent IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission reservation outcome unknown',HINT='Retry the identical endpoint; no request may be sent without its persisted UUID.'; END IF;
 IF registered IS NULL THEN
  idx:=partdist.node_admission_request(key,'stage',ident,p_host,p_port,(intent->>'stage_id')::uuid);
 END IF;
 IF registered IS NULL OR coalesce(registered->>'hostname','')='' THEN
  idx:=partdist.node_admission_request(key,'address',ident,p_host,p_port,(intent->>'address_id')::uuid);
 END IF;
 -- Allow the passive prefix to install the staged identity before activation.
 deadline:=clock_timestamp()+interval '120 seconds';
 LOOP
  target:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_node_identity_status()::text')::jsonb;
  -- RNI can be learned from the authenticated passive-prefix proof before
  -- this node has durably appended/applied the same control prefix. Identity
  -- discovery alone is not activation readiness. Observe real progress here;
  -- the C activation path still verifies the exact current boundary itself.
  members:=partdist.pg_raft_membership_status(0);
  remote_members:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_membership_status(0)::text')::jsonb;
  EXIT WHEN target->>'state' IN ('staging','active')
    AND remote_members->>'phase'='stable'
    AND remote_members->'config_index'=members->'config_index'
    AND remote_members->'config_term'=members->'config_term'
    AND remote_members->'committed_voters'=members->'committed_voters'
    AND remote_members->'learners'=members->'learners'
    AND (remote_members->>'last_applied')::bigint>=(members->>'journal_commit_index')::bigint
    AND (remote_members->>'journal_commit_index')::bigint>=(members->>'journal_commit_index')::bigint;
  -- Drive the exact retained control prefix through the real peer reader
  -- handshake and ordinary replication; shipped bytes never grant a vote.
  catchup_leader:=(members->>'leader_node')::integer;
  IF coalesce(catchup_leader,0)<=0 THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission catch-up has no control leader',
    HINT='Restore the control majority and retry the original node endpoint and request.';
  END IF;
  PERFORM partdist.node_exec(catchup_leader,format('SELECT partdist.pg_raft_control_catchup(%s)::text',node));
  IF clock_timestamp()>deadline THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission paused at passive control-prefix catch-up',
    DETAIL=format('operation=%s identity=%s target_commit=%s target_applied=%s required_commit=%s target_config=%s required_config=%s',
     key,target->>'state',remote_members->>'journal_commit_index',remote_members->>'last_applied',
     members->>'journal_commit_index',remote_members->>'config_index',members->>'config_index'),
    HINT='Preserve the original node and request IDs. Check target apply/storage and control replication logs, then repeat add-node with the same endpoint; identity discovery has not granted a vote.';
  END IF;
  PERFORM pg_sleep(1);
 END LOOP;
 IF registered IS NULL OR registered->>'state'<>'active' THEN
  idx:=partdist.node_admission_request(key,'activate',ident,p_host,p_port,(intent->>'activate_id')::uuid);
 END IF;
 PERFORM partdist.scale_operation_note_remote(key,'add_node',NULL,node,'{}','address_registered','confirmed',jsonb_build_object('identity',ident));
 learner:=partdist.scale_operation_change_id_remote(key,0,'learner_add');
 promote:=partdist.scale_operation_change_id_remote(key,0,'learner_promote');
 members:=partdist.pg_raft_membership_status(0);
 IF NOT(members->'committed_voters' @> to_jsonb(ARRAY[node])) THEN
  -- Exact retries use the original UUID even after a leader change or a
  -- durable uncommitted configuration. The C protocol resolves conflicts.
  idx:=partdist.node_admission_request(key,'learner',ident,p_host,p_port,learner);
  deadline:=clock_timestamp()+interval '120 seconds';
  LOOP
   members:=partdist.pg_raft_membership_status(0);
   remote_members:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_membership_status(0)::text')::jsonb;
   EXIT WHEN remote_members->'config_index'=members->'config_index'
      AND (remote_members->>'last_applied')::bigint>=(members->>'journal_commit_index')::bigint
      AND (remote_members->>'journal_commit_index')::bigint>=(members->>'journal_commit_index')::bigint;
   IF clock_timestamp()>deadline THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission paused at learner catch-up',DETAIL='operation='||key,HINT='Restore target storage/connectivity and repeat the same endpoint; learner receives no vote.'; END IF;
   PERFORM pg_sleep(1);
  END LOOP;
  PERFORM partdist.scale_operation_note_remote(key,'add_node',NULL,node,'{}','learner_ready','confirmed',jsonb_build_object('config_index',members->'config_index','request_id',learner));
  idx:=partdist.node_admission_request(key,'promote',ident,p_host,p_port,promote);
  idx:=partdist.node_admission_request(key,'finalize',ident,p_host,p_port,promote);
 END IF;
 -- FINAL may be committed on the leader before the target has applied it.
 -- Wait until the target has applied the coordinator's committed FINAL configuration;
 -- sync_node_metadata performs its own independent checks immediately after.
 deadline:=clock_timestamp()+interval '120 seconds';
 LOOP
  members:=partdist.pg_raft_membership_status(0);
  remote_members:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_membership_status(0)::text')::jsonb;
  target:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_node_identity_status()::text')::jsonb;
  IF target->>'cluster_uuid' IS DISTINCT FROM ident->>'cluster_uuid'
     OR target->>'incarnation' IS DISTINCT FROM ident->>'incarnation'
     OR target->>'system_identifier' IS DISTINCT FROM ident->>'system_identifier'
     OR target->>'node_id' IS DISTINCT FROM node::text THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission target identity changed during stable membership catch-up',
    DETAIL='operation='||key,
    HINT='Preserve the original node and request IDs. Check the target endpoint and durable node identity; do not create a replacement identity.';
  END IF;
  EXIT WHEN target->>'state'='active'
   AND members->>'phase'='stable' AND remote_members->>'phase'='stable'
   AND remote_members->'local_voter'='true'::jsonb
   AND members->'committed_voters' @> to_jsonb(ARRAY[node])
   AND remote_members->'config_index'=members->'config_index'
   AND remote_members->'config_term'=members->'config_term'
   AND remote_members->'committed_voters'=members->'committed_voters'
   AND remote_members->'learners'=members->'learners'
   AND (remote_members->>'last_applied')::bigint>=(members->>'config_index')::bigint
   AND (remote_members->>'journal_commit_index')::bigint>=(members->>'config_index')::bigint;
  IF clock_timestamp()>deadline THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission paused at stable membership catch-up',
    DETAIL=format('operation=%s target_commit=%s target_applied=%s target_config=%s required_config=%s',
     key,remote_members->>'journal_commit_index',remote_members->>'last_applied',
     remote_members->>'config_index',members->>'config_index'),
    HINT='Preserve the original node and request IDs. Check target apply and connectivity, then repeat add-node with the same endpoint.';
  END IF;
  PERFORM pg_sleep(1);
 END LOOP;
 -- Only the fixed pure metadata RPCs use Citus native commit.
 FOR metadata IN SELECT * FROM shardpg.sync_node_metadata(p_host,p_port) LOOP
  step:=metadata.step;detail:=metadata.detail::text;secs:=extract(epoch FROM clock_timestamp()-started)::integer;RETURN NEXT;
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(key,'add_node',NULL,node,'{}','complete','confirmed',jsonb_build_object('identity',ident,'metadata_verified',true));
 step:='complete';detail:=jsonb_build_object('operation_key',key,'node_id',node,'host',p_host,'port',p_port,'state','joined','shards_moved',false)::text;
 secs:=extract(epoch FROM clock_timestamp()-started)::integer;RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.add_node(text,integer) FROM PUBLIC;
COMMENT ON FUNCTION shardpg.add_node(text,integer) IS 'Standalone coordinator command: verified node identity/address, nonvoting learner catch-up, durable JOINT/FINAL, then fixed Citus metadata sync. Repeat the same endpoint after partial completion or an unknown reply. Does not migrate shards.';

CREATE OR REPLACE FUNCTION shardpg.remove_node_check(p_host text, p_port integer)
RETURNS TABLE(check_name text, ok boolean, detail text) LANGUAGE plpgsql AS $fn$
DECLARE
    v_id integer;
    v_coord integer;
    v_n bigint;
    v_res text;
    v_error text;
    r record;
BEGIN
    IF NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RETURN QUERY SELECT 'coordinator'::text, false, 'connect to the Citus coordinator'::text;
        RETURN;
    END IF;
    IF p_host IS NULL OR p_host !~ '^[A-Za-z0-9_.-]+$' OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
        RETURN QUERY SELECT 'target'::text, false, 'invalid host or port; DNS/IPv4 and port 1..65535 are required'::text;
        RETURN;
    END IF;
    SELECT node_id INTO v_id FROM partdist.node_map WHERE hostname=p_host AND port=p_port;
    IF v_id IS NULL THEN
        RETURN QUERY SELECT 'target'::text, false, format('target %s:%s is not registered in node_map', p_host, p_port);
        RETURN;
    END IF;
    v_coord := current_setting('pg_raft.coordinator_node_id')::integer;
    RETURN QUERY SELECT 'target'::text, v_id <> v_coord,
        CASE WHEN v_id = v_coord THEN 'the coordinator cannot be removed as a worker'
             ELSE format('target node id %s at %s:%s', v_id, p_host, p_port) END;
    SELECT count(*) INTO v_n FROM partdist.node_map WHERE hostname=p_host AND port=p_port;
    RETURN QUERY SELECT 'unique_endpoint'::text, v_n = 1,
        format('%s entries use endpoint %s:%s; management requires an unambiguous host and port pair', v_n, p_host, p_port);
    SELECT count(*) INTO v_n FROM pg_catalog.pg_dist_node WHERE nodename=p_host AND nodeport=p_port;
    RETURN QUERY SELECT 'citus_registration'::text, v_n = 1,
        format('%s matching Citus node registrations', v_n);
    SELECT count(*) INTO v_n FROM partdist.partition_map
     WHERE primary_node=v_id OR v_id=ANY(coalesce(secondary_nodes, ARRAY[]::integer[]));
    RETURN QUERY SELECT 'registered_shards'::text, v_n = 0,
        format('%s shard registrations still name this node; migrate them first', v_n);
    SELECT count(*) INTO v_n FROM pg_catalog.pg_dist_placement pl
     JOIN pg_catalog.pg_dist_node nd ON nd.groupid=pl.groupid
     WHERE nd.nodename=p_host AND nd.nodeport=p_port;
    RETURN QUERY SELECT 'citus_placements'::text, v_n = 0,
        format('%s Citus placements still name this node', v_n);
    SELECT count(*) INTO v_n FROM partdist.scale_operation
     WHERE (source_node = v_id OR target_node = v_id)
       AND confirmed_stage <> 'complete';
    RETURN QUERY SELECT 'unfinished_scale_operations'::text, v_n = 0,
        format('%s coordinator-local scale operation(s) involving this node are not marked complete; inspect live state and resume them first', v_n);
    -- A clean route does not prove the target is physically empty. Ask the
    -- node itself about group, shard identity and replay leftovers.
    v_res := partdist.node_exec(v_id,
        'SELECT (SELECT count(*) FROM partdist.raft_group WHERE group_id > 0)::text || ''|'' || '
        '(SELECT count(*) FROM partdist.shard_identity)::text || ''|'' || '
        '(SELECT count(*) FROM partdist.replay_status())::text || ''|'' || '
        '(SELECT count(*) FROM partdist.follower_partition_map)::text', false);
    IF v_res IS NULL OR v_res !~ '^[0-9]+[|][0-9]+[|][0-9]+[|][0-9]+$' THEN
        RETURN QUERY SELECT 'target_local_replicas'::text, false,
            'cannot inspect local data groups, shard identities, replay slots and follower mappings on target'::text;
    ELSE
        RETURN QUERY SELECT 'target_local_replicas'::text, v_res = '0|0|0|0',
            format('remaining data groups|shard identities|replay slots|follower mappings = %s', v_res);
    END IF;
    v_res := partdist.node_exec(v_id,
        'SELECT count(*) FROM pg_catalog.pg_dist_shard s '
        'WHERE pg_catalog.to_regclass(pg_catalog.shard_name(s.logicalrelid,s.shardid)) IS NOT NULL',
        false);
    RETURN QUERY SELECT 'target_physical_shard_tables'::text,
        coalesce(v_res ~ '^[0-9]+$', false) AND v_res = '0',
        CASE WHEN v_res ~ '^[0-9]+$'
             THEN format('%s local physical shard tables remain; a clean identity/map alone is insufficient to declare this node drained', v_res)
             ELSE 'cannot inspect target physical shard tables; do not shrink or delete local data' END;
    v_res := partdist.node_exec(v_id,
        'SELECT count(*) FROM pg_catalog.pg_ls_dir(''pg_parwal'', true, false) f '
        'WHERE f ~ ''^[0-9]+$''', false);
    RETURN QUERY SELECT 'target_parwal_directories'::text,
        coalesce(v_res ~ '^[0-9]+$', false) AND v_res = '0',
        CASE WHEN v_res ~ '^[0-9]+$'
             THEN format('%s numeric ParWAL shard directories remain; inspect recovery history before decommissioning the node', v_res)
             ELSE 'cannot inspect target ParWAL shard directories; preserve data and do not shrink' END;
    v_res := partdist.node_exec(v_id,
        'SELECT count(*) FROM pg_catalog.pg_ls_dir(''.'') f WHERE f ~ ''^pg_raft_hardstate[.][1-9][0-9]*$''',
        false);
    RETURN QUERY SELECT 'target_data_hardstate'::text,
        coalesce(v_res ~ '^[0-9]+$', false) AND v_res = '0',
        CASE WHEN v_res ~ '^[0-9]+$'
             THEN format('%s data-group hardstate files remain; nonzero history requires verified local retirement evidence and must not be manually purged', v_res)
             ELSE 'cannot inspect data-group hardstate files on target' END;

    -- Ask every registered node, not only the target, about persisted groups.
    -- A failed probe is a blocker, never interpreted as zero.
    FOR r IN SELECT node_id,hostname,port FROM partdist.node_map ORDER BY node_id LOOP
        v_res := NULL; v_error := NULL;
        BEGIN
            v_res := partdist.node_exec(r.node_id, format(
                'SELECT count(*) FROM partdist.raft_group WHERE group_id > 0 AND %s = ANY(members)', v_id));
        EXCEPTION WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS v_error = MESSAGE_TEXT;
        END;
        IF v_res IS NULL OR v_res !~ '^[0-9]+$' THEN
            RETURN QUERY SELECT format('node_%s_raft_groups',r.node_id), false,
                format('cannot inspect %s:%s: %s',r.hostname,r.port,coalesce(v_error,'no result'));
        ELSE
            RETURN QUERY SELECT format('node_%s_raft_groups',r.node_id), v_res::bigint=0,
                format('%s persisted data groups on %s:%s still include node %s',v_res,r.hostname,r.port,v_id);
        END IF;
        v_res := NULL; v_error := NULL;
        BEGIN
            v_res := partdist.node_exec(r.node_id,
                'SELECT (SELECT count(*) FROM pg_catalog.pg_prepared_xacts)::text || '','' || partdist.dtx_pending_count()::text');
        EXCEPTION WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS v_error = MESSAGE_TEXT;
        END;
        IF v_res IS NULL OR split_part(v_res, ',', 1) !~ '^[0-9]+$' OR split_part(v_res, ',', 2) !~ '^[0-9]+$' THEN
            RETURN QUERY SELECT format('node_%s_transactions',r.node_id), false,
                format('cannot inspect prepared and pending transactions on %s:%s: %s',r.hostname,r.port,coalesce(v_error,'invalid or empty result'));
        ELSE
            RETURN QUERY SELECT format('node_%s_transactions',r.node_id),
                split_part(v_res, ',', 1)::bigint = 0 AND split_part(v_res, ',', 2)::bigint = 0,
                format('%s prepared transactions, %s pending entries on %s:%s (cluster-wide drain required)',
                       split_part(v_res, ',', 1), split_part(v_res, ',', 2), r.hostname, r.port);
        END IF;
    END LOOP;
    RETURN QUERY SELECT 'control_group_removal_supported'::text, false,
        'control-group learner removal, joint transition, final commit and durable retry are not implemented and verified'::text;
END $fn$;

CREATE OR REPLACE FUNCTION shardpg.remove_node(p_host text, p_port integer)
RETURNS text LANGUAGE plpgsql AS $fn$
BEGIN
    RAISE EXCEPTION USING ERRCODE='0A000',
        MESSAGE='safe control-group node removal is not implemented',
        HINT='Run shardpg.remove_node_check(host, port) for blockers. Do not remove only the Citus or node_map entry.';
END $fn$;
COMMENT ON FUNCTION shardpg.remove_node(text, integer) IS
    'Fail-closed placeholder: the current control group has no safe online peer-removal protocol.';

-- Observe the exact colocated bucket and target without changing it. Existing
-- unrelated shards on the target are expected; an existing copy of the same
-- shard requires a matching operation history and fresh recovery checks.
CREATE OR REPLACE FUNCTION shardpg.move_replica_check(
    p_shard text, p_from_host text, p_from_port integer, p_to_host text, p_to_port integer)
RETURNS TABLE(check_name text, ok boolean, detail text) LANGUAGE plpgsql AS $fn$
DECLARE
    b record;
    v_from integer;
    v_to integer;
    v_coord integer := current_setting('pg_raft.coordinator_node_id')::integer;
    v_op_key text;
    v_raw text;
    v_count bigint;
    v_leader integer;
    v_members integer[];
    v_registered integer[];
    v_capable boolean;
    v_journal partdist.scale_operation%ROWTYPE;
    v_target_identity text;
    v_baseline jsonb;
    sid bigint;
    r record;
BEGIN
    IF NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RETURN QUERY SELECT 'coordinator'::text, false,
            'connect to the Citus coordinator; the management client may run on any host'::text;
        RETURN;
    END IF;
    IF p_shard IS NULL OR p_shard = '' OR p_from_host IS NULL OR p_to_host IS NULL
       OR p_from_host !~ '^[A-Za-z0-9_.-]+$' OR p_to_host !~ '^[A-Za-z0-9_.-]+$'
       OR p_from_port IS NULL OR p_to_port IS NULL
       OR p_from_port NOT BETWEEN 1 AND 65535 OR p_to_port NOT BETWEEN 1 AND 65535
       OR (p_from_host, p_from_port) = (p_to_host, p_to_port) THEN
        RETURN QUERY SELECT 'arguments'::text, false,
            'invalid shard name or source/target host and port pair'::text;
        RETURN;
    END IF;
    SELECT * INTO b FROM partdist.colocated_bucket(p_shard);
    IF b.sids IS NULL OR cardinality(b.sids) = 0 THEN
        RETURN QUERY SELECT 'bucket'::text, false, format('shard %s does not name a colocated bucket', p_shard);
        RETURN;
    END IF;
    SELECT count(*), min(node_id) INTO v_count, v_from FROM partdist.node_map
     WHERE hostname = p_from_host AND port = p_from_port AND status = 'active';
    IF v_count <> 1 THEN
        RETURN QUERY SELECT 'source_endpoint'::text, false,
            format('source %s:%s has %s active node_map registration(s); require exactly one',
                   p_from_host, p_from_port, v_count);
        RETURN;
    END IF;
    SELECT count(*), min(node_id) INTO v_count, v_to FROM partdist.node_map
     WHERE hostname = p_to_host AND port = p_to_port AND status = 'active';
    IF v_count <> 1 THEN
        RETURN QUERY SELECT 'target_endpoint'::text, false,
            format('target %s:%s has %s active node_map registration(s); require exactly one',
                   p_to_host, p_to_port, v_count);
        RETURN;
    END IF;
    IF v_from = v_to OR v_from = v_coord OR v_to = v_coord THEN
        RETURN QUERY SELECT 'workers'::text, false,
            'source and target endpoints must identify distinct active workers, not the coordinator'::text;
        RETURN;
    END IF;
    RETURN QUERY SELECT 'workers'::text, true,
        format('source node %s; target node %s; %s colocated shards', v_from, v_to, cardinality(b.sids));
    SELECT count(*) INTO v_count FROM pg_catalog.pg_dist_node
     WHERE nodename = p_to_host AND nodeport = p_to_port
       AND noderole = 'primary' AND isactive;
    RETURN QUERY SELECT 'target_citus'::text, v_count = 1,
        format('%s active Citus primary registration(s) for target %s:%s',
               v_count, p_to_host, p_to_port);
    v_op_key := format('move:%s:%s:%s:%s', b.colocationid, b.minv, v_from, v_to);
    SELECT * INTO v_journal FROM partdist.scale_operation WHERE operation_key = v_op_key;
    RETURN QUERY SELECT 'operation_journal'::text, true,
        CASE WHEN v_journal.operation_key IS NULL
             THEN format('no prior operation record; key %s', v_op_key)
             ELSE format('key %s; confirmed=%s attempted=%s outcome=%s; journal is not a cleanup proof',
                         v_op_key, v_journal.confirmed_stage, v_journal.attempted_stage, v_journal.outcome) END;
    v_raw := partdist.node_exec(v_to, format(
        'SELECT count(*) FROM partdist.shard_identity WHERE global_shard_id <> ALL (%L::bigint[])',
        b.sids), false);
    RETURN QUERY SELECT 'target_other_shards'::text, coalesce(v_raw ~ '^[0-9]+$', false),
        CASE WHEN v_raw ~ '^[0-9]+$'
             THEN format('target has %s other registered shard identities; verify their physical tables and business data before and after migration', v_raw)
             ELSE 'cannot inspect preexisting target shards; check connectivity and shard_identity' END;
    v_raw := partdist.node_exec(v_to, format(
        'SELECT count(*)::text || ''|'' || '
        '(SELECT count(*) FROM unnest(%L::bigint[]) AS x(sid) '
        ' WHERE NOT EXISTS(SELECT 1 FROM partdist.raft_group g WHERE g.group_id=x.sid))::text || ''|'' || '
        'current_setting(''pg_raft.max_groups'',true) '
        'FROM partdist.raft_group WHERE group_id > 0', b.sids), false);
    RETURN QUERY SELECT 'target_group_capacity'::text,
        CASE WHEN coalesce(v_raw,'') ~ '^[0-9]+[|][0-9]+[|][0-9]+$'
             THEN split_part(v_raw, '|', 1)::integer + split_part(v_raw, '|', 2)::integer + 1
                    <= split_part(v_raw, '|', 3)::integer
             ELSE false END,
        CASE WHEN v_raw IS NULL THEN 'cannot inspect target Raft group capacity'
             ELSE format('target data groups|missing bucket groups|max_groups = %s; includes one control group', v_raw) END;
    FOREACH sid IN ARRAY b.sids LOOP
        BEGIN
            PERFORM partdist.replica_move_activation_preflight(sid, v_to);
            RETURN QUERY SELECT format('shard_%s_activation_compat', sid), true,
                'original table authorization and target control application match; physical recovery remains separately required'::text;
        EXCEPTION WHEN OTHERS THEN
            RETURN QUERY SELECT format('shard_%s_activation_compat', sid), false,
                format('activation preflight failed (%s): %s; preserve replicas and reconcile the reported authorization, target extension or control recovery', SQLSTATE, SQLERRM);
        END;
        SELECT ARRAY[primary_node] || secondary_nodes INTO v_registered
          FROM partdist.partition_map WHERE partition_id = sid::oid;
        RETURN QUERY SELECT format('shard_%s_route', sid),
            v_registered IS NOT NULL AND
                (v_to = ANY(v_registered) OR v_from = ANY(v_registered)),
            format('control placement=%s; source=%s target=%s', coalesce(v_registered::text,'<missing>'),
                   v_from, v_to);
        v_leader := partdist.group_leader_now(sid, ARRAY[v_to]);
        v_raw := CASE WHEN v_leader IS NULL THEN NULL ELSE
            partdist.node_exec(v_leader, format(
                'SELECT members::text FROM partdist.raft_group WHERE group_id = %s AND cardinality(members) > 0',
                sid), false) END;
        BEGIN
            v_members := v_raw::integer[];
        EXCEPTION WHEN OTHERS THEN
            v_members := NULL;
        END;
        RETURN QUERY SELECT format('shard_%s_raft', sid), v_members IS NOT NULL,
            CASE WHEN v_members IS NULL THEN 'cannot inspect current leader persisted member set; do not infer it from partition_map'
                 ELSE format('leader %s persisted members=%s; confirmation and learner state need separate proof',
                             v_leader, v_members) END;
        v_raw := CASE WHEN v_leader IS NULL THEN NULL ELSE
            partdist.node_exec(v_leader, format(
                'SELECT pg_catalog.pg_total_relation_size(local_oid)::text || ''|'' || '
                'current_setting(''pg_partdist.fileset_exclusive_baseline_max_blocks'', true) || ''|'' || '
                'current_setting(''block_size'') '
                'FROM partdist.shard_identity WHERE global_shard_id = %s', sid), false) END;
        RETURN QUERY SELECT format('shard_%s_baseline_lock_budget', sid),
            CASE WHEN coalesce(v_raw, '') ~ '^[0-9]+[|][0-9]+[|][0-9]+$'
                 THEN split_part(v_raw, '|', 1)::bigint <=
                      split_part(v_raw, '|', 2)::bigint * split_part(v_raw, '|', 3)::bigint
                 ELSE false END,
            CASE WHEN coalesce(v_raw, '') ~ '^[0-9]+[|][0-9]+[|][0-9]+$'
                 THEN format('leader %s bytes|exclusive baseline max blocks|block size = %s; baseline waits up to 30 seconds for AccessExclusiveLock, then blocks all shard reads/writes until its independent statement ends (no hold-duration bound)',
                             v_leader, v_raw)
                 ELSE 'cannot inspect source physical size and exclusive baseline limit; preserve source and do not start migration' END;
        v_raw := partdist.node_exec(v_to, format(
            'SELECT (SELECT count(*) FROM partdist.shard_identity WHERE global_shard_id = %1$s)::text '
            '|| ''|'' || (SELECT count(*) FROM pg_catalog.pg_dist_shard s '
            'WHERE s.shardid = %1$s AND pg_catalog.to_regclass(pg_catalog.shard_name(s.logicalrelid,s.shardid)) IS NOT NULL)::text',
            sid), false);
        v_target_identity := v_raw;
        RETURN QUERY SELECT format('shard_%s_target_identity', sid),
            v_raw = '0|0',
            CASE WHEN v_raw = '0|0' THEN 'target has no same-shard identity or physical table; other shards are untouched'
                 WHEN v_raw = '1|1' AND v_journal.operation_key IS NOT NULL
                     THEN 'same-shard target exists after a recorded attempt; journal is not proof. Verify baseline, ParWAL and Raft through the recovery stage before resume'
                 WHEN v_raw = '1|1' THEN 'same-shard target already exists without operation history; refuse automatic overwrite'
                 ELSE format('cannot verify target same-shard identity and physical table agree (identity|table=%s)', coalesce(v_raw,'<unknown>')) END;
        v_baseline := NULL;
        IF v_target_identity = '1|1' THEN
            v_raw := partdist.node_exec(v_to, format(
                'SELECT partdist.shard_baseline_status(local_oid)::text '
                'FROM partdist.shard_identity WHERE global_shard_id = %s', sid), false);
            BEGIN
                v_baseline := v_raw::jsonb;
            EXCEPTION WHEN OTHERS THEN
                v_baseline := NULL;
            END;
        END IF;
        RETURN QUERY SELECT format('shard_%s_target_baseline', sid),
            CASE WHEN v_target_identity = '0|0' THEN true
                 ELSE coalesce(v_baseline->>'baseline_durable' = 'true', false) END,
            CASE WHEN v_target_identity = '0|0'
                    THEN 'no target copy yet; require a new durable baseline after learner provisioning'
                 WHEN v_baseline IS NULL
                    THEN 'cannot read target durable baseline marker or apply checkpoint; retain source copy'
                 ELSE format('target baseline state=%s base=%s end=%s checkpoint=%s; restart and compare this operation''s baseline ID before cleanup',
                             v_baseline->>'state', v_baseline->>'base_plsn',
                             v_baseline->>'end_plsn', v_baseline->>'checkpoint_durable') END;
        v_raw := partdist.node_exec(v_from, format(
            'SELECT (SELECT count(*) FROM partdist.shard_identity WHERE global_shard_id = %1$s)::text '
            '|| ''|'' || (SELECT count(*) FROM pg_catalog.pg_dist_shard s '
            'WHERE s.shardid = %1$s AND pg_catalog.to_regclass(pg_catalog.shard_name(s.logicalrelid,s.shardid)) IS NOT NULL)::text',
            sid), false);
        RETURN QUERY SELECT format('shard_%s_source_identity', sid),
            v_raw = '1|1',
            CASE WHEN v_raw = '1|1' THEN 'source still has a physical shard and identity; retain it until target is restart-verified'
                 WHEN v_raw = '0|0' THEN 'source has no shard; the local journal cannot certify cleanup. Verify committed membership, current route, target restart recovery and a persistent retirement record before treating this as completed'
                 ELSE format('source shard identity and physical table disagree (identity|table=%s)', coalesce(v_raw,'<unknown>')) END;
        BEGIN
            v_capable := to_regprocedure('partdist.pg_raft_group_membership_change_supported(bigint)') IS NOT NULL
                         AND partdist.pg_raft_group_membership_change_supported(sid);
        EXCEPTION WHEN OTHERS THEN
            v_capable := false;
        END;
        RETURN QUERY SELECT format('shard_%s_membership', sid), v_capable IS TRUE,
            CASE WHEN v_capable THEN 'Raft reports membership-change support; still require learner and durable proof'
                 ELSE 'safe Raft membership change is unavailable for this shard' END;
    END LOOP;
    FOR r IN SELECT node_id FROM partdist.node_map WHERE status = 'active' ORDER BY node_id LOOP
        v_raw := partdist.node_exec(r.node_id,
            'SELECT (SELECT count(*) FROM pg_catalog.pg_prepared_xacts)::text || '','' || partdist.dtx_pending_count()::text',
            false);
        RETURN QUERY SELECT format('node_%s_transactions', r.node_id),
            v_raw = '0,0',
            CASE WHEN v_raw IS NULL THEN 'cannot inspect native prepared and VACU pending transactions'
                 ELSE format('native prepared / VACU pending = %s; drain before moving a replica', v_raw) END;
    END LOOP;
END $fn$;

-- Compatibility overload: only resolve ports when each names one active
-- endpoint. Different hosts may reuse ports through the five-argument API.
CREATE OR REPLACE FUNCTION shardpg.move_replica_check(
    p_shard text, p_from_port integer, p_to_port integer)
RETURNS TABLE(check_name text, ok boolean, detail text) LANGUAGE plpgsql AS $fn$
DECLARE
    v_from_host text;
    v_to_host text;
    v_from_count bigint;
    v_to_count bigint;
BEGIN
    IF p_from_port IS NULL OR p_to_port IS NULL OR p_from_port NOT BETWEEN 1 AND 65535
       OR p_to_port NOT BETWEEN 1 AND 65535 OR p_from_port = p_to_port THEN
        RETURN QUERY SELECT 'arguments'::text, false,
            'legacy port-only source/target ports are invalid or identical; use host+port endpoints'::text;
        RETURN;
    END IF;
    SELECT count(*), min(hostname) INTO v_from_count, v_from_host
      FROM partdist.node_map WHERE port = p_from_port AND status = 'active';
    SELECT count(*), min(hostname) INTO v_to_count, v_to_host
      FROM partdist.node_map WHERE port = p_to_port AND status = 'active';
    IF v_from_count <> 1 OR v_to_count <> 1 THEN
        RETURN QUERY SELECT 'legacy_port_ambiguity'::text, false,
            format('source port %s matches %s active node(s); target port %s matches %s. '
                   'Specify both hosts with move_replica_check(shard, from_host, from_port, to_host, to_port).',
                   p_from_port, v_from_count, p_to_port, v_to_count);
        RETURN;
    END IF;
    RETURN QUERY SELECT * FROM shardpg.move_replica_check(
        p_shard, v_from_host, p_from_port, v_to_host, p_to_port);
END $fn$;

CREATE OR REPLACE FUNCTION shardpg.move_replica(
    p_shard text, p_from_host text, p_from_port integer, p_to_host text, p_to_port integer)
RETURNS TABLE (step text, detail text, secs integer) LANGUAGE plpgsql AS $fn$
DECLARE
    t0        timestamptz := clock_timestamp();
    ts        timestamptz;
    b         record;
    v_from    integer;
    v_to      integer;
    v_coord   integer := current_setting('pg_raft.coordinator_node_id')::integer;
    v_endpoint_count bigint;
    sid       bigint;
    k         integer;
    i         integer;
    v_members integer[];
    v_common  integer[];
    v_leader  integer;
    v_res     text;
    v_need    bigint[] := '{}';
    v_pending integer;
    v_newp    integer;
    v_g0      integer;
    v_idx     bigint;
    v_error   text;
    v_capable boolean;
    v_note    timestamptz;
    v_left    text;
    v_raft    integer[];
    v_done    boolean := true;
    v_route_key text;
    v_route_payload jsonb;
    v_route_ticket jsonb;
    v_route_primary integer;
    v_route_term bigint;
    v_route_secondaries integer[];
    v_unverified text;
    v_remote text;
    r record;
BEGIN
    IF NOT coalesce(pg_catalog.citus_is_coordinator(), false) THEN
        RAISE EXCEPTION USING ERRCODE = '55000', MESSAGE = 'move_replica must be called on the Citus coordinator',
            HINT = 'Connect to the coordinator database and retry.';
    END IF;
    IF p_from_host IS NULL OR p_to_host IS NULL
       OR p_from_host !~ '^[A-Za-z0-9_.-]+$' OR p_to_host !~ '^[A-Za-z0-9_.-]+$'
       OR p_from_port IS NULL OR p_to_port IS NULL
       OR p_from_port NOT BETWEEN 1 AND 65535 OR p_to_port NOT BETWEEN 1 AND 65535
       OR (p_from_host, p_from_port) = (p_to_host, p_to_port) THEN
        RAISE EXCEPTION USING ERRCODE = '22023',
            MESSAGE = 'source and target must be distinct valid host+port endpoints';
    END IF;
    SELECT * INTO b FROM partdist.colocated_bucket(p_shard);
    IF b.sids IS NULL THEN
        RAISE EXCEPTION '找不到分片 %（用 shardpg.shards 里的 shard_name）', p_shard;
    END IF;
    -- Protect the membership snapshot, not only the later mutations.
    PERFORM pg_catalog.pg_advisory_xact_lock(b.colocationid, b.minv);
    SELECT count(*), min(node_id) INTO v_endpoint_count, v_from FROM partdist.node_map
     WHERE hostname = p_from_host AND port = p_from_port AND status = 'active';
    IF v_endpoint_count <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('source endpoint %s:%s has %s active node_map registration(s)',
                             p_from_host, p_from_port, v_endpoint_count),
            HINT = 'Require exactly one active node ID for the source host and port.';
    END IF;
    SELECT count(*), min(node_id) INTO v_endpoint_count, v_to FROM partdist.node_map
     WHERE hostname = p_to_host AND port = p_to_port AND status = 'active';
    IF v_endpoint_count <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('target endpoint %s:%s has %s active node_map registration(s)',
                             p_to_host, p_to_port, v_endpoint_count),
            HINT = 'Require exactly one active node ID for the target host and port.';
    END IF;
    IF v_from = v_to THEN
        RAISE EXCEPTION USING ERRCODE = '22023',
            MESSAGE = 'source and target endpoints resolve to the same node';
    END IF;
    IF v_to = v_coord OR v_from = v_coord THEN
        RAISE EXCEPTION 'master 不存数据';
    END IF;
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_dist_node
                    WHERE nodename = p_to_host AND nodeport = p_to_port
                      AND noderole = 'primary' AND isactive) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('target %s:%s is not an active Citus worker', p_to_host, p_to_port),
            HINT = 'Complete and verify add_node before moving a replica.';
    END IF;
    FOREACH sid IN ARRAY b.sids LOOP
        SELECT ARRAY[primary_node] || secondary_nodes INTO v_members FROM partdist.partition_map WHERE partition_id = sid::oid;
        IF v_members IS NULL OR cardinality(v_members) = 0 OR v_members[1] IS NULL OR v_members[1] <= 0 THEN
            RAISE EXCEPTION '分片 % 没有主从登记（不是 Raft 管理的表）', sid;
        END IF;
        v_raft := partdist.group_raft_members(sid, ARRAY[v_to]);
        IF v_from = ANY (v_members) OR v_from = ANY (v_raft) OR NOT v_to = ANY (v_members) THEN
            v_done := false;            -- membership OR control registration is incomplete
        END IF;
        IF NOT v_from = ANY (v_members) AND NOT v_from = ANY (v_raft) AND NOT v_to = ANY (v_raft) THEN
            RAISE EXCEPTION '%（:%）上没有分片 % 的副本', shardpg.node_name(v_from), p_from_port, sid;
        END IF;
        IF v_to = ANY (v_members) AND v_from = ANY (v_members) AND v_from = ANY (v_raft) THEN
            RAISE EXCEPTION '%（:%）上已经有分片 % 的副本', shardpg.node_name(v_to), p_to_port, sid;
        END IF;
        v_common := CASE WHEN v_common IS NULL THEN v_members
                         ELSE ARRAY(SELECT unnest(v_common) INTERSECT SELECT unnest(v_members)) END;
    END LOOP;
    -- Membership mutation is currently fenced until quorum counting,
    -- concurrent configuration changes and crash recovery are safe.  Check
    -- before creating a target group, emitting a baseline or taking holds.
    -- Completed-move cleanup is fenced separately below.
    IF NOT v_done THEN
        IF to_regprocedure('partdist.pg_raft_group_membership_change_supported(bigint)') IS NULL THEN
            RAISE EXCEPTION USING ERRCODE = '0A000',
                MESSAGE = 'safe Raft membership change capability is unavailable',
                HINT = 'Deploy the matching pg_raft binary and SQL. Do not start a replica move while membership safety is unverified.';
        END IF;
        FOREACH sid IN ARRAY b.sids LOOP
            BEGIN
                v_capable := partdist.pg_raft_group_membership_change_supported(sid);
            EXCEPTION WHEN OTHERS THEN
                RAISE EXCEPTION USING ERRCODE = '0A000',
                    MESSAGE = format('cannot verify safe membership change support for shard %s', sid),
                    HINT = 'No target group or baseline was created; inspect the pg_raft installation.';
            END;
            IF v_capable IS DISTINCT FROM true THEN
                RAISE EXCEPTION USING ERRCODE = '0A000',
                    MESSAGE = format('safe Raft membership change is not supported for shard %s', sid),
                    HINT = 'No target group or baseline was created. Replica moves require a validated membership protocol.';
            END IF;
        END LOOP;
    END IF;
    -- Even a previously completed membership change does not prove that the
    -- destination still has an intact, caught-up copy.  The old protocol can
    -- leave ambiguous state after a crash, and deleting the source in that
    -- situation can destroy the last recoverable copy.  Keep this independent
    -- fence even if membership support is enabled in a future build; remove it
    -- only after destination durability and cleanup recovery are validated.
    RAISE EXCEPTION USING ERRCODE = '0A000',
        MESSAGE = 'replica migration and source cleanup are disabled pending destination durability verification',
        HINT = 'No hold, target group, baseline, membership change or source cleanup was started by this call. Preserve existing copies and inspect the migration state.';
    -- 挡住共置对齐（P7-N94）：迁移期间这一段的主由本函数安排
    step := 'check'; secs := 0;
    detail := format('%s colocated shards of one hash range (%s): move a replica from %s (:%s) to %s (:%s)%s',
                     cardinality(b.sids), array_to_string(b.names, ', '),
                     shardpg.node_name(v_from), p_from_port, shardpg.node_name(v_to), p_to_port,
                     CASE WHEN v_done THEN ' -- already moved, only the cleanup is left' ELSE '' END);
    RETURN NEXT;

    -- 迁移期间这些组暂停自动重供（归队扫尾 / P7-N25）：新成员由本函数供副本，别人再插一脚就是重复基线，
    -- 而移出源节点时那条重复基线会半途失败、在新节点上留下收不了尾的"基线半程"。结束（或出错）时撤销
    PERFORM partdist.reprovision_hold_set(b.sids, true, format('move_replica %s→%s', v_from, v_to));
    BEGIN

    IF NOT v_done THEN
    -- ① 新节点入组：先在新节点上建组（成员 = 现有成员 + 它），再由 leader 走 Raft 日志加成员（一次一个）
    ts := clock_timestamp();
    FOREACH sid IN ARRAY b.sids LOOP
        v_raft := partdist.group_raft_members(sid, ARRAY[v_to]);
        CONTINUE WHEN v_to = ANY (v_raft);          -- 上次已经加进去了
        PERFORM partdist.node_exec(v_to, format('SELECT partdist.pg_raft_group_create(%s, %L::integer[])', sid, v_raft || v_to));
        PERFORM partdist.group_change_member(sid, v_to, true);
    END LOOP;
    step := 'add member'; secs := round(extract(epoch FROM clock_timestamp() - ts));
    detail := format('%s Raft groups each add member %s (membership changes go through the Raft log, one at a time; verify actual membership and quorum for each group)',
                     cardinality(b.sids), shardpg.node_name(v_to));
    RETURN NEXT;

    -- ② 供副本：leader 先到新节点建副本表，再发物理基线（经 Raft 复制），配回放位置、arm
    ts := clock_timestamp();
    FOREACH sid IN ARRAY b.sids LOOP
        v_leader := partdist.group_leader_now(sid, ARRAY[v_to]);
        IF v_leader IS NULL THEN
            RAISE EXCEPTION '分片 % 现在没有主（正在选举？），稍后重试', sid;
        END IF;
        IF NOT partdist.node_replica_ready(v_to, sid, 0) THEN
            v_note := clock_timestamp();
            v_res := partdist.node_exec(v_leader, format('SELECT partdist.provision_shard_replica(%s, %s)', sid, v_to));
            IF v_res NOT LIKE 'shard=%' THEN
                RAISE EXCEPTION '分片 % 供副本失败：%', sid, v_res;
            END IF;
            RAISE LOG 'move_replica: 分片 % 在节点 % 上供副本用了 % s（leader 节点 %）', sid, v_to,
                round(extract(epoch FROM clock_timestamp() - v_note), 1), v_leader;
        END IF;
        v_need := v_need || partdist.node_group_status(v_leader, sid, 'last_log_index')::bigint;
    END LOOP;
    -- ③ 等新副本收齐：日志追到基线之后、回放槽位 armed（主的追平通道每 5 s 补发一批），
    --    再在新节点上预热回放到已提交位点：基线收尾、索引不是空壳，这份副本才真能顶上
    v_note := clock_timestamp();
    FOR i IN 1..300 LOOP
        v_pending := 0;
        v_left := NULL;                 -- 还没好的分片各自卡在哪（P7-N116：原来只报最后一个分片的状态）
        FOR k IN 1..cardinality(b.sids) LOOP
            IF NOT partdist.node_replica_ready(v_to, b.sids[k], v_need[k]) THEN
                v_pending := v_pending + 1;
                v_left := concat_ws('; ', v_left, format('%s: log not caught up (%s at %s, needs %s)', b.names[k],
                    shardpg.node_name(v_to),
                    coalesce(nullif(partdist.node_group_status(v_to, b.sids[k], 'last_log_index'), ''), '?'),
                    v_need[k]));
            ELSE
                v_res := partdist.node_replica_warm(v_to, b.sids[k]);
                IF v_res <> 'ready' THEN
                    v_pending := v_pending + 1;
                    v_left := concat_ws('; ', v_left, format('%s: %s', b.names[k], v_res));
                END IF;
            END IF;
        END LOOP;
        EXIT WHEN v_pending = 0;
        IF clock_timestamp() - v_note > interval '15 seconds' THEN
            RAISE NOTICE 'waiting for the new replica to catch up: % shard(s) left (% s so far; %)', v_pending,
                round(extract(epoch FROM clock_timestamp() - ts)), v_left;
            v_note := clock_timestamp();
        END IF;
        PERFORM pg_catalog.pg_sleep(2);
    END LOOP;
    IF v_pending > 0 THEN
        RAISE EXCEPTION '新副本 10 分钟内没追平（% 个分片：%）；新节点已在组里，查明原因后重跑本函数会接着做', v_pending, v_left;
    END IF;
    step := 'provision, catch up'; secs := round(extract(epoch FROM clock_timestamp() - ts));
    detail := 'the new replica got a physical baseline plus the log after it, and was warmed up by replay: ready to take over';
    RETURN NEXT;

    -- ④ 源节点若是主，先把这一段的主切到另一个老成员（共置分片一起切）
    IF EXISTS (SELECT 1 FROM partdist.partition_map WHERE partition_id::bigint = ANY (b.sids) AND primary_node = v_from) THEN
        ts := clock_timestamp();
        SELECT min(x) INTO v_newp FROM unnest(v_common) x WHERE x NOT IN (v_from, v_to, v_coord);
        IF v_newp IS NULL THEN
            v_newp := v_to;
        END IF;
        -- 被拉下来的旧主本来会被新主自动重供成副本（P7-N25）；迁移期间暂停自动重供，它马上就被移出
        v_res := partdist.move_bucket_primary(b.sids, v_newp, 180);
        step := 'move primary'; secs := round(extract(epoch FROM clock_timestamp() - ts));
        detail := format('the source node was the primary, moved the primary to %s first: %s', shardpg.node_name(v_newp), v_res);
        RETURN NEXT;
    END IF;

    -- ⑤ 源副本出组（成员变更走日志）
    ts := clock_timestamp();
    FOREACH sid IN ARRAY b.sids LOOP
        CONTINUE WHEN NOT v_from = ANY (partdist.group_raft_members(sid, ARRAY[v_to]));
        PERFORM partdist.group_change_member(sid, v_from, false, ARRAY[v_to]);
    END LOOP;
    -- ⑥ 控制面改登记的从副本集（主、任期不变）
    FOREACH sid IN ARRAY b.sids LOOP
        SELECT m.primary_node, m.primary_term,
               ARRAY(SELECT DISTINCT x FROM unnest(m.secondary_nodes || v_to) x
                      WHERE x NOT IN (v_from, m.primary_node) ORDER BY x)
          INTO v_route_primary, v_route_term, v_route_secondaries
          FROM partdist.partition_map m WHERE m.partition_id = sid::oid;
        IF v_route_primary IS NULL OR v_route_primary <= 0 OR v_route_term IS NULL THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot observe a valid control route for shard %s', sid),
                HINT = 'Source cleanup was not attempted; inspect partition_map and the current leader.';
        END IF;
        v_route_payload := jsonb_build_object('partition_id', sid,
            'primary_term', v_route_term, 'secondary_nodes', to_jsonb(v_route_secondaries));
        v_route_key := format('replica-route:%s:%s', sid, md5(v_route_payload::text));
        FOR i IN 1..20 LOOP
            SELECT leader_node_id INTO v_g0 FROM partdist.pg_raft_group_status() WHERE group_id = 0;
            EXIT WHEN coalesce(v_g0, 0) > 0;
            PERFORM pg_catalog.pg_sleep(1);
        END LOOP;
        IF coalesce(v_g0, 0) <= 0 THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = 'control group has no leader for route change';
        END IF;
        v_route_ticket := partdist.control_proposal_reserve_remote(
            v_route_key, 'OP_PARTITION_SECONDARIES', v_route_payload);
        v_idx := 0;
        IF v_route_ticket->>'fresh' = 'true' THEN
            BEGIN
                v_remote := partdist.node_exec(v_g0, format(
                    'SELECT partdist.pg_raft_group_propose(0, ''OP_PARTITION_SECONDARIES'', %L)',
                    v_route_payload::text));
            EXCEPTION WHEN OTHERS THEN
                v_remote := NULL;
            END;
            IF coalesce(v_remote ~ '^[1-9][0-9]*$', false) THEN
                v_idx := v_remote::bigint;
                PERFORM partdist.control_proposal_observe_remote(
                    v_route_key, 'OP_PARTITION_SECONDARIES', v_route_payload, v_idx, false);
            END IF;
        ELSE
            v_remote := v_route_ticket->>'journal_index';
            IF coalesce(v_remote ~ '^[1-9][0-9]*$', false) THEN
                v_idx := v_remote::bigint;
            END IF;
        END IF;
        IF v_idx <= 0 THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('control-plane route proposal outcome is unknown for shard %s', sid),
                DETAIL = format('intent key=%s; no committed index is recorded', v_route_key),
                HINT = 'Source cleanup was not attempted. Inspect the durable control log and intent; repeating the move will not append this proposal again.';
        END IF;
        FOR i IN 1..30 LOOP
            v_unverified := NULL;
            FOR r IN SELECT node_id, hostname, port FROM partdist.node_map
                      WHERE status = 'active' ORDER BY node_id LOOP
                v_remote := partdist.addr_exec(r.hostname, r.port, format(
                    'SELECT (EXISTS (SELECT 1 FROM partdist.pg_raft_group_status() WHERE group_id = 0 AND last_applied >= %s) '
                    'AND (SELECT count(*) FROM partdist.partition_map WHERE partition_id = %s::oid '
                    'AND primary_node = %s AND primary_term = %s AND secondary_nodes = %L::integer[]) = 1)::text',
                    v_idx, sid, v_route_primary, v_route_term, v_route_secondaries), false);
                IF v_remote IS DISTINCT FROM 'true' THEN
                    v_unverified := concat_ws(',', v_unverified, r.node_id::text);
                END IF;
            END LOOP;
            EXIT WHEN v_unverified IS NULL;
            PERFORM pg_catalog.pg_sleep(1);
        END LOOP;
        IF v_unverified IS NOT NULL THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('control route for shard %s is committed but its SQL projection is pending', sid),
                DETAIL = format('control index=%s; unverified node IDs=%s', v_idx, v_unverified),
                HINT = 'Source cleanup was not attempted. Check group-0 last_applied and the exact route on each node before retrying.';
        END IF;
        PERFORM partdist.control_proposal_observe_remote(
            v_route_key, 'OP_PARTITION_SECONDARIES', v_route_payload, v_idx, true,
            jsonb_build_object('shard', sid, 'control_index', v_idx,
                               'primary_node', v_route_primary, 'secondary_nodes', v_route_secondaries));
    END LOOP;
    FOR i IN 1..30 LOOP
        EXIT WHEN NOT EXISTS (
            SELECT 1 FROM unnest(b.sids) AS expected(sid)
            LEFT JOIN partdist.partition_map m ON m.partition_id::bigint = expected.sid
            WHERE m.partition_id IS NULL OR m.primary_node IS NULL OR m.primary_node <= 0
               OR coalesce(v_from = ANY (ARRAY[m.primary_node] || m.secondary_nodes), false)
               OR NOT coalesce(v_to = ANY (ARRAY[m.primary_node] || m.secondary_nodes), false));
        PERFORM pg_catalog.pg_sleep(1);
    END LOOP;
    IF EXISTS (
        SELECT 1 FROM unnest(b.sids) AS expected(sid)
        LEFT JOIN partdist.partition_map m ON m.partition_id::bigint = expected.sid
        WHERE m.partition_id IS NULL OR m.primary_node IS NULL OR m.primary_node <= 0
           OR coalesce(v_from = ANY (ARRAY[m.primary_node] || m.secondary_nodes), false)
           OR NOT coalesce(v_to = ANY (ARRAY[m.primary_node] || m.secondary_nodes), false)) THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = 'control-plane replica registration did not converge',
            HINT = 'Source cleanup was not attempted. Inspect partition_map and retry after the control plane converges.';
    END IF;
    step := 'remove member'; secs := round(extract(epoch FROM clock_timestamp() - ts));
    detail := format('%s Raft groups remove member %s; the control plane now lists the replicas as %s', cardinality(b.sids), shardpg.node_name(v_from),
                     (SELECT string_agg(shardpg.node_name(nm.node_id), ',' ORDER BY nm.node_id) FROM partdist.partition_map m, partdist.node_map nm
                       WHERE m.partition_id = b.sids[1]::oid AND nm.node_id = ANY (m.secondary_nodes)));
    RETURN NEXT;

    END IF;     -- NOT v_done

    -- Even on a cleanup-only retry, require fresh evidence from the current
    -- leader and control map before deleting any source data. The ordinary
    -- group_raft_members helper intentionally falls back to partition_map;
    -- that fallback is insufficient to authorize destructive cleanup.
    FOREACH sid IN ARRAY b.sids LOOP
        IF NOT EXISTS (SELECT 1 FROM partdist.partition_map m
                        WHERE m.partition_id = sid::oid AND m.primary_node > 0
                          AND NOT coalesce(v_from = ANY (ARRAY[m.primary_node] || m.secondary_nodes), false)
                          AND coalesce(v_to = ANY (ARRAY[m.primary_node] || m.secondary_nodes), false)) THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('control-plane placement is not ready for cleanup of shard %s', sid),
                HINT = 'Source cleanup was not attempted. Inspect partition_map and retry.';
        END IF;
        v_leader := partdist.group_leader_now(sid, ARRAY[v_to]);
        IF v_leader IS NULL THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot find a leader to verify shard %s membership before cleanup', sid),
                HINT = 'Source cleanup was not attempted. Restore the shard leader and retry.';
        END IF;
        v_res := partdist.node_exec(v_leader, format(
            'SELECT members::text FROM partdist.raft_group WHERE group_id = %s AND cardinality(members) > 0', sid), false);
        IF coalesce(v_res, '') = '' THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('cannot verify committed membership of shard %s on leader %s', sid, v_leader),
                HINT = 'Source cleanup was not attempted. Check the leader and its raft_group registration.';
        END IF;
        v_raft := v_res::integer[];
        IF v_from = ANY(v_raft) OR NOT v_to = ANY(v_raft) THEN
            RAISE EXCEPTION USING ERRCODE = '55000',
                MESSAGE = format('shard %s committed membership is not ready for source cleanup', sid),
                DETAIL = format('members=%s, source=%s, target=%s', v_raft, v_from, v_to),
                HINT = 'Source cleanup was not attempted. Reconcile Raft membership and retry.';
        END IF;
    END LOOP;

    -- ⑦ 清理源节点：关回放槽、拆组（拆两遍，在途消息会把组建回来）、删副本表与各项登记
    ts := clock_timestamp();
    v_left := partdist.drop_local_replicas(v_from, b.sids, b.names);

    EXCEPTION WHEN OTHERS THEN
        PERFORM partdist.reprovision_hold_set(b.sids, false);
        RAISE;
    END;
    PERFORM partdist.reprovision_hold_set(b.sids, false);
    IF v_left IS DISTINCT FROM '0|0|0|0' THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('source replica cleanup is incomplete on node %s', v_from),
            DETAIL = format('remaining groups|tables|replica entries|hardstate files: %s', coalesce(v_left, '<no result>')),
            HINT = 'Inspect the source node and rerun the same migration to continue cleanup.';
    END IF;
    step := 'clean up source'; secs := round(extract(epoch FROM clock_timestamp() - ts));
    detail := CASE WHEN v_left = '0|0|0|0'
                   THEN format('Raft groups, replica tables and replay registrations of these %s shards removed from %s', cardinality(b.sids), shardpg.node_name(v_from))
                   ELSE format('leftovers on %s (groups|tables|replica entries|hardstate files = %s): run this function again later, it will only clean up', shardpg.node_name(v_from), v_left) END;
    RETURN NEXT;

    step := 'done'; secs := round(extract(epoch FROM clock_timestamp() - t0));
    detail := (SELECT string_agg(format('%s primary %s, replicas %s', sh.shard_name, sh."primary", sh.replicas), '; ' ORDER BY sh.shard_name)
                 FROM shardpg.shards sh WHERE sh.shard_name = ANY (b.names));
    RETURN NEXT;
END $fn$;

COMMENT ON FUNCTION shardpg.move_replica(text, text, integer, text, integer) IS
    'Host+port replica migration. Membership and source cleanup remain fenced pending validated Raft and target durability protocols.';

CREATE OR REPLACE FUNCTION shardpg.move_replica(
    p_shard text, p_from_port integer, p_to_port integer)
RETURNS TABLE (step text, detail text, secs integer) LANGUAGE plpgsql AS $fn$
DECLARE
    v_from_host text;
    v_to_host text;
    v_from_count bigint;
    v_to_count bigint;
BEGIN
    IF p_from_port IS NULL OR p_to_port IS NULL OR p_from_port NOT BETWEEN 1 AND 65535
       OR p_to_port NOT BETWEEN 1 AND 65535 OR p_from_port = p_to_port THEN
        RAISE EXCEPTION USING ERRCODE = '22023',
            MESSAGE = 'legacy port-only source/target ports are invalid or identical',
            HINT = 'Use shardpg.move_replica(shard, from_host, from_port, to_host, to_port).';
    END IF;
    SELECT count(*), min(hostname) INTO v_from_count, v_from_host
      FROM partdist.node_map WHERE port = p_from_port AND status = 'active';
    SELECT count(*), min(hostname) INTO v_to_count, v_to_host
      FROM partdist.node_map WHERE port = p_to_port AND status = 'active';
    IF v_from_count <> 1 OR v_to_count <> 1 THEN
        RAISE EXCEPTION USING ERRCODE = '55000',
            MESSAGE = format('legacy port-only migration is ambiguous: source port %s matches %s active node(s), target port %s matches %s',
                             p_from_port, v_from_count, p_to_port, v_to_count),
            HINT = 'Specify both host names with shardpg.move_replica(shard, from_host, from_port, to_host, to_port).';
    END IF;
    RETURN QUERY SELECT * FROM shardpg.move_replica(
        p_shard, v_from_host, p_from_port, v_to_host, p_to_port);
END $fn$;

COMMENT ON FUNCTION shardpg.move_replica(text, integer, integer) IS
    'Legacy port-only compatibility overload. Ambiguous ports are rejected; use the host+port overload. Migration and cleanup remain safety-fenced.';

-- BEGIN onboarding_prepare.sql (keep in sync with standalone upgrade)
-- Source/upgrade script for SHARD KEY preparation and initial-voter admission
-- stages. Install on each node/database with the matching pg_partdist and
-- pg_raft binaries. This script deliberately leaves protocol version 0: the
-- learner promotion, route and cleanup protocols must also be complete.

-- Native outer endpoint validates original CREATE, allocation, RLI, full
-- empty history and fresh control authority before borrowing the MVCC writer.
CREATE OR REPLACE FUNCTION partdist.pg_raft_mvcc_install_initial_receipt(bigint,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_mvcc_install_initial_receipt'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_mvcc_install_initial_receipt(bigint,uuid) FROM PUBLIC;

CREATE TABLE IF NOT EXISTS partdist.shardpg_onboarding_operation (
    operation_id uuid PRIMARY KEY DEFAULT pg_catalog.gen_random_uuid(),
    table_oid oid NOT NULL UNIQUE,
    table_schema name NOT NULL,
    table_name name NOT NULL,
    table_relfilenode oid NOT NULL,
    cluster_uuid uuid NOT NULL,
    requested_replicas integer NOT NULL CHECK (requested_replicas BETWEEN 1 AND 16),
    state text NOT NULL DEFAULT 'schema_ready'
        CHECK (state IN ('schema_ready','partial','awaiting_membership')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (operation_id <> '00000000-0000-0000-0000-000000000000'::uuid),
    CHECK (table_relfilenode <> 0)
);

CREATE TABLE IF NOT EXISTS partdist.shardpg_onboarding_shard (
    shard_id bigint PRIMARY KEY CHECK (shard_id > 0),
    operation_id uuid NOT NULL REFERENCES partdist.shardpg_onboarding_operation(operation_id),
    allocation_request uuid NOT NULL UNIQUE DEFAULT pg_catalog.gen_random_uuid(),
    placement_node integer NOT NULL CHECK (placement_node BETWEEN 1 AND 65534),
    placement_host text NOT NULL,
    placement_port integer NOT NULL CHECK (placement_port BETWEEN 1 AND 65535),
    stage text NOT NULL DEFAULT 'schema_ready'
        CHECK (stage IN ('schema_ready','allocation_unknown','allocation_projected',
                        'identity_unknown','bootstrap_unknown','placement_prepared',
                        'admission_unknown','placement_admitted')),
    outcome text NOT NULL DEFAULT 'pending'
        CHECK (outcome IN ('pending','confirmed','unknown')),
    control_index bigint CHECK (control_index > 0),
    detail text,
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (allocation_request <> '00000000-0000-0000-0000-000000000000'::uuid),
    CHECK (placement_host <> '')
);
-- Upgrade the extension-owned state constraint without rewriting existing
-- operation rows. Legacy placement_prepared rows resume at explicit admission.
ALTER TABLE partdist.shardpg_onboarding_shard
    DROP CONSTRAINT IF EXISTS shardpg_onboarding_shard_stage_check;
ALTER TABLE partdist.shardpg_onboarding_shard
    ADD CONSTRAINT shardpg_onboarding_shard_stage_check
    CHECK (stage IN ('schema_ready','allocation_unknown','allocation_projected',
                    'identity_unknown','bootstrap_unknown','placement_prepared',
                    'admission_unknown','placement_admitted'));
-- Initialize every original allocator before adding followers. This hint
-- only records the native endpoint's durable receipt; it never grants votes.
ALTER TABLE partdist.shardpg_onboarding_shard ADD COLUMN IF NOT EXISTS mvcc_registration jsonb;
CREATE INDEX IF NOT EXISTS shardpg_onboarding_shard_operation_idx
    ON partdist.shardpg_onboarding_shard(operation_id,shard_id);
-- PG WAL commits this logical creation receipt in the same transaction as
-- CREATE, the original fence, the immutable operation and the Citus schema.
-- It says nothing about worker physical creation or a data-group history.
CREATE TABLE IF NOT EXISTS partdist.shardpg_table_creation_receipt (
    operation_id uuid PRIMARY KEY REFERENCES partdist.shardpg_onboarding_operation(operation_id),
    table_oid oid NOT NULL,
    table_relfilenode oid NOT NULL CHECK(table_relfilenode<>0),
    cluster_uuid uuid NOT NULL,
    creation_xid xid8 NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON partdist.shardpg_onboarding_operation,
              partdist.shardpg_onboarding_shard,
              partdist.shardpg_table_creation_receipt FROM PUBLIC;

-- Citus rejects triggers on distributed tables. A NOT VALID CHECK(false) is
-- still enforced for every new tuple and Citus copies it to the physical
-- shard during empty placement creation. It remains until a separately
-- verified membership/route operation can safely admit business writes.
-- This CHECK alone does not stop TRUNCATE or DDL. The coordinator utility
-- guard blocks explicit changes to a pending table, but worker-side direct
-- shard access and less common DDL still need a durable admission guard.
-- Protocol version 0 therefore stays closed.

-- Backend-local proof only: the exact logical relation was just created by
-- the SHARD KEY utility hook in this transaction. This is not physical
-- worker history and does not grant activation or voting rights.
CREATE OR REPLACE FUNCTION partdist.shardpg_fence_context_valid(oid)
RETURNS boolean AS '$libdir/pg_partdist','partdist_shardpg_fence_context_valid'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.shardpg_fence_context_valid(oid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shardpg_install_onboarding_fence(p_tbl oid)
RETURNS void LANGUAGE plpgsql VOLATILE AS $fn$
DECLARE
    v_name text;
BEGIN
    IF partdist.shardpg_fence_context_valid(p_tbl) IS DISTINCT FROM true THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='onboarding fence requires the original same-transaction CREATE context',
            HINT='Do not attach an onboarding fence to an existing table. Existing data requires a separately verified upgrade or logical rebuild.';
    END IF;
    SELECT format('%I.%I',n.nspname,c.relname) INTO v_name
      FROM pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
     WHERE c.oid=p_tbl AND c.relkind='r' AND c.relpersistence='p';
    IF v_name IS NULL OR EXISTS (SELECT 1 FROM pg_catalog.pg_constraint
                                WHERE conrelid=p_tbl AND
                                      conname='shardpg_onboarding_write_fence') THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='onboarding write fence requires a new permanent ordinary table';
    END IF;
    EXECUTE format('ALTER TABLE %s ADD CONSTRAINT shardpg_onboarding_write_fence CHECK (false) NOT VALID',v_name);
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_install_onboarding_fence(oid) FROM PUBLIC;

-- Call in the SAME transaction that creates the empty distributed table,
-- immediately before its first commit. Thus a crash after that commit has a
-- stable per-table operation UUID and per-shard allocation UUID to retry.
CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_begin(p_tbl regclass,
                                                             p_replicas integer)
RETURNS uuid LANGUAGE plpgsql VOLATILE AS $fn$
DECLARE
    v_table pg_catalog.pg_class%ROWTYPE;
    v_schema name;
    v_operation uuid;
    v_cluster uuid;
    v_shards integer := 0;
    v_placement record;
    v_node integer;
    r record;
BEGIN
    IF partdist.shardpg_fence_context_valid(p_tbl::oid) IS DISTINCT FROM true THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='onboarding begin requires the original same-transaction CREATE context',
            HINT='Do not manufacture a creation receipt for an existing table. Use a separately verified legacy upgrade or logical rebuild.';
    END IF;
    IF NOT pg_catalog.citus_is_coordinator() OR p_replicas NOT BETWEEN 1 AND 16 THEN
        RAISE EXCEPTION USING ERRCODE='22023',
            MESSAGE='onboarding begin requires coordinator and 1..16 followers';
    END IF;
    SELECT c.* INTO v_table FROM pg_catalog.pg_class c
     WHERE c.oid=p_tbl AND c.relkind='r' AND c.relpersistence='p';
    SELECT n.nspname INTO v_schema FROM pg_catalog.pg_namespace n
     WHERE n.oid=v_table.relnamespace;
    IF NOT FOUND OR v_table.relfilenode=0 OR
       NOT EXISTS (SELECT 1 FROM pg_catalog.pg_dist_partition d
                   WHERE d.logicalrelid=p_tbl AND d.partmethod='h') OR
       (SELECT count(*) FROM pg_catalog.pg_constraint
         WHERE conrelid=p_tbl AND contype='c' AND NOT convalidated
           AND conname='shardpg_onboarding_write_fence'
           AND pg_catalog.pg_get_expr(conbin,conrelid)='false')<>1 THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='distributed table or active onboarding write fence is missing';
    END IF;
    IF EXISTS (SELECT 1 FROM partdist.shardpg_onboarding_operation
               WHERE table_oid=p_tbl) THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='table already has an onboarding operation; resume its exact operation ID';
    END IF;
    v_cluster:=partdist.pg_raft_cluster_uuid()::uuid;
    v_operation:=pg_catalog.gen_random_uuid();
    INSERT INTO partdist.shardpg_onboarding_operation
        (operation_id,table_oid,table_schema,table_name,table_relfilenode,
         cluster_uuid,requested_replicas)
    VALUES(v_operation,p_tbl,v_schema,v_table.relname,v_table.relfilenode,
           v_cluster,p_replicas);
    FOR r IN SELECT s.shardid FROM pg_catalog.pg_dist_shard s
              WHERE s.logicalrelid=p_tbl ORDER BY s.shardid LOOP
        IF (SELECT count(*) FROM pg_catalog.pg_dist_placement p
             WHERE p.shardid=r.shardid AND p.shardstate=1)<>1 THEN
            RAISE EXCEPTION USING ERRCODE='55000',
                MESSAGE=format('shard %s must have exactly one active Citus placement',r.shardid);
        END IF;
        BEGIN
            SELECT n.nodename,n.nodeport INTO STRICT v_placement
              FROM pg_catalog.pg_dist_placement p
              JOIN pg_catalog.pg_dist_node n ON n.groupid=p.groupid
             WHERE p.shardid=r.shardid AND p.shardstate=1
               AND n.noderole='primary' AND n.isactive;
            SELECT m.node_id INTO STRICT v_node FROM partdist.node_map m
             WHERE m.port=v_placement.nodeport AND m.status='active'
               AND (m.hostname=v_placement.nodename OR
                    (m.hostname IN ('localhost','127.0.0.1') AND
                     v_placement.nodename IN ('localhost','127.0.0.1')));
        EXCEPTION WHEN no_data_found OR too_many_rows THEN
            RAISE EXCEPTION USING ERRCODE='55000',
                MESSAGE=format('shard %s has no unique active Citus placement/node mapping',r.shardid);
        END;
        INSERT INTO partdist.shardpg_onboarding_shard
            (shard_id,operation_id,placement_node,placement_host,placement_port)
        VALUES(r.shardid,v_operation,v_node,
               v_placement.nodename,v_placement.nodeport);
        v_shards:=v_shards+1;
    END LOOP;
    IF v_shards=0 THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='distributed table has no shards';
    END IF;
    INSERT INTO partdist.shardpg_table_creation_receipt
        (operation_id,table_oid,table_relfilenode,cluster_uuid,creation_xid)
    VALUES(v_operation,p_tbl,v_table.relfilenode,v_cluster,pg_catalog.pg_current_xact_id());
    RETURN v_operation;
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_begin(regclass,integer) FROM PUBLIC;

-- Called on the allocation-designated worker, as one standalone management
-- statement. It changes only this shard's identity mapping and never clears
-- other shards already present on the worker.
CREATE OR REPLACE FUNCTION partdist.shardpg_register_onboarding_shard(p_gid bigint)
RETURNS bigint LANGUAGE plpgsql VOLATILE
SET search_path=partdist,pg_catalog,public
SET citus.override_table_visibility='false' AS $fn$
DECLARE
    v_shard_name text;
    v_local oid;
    v_registered bigint;
BEGIN
    SELECT pg_catalog.shard_name(s.logicalrelid,s.shardid) INTO v_shard_name
      FROM pg_catalog.pg_dist_shard s WHERE s.shardid=p_gid;
    IF v_shard_name IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE=format('worker has no Citus metadata for shard %s',p_gid);
    END IF;
    v_local:=pg_catalog.to_regclass(v_shard_name)::oid;
    IF v_local IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE=format('worker has no physical table for shard %s',p_gid);
    END IF;
    v_registered:=partdist.register_shard_identity(v_local);
    IF v_registered IS DISTINCT FROM p_gid THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE=format('local shard identity for %s is inconsistent',p_gid);
    END IF;
    RETURN v_registered;
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_register_onboarding_shard(bigint) FROM PUBLIC;

-- Journal rows are diagnostic and retry keys, never Raft or physical proofs.
CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_status(p_tbl regclass)
RETURNS jsonb LANGUAGE sql STABLE AS $fn$
    SELECT pg_catalog.jsonb_build_object(
        'operation_id',o.operation_id,'state',o.state,
        'table_oid',o.table_oid,'cluster_uuid',o.cluster_uuid,
        'replicas',o.requested_replicas,
        'admission_ready',false,
        'shards',coalesce((SELECT pg_catalog.jsonb_agg(
            pg_catalog.jsonb_build_object('shard_id',s.shard_id,
                'allocation_request',s.allocation_request,
                'placement_node',s.placement_node,'stage',s.stage,
                'outcome',s.outcome,'control_index',s.control_index,
                'attempts',s.attempts,'detail',s.detail)
            ORDER BY s.shard_id)
            FROM partdist.shardpg_onboarding_shard s
            WHERE s.operation_id=o.operation_id),'[]'::jsonb))
    FROM partdist.shardpg_onboarding_operation o WHERE o.table_oid=p_tbl
$fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_status(regclass) FROM PUBLIC;

-- The UUID overload remains usable if a concurrent DDL change made the
-- regclass name unavailable. It is diagnostic; it cannot authorize deletion.
CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_status(p_operation uuid)
RETURNS jsonb LANGUAGE sql STABLE AS $fn$
    SELECT partdist.shardpg_onboarding_status(o.table_oid::regclass)
      FROM partdist.shardpg_onboarding_operation o
     WHERE o.operation_id=p_operation
$fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_status(uuid) FROM PUBLIC;

-- One bounded, idempotent step per call. Remote management commands run on
-- separate Citus maintenance connections; the local journal may roll back
-- after a remote success, so each retry first observes the exact remote UUID.
-- No branch here grants votes, changes routes, removes replicas or marks the
-- table complete. The old raft_replicate_table_shards path is not called.
CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_resume(p_tbl regclass)
RETURNS jsonb LANGUAGE plpgsql VOLATILE AS $fn$
DECLARE
    op partdist.shardpg_onboarding_operation%ROWTYPE;
    shard partdist.shardpg_onboarding_shard%ROWTYPE;
    v_relfilenode oid;
    v_schema name;
    v_table_name name;
    v_leader integer;
    v_raw text;
    v_doc jsonb;
    v_state text;
    v_error text;
    v_index bigint;
    v_bootstrap_gid bigint;
    v_bootstrap_oid oid;
    v_command text;
BEGIN
    -- Autonomous remote calls may only follow the one fixed, fresh public
    -- management statement. Direct calls and user transactions must not
    -- leave remote effects behind when their surrounding work rolls back.
    PERFORM partdist.dtx_assert_standalone_add();
    IF NOT pg_catalog.citus_is_coordinator() THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='SHARD KEY onboarding resume must use the Citus coordinator';
    END IF;
    SELECT * INTO op FROM partdist.shardpg_onboarding_operation
      WHERE table_oid=p_tbl FOR UPDATE;
    IF NOT FOUND THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='no persisted SHARD KEY onboarding operation exists for this table';
    END IF;
    IF partdist.pg_raft_cluster_uuid()::uuid IS DISTINCT FROM op.cluster_uuid THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='onboarding operation belongs to a different durable Raft cluster',
            HINT='Stop the retry and verify cluster identity on every node; never reuse this allocation UUID in a new cluster.';
    END IF;
    IF op.state IN ('activation_authorized','active') THEN
        RETURN partdist.shardpg_onboarding_status(p_tbl);
    END IF;
    IF NOT EXISTS(SELECT 1 FROM partdist.shardpg_table_creation_receipt r
                   WHERE r.operation_id=op.operation_id AND r.table_oid=op.table_oid
                     AND r.table_relfilenode=op.table_relfilenode AND r.cluster_uuid=op.cluster_uuid) THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='onboarding operation lacks its original committed logical-table creation receipt',
            HINT='Keep the table and original history. Legacy tables require a separately verified upgrade or logical rebuild.';
    END IF;
    SELECT c.relfilenode,n.nspname,c.relname
      INTO v_relfilenode,v_schema,v_table_name
      FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace
     WHERE c.oid=p_tbl;
    IF v_relfilenode IS DISTINCT FROM op.table_relfilenode OR
       v_schema IS DISTINCT FROM op.table_schema OR
       v_table_name IS DISTINCT FROM op.table_name OR
       NOT EXISTS (SELECT 1 FROM pg_catalog.pg_dist_partition
                   WHERE logicalrelid=p_tbl AND partmethod='h') OR
       (SELECT count(*) FROM pg_catalog.pg_constraint
         WHERE conrelid=p_tbl AND contype='c' AND NOT convalidated
           AND conname='shardpg_onboarding_write_fence'
           AND pg_catalog.pg_get_expr(conbin,conrelid)='false')<>1 OR
       (SELECT count(*) FROM pg_catalog.pg_dist_shard WHERE logicalrelid=p_tbl)<>
       (SELECT count(*) FROM partdist.shardpg_onboarding_shard
         WHERE operation_id=op.operation_id) THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='onboarding table identity or Citus shard set changed',
            HINT='Preserve the operation and inspect table, Citus metadata and shard IDs; do not start a new allocation.';
    END IF;
    SELECT * INTO shard FROM partdist.shardpg_onboarding_shard
      WHERE operation_id=op.operation_id AND stage<>'placement_admitted'
      ORDER BY shard_id LIMIT 1 FOR UPDATE;
    IF NOT FOUND THEN
        UPDATE partdist.shardpg_onboarding_operation
           SET state='awaiting_membership',updated_at=clock_timestamp()
         WHERE operation_id=op.operation_id;
        RETURN pg_catalog.jsonb_build_object('state','awaiting_membership',
            'operation_id',op.operation_id,
            'reason','all original placements have durable initial-voter admission; requested follower membership and route readiness are still pending');
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_catalog.pg_dist_shard s
        JOIN pg_catalog.pg_dist_placement p ON p.shardid=s.shardid
        JOIN pg_catalog.pg_dist_node n ON n.groupid=p.groupid
        WHERE s.logicalrelid=p_tbl AND s.shardid=shard.shard_id
          AND p.shardstate=1 AND n.noderole='primary' AND n.isactive
          AND n.nodename=shard.placement_host AND n.nodeport=shard.placement_port
    ) OR (SELECT count(*) FROM pg_catalog.pg_dist_placement
           WHERE shardid=shard.shard_id AND shardstate=1)<>1 OR
       NOT EXISTS (SELECT 1 FROM partdist.node_map
                    WHERE node_id=shard.placement_node
                      AND port=shard.placement_port AND status='active'
                      AND (hostname=shard.placement_host OR
                           (hostname IN ('localhost','127.0.0.1') AND
                            shard.placement_host IN ('localhost','127.0.0.1')))) THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE=format('shard %s placement changed during onboarding',shard.shard_id),
            HINT='Inspect the original Citus placement and node mapping; never reuse its allocation UUID for a new target.';
    END IF;

    v_command:=format('SELECT partdist.pg_raft_group_allocation_status(%s,%s,%L::uuid)::text',
                      shard.shard_id,shard.placement_node,shard.allocation_request::text);
    v_error:=NULL;
    v_raw:=NULL;
    v_doc:=NULL;
    BEGIN
        v_raw:=partdist.node_exec(shard.placement_node,v_command,true);
        v_doc:=v_raw::jsonb;
        v_state:=v_doc->>'state';
    EXCEPTION WHEN OTHERS THEN
        v_error:=SQLSTATE || ': ' || SQLERRM;
        v_state:=NULL;
    END;
    IF v_state IS NULL THEN
        UPDATE partdist.shardpg_onboarding_shard
           SET stage='allocation_unknown',outcome='unknown',
               detail=left(coalesce(v_error,'allocation status unavailable'),400),
               attempts=attempts+1,updated_at=clock_timestamp()
         WHERE shard_id=shard.shard_id;
        RETURN pg_catalog.jsonb_build_object('state','allocation_unknown',
            'operation_id',op.operation_id,'shard_id',shard.shard_id,
            'reason',coalesce(v_error,'allocation status unavailable'),
            'hint','Repair target connectivity, identity or PGraft compatibility; retry the same operation UUID.');
    END IF;
    IF v_state='durable_uncommitted' OR v_state='committed_projection_pending' THEN
        UPDATE partdist.shardpg_onboarding_shard
           SET stage='allocation_unknown',outcome='unknown',
               detail=v_state,attempts=attempts+1,updated_at=clock_timestamp()
         WHERE shard_id=shard.shard_id;
        RETURN pg_catalog.jsonb_build_object('state',v_state,
            'operation_id',op.operation_id,'shard_id',shard.shard_id,
            'hint','Wait for control RDL commit/projection reconciliation, then retry unchanged.');
    ELSIF v_state='not_observed_locally' THEN
        SELECT leader_node_id INTO v_leader FROM partdist.pg_raft_group_status()
         WHERE group_id=0;
        IF v_leader IS NULL OR v_leader<=0 THEN
            RETURN pg_catalog.jsonb_build_object('state','waiting_control_leader',
                'operation_id',op.operation_id,'shard_id',shard.shard_id,
                'hint','Restore the control quorum and retry the same allocation request.');
        END IF;
        v_command:=format('SELECT partdist.pg_raft_request_group_allocation(%s,%s,%L::uuid)::text',
                          shard.shard_id,shard.placement_node,
                          shard.allocation_request::text);
        v_error:=NULL;
        v_raw:=NULL;
        v_doc:=NULL;
        BEGIN
            v_raw:=partdist.node_exec(v_leader,v_command,true);
            v_doc:=v_raw::jsonb;
            v_state:=v_doc->>'state';
        EXCEPTION WHEN OTHERS THEN
            v_error:=SQLSTATE || ': ' || SQLERRM;
            v_state:=NULL;
        END;
        IF v_state IS DISTINCT FROM 'control_committed' THEN
            UPDATE partdist.shardpg_onboarding_shard
               SET stage='allocation_unknown',outcome='unknown',
                   detail=left(coalesce(v_error,v_state,'allocation request outcome unknown'),400),
                   attempts=attempts+1,updated_at=clock_timestamp()
             WHERE shard_id=shard.shard_id;
            RETURN pg_catalog.jsonb_build_object('state','allocation_unknown',
                'operation_id',op.operation_id,'shard_id',shard.shard_id,
                'reason',coalesce(v_error,v_state,'allocation request outcome unknown'),
                'hint','Query the intended worker and retry the same allocation UUID; never allocate a replacement group ID.');
        END IF;
        -- A control-leader reply is insufficient: the target must observe
        -- its own committed RDL plus the exact local projection.
        v_error:=NULL;
        v_raw:=NULL;
        v_doc:=NULL;
        BEGIN
            v_raw:=partdist.node_exec(shard.placement_node,
                format('SELECT partdist.pg_raft_group_allocation_status(%s,%s,%L::uuid)::text',
                       shard.shard_id,shard.placement_node,
                       shard.allocation_request::text),true);
            v_doc:=v_raw::jsonb;
            v_state:=v_doc->>'state';
        EXCEPTION WHEN OTHERS THEN
            v_error:=SQLSTATE || ': ' || SQLERRM;
            v_state:=NULL;
        END;
    END IF;
    IF v_state IS DISTINCT FROM 'committed_projected' THEN
        UPDATE partdist.shardpg_onboarding_shard
           SET stage='allocation_unknown',outcome='unknown',
               detail=left(coalesce(v_error,v_state,'target projection pending'),400),
               attempts=attempts+1,updated_at=clock_timestamp()
         WHERE shard_id=shard.shard_id;
        RETURN pg_catalog.jsonb_build_object('state','allocation_unknown',
            'operation_id',op.operation_id,'shard_id',shard.shard_id,
            'reason',coalesce(v_error,v_state,'target projection pending'),
            'hint','Reconcile the target control journal/projection and retry the same UUID.');
    END IF;
    BEGIN
        v_index:=(v_doc->>'control_index')::bigint;
    EXCEPTION WHEN OTHERS THEN
        v_error:=SQLSTATE || ': malformed committed allocation index: ' || SQLERRM;
        v_index:=NULL;
    END;
    IF v_index IS NULL OR v_index<=0 THEN
        UPDATE partdist.shardpg_onboarding_shard
           SET stage='allocation_unknown',outcome='unknown',
               detail=left(coalesce(v_error,'committed allocation status has no valid control index'),400),
               attempts=attempts+1,updated_at=clock_timestamp()
         WHERE shard_id=shard.shard_id;
        RETURN pg_catalog.jsonb_build_object('state','allocation_unknown',
            'operation_id',op.operation_id,'shard_id',shard.shard_id,
            'reason',coalesce(v_error,'committed allocation status has no valid control index'),
            'hint','Check PGraft binary/SQL compatibility and the target control RDL; retry the exact UUID after repair.');
    END IF;
    UPDATE partdist.shardpg_onboarding_shard
       SET stage='allocation_projected',outcome='confirmed',
           control_index=v_index,detail=NULL,
           attempts=attempts+1,updated_at=clock_timestamp()
     WHERE shard_id=shard.shard_id;

    v_error:=NULL;
    v_raw:=NULL;
    BEGIN
        v_raw:=partdist.node_exec(shard.placement_node,
            format('SELECT partdist.shardpg_register_onboarding_shard(%s)::text',
                   shard.shard_id),true);
    EXCEPTION WHEN OTHERS THEN
        v_error:=SQLSTATE || ': ' || SQLERRM;
        v_raw:=NULL;
    END;
    IF v_raw IS DISTINCT FROM shard.shard_id::text THEN
        UPDATE partdist.shardpg_onboarding_shard
           SET stage='identity_unknown',outcome='unknown',
               detail=left(coalesce(v_error,v_raw,'local shard identity unavailable'),400),
               updated_at=clock_timestamp()
         WHERE shard_id=shard.shard_id;
        RETURN pg_catalog.jsonb_build_object('state','identity_unknown',
            'operation_id',op.operation_id,'shard_id',shard.shard_id,
            'reason',coalesce(v_error,v_raw,'local shard identity unavailable'),
            'hint','Inspect the placement shard and shard_identity; retry this same operation.');
    END IF;
    v_error:=NULL;
    v_raw:=NULL;
    v_doc:=NULL;
    BEGIN
        v_raw:=partdist.node_exec(shard.placement_node,
            format('SELECT partdist.pg_raft_group_bootstrap_allocated(%s)::text',
                   shard.shard_id),true);
        v_doc:=v_raw::jsonb;
    EXCEPTION WHEN OTHERS THEN
        v_error:=SQLSTATE || ': ' || SQLERRM;
        v_doc:=NULL;
    END;
    BEGIN
        v_bootstrap_gid:=(v_doc->>'group_id')::bigint;
        v_bootstrap_oid:=(v_doc->>'local_oid')::oid;
    EXCEPTION WHEN OTHERS THEN
        v_error:=SQLSTATE || ': malformed bootstrap reply: ' || SQLERRM;
        v_bootstrap_gid:=NULL;
        v_bootstrap_oid:=NULL;
    END;
    IF coalesce(v_doc->>'state','') NOT IN ('prepared_nonvoting','initial_admitted') OR
       v_bootstrap_gid IS DISTINCT FROM shard.shard_id OR
       v_bootstrap_oid IS NULL THEN
        UPDATE partdist.shardpg_onboarding_shard
           SET stage='bootstrap_unknown',outcome='unknown',
               detail=left(coalesce(v_error,v_raw,'local bootstrap outcome unknown'),400),
               updated_at=clock_timestamp()
         WHERE shard_id=shard.shard_id;
        RETURN pg_catalog.jsonb_build_object('state','bootstrap_unknown',
            'operation_id',op.operation_id,'shard_id',shard.shard_id,
            'reason',coalesce(v_error,v_raw,'local bootstrap outcome unknown'),
            'hint','Check local RLI, initial baseline, RDL and hardstate; retry this same operation without deleting files.');
    END IF;
    -- Each node_exec is its own standalone transaction. The initial voter is
    -- admitted only after the original allocation, local incarnation and empty
    -- physical baseline have been independently validated and persisted. A lost
    -- reply is UNKNOWN; retry the same immutable allocation, never reinitialize.
    v_doc:=NULL;
    v_error:=NULL;
    BEGIN
        v_raw:=partdist.node_exec(shard.placement_node,
            format('SELECT partdist.pg_raft_group_admit_initial(%s)::text',
                   shard.shard_id),true);
        v_doc:=v_raw::jsonb;
        IF coalesce(v_doc->>'state','') <> 'initial_admitted' OR
           (v_doc->>'group_id')::bigint IS DISTINCT FROM shard.shard_id OR
           (v_doc->>'initial_voter')::integer IS DISTINCT FROM shard.placement_node OR
           (v_doc->>'local_incarnation')::bigint IS DISTINCT FROM 1::bigint THEN
            RAISE EXCEPTION USING ERRCODE='55000',
                MESSAGE='initial admission response does not match the original placement identity';
        END IF;
    EXCEPTION WHEN OTHERS THEN
        v_error:=SQLSTATE || ': ' || SQLERRM;
        v_doc:=NULL;
    END;
    IF v_doc IS NULL THEN
        UPDATE partdist.shardpg_onboarding_shard
           SET stage='admission_unknown',outcome='unknown',
               detail=left(coalesce(v_error,'initial voter admission outcome unknown'),400),
               updated_at=clock_timestamp()
         WHERE shard_id=shard.shard_id;
        RETURN pg_catalog.jsonb_build_object('state','admission_unknown',
            'operation_id',op.operation_id,'shard_id',shard.shard_id,
            'reason',coalesce(v_error,'initial voter admission outcome unknown'),
            'hint','Restore target connectivity or repair the reported RLI/baseline/RDL error, then resume this exact operation. Admission may already be durable.');
    END IF;
    UPDATE partdist.shardpg_onboarding_shard
       SET stage='placement_admitted',outcome='confirmed',detail=NULL,
           updated_at=clock_timestamp()
     WHERE shard_id=shard.shard_id;
    UPDATE partdist.shardpg_onboarding_operation
       SET state='partial',updated_at=clock_timestamp()
     WHERE operation_id=op.operation_id;
    RETURN pg_catalog.jsonb_build_object('state','initial_voter_admitted',
        'operation_id',op.operation_id,'shard_id',shard.shard_id,
        'control_index',v_index,
        'hint','Resume remaining shards, then complete learner catch-up, voter promotion and route verification. The business write fence remains until those steps are verified.');
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_resume(regclass) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_resume(p_operation uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE AS $fn$
DECLARE
    v_table oid;
BEGIN
    SELECT table_oid INTO v_table FROM partdist.shardpg_onboarding_operation
     WHERE operation_id=p_operation;
    IF v_table IS NULL THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='unknown SHARD KEY onboarding operation UUID';
    END IF;
    RETURN partdist.shardpg_onboarding_resume(v_table::regclass);
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_resume(uuid) FROM PUBLIC;

-- BEGIN first_shard_coordinator.sql (keep in sync with standalone upgrade)
-- Install on every node after rebuilding Citus with citus-0004 and pg_partdist.
-- The route table lives on the TSO/router. It records only a write-once route;
-- participants, votes and the prepare state machine live on the chosen shard.
CREATE TABLE IF NOT EXISTS partdist.dtx_route (
    gxid bigint PRIMARY KEY CHECK (gxid > 0),
    coord_gsid bigint NOT NULL CHECK (coord_gsid > 0)
);
-- Raft kind 6 is an irrevocable COMMIT without a timestamp. This index is
-- rebuilt on every coordinator replica; it is never a visibility decision.
CREATE TABLE IF NOT EXISTS partdist.dtx_commit_decided (
    dtxid bigint PRIMARY KEY,
    coord_gsid bigint NOT NULL,
    participants bigint[] NOT NULL CHECK(cardinality(participants)>0),
    decided_plsn bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS partdist.dtx_decision_replay (
    coord_gsid bigint PRIMARY KEY,
    plsn bigint NOT NULL DEFAULT 0
);

-- SQL indexes and this cursor commit together. The shared Raft apply cursor
-- alone is insufficient: its advance survives a rollback of the SQL indexes.
-- Called under the coordinator's replication claim, with a committed bound.
-- Recovery-only reader: a missing position in the committed prefix is
-- corruption, not a non-DTX record and never evidence of no decision.
CREATE OR REPLACE FUNCTION partdist.partwal_read_dtx_record_required(
 p_partition_id oid,p_partition_lsn bigint,p_info integer,p_flags integer,p_data bytea,OUT kind integer,OUT dtxid bigint,
 OUT coord_gsid bigint,OUT commit_ts bigint,OUT verdict integer,OUT participants bigint[])
RETURNS record LANGUAGE c STRICT STABLE
AS '$libdir/pg_partdist','pg_partdist_partwal_read_dtx_record_required';
REVOKE ALL ON FUNCTION partdist.partwal_read_dtx_record_required(oid,bigint,integer,integer,bytea) FROM PUBLIC;

-- Rebuildable terminal history. FORGET retires delivery bookkeeping, not the
-- immutable outcome. Authority remains the committed RDL-bound ParWAL prefix;
-- this SQL projection and its replay cursor commit/roll back together.
CREATE TABLE IF NOT EXISTS partdist.dtx_outcome (
 dtxid bigint PRIMARY KEY CHECK(dtxid>0),
 coord_gsid bigint NOT NULL CHECK(coord_gsid>0),
 verdict smallint NOT NULL CHECK(verdict IN (1,2)),
 commit_ts bigint NOT NULL CHECK(commit_ts>=0),
 participants bigint[] NOT NULL,
 chosen_plsn bigint NOT NULL DEFAULT 0 CHECK(chosen_plsn>=0),
 decided_plsn bigint NOT NULL DEFAULT 0 CHECK(decided_plsn>=0),
 forgotten_plsn bigint NOT NULL DEFAULT 0 CHECK(forgotten_plsn>=0),
 CHECK(chosen_plsn>0 OR decided_plsn>0),
 CHECK(verdict=1 OR commit_ts=0),
 CHECK(verdict<>1 OR decided_plsn=0 OR commit_ts>0)
);
CREATE TABLE IF NOT EXISTS partdist.dtx_outcome_replay (
 coord_gsid bigint PRIMARY KEY,
 plsn bigint NOT NULL DEFAULT 0 CHECK(plsn>=0)
);
REVOKE ALL ON partdist.dtx_outcome,partdist.dtx_outcome_replay FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.dtx_reindex_outcomes(
 p_coord bigint,p_oid oid,p_upto bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE from_plsn bigint; r record; old partdist.dtx_outcome;
BEGIN
 IF p_coord IS NULL OR p_oid IS NULL OR p_upto IS NULL OR p_upto<0
    OR NOT EXISTS(SELECT FROM partdist.shard_identity
                  WHERE global_shard_id=p_coord AND local_oid=p_oid)
    OR p_upto>partdist.pg_raft_group_committed_plsn(p_coord) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='outcome replay requires the exact local shard and committed ParWAL bound';
 END IF;
 -- The cursor and projected decisions commit atomically. Repeated inquiries
 -- at this exact bound need no row lock, including inside a longer DTX.
 IF EXISTS(SELECT FROM partdist.dtx_outcome_replay
            WHERE coord_gsid=p_coord AND plsn=p_upto) THEN RETURN; END IF;
 INSERT INTO partdist.dtx_outcome_replay(coord_gsid) VALUES(p_coord) ON CONFLICT DO NOTHING;
 SELECT plsn INTO STRICT from_plsn FROM partdist.dtx_outcome_replay
  WHERE coord_gsid=p_coord FOR UPDATE;
 IF from_plsn>p_upto THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='outcome replay cursor exceeds committed history';
 END IF;
 IF from_plsn=p_upto THEN RETURN; END IF;
 FOR r IN SELECT e.plsn,d.* FROM partdist.pg_raft_group_committed_data(p_coord,from_plsn,p_upto) e
          CROSS JOIN LATERAL partdist.partwal_read_dtx_record_required(
            p_oid,e.plsn,e.info,e.flags,decode(e.record_hex,'hex')) d
          WHERE d.kind IN (2,5,6) ORDER BY e.plsn LOOP
  IF r.coord_gsid IS DISTINCT FROM p_coord OR r.dtxid<=0 THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='outcome record belongs to a different coordinator';
  END IF;
  SELECT * INTO old FROM partdist.dtx_outcome WHERE dtxid=r.dtxid FOR UPDATE;
  IF FOUND AND old.coord_gsid<>p_coord THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='transaction outcome changes its coordinator';
  END IF;
  IF r.kind=6 THEN
   IF r.verdict<>1 OR r.commit_ts<>0 OR cardinality(r.participants)=0
      OR (old.dtxid IS NOT NULL AND (old.verdict<>1 OR old.participants IS DISTINCT FROM r.participants
          OR old.decided_plsn<>0 OR old.forgotten_plsn<>0
          OR old.chosen_plsn NOT IN (0,r.plsn))) THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='COMMIT choice conflicts with retained transaction history';
   END IF;
   INSERT INTO partdist.dtx_outcome(dtxid,coord_gsid,verdict,commit_ts,participants,chosen_plsn)
    VALUES(r.dtxid,p_coord,1,0,r.participants,r.plsn)
    ON CONFLICT(dtxid) DO UPDATE SET chosen_plsn=EXCLUDED.chosen_plsn;
  ELSIF r.kind=2 THEN
   IF r.verdict NOT IN (1,2) OR (r.verdict=1 AND r.commit_ts<=0)
      OR (r.verdict=2 AND r.commit_ts<>0)
      OR (old.dtxid IS NOT NULL AND (old.verdict<>r.verdict
          OR (old.participants IS DISTINCT FROM r.participants AND NOT (
              old.verdict=2 AND r.verdict=2 AND old.commit_ts=0 AND r.commit_ts=0
              AND r.participants='{}'::bigint[] AND old.decided_plsn>0))
          OR (old.decided_plsn>0 AND old.commit_ts<>r.commit_ts))) THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='terminal decision conflicts with retained transaction history';
   END IF;
   INSERT INTO partdist.dtx_outcome(dtxid,coord_gsid,verdict,commit_ts,participants,decided_plsn)
    VALUES(r.dtxid,p_coord,r.verdict,r.commit_ts,r.participants,r.plsn)
    ON CONFLICT(dtxid) DO UPDATE SET commit_ts=EXCLUDED.commit_ts,
     decided_plsn=CASE WHEN partdist.dtx_outcome.decided_plsn=0
                      THEN EXCLUDED.decided_plsn ELSE partdist.dtx_outcome.decided_plsn END;
  ELSE
   IF old.dtxid IS NULL OR old.decided_plsn=0 THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='FORGET lacks its original terminal decision';
   END IF;
   UPDATE partdist.dtx_outcome SET forgotten_plsn=greatest(forgotten_plsn,r.plsn)
    WHERE dtxid=r.dtxid;
  END IF;
 END LOOP;
 UPDATE partdist.dtx_outcome_replay SET plsn=p_upto WHERE coord_gsid=p_coord;
END $$;
REVOKE ALL ON FUNCTION partdist.dtx_reindex_outcomes(bigint,oid,bigint) FROM PUBLIC;

-- Replayed canonical outcomes win over delivery bookkeeping. A freshly
-- applied decision remains readable before the outcome cursor catches up.
-- An untimestamped COMMIT choice must never grant data visibility. Consensus
-- arbitration uses dtx_outcome after refreshing its complete committed bound.
CREATE OR REPLACE VIEW partdist.dtx_effective_decision AS
 SELECT dtxid,coord_gsid,verdict,commit_ts,participants,decided_plsn
 FROM partdist.dtx_outcome WHERE decided_plsn>0
 UNION ALL
 SELECT d.dtxid,d.coord_gsid,d.verdict,d.commit_ts,d.participants,d.decided_plsn
 FROM partdist.dtx_decision d
 WHERE d.decided_plsn>0
   AND NOT EXISTS(SELECT FROM partdist.dtx_outcome o WHERE o.dtxid=d.dtxid AND o.decided_plsn>0);
REVOKE ALL ON partdist.dtx_effective_decision FROM PUBLIC;

-- Positive outcomes are immutable facts from this replica's committed log,
-- including after FORGET. The existing inquiry caller tries all coordinator
-- replicas, so no peer SQL row is fabricated here and no recursive peer RPC
-- is needed. Absence on one replica is UNKNOWN, never an inferred ABORT or
-- an authoritative absence based only on an old leader's local term.
CREATE OR REPLACE FUNCTION partdist.dtx_peek(p_coord_gsid bigint,p_dtxid bigint)
RETURNS TABLE(verdict integer,commit_ts bigint)
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE local_oid oid; bound bigint; known partdist.dtx_outcome; matches boolean; native_outcome record;
BEGIN
 IF coalesce(p_coord_gsid,0)<=0 OR coalesce(p_dtxid,0)<=0 THEN RETURN; END IF;
 SELECT si.local_oid INTO local_oid FROM partdist.shard_identity si
  WHERE si.global_shard_id=p_coord_gsid;
 IF NOT FOUND THEN RETURN; END IF;
 -- Inspect native sealed history before considering legacy locators. Only
 -- a positive kind-10 final grants visibility; kind 7/8/9 remains unknown.
 SELECT * INTO native_outcome FROM partdist.dtx_driver_outcome_committed(p_coord_gsid,p_dtxid);
 IF FOUND THEN
  IF native_outcome.decided_plsn>0 THEN
   RETURN QUERY SELECT native_outcome.verdict::integer,native_outcome.commit_ts;
  END IF;
  RETURN;
 END IF;
 -- A positive immutable decision need not wait for an unrelated outcome
 -- replay writer. The SQL row is only a locator: independently re-read its
 -- committed descriptor and exact ParWAL payload before granting visibility.
 -- No cached SQL row, chosen-but-untimestamped COMMIT or uncommitted tail is
 -- sufficient. Missing outcomes still take the complete replay path below.
 SELECT o.* INTO known FROM partdist.dtx_outcome o
  WHERE o.dtxid=p_dtxid AND o.coord_gsid=p_coord_gsid AND o.decided_plsn>0;
 IF FOUND THEN
  -- committed_data pins the group for this transaction and independently
  -- checks that the requested PLSN is inside the complete committed prefix.
  -- Do not reopen/recover the same journal solely to obtain a second bound;
  -- the descriptor and its bound must come from this one guarded read.
  SELECT coalesce(bool_and(d.kind=2 AND d.dtxid=p_dtxid AND d.coord_gsid=p_coord_gsid
           AND d.verdict=known.verdict AND d.commit_ts=known.commit_ts
           AND d.participants IS NOT DISTINCT FROM known.participants),false) INTO matches
   FROM partdist.pg_raft_group_committed_data(p_coord_gsid,known.decided_plsn-1,known.decided_plsn) e
   CROSS JOIN LATERAL partdist.partwal_read_dtx_record_required(
    local_oid,e.plsn,e.info,e.flags,decode(e.record_hex,'hex')) d;
  IF matches IS DISTINCT FROM true THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='transaction outcome does not match its committed descriptor and ParWAL';
  END IF;
  RETURN QUERY SELECT known.verdict::integer,known.commit_ts;
  RETURN;
 END IF;
 -- Missing locators still require full replay through a durable boundary.
 bound:=partdist.pg_raft_group_committed_plsn(p_coord_gsid);
 IF bound IS NULL OR bound<0 THEN RETURN; END IF;
 -- A concurrent projector may hold this row through transaction end.
 -- Missing evidence on this replica is UNKNOWN. An inquiry can try another
 -- current member while the writer completes; recovery writers still wait.
 IF EXISTS(SELECT FROM partdist.dtx_outcome_replay WHERE coord_gsid=p_coord_gsid AND plsn<bound)
    AND NOT EXISTS(SELECT FROM partdist.dtx_outcome_replay WHERE coord_gsid=p_coord_gsid
                   FOR UPDATE SKIP LOCKED) THEN RETURN; END IF;
 PERFORM partdist.dtx_reindex_outcomes(p_coord_gsid,local_oid,bound);
 RETURN QUERY SELECT o.verdict::integer,o.commit_ts FROM partdist.dtx_outcome o
  WHERE o.dtxid=p_dtxid AND o.coord_gsid=p_coord_gsid AND o.decided_plsn>0;
END $fn$;
COMMENT ON FUNCTION partdist.dtx_peek(bigint,bigint) IS
 'Return a positive canonical terminal outcome, including its original timestamp after FORGET, from any healthy coordinator replica. Missing outcome is unknown; no decision is written and no peer delivery row is manufactured.';

-- Network inquiries bind the contacted endpoint to locally committed RNI,
-- not just DNS, a superuser password or the existence of a decision table.
CREATE OR REPLACE FUNCTION partdist.dtx_peek_identity(
 p_identity jsonb,p_coord bigint,p_dtxid bigint)
RETURNS TABLE(verdict integer,commit_ts bigint)
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE own jsonb;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='identity-bound transaction inquiry requires the internal administrator';
 END IF;
 own:=partdist.pg_raft_node_identity_status();
 IF p_identity IS NULL OR jsonb_typeof(p_identity)<>'object'
    OR (SELECT count(*) FROM jsonb_object_keys(p_identity))<>4
    OR NOT(p_identity ?& ARRAY['cluster_uuid','node_id','system_identifier','incarnation'])
    OR own->>'state' IS DISTINCT FROM 'active' OR NOT(own @> p_identity) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='transaction inquiry endpoint identity differs from committed registration';
 END IF;
 RETURN QUERY SELECT d.verdict,d.commit_ts FROM partdist.dtx_peek(p_coord,p_dtxid) d;
END $fn$;
REVOKE ALL ON FUNCTION partdist.dtx_peek_identity(jsonb,bigint,bigint) FROM PUBLIC;

-- Rebuild the delivery indexes only from committed outcomes. Preserve newer
-- apply rows beyond this bound, and never treat a cached SQL row as a decision.
CREATE OR REPLACE FUNCTION partdist.dtx_reindex_committed(
    p_coord bigint,p_oid oid,p_upto bigint) RETURNS void
LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE from_plsn bigint;
BEGIN
    PERFORM partdist.dtx_reindex_outcomes(p_coord,p_oid,p_upto);
    INSERT INTO partdist.dtx_decision_replay(coord_gsid) VALUES(p_coord) ON CONFLICT DO NOTHING;
    SELECT plsn INTO STRICT from_plsn FROM partdist.dtx_decision_replay
      WHERE coord_gsid=p_coord FOR UPDATE;
    IF from_plsn>p_upto THEN
        RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='delivery replay cursor exceeds committed history';
    END IF;
    -- A conflicting coordinator cannot be repaired by overwriting another
    -- group's transaction. The canonical outcome index has the same invariant.
    IF EXISTS(SELECT FROM partdist.dtx_outcome o JOIN partdist.dtx_decision d USING(dtxid)
              WHERE o.coord_gsid=p_coord AND d.coord_gsid<>p_coord)
       OR EXISTS(SELECT FROM partdist.dtx_outcome o JOIN partdist.dtx_commit_decided d USING(dtxid)
              WHERE o.coord_gsid=p_coord AND d.coord_gsid<>p_coord) THEN
        RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='delivery projection changes transaction coordinator';
    END IF;
    INSERT INTO partdist.dtx_commit_decided(dtxid,coord_gsid,participants,decided_plsn)
      SELECT o.dtxid,o.coord_gsid,o.participants,o.chosen_plsn FROM partdist.dtx_outcome o
      WHERE o.coord_gsid=p_coord AND o.chosen_plsn>0 AND o.forgotten_plsn=0
        AND NOT EXISTS(SELECT FROM partdist.dtx_commit_decided d WHERE d.dtxid=o.dtxid
          AND d.coord_gsid=o.coord_gsid AND d.participants IS NOT DISTINCT FROM o.participants
          AND d.decided_plsn=o.chosen_plsn)
      ON CONFLICT(dtxid) DO UPDATE SET participants=EXCLUDED.participants,
        decided_plsn=EXCLUDED.decided_plsn;
    INSERT INTO partdist.dtx_decision(dtxid,coord_gsid,verdict,commit_ts,participants,decided_plsn)
      SELECT o.dtxid,o.coord_gsid,o.verdict,o.commit_ts,o.participants,o.decided_plsn
      FROM partdist.dtx_outcome o WHERE o.coord_gsid=p_coord AND o.decided_plsn>0 AND o.forgotten_plsn=0
        AND NOT EXISTS(SELECT FROM partdist.dtx_decision d WHERE d.dtxid=o.dtxid
          AND d.coord_gsid=o.coord_gsid AND d.verdict=o.verdict AND d.commit_ts=o.commit_ts
          AND d.participants IS NOT DISTINCT FROM o.participants AND d.decided_plsn=o.decided_plsn)
      ON CONFLICT(dtxid) DO UPDATE SET verdict=EXCLUDED.verdict,commit_ts=EXCLUDED.commit_ts,
        participants=EXCLUDED.participants,decided_plsn=EXCLUDED.decided_plsn,acked='{}'::bigint[];
    -- The anti-joins avoid touching identical rows, preserving verified ACKs
    -- and avoiding locks held by unrelated delivery work. Changed rows lose
    -- their ACKs: delivery must confirm the original canonical participants.
    DELETE FROM partdist.dtx_decision d WHERE d.coord_gsid=p_coord AND d.decided_plsn<=p_upto
      AND NOT EXISTS(SELECT FROM partdist.dtx_outcome o WHERE o.dtxid=d.dtxid
        AND o.coord_gsid=p_coord AND o.decided_plsn>0 AND o.forgotten_plsn=0);
    DELETE FROM partdist.dtx_commit_decided d WHERE d.coord_gsid=p_coord AND d.decided_plsn<=p_upto
      AND NOT EXISTS(SELECT FROM partdist.dtx_outcome o WHERE o.dtxid=d.dtxid
        AND o.coord_gsid=p_coord AND o.chosen_plsn>0 AND o.forgotten_plsn=0);
    UPDATE partdist.dtx_decision_replay SET plsn=p_upto WHERE coord_gsid=p_coord AND plsn<>p_upto;
END $$;
CREATE TABLE IF NOT EXISTS partdist.dtx_coord_tx (
    dtxid bigint PRIMARY KEY,
    coord_gsid bigint NOT NULL,
    phase text NOT NULL DEFAULT 'OPEN' CHECK (phase IN ('OPEN','PREPARE','ABORT')),
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS partdist.dtx_coord_branch (
    dtxid bigint NOT NULL REFERENCES partdist.dtx_coord_tx(dtxid),
    gid text NOT NULL,
    hostname text NOT NULL,
    port integer NOT NULL,
    gsids bigint[] NOT NULL CHECK (cardinality(gsids) > 0),
    vote boolean,
    PRIMARY KEY(dtxid,gid)
);
CREATE TABLE IF NOT EXISTS partdist.dtx_dispatch_cursor (
    singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),
    last_id bigint NOT NULL DEFAULT 0
);
-- Retry positions are independent scheduling hints. Upgrading an old catalog
-- starts each new scan at zero without changing any decision or receipt.
DO $cursor_upgrade$
BEGIN
 IF (SELECT count(*) FROM pg_attribute WHERE attrelid='partdist.dtx_dispatch_cursor'::regclass
      AND attname IN ('last_rejected_id','last_chosen_id','last_driver_id') AND NOT attisdropped) <> 3 THEN
  ALTER TABLE partdist.dtx_dispatch_cursor
    ADD COLUMN IF NOT EXISTS last_rejected_id bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS last_chosen_id bigint NOT NULL DEFAULT 0,
    ADD COLUMN IF NOT EXISTS last_driver_id bigint NOT NULL DEFAULT 0;
 END IF;
END $cursor_upgrade$;
-- Delivery scheduling only, never an outcome or FORGET certificate. Older
-- presumed ABORT records may legitimately have no participant set and must
-- retain their canonical history. Replaying those records in a tight loop
-- must not starve the client prepare/decision requests that share the log.
-- A missing/rolled-back hint merely causes an earlier idempotent delivery.
CREATE TABLE IF NOT EXISTS partdist.dtx_dispatch_retry (
    dtxid bigint PRIMARY KEY CHECK(dtxid>0),
    coord_gsid bigint NOT NULL CHECK(coord_gsid>0),
    decided_plsn bigint NOT NULL CHECK(decided_plsn>0),
    next_attempt timestamptz NOT NULL
);
REVOKE ALL ON partdist.dtx_dispatch_retry FROM PUBLIC;
-- Reinstalling functions must not lock the existing dispatcher cursor for
-- the duration of an unrelated in-flight RPC. Its committed visible row is
-- sufficient; ON CONFLICT still handles concurrent first initialization.
INSERT INTO partdist.dtx_dispatch_cursor(singleton)
SELECT true WHERE NOT EXISTS(SELECT FROM partdist.dtx_dispatch_cursor WHERE singleton)
ON CONFLICT DO NOTHING;

CREATE OR REPLACE FUNCTION partdist.dtx_rpc(text,integer,text) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_rpc' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_tso_rpc(text) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_tso_rpc' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_self(text) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_self' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_wait_votes(bigint,integer) RETURNS text
AS '$libdir/pg_partdist', 'partdist_dtx_wait_votes' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_commit_ts() RETURNS bigint
AS '$libdir/pg_partdist', 'partdist_dtx_commit_ts' LANGUAGE c VOLATILE;
CREATE OR REPLACE FUNCTION partdist.dtx_pending_exists(bigint) RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_dtx_pending_exists' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.shard_is_prepared(oid,bigint) RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_shard_is_prepared' LANGUAGE c STRICT VOLATILE;
COMMENT ON FUNCTION partdist.shard_clog_status(oid,bigint) IS
    'Shard-local clog: 0=IN_PROGRESS (including prepared transactions), 2=COMMITTED, 3=ABORTED. Two-phase membership is independent; numeric codes retain the existing disk format.';
CREATE OR REPLACE FUNCTION partdist.dtx_branch_begin(text) RETURNS void
AS '$libdir/pg_partdist', 'partdist_dtx_branch_begin' LANGUAGE c STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.confirm_drop_catalog_task() RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_confirm_drop_catalog_task' LANGUAGE c VOLATILE;
REVOKE ALL ON FUNCTION partdist.confirm_drop_catalog_task() FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.dtx_branch_ready() RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_dtx_branch_ready' LANGUAGE c VOLATILE;
-- Original socket inventory is not a prepared vote or a SQL authority.
CREATE OR REPLACE FUNCTION partdist.dtx_branch_inventory() RETURNS jsonb
AS '$libdir/pg_partdist', 'partdist_dtx_branch_inventory' LANGUAGE c VOLATILE;
REVOKE ALL ON FUNCTION partdist.dtx_branch_inventory() FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.dtx_router_hooks_ready() RETURNS boolean
AS '$libdir/pg_partdist', 'partdist_dtx_router_hooks_ready' LANGUAGE c STABLE;
CREATE OR REPLACE FUNCTION partdist.dtx_driver_protocol_status() RETURNS jsonb
AS '$libdir/pg_partdist', 'partdist_dtx_driver_protocol_status' LANGUAGE c STABLE;
REVOKE ALL ON FUNCTION partdist.dtx_driver_protocol_status() FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.dtx_assert_standalone_add() RETURNS void
AS '$libdir/pg_partdist', 'partdist_dtx_assert_standalone_add' LANGUAGE c VOLATILE;
REVOKE ALL ON FUNCTION partdist.dtx_assert_standalone_add() FROM PUBLIC;
CREATE OR REPLACE PROCEDURE partdist.dtx_handoff() LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'dtx_handoff requires the pg_partdist utility hook';
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_route_claim(p_xid bigint, p_shard bigint)
RETURNS bigint LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $$
    INSERT INTO partdist.dtx_route AS r(gxid,coord_gsid) VALUES(p_xid,p_shard)
    ON CONFLICT(gxid) DO UPDATE SET coord_gsid=r.coord_gsid
    RETURNING coord_gsid
$$;

CREATE OR REPLACE FUNCTION partdist.dtx_enlist(p_xid bigint, p_coord bigint,
    p_gid text, p_host text, p_port integer, p_shards bigint[])
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE t partdist.dtx_coord_tx; old partdist.dtx_coord_branch;
BEGIN
    IF NOT EXISTS (SELECT FROM partdist.pg_raft_group_status()
                   WHERE group_id=p_coord AND state='leader') THEN
        RAISE EXCEPTION 'this node is not the coordinator shard leader';
    END IF;
    INSERT INTO partdist.dtx_coord_tx(dtxid,coord_gsid) VALUES(p_xid,p_coord)
    ON CONFLICT DO NOTHING;
    SELECT * INTO STRICT t FROM partdist.dtx_coord_tx WHERE dtxid=p_xid FOR UPDATE;
    IF partdist.pg_raft_dtx_driver_is_sealed(p_coord,p_xid) THEN
        RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original native driver participant set is already sealed',
            HINT='Resume the original sealed request; rolling back a SQL phase does not reopen the native participant set.';
    END IF;
    IF t.coord_gsid <> p_coord OR t.phase <> 'OPEN' THEN
        RAISE EXCEPTION 'coordinator changed or participant set already sealed';
    END IF;
    SELECT * INTO old FROM partdist.dtx_coord_branch WHERE dtxid=p_xid AND gid=p_gid;
    IF FOUND AND (old.hostname <> p_host OR old.port <> p_port OR
                  NOT (old.gsids <@ p_shards)) THEN
        RAISE EXCEPTION 'branch identity changed or shard set shrank';
    END IF;
    -- Branch readiness repeats enlistment. Keep the conflict row locked and
    -- write a new row version only when the registered shard array changes.
    INSERT INTO partdist.dtx_coord_branch(dtxid,gid,hostname,port,gsids)
    VALUES(p_xid,p_gid,p_host,p_port,p_shards)
    ON CONFLICT(dtxid,gid) DO UPDATE SET gsids=EXCLUDED.gsids
    WHERE dtx_coord_branch.gsids IS DISTINCT FROM EXCLUDED.gsids;
    RETURN true;
END $$;

-- Runs in an autonomous transaction. The row lock serializes enlistment and
-- sealing: after this commits, no new participant may silently join.
CREATE OR REPLACE FUNCTION partdist.dtx_seal(p_xid bigint)
RETURNS jsonb LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE t partdist.dtx_coord_tx; shards bigint[];
BEGIN
    SELECT * INTO STRICT t FROM partdist.dtx_coord_tx WHERE dtxid=p_xid FOR UPDATE;
    IF partdist.pg_raft_dtx_driver_is_sealed(t.coord_gsid,p_xid) THEN
        RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='sealed-driver transaction cannot use legacy participant sealing';
    END IF;
    IF t.phase='ABORT' THEN RAISE EXCEPTION 'transaction already aborted'; END IF;
    IF NOT EXISTS (SELECT FROM partdist.pg_raft_group_status()
                   WHERE group_id=t.coord_gsid AND state='leader') THEN
        RAISE EXCEPTION 'coordinator lost leadership before prepare';
    END IF;
    SELECT array_agg(DISTINCT s ORDER BY s) INTO shards
    FROM partdist.dtx_coord_branch b CROSS JOIN LATERAL unnest(b.gsids) s
    WHERE b.dtxid=p_xid;
    IF coalesce(cardinality(shards),0)=0 OR NOT t.coord_gsid=ANY(shards) THEN
        RAISE EXCEPTION 'coordinator has no complete participant set';
    END IF;
    IF t.phase<>'PREPARE' THEN
        UPDATE partdist.dtx_coord_tx SET phase='PREPARE' WHERE dtxid=p_xid;
    END IF;
    RETURN jsonb_build_object('coord',t.coord_gsid,'shards',to_jsonb(shards));
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_branch_command(p_xid bigint,p_gid text)
RETURNS text LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $$
BEGIN
    RETURN partdist.pg_raft_dtx_branch_command(p_xid,p_gid);
END;
$$;

CREATE OR REPLACE FUNCTION partdist.dtx_vote(p_xid bigint,p_gid text,p_ok boolean)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE phase_now text;
BEGIN
    SELECT phase INTO STRICT phase_now FROM partdist.dtx_coord_tx WHERE dtxid=p_xid FOR UPDATE;
    IF phase_now='ABORT' THEN RETURN false; END IF;
    IF p_ok AND phase_now <> 'PREPARE' THEN RAISE EXCEPTION 'unexpected prepare vote'; END IF;
    UPDATE partdist.dtx_coord_branch SET vote=p_ok
      WHERE dtxid=p_xid AND gid=p_gid AND (vote IS NULL OR vote=p_ok);
    IF NOT FOUND THEN RAISE EXCEPTION 'unknown branch or conflicting vote'; END IF;
    RETURN true;
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_votes(p_xid bigint)
RETURNS text LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $$
    SELECT CASE WHEN count(*)=0 THEN 'WAIT'
                WHEN bool_or(vote IS FALSE) THEN 'ABORT'
                WHEN count(*)=count(vote) AND bool_and(vote) THEN 'READY'
                ELSE 'WAIT' END
    FROM partdist.dtx_coord_branch WHERE dtxid=p_xid
$$;

-- A branch that ended with ERROR/ROLLBACK sends an immutable negative vote,
-- including before the router ever called COMMIT. Freeze its known set in a
-- separate committed transaction before the dispatcher writes Raft ABORT.
-- No timeout, missing vote, SQL index absence or client disconnect is itself
-- an abort authority. The normal durable decision path arbitrates COMMIT.
CREATE OR REPLACE FUNCTION partdist.dtx_rejected_plan(p_xid bigint)
RETURNS jsonb LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE t partdist.dtx_coord_tx; shards bigint[];
BEGIN
    SELECT * INTO t FROM partdist.dtx_coord_tx WHERE dtxid=p_xid FOR UPDATE;
    IF NOT FOUND OR NOT EXISTS(SELECT FROM partdist.dtx_coord_branch
                               WHERE dtxid=p_xid AND vote IS FALSE) THEN RETURN NULL; END IF;
    -- Former coordinators retain negative votes across leader/replica moves.
    -- Freezing a local registration grants no voting authority; the actual
    -- current leader alone may persist its decision through the normal path.
    IF EXISTS(SELECT FROM partdist.dtx_commit_decided WHERE dtxid=p_xid)
       OR EXISTS(SELECT FROM partdist.dtx_decision WHERE dtxid=p_xid AND verdict=1) THEN
        RAISE EXCEPTION USING ERRCODE='XX001', MESSAGE='negative branch vote conflicts with a COMMIT decision';
    END IF;
    SELECT array_agg(DISTINCT s ORDER BY s) INTO shards
    FROM partdist.dtx_coord_branch b CROSS JOIN LATERAL unnest(b.gsids) s
    WHERE b.dtxid=p_xid;
    IF coalesce(cardinality(shards),0)=0 THEN
        RAISE EXCEPTION 'rejected transaction has no enrolled shard';
    END IF;
    IF NOT t.coord_gsid=ANY(shards) THEN
        -- Claiming the first-shard route and enrolling its branch are separate
        -- RPCs. A different enrolled branch can already have voted against
        -- the transaction when the first enlistment fails. Include the exact
        -- claimed coordinator in the ABORT record, without fabricating a vote.
        IF partdist.dtx_tso_rpc(format(
            'SELECT coord_gsid FROM partdist.dtx_route WHERE gxid=%s',p_xid))
            IS DISTINCT FROM t.coord_gsid::text THEN
            RAISE EXCEPTION 'rejected transaction lacks its original first-shard route';
        END IF;
        SELECT array_agg(s ORDER BY s) INTO shards
          FROM unnest(array_append(shards,t.coord_gsid)) AS u(s);
    END IF;
    UPDATE partdist.dtx_coord_tx SET phase='ABORT' WHERE dtxid=p_xid;
    RETURN jsonb_build_object('coord',t.coord_gsid,'shards',to_jsonb(shards));
END $$;
REVOKE ALL ON FUNCTION partdist.dtx_rejected_plan(bigint) FROM PUBLIC;

-- The only normal-path prepare driver. The router forwards one client COMMIT
-- here; it neither passes a participant list nor collects the prepare votes.
CREATE OR REPLACE FUNCTION partdist.dtx_record_commit(p_coord bigint,p_xid bigint,
    p_shards bigint[],p_cts bigint) RETURNS bigint
AS '$libdir/pg_raft','pg_raft_dtx_record_commit' LANGUAGE C VOLATILE
SET search_path=pg_catalog,partdist;

-- Also used after a crash between durable COMMIT and timestamp attachment.
-- No failure here can change the already chosen COMMIT into ABORT.
CREATE OR REPLACE FUNCTION partdist.dtx_complete_commit(p_xid bigint)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE d partdist.dtx_commit_decided; cts bigint;
BEGIN
    SELECT commit_ts INTO cts FROM partdist.dtx_effective_decision WHERE dtxid=p_xid AND verdict=1;
    IF FOUND THEN RETURN cts; END IF;
    SELECT * INTO STRICT d FROM partdist.dtx_commit_decided WHERE dtxid=p_xid;
    IF NOT EXISTS(SELECT FROM partdist.pg_raft_group_status()
                  WHERE group_id=d.coord_gsid AND state='leader') THEN
        RAISE EXCEPTION 'coordinator lost leadership before timestamp attachment';
    END IF;
    cts:=partdist.dtx_commit_ts();
    -- The caller runs on the first shard in its own control transaction.
    -- Complete under that request's deadline and commit before ReadyForQuery.
    RETURN partdist.dtx_record_commit(d.coord_gsid,p_xid,d.participants,cts);
END $$;

CREATE OR REPLACE FUNCTION partdist.dtx_coordinate(p_xid bigint)
RETURNS bigint LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE plan jsonb; coord bigint; shards bigint[]; votes text; cts bigint;
        timeout_ms integer;
BEGIN
    -- A retry must return the same timestamp, never allocate a second one.
    SELECT commit_ts INTO cts FROM partdist.dtx_effective_decision WHERE dtxid=p_xid AND verdict=1;
    IF FOUND THEN RETURN cts; END IF;
    IF EXISTS(SELECT FROM partdist.dtx_commit_decided WHERE dtxid=p_xid) THEN
        RETURN partdist.dtx_complete_commit(p_xid);
    END IF;
    plan:=partdist.dtx_self(format('SELECT partdist.dtx_seal(%s)',p_xid))::jsonb;
    coord:=(plan->>'coord')::bigint;
    SELECT array_agg(x::bigint) INTO shards FROM jsonb_array_elements_text(plan->'shards') x;
    SELECT coalesce((SELECT setting::integer FROM pg_settings
                     WHERE name='shardpg.prepare_timeout_ms'),30000) INTO timeout_ms;
    -- Keep one scoped control socket for the vote barrier. Each poll is still
    -- a separate committed transaction, so concurrent durable votes become
    -- visible even if the parent uses a repeatable-read snapshot. Connection
    -- failure never triggers transparent reconnect/re-execution.
    -- The participant vote deadline starts after the prepare command is published.
    votes:=partdist.dtx_wait_votes(p_xid,timeout_ms);
    IF votes IS DISTINCT FROM 'READY' THEN
        PERFORM partdist.dtx_self(format('SELECT partdist.dtx_decide(%s,%s,2,%L::bigint[],0)',
                                        coord,p_xid,shards));
        RAISE EXCEPTION 'participant prepare failed or timed out';
    END IF;
    IF partdist.dtx_self(format('SELECT partdist.dtx_choose_commit(%s,%s,%L::bigint[])',
                                coord,p_xid,shards))::integer IS DISTINCT FROM 1 THEN
        RAISE EXCEPTION 'coordinator rejected COMMIT decision';
    END IF;
    -- The autonomous request above has committed kind 6 to a quorum BEFORE
    -- asking TSO. Only the subsequent timestamped record may be broadcast.
    RETURN partdist.dtx_complete_commit(p_xid);
END $$;

-- PREPARE registration must include the coordinator before the native prepare
-- WAL is durable, including the window before its vote is delivered.
CREATE OR REPLACE FUNCTION partdist.dtx_note_participant(p_dtxid bigint,p_gid text,p_gsids bigint[])
RETURNS boolean LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $$
    INSERT INTO partdist.dtx_participant(dtxid,gid,gsids,coord_gsid)
    VALUES(p_dtxid,p_gid,p_gsids,
           CASE WHEN left(p_gid,11)='shardpg_fc_' THEN split_part(p_gid,'_',4)::bigint END)
    ON CONFLICT(dtxid,gid) DO UPDATE SET gsids=EXCLUDED.gsids,
      coord_gsid=coalesce(EXCLUDED.coord_gsid,partdist.dtx_participant.coord_gsid),noted_at=now()
    RETURNING true
$$;

CREATE OR REPLACE FUNCTION partdist.dtx_finish_decision(p_xid bigint,p_coord bigint,
    p_verdict integer,p_cts bigint)
RETURNS boolean LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE b record;
BEGIN
    IF p_verdict NOT IN (1,2) OR (p_verdict=1 AND p_cts<=0) THEN
        RAISE EXCEPTION 'invalid terminal decision';
    END IF;
    IF EXISTS(SELECT FROM partdist.dtx_participant WHERE dtxid=p_xid
              AND coord_gsid IS DISTINCT FROM p_coord) THEN
        RAISE EXCEPTION 'decision came from a different coordinator';
    END IF;
    PERFORM partdist.dtx_apply_decision(p_xid,p_verdict,p_cts);
    IF partdist.dtx_pending_exists(p_xid) THEN RETURN false; END IF;
    -- Registration is a locator only. Native sealed branches, including a
    -- catalog-only driver, remain discoverable after that SQL row is lost.
    -- The core's original GXACT verifier still authorizes each completion.
    FOR b IN
        SELECT p.gid FROM partdist.dtx_participant p
        JOIN pg_prepared_xacts x USING(gid)
        WHERE p.dtxid=p_xid AND x.database=current_database()
        UNION
        SELECT x.gid FROM pg_prepared_xacts x
        WHERE x.database=current_database()
          AND x.gid ~ format('^shardpg_fc_%s_%s_[1-9][0-9]*$',p_xid,p_coord)
    LOOP
        BEGIN
            PERFORM partdist.dtx_self(format('%s PREPARED %L',
                        CASE WHEN p_verdict=1 THEN 'COMMIT' ELSE 'ROLLBACK' END,b.gid));
        EXCEPTION WHEN OTHERS THEN
            -- Another recovery worker may already have finished it. An actual
            -- failure remains queued; never acknowledge on connection failure.
            IF EXISTS(SELECT FROM pg_prepared_xacts WHERE gid=b.gid) THEN RETURN false; END IF;
        END;
    END LOOP;
    RETURN true;
END $$;

-- Run on coordinator leaders, outside the client request. The Raft-replicated
-- decision is the outbox: leadership changes need no router-local queue.
-- Rejected registrations may also be forwarded by former coordinators. Bind
-- that request to the exact node incarnation in committed address history
-- before allowing any decision on the receiver.
CREATE OR REPLACE FUNCTION partdist.dtx_rejected_decide(
    p_identity jsonb,p_coord bigint,p_xid bigint,p_shards bigint[])
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE actual jsonb;
BEGIN
    IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
        RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='rejected decision requires the internal administrator';
    END IF;
    actual:=partdist.pg_raft_node_identity_status();
    IF p_identity IS NULL OR jsonb_typeof(p_identity) IS DISTINCT FROM 'object'
       OR NOT(p_identity ?& ARRAY['cluster_uuid','node_id','system_identifier','incarnation'])
       OR (SELECT count(*) FROM jsonb_object_keys(p_identity))<>4
       OR actual->>'state' IS DISTINCT FROM 'active' OR NOT(actual @> p_identity)
       OR coalesce(p_coord,0)<=0 OR coalesce(p_xid,0)<=0
       OR coalesce(cardinality(p_shards),0)=0 OR (p_coord=ANY(p_shards)) IS DISTINCT FROM true
       OR array_position(p_shards,NULL) IS NOT NULL THEN
        RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='rejected decision endpoint identity or original transaction differs';
    END IF;
    RETURN partdist.dtx_decide(p_coord,p_xid,2,p_shards,0);
END $$;
REVOKE ALL ON FUNCTION partdist.dtx_rejected_decide(jsonb,bigint,bigint,bigint[]) FROM PUBLIC;

-- Decision fanout is bound to committed node incarnations, never node_map.
-- The sender proves the canonical decision; the receiver retains native and
-- per-shard completion checks. This wrapper cannot grant voting membership.
CREATE OR REPLACE FUNCTION partdist.dtx_finish_decision_identity(
 p_identity jsonb,p_xid bigint,p_coord bigint,p_verdict integer,p_cts bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE actual jsonb;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='decision delivery requires the internal administrator';
 END IF;
 actual:=partdist.pg_raft_node_identity_status();
 IF p_identity IS NULL OR jsonb_typeof(p_identity) IS DISTINCT FROM 'object'
    OR NOT(p_identity ?& ARRAY['cluster_uuid','node_id','system_identifier','incarnation'])
    OR (SELECT count(*) FROM jsonb_object_keys(p_identity))<>4
    OR actual->>'state' IS DISTINCT FROM 'active' OR NOT(actual @> p_identity)
    OR coalesce(p_xid,0)<=0 OR coalesce(p_coord,0)<=0
    OR p_verdict IS NULL OR p_verdict NOT IN (1,2)
    OR p_cts IS NULL OR (p_verdict=1 AND p_cts<=0) OR (p_verdict=2 AND p_cts<>0) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='decision delivery endpoint identity or terminal decision differs';
 END IF;
 RETURN partdist.dtx_finish_decision(p_xid,p_coord,p_verdict,p_cts);
END $fn$;
REVOKE ALL ON FUNCTION partdist.dtx_finish_decision_identity(jsonb,bigint,bigint,integer,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.dtx_deliver_terminal(
 p_xid bigint,p_coord bigint,p_verdict integer,p_cts bigint)
RETURNS TABLE(delivered integer,complete boolean) LANGUAGE plpgsql VOLATILE
SET search_path=pg_catalog,partdist AS $fn$
DECLARE registered jsonb; expected jsonb; reply text; inventory jsonb; active_count integer:=0;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='decision fanout requires the internal administrator';
 END IF;
 inventory:=partdist.pg_raft_registered_node_identities();
 -- A lagging local control prefix must not let a former coordinator forget
 -- an enrolled endpoint that is absent from its current identity view. A
 -- retired node cannot retain a live registration under the drain protocol.
 IF EXISTS(SELECT FROM partdist.dtx_coord_branch b WHERE b.dtxid=p_xid
     AND NOT EXISTS(SELECT FROM jsonb_array_elements(inventory) x
         WHERE x->>'state'='active' AND x->>'hostname'=b.hostname
           AND (x->>'port')::integer=b.port)) THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE='decision identity inventory does not cover every original enrolled endpoint',
   HINT='Retain the original registration and recover the committed control identity history before retrying delivery.';
 END IF;
 delivered:=0;complete:=true;
 FOR registered IN SELECT value FROM jsonb_array_elements(inventory) LOOP
  IF registered->>'state'='retired' OR registered->>'state'='staging' THEN CONTINUE; END IF;
  IF registered->>'state' IS DISTINCT FROM 'active'
     OR coalesce(registered->>'hostname','')=''
     OR coalesce((registered->>'port')::integer,0) NOT BETWEEN 1 AND 65535 THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='decision fanout requires the complete committed active address inventory';
  END IF;
  active_count:=active_count+1;
  expected:=jsonb_build_object('cluster_uuid',registered->>'cluster_uuid',
   'node_id',(registered->>'node_id')::integer,'system_identifier',registered->>'system_identifier',
   'incarnation',registered->>'incarnation');
  BEGIN
   reply:=partdist.dtx_rpc(registered->>'hostname',(registered->>'port')::integer,
    format('SELECT partdist.dtx_finish_decision_identity(%L::jsonb,%s,%s,%s,%s)',
     expected,p_xid,p_coord,p_verdict,p_cts));
   IF reply='t' THEN delivered:=delivered+1; ELSE complete:=false; END IF;
  EXCEPTION WHEN OTHERS THEN
   complete:=false;
   RAISE LOG 'VACU transaction % delivery to node % awaits retry (SQLSTATE %): %',
    p_xid,registered->>'node_id',SQLSTATE,SQLERRM;
  END;
 END LOOP;
 IF active_count=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='decision fanout has no committed active nodes';
 END IF;
 RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION partdist.dtx_deliver_terminal(bigint,bigint,integer,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.dtx_dispatch()
RETURNS integer LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $$
DECLARE d record; n record; delivered integer:=0; result text; complete boolean;
        cursor_id bigint; rejected_cursor bigint; chosen_cursor bigint; remote_detail text;
        rejected jsonb; rejected_shards bigint[]; target record;
        registered jsonb; expected_identity jsonb; canonical record; delivery record;
BEGIN
    IF NOT pg_try_advisory_xact_lock(1936745540,1) THEN RETURN 0; END IF;
    -- Autonomous refresh releases its index locks before timestamp completion
    -- makes another local RPC. It also repairs indexes lost after quorum commit.
    FOR d IN SELECT group_id FROM partdist.pg_raft_group_status()
             WHERE state='leader' AND group_id>0
    LOOP
        BEGIN
            PERFORM partdist.dtx_self(format('SELECT partdist.dtx_refresh(%s)',d.group_id));
        EXCEPTION WHEN OTHERS THEN NULL;
        END;
    END LOOP;
    delivered:=delivered+partdist.dtx_dispatch_driver_terminals();
    SELECT last_id,last_rejected_id,last_chosen_id INTO STRICT cursor_id,rejected_cursor,chosen_cursor
      FROM partdist.dtx_dispatch_cursor WHERE singleton;
    -- The client can abort before sealing or can fail during a read. Those
    -- branches never enter PREPARE, but their independent negative votes
    -- still need a durable terminal decision and ordinary dispatch cleanup.
    FOR d IN SELECT t.dtxid FROM partdist.dtx_coord_tx t
             WHERE EXISTS(SELECT FROM partdist.dtx_coord_branch b
                 WHERE b.dtxid=t.dtxid AND b.vote IS FALSE)
               -- Existing terminal locators go through the canonical proof
               -- and delivery loop below. Re-arbitrating their negative vote
               -- needlessly requires a new leader barrier before cleanup.
               -- The locator alone never authorizes delivery or deletion.
               AND NOT EXISTS(SELECT FROM partdist.dtx_outcome o
                   WHERE o.dtxid=t.dtxid AND o.coord_gsid=t.coord_gsid
                     AND o.decided_plsn>0)
             ORDER BY (t.dtxid <= rejected_cursor),t.dtxid LIMIT 1
    LOOP
        UPDATE partdist.dtx_dispatch_cursor SET last_rejected_id=d.dtxid WHERE singleton;
        BEGIN
            rejected:=partdist.dtx_self(format(
                'SELECT coalesce(partdist.dtx_rejected_plan(%s)::text,''null'')',d.dtxid))::jsonb;
            IF rejected IS NULL OR rejected='null'::jsonb THEN CONTINUE; END IF;
            SELECT array_agg(x::bigint) INTO rejected_shards
              FROM jsonb_array_elements_text(rejected->'shards') x;
            SELECT addr.node_id,addr.hostname,addr.port INTO STRICT target
              FROM partdist.partition_map p JOIN partdist.node_map addr ON addr.node_id=p.primary_node
              WHERE p.partition_id=(rejected->>'coord')::oid AND addr.status='active';
            registered:=partdist.pg_raft_registered_node_identity(target.node_id);
            IF registered->>'state' IS DISTINCT FROM 'active'
               OR registered->>'hostname' IS DISTINCT FROM target.hostname
               OR registered->>'port' IS DISTINCT FROM target.port::text THEN
                RAISE EXCEPTION 'rejected transaction route differs from committed node identity';
            END IF;
            expected_identity:=jsonb_build_object('cluster_uuid',registered->>'cluster_uuid',
                'node_id',target.node_id,'system_identifier',registered->>'system_identifier',
                'incarnation',registered->>'incarnation');
            result:=partdist.dtx_rpc(target.hostname,target.port,
                format('SELECT partdist.dtx_rejected_decide(%L::jsonb,%s,%s,%L::bigint[])',
                       expected_identity,(rejected->>'coord')::bigint,d.dtxid,rejected_shards));
            IF result IS DISTINCT FROM '2' THEN
                RAISE EXCEPTION 'rejected transaction did not acquire a durable ABORT decision';
            END IF;
            IF target.node_id<>current_setting('pg_raft.node_id')::integer THEN
                -- The old coordinator must not propose into its retired
                -- replica. The reply above follows current-term quorum and
                -- terminal-slot arbitration on the new leader. A lost reply
                -- retains the original registration and votes for retry.
                SELECT * INTO STRICT delivery FROM partdist.dtx_deliver_terminal(
                    d.dtxid,(rejected->>'coord')::bigint,2,0);
                complete:=delivery.complete;delivered:=delivered+delivery.delivered;
                IF complete THEN
                    -- Keep the local retry source if route removal fails or
                    -- its reply is lost. The exact deletion is idempotent.
                    result:=partdist.dtx_tso_rpc(format(
                        'WITH removed AS (DELETE FROM partdist.dtx_route WHERE gxid=%s AND coord_gsid=%s RETURNING 1) SELECT true',
                        d.dtxid,(rejected->>'coord')::bigint));
                    IF result IS DISTINCT FROM 't' THEN
                        RAISE EXCEPTION 'former coordinator could not confirm original route cleanup';
                    END IF;
                    DELETE FROM partdist.dtx_coord_branch WHERE dtxid=d.dtxid;
                    DELETE FROM partdist.dtx_coord_tx WHERE dtxid=d.dtxid;
                END IF;
            END IF;
        EXCEPTION WHEN OTHERS THEN
            -- Phase/negative votes and any independently durable decision
            -- survive this retry. Never delete evidence or overwrite COMMIT.
            GET STACKED DIAGNOSTICS remote_detail = PG_EXCEPTION_DETAIL;
            RAISE LOG 'VACU rejected transaction % awaits durable ABORT (SQLSTATE %): %',
                d.dtxid,SQLSTATE,SQLERRM USING DETAIL = coalesce(remote_detail,'');
        END;
    END LOOP;
    FOR d IN SELECT dd.dtxid FROM partdist.dtx_outcome dd
             JOIN partdist.pg_raft_group_status() g ON g.group_id=dd.coord_gsid
             WHERE g.state='leader' AND dd.chosen_plsn>0 AND dd.decided_plsn=0
             ORDER BY (dd.dtxid <= chosen_cursor),dd.dtxid LIMIT 1
    LOOP
        UPDATE partdist.dtx_dispatch_cursor SET last_chosen_id=d.dtxid WHERE singleton;
        BEGIN
            PERFORM partdist.dtx_self(format('SELECT partdist.dtx_complete_commit(%s)',d.dtxid));
        EXCEPTION WHEN OTHERS THEN
            -- TSO unavailable: retain COMMIT and retry; never broadcast ts=0.
            NULL;
        END;
    END LOOP;
    FOR d IN SELECT dd.* FROM partdist.dtx_outcome dd
             JOIN partdist.pg_raft_group_status() g ON g.group_id=dd.coord_gsid
             LEFT JOIN partdist.dtx_dispatch_retry retry ON retry.dtxid=dd.dtxid
             WHERE (g.state='leader' OR EXISTS(SELECT FROM partdist.dtx_coord_tx t
                    WHERE t.dtxid=dd.dtxid AND t.coord_gsid=dd.coord_gsid))
               AND dd.decided_plsn>0
               AND (dd.forgotten_plsn=0 OR EXISTS
                    (SELECT FROM partdist.dtx_coord_tx t WHERE t.dtxid=dd.dtxid))
               AND (retry.dtxid IS NULL OR retry.coord_gsid<>dd.coord_gsid
                    OR retry.decided_plsn<>dd.decided_plsn
                    OR retry.next_attempt<=clock_timestamp()
                    OR EXISTS(SELECT FROM partdist.dtx_coord_tx t WHERE t.dtxid=dd.dtxid))
             ORDER BY EXISTS(SELECT FROM partdist.dtx_coord_tx t WHERE t.dtxid=dd.dtxid) DESC,
                      (dd.dtxid <= cursor_id),dd.dtxid LIMIT 1
    LOOP
        UPDATE partdist.dtx_dispatch_cursor SET last_id=d.dtxid WHERE singleton;
        BEGIN
            -- A former coordinator still owns its local registration/votes.
            -- Its successor cannot delete those rows. Re-delivery of a positive
            -- immutable outcome is safe on either node, but only after checking
            -- the original committed descriptor and ParWAL, never just this SQL
            -- locator. No new decision/CTS or data-group proposal is made here.
            SELECT * INTO canonical FROM partdist.dtx_peek(d.coord_gsid,d.dtxid);
            IF NOT FOUND OR canonical.verdict IS DISTINCT FROM d.verdict::integer
               OR canonical.commit_ts IS DISTINCT FROM d.commit_ts THEN
                RAISE EXCEPTION USING ERRCODE='XX001',
                    MESSAGE='coordinator delivery locator differs from its canonical committed decision';
            END IF;
            SELECT * INTO STRICT delivery FROM partdist.dtx_deliver_terminal(
                d.dtxid,d.coord_gsid,d.verdict::integer,d.commit_ts);
            complete:=delivery.complete;delivered:=delivered+delivery.delivered;
            IF complete THEN
                BEGIN
                    result:=partdist.dtx_tso_rpc(format(
                        'WITH removed AS (DELETE FROM partdist.dtx_route WHERE gxid=%s AND coord_gsid=%s RETURNING 1) SELECT true',
                        d.dtxid,d.coord_gsid));
                    IF result IS DISTINCT FROM 't' THEN
                        RAISE EXCEPTION 'original route cleanup outcome is unknown';
                    END IF;
                    DELETE FROM partdist.dtx_coord_branch WHERE dtxid=d.dtxid;
                    DELETE FROM partdist.dtx_coord_tx WHERE dtxid=d.dtxid;
                EXCEPTION WHEN OTHERS THEN
                    -- Keep the original retry source until route removal is
                    -- confirmed. The canonical decision is never rolled back.
                    complete:=false;
                    RAISE LOG 'VACU transaction % route cleanup awaits retry (SQLSTATE %): %',
                        d.dtxid,SQLSTATE,SQLERRM;
                END;
            END IF;
            -- Retry failures promptly; periodically revisit even a confirmed
            -- delivery because a slow PREPARE may become visible later. No
            -- acknowledgement, terminal decision, or source cleanup is inferred
            -- from this timestamp. Newly registered coordinations bypass it.
            INSERT INTO partdist.dtx_dispatch_retry(dtxid,coord_gsid,decided_plsn,next_attempt)
            VALUES(d.dtxid,d.coord_gsid,d.decided_plsn,
                   clock_timestamp()+CASE WHEN complete THEN interval '60 seconds' ELSE interval '1 second' END)
            ON CONFLICT(dtxid) DO UPDATE SET coord_gsid=EXCLUDED.coord_gsid,
                decided_plsn=EXCLUDED.decided_plsn,next_attempt=EXCLUDED.next_attempt;
        EXCEPTION WHEN OTHERS THEN
            GET STACKED DIAGNOSTICS remote_detail = PG_EXCEPTION_DETAIL;
            RAISE LOG 'VACU terminal delivery for transaction % is pending (SQLSTATE %): %',
                d.dtxid,SQLSTATE,SQLERRM USING DETAIL = coalesce(remote_detail,'');
        END;
    END LOOP;
    RETURN delivered;
END $$;

REVOKE ALL ON partdist.dtx_route,partdist.dtx_coord_tx,partdist.dtx_coord_branch,
    partdist.dtx_dispatch_cursor,partdist.dtx_commit_decided,partdist.dtx_decision_replay FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.dtx_rpc(text,integer,text),partdist.dtx_tso_rpc(text),
    partdist.dtx_self(text),partdist.dtx_wait_votes(bigint,integer),partdist.dtx_route_claim(bigint,bigint),
    partdist.dtx_enlist(bigint,bigint,text,text,integer,bigint[]),
    partdist.dtx_seal(bigint),partdist.dtx_vote(bigint,text,boolean),
    partdist.dtx_branch_command(bigint,text),partdist.dtx_votes(bigint),
    partdist.dtx_coordinate(bigint),partdist.dtx_dispatch(),
    partdist.dtx_record_commit(bigint,bigint,bigint[],bigint),
    partdist.dtx_complete_commit(bigint),
    partdist.dtx_reindex_committed(bigint,oid,bigint),
    partdist.dtx_finish_decision(bigint,bigint,integer,bigint) FROM PUBLIC;
-- END first_shard_coordinator.sql

-- Fixed, local extension schema. No setting disables VACU business transactions.
CREATE TABLE IF NOT EXISTS partdist.learner_storage_prepare (
    group_id bigint PRIMARY KEY CHECK (group_id > 0),
    invitation uuid NOT NULL UNIQUE,
    source_node integer NOT NULL CHECK (source_node BETWEEN 1 AND 65534),
    target_node integer NOT NULL CHECK (target_node BETWEEN 1 AND 65534),
    generation numeric NOT NULL,
    incarnation numeric NOT NULL,
    local_oid oid NOT NULL UNIQUE,
    relfilenode oid NOT NULL,
    logical_oid oid NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    CHECK (source_node <> target_node AND local_oid <> 0 AND relfilenode <> 0),
    CHECK (invitation <> '00000000-0000-0000-0000-000000000000'::uuid)
);
REVOKE ALL ON partdist.learner_storage_prepare FROM PUBLIC;

-- This creates only the one absent shard's empty schema and records its OID
-- in the same PG transaction. The independent baseline/import step must run
-- in a LATER standalone statement and verify committed catalog/WAL plus the
-- durable RLI/prefix receipt. These SQL rows confer no vote or cleanup right.
CREATE OR REPLACE FUNCTION partdist.prepare_learner_storage(
    p_group_id bigint, p_source integer, p_invitation uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE STRICT
SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false
SET citus.enable_ddl_propagation=off
AS $fn$
DECLARE
    v_stage jsonb;
    v_identity jsonb;
    v_active boolean := false;
    v_admission jsonb;
    v_old partdist.learner_storage_prepare%ROWTYPE;
    v_logical oid;
    v_name text;
    v_name_parts text[];
    v_schema name;
    v_local oid;
    v_filenode oid;
    v_target integer := current_setting('pg_raft.node_id')::integer;
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_catalog.pg_roles WHERE rolname=current_user AND rolsuper) THEN
        RAISE EXCEPTION USING ERRCODE='42501', MESSAGE='learner storage preparation requires superuser';
    END IF;
    -- A lost reply may be retried after admission already became durable.
    -- Revalidate the original C receipt, never restage or recreate ACTIVE data.
    -- The receipt binds the invitation/source, node incarnation and exact OID.
    v_identity := partdist.pg_raft_local_incarnation_status(p_group_id);
    v_active := coalesce(v_identity->>'state'='active',false);
    IF v_identity->>'state' IN ('staging','active') THEN
        v_admission := partdist.pg_raft_group_learner_admission_status(p_group_id,p_source,p_invitation);
    END IF;
    -- A receipt may already be durable while RLI remains STAGING after a
    -- failed activation publication. Resume that frozen admission; importing
    -- again would conflict with its existing history/seen/hardstate.
    IF v_active OR v_admission->>'state'='admission_recorded' THEN
        v_stage := partdist.pg_raft_group_admit_learner(p_group_id,p_source,p_invitation);
        IF v_stage->>'state' IS DISTINCT FROM 'learner_admitted' THEN
            RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='existing learner admission could not be verified';
        END IF;
        v_identity := partdist.pg_raft_local_incarnation_status(p_group_id);
        v_active := v_identity->>'state'='active';
        IF v_active IS DISTINCT FROM true THEN
            RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='learner activation publication is not confirmed';
        END IF;
    ELSE
        -- Standalone/no prior writes; authenticated source evidence and the
        -- complete control allocation still precede a new schema preparation.
        v_stage := partdist.pg_raft_group_stage_learner(p_group_id,p_source,p_invitation);
        IF v_stage->>'state' IS DISTINCT FROM 'prefix_staged_nonvoting' THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='learner prefix is not durably staged';
        END IF;
        v_identity := partdist.pg_raft_local_incarnation_status(p_group_id);
        IF v_identity->>'state' IS DISTINCT FROM 'staging' OR
           (v_identity->>'authorization_group_id')::bigint IS DISTINCT FROM p_group_id OR
           (v_identity->>'request_id')::uuid IS DISTINCT FROM p_invitation THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='learner storage invitation and local incarnation disagree';
        END IF;
    END IF;
    PERFORM pg_catalog.pg_advisory_xact_lock(1381190739, (p_group_id % 2147483647)::integer);
    SELECT logicalrelid INTO v_logical FROM pg_catalog.pg_dist_shard WHERE shardid=p_group_id;
    IF v_logical IS NULL OR NOT EXISTS (SELECT 1 FROM pg_catalog.pg_class WHERE oid=v_logical AND relkind='r' AND relpersistence='p') THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='learner logical table metadata is missing or incompatible',
            HINT='Synchronize Citus metadata through the coordinator and verify the shard schema; do not create metadata rows manually.';
    END IF;
    -- shard_name() can return an unqualified identifier when its namespace
    -- was visible inside Citus. Never let our security search_path select the
    -- physical relation's schema (in particular pg_catalog).
    SELECT n.nspname INTO STRICT v_schema FROM pg_catalog.pg_class c
      JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace WHERE c.oid=v_logical;
    v_name_parts := pg_catalog.parse_ident(pg_catalog.shard_name(v_logical,p_group_id),true);
    v_name := format('%I.%I',v_schema,v_name_parts[array_length(v_name_parts,1)]);
    SELECT * INTO v_old FROM partdist.learner_storage_prepare WHERE group_id=p_group_id;
    IF FOUND THEN
        v_local := pg_catalog.to_regclass(v_name)::oid;
        SELECT relfilenode INTO v_filenode FROM pg_catalog.pg_class WHERE oid=v_local;
        IF v_old.invitation<>p_invitation OR v_old.source_node<>p_source OR v_old.target_node<>v_target OR
           v_old.generation<>(v_identity->>'group_generation')::numeric OR
           v_old.incarnation<>(v_identity->>'local_incarnation')::numeric OR
           v_old.logical_oid<>v_logical OR v_local IS DISTINCT FROM v_old.local_oid OR
           v_filenode IS DISTINCT FROM v_old.relfilenode OR
           NOT EXISTS (SELECT 1 FROM partdist.shard_identity WHERE global_shard_id=p_group_id
                        AND local_oid=v_old.local_oid AND relfilenode=v_old.relfilenode
                        AND logical_relid=v_logical) THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='existing learner storage does not match the original preparation',
                HINT='Preserve existing tables and operation records; use the same invitation and inspect identity/OID/relfilenode changes.';
        END IF;
        RETURN jsonb_build_object('state',CASE WHEN v_active THEN 'previously_admitted_storage' ELSE 'empty_schema_prepared' END,'group_id',p_group_id,
            'local_oid',v_local::bigint,'relfilenode',v_filenode::bigint,'already_prepared',true,
            'baseline_verified',false,'admission_receipt_verified',v_active,'voting_granted',false);
    END IF;
    IF v_active THEN
        RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='active learner has lost its committed storage preparation receipt',
            HINT='Preserve the existing relation and durable identity; restore the matching catalog history instead of recreating storage.';
    END IF;
    IF pg_catalog.to_regclass(v_name) IS NOT NULL OR
       EXISTS (SELECT 1 FROM partdist.shard_identity WHERE global_shard_id=p_group_id) THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='target already has this shard without matching preparation provenance',
            HINT='This operation preserves existing data. Recover or retire that exact replica through the verified rejoin protocol; other shards on this worker are permitted.';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_prepared_xacts) THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='prepared transactions prevent new learner storage preparation',
            HINT='Resolve pending transactions using their VACU decisions, then retry the same invitation.';
    END IF;
    EXECUTE format('CREATE TABLE %s (LIKE %s INCLUDING ALL)',v_name,v_logical::regclass);
    EXECUTE format('ALTER TABLE %s SET (autovacuum_enabled=off,toast.autovacuum_enabled=off)',v_name);
    EXECUTE format('ALTER TABLE %s ADD CONSTRAINT shardpg_learner_write_fence CHECK(false) NOT VALID',v_name);
    v_local := pg_catalog.to_regclass(v_name)::oid;
    IF partdist.register_shard_identity(v_local) IS DISTINCT FROM p_group_id THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='new target relation does not match the global shard identity';
    END IF;
    SELECT relfilenode INTO STRICT v_filenode FROM pg_catalog.pg_class WHERE oid=v_local;
    IF pg_catalog.pg_relation_size(v_local)<>0 THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='new learner heap is unexpectedly nonempty';
    END IF;
    INSERT INTO partdist.learner_storage_prepare
        (group_id,invitation,source_node,target_node,generation,incarnation,local_oid,relfilenode,logical_oid)
    VALUES(p_group_id,p_invitation,p_source,v_target,(v_identity->>'group_generation')::numeric,
        (v_identity->>'local_incarnation')::numeric,v_local,v_filenode,v_logical);
    RETURN jsonb_build_object('state','empty_schema_prepared','group_id',p_group_id,
        'local_oid',v_local::bigint,'relfilenode',v_filenode::bigint,'already_prepared',false,
        'baseline_verified',false,'voting',false);
END
$fn$;
REVOKE ALL ON FUNCTION partdist.prepare_learner_storage(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.prepare_learner_storage(bigint,integer,uuid) IS
'Prepare exactly one absent learner shard schema under authenticated durable invitation; atomic catalog/OID receipt and idempotent retry, preserves all other shards. Requires standalone autocommit on target worker. No physical baseline, Raft activation, voting, routing or source-cleanup authorization.';

CREATE OR REPLACE FUNCTION partdist.replay_mapping_status(oid)
RETURNS jsonb AS '$libdir/pg_partdist','pg_partdist_replay_mapping_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.replay_mapping_status(oid) FROM PUBLIC;

-- Every invocation revalidates and independently imports the committed prefix
-- before any physical replay. The plan comes from that verified RDL, not SQL
-- metadata or a caller-provided source file locator. No business GUC is changed.
CREATE OR REPLACE FUNCTION partdist.restore_learner_baseline(
    p_group bigint,p_source integer,p_invitation uuid,p_timeout_ms integer DEFAULT 60000)
RETURNS jsonb LANGUAGE plpgsql VOLATILE STRICT
SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false
AS $fn$
DECLARE
    imported jsonb;
    plan jsonb;
    mapping jsonb;
    baseline jsonb;
    loc oid;
    expected jsonb;
    observed jsonb;
    roles integer[];
    ords integer[];
    spcs oid[];
    dbs oid[];
    rels oid[];
    applied bigint;
    mapping_created boolean := false;
BEGIN
    IF p_timeout_ms<1 OR p_timeout_ms>300000 THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='learner replay timeout must be between 1 and 300000 ms';
    END IF;
    imported := partdist.pg_raft_group_import_learner(p_group,p_source,p_invitation);
    loc := (imported->>'local_oid')::oid;
    PERFORM partdist.verify_local_replica_schema(loc,p_group,p_source);
    plan := imported->'baseline_plan';
    IF plan IS NULL OR plan='null'::jsonb THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='no complete committed targeted learner baseline is available',
            HINT='Run pg_raft_group_prepare_learner_baseline alone on the source data leader and retry that same invitation until baseline_committed, then resume here.';
    END IF;
    IF (plan->>'end_plsn')::bigint>(imported->>'physical_plsn')::bigint OR
       (plan->>'end_index')::bigint>(imported->>'journal_commit_index')::bigint THEN
        RAISE EXCEPTION USING ERRCODE='XX001', MESSAGE='baseline exceeds the independently durable imported prefix';
    END IF;
    baseline := partdist.shard_baseline_status(loc);
    mapping := partdist.replay_mapping_status(loc);
        SELECT array_agg(x.role ORDER BY x.role,x.ord),array_agg(x.ord ORDER BY x.role,x.ord),
               array_agg(x.spc::oid ORDER BY x.role,x.ord),array_agg(x.db::oid ORDER BY x.role,x.ord),
               array_agg(x.relnum::oid ORDER BY x.role,x.ord)
          INTO roles,ords,spcs,dbs,rels FROM jsonb_to_recordset(plan->'fileset')
          AS x(role integer,ord integer,spc bigint,db bigint,relnum bigint);
    IF mapping->>'state'='missing' THEN
        IF baseline->>'state'<>'missing' OR baseline->>'checkpoint_durable' IS NOT NULL OR pg_relation_size(loc)<>0 THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='learner lost its replay mapping or has unexplained physical data',
                HINT='Preserve the relation, checkpoint, baseline and RDL. Restore the exact verified mapping through controlled recovery; never initialize over this state.';
        END IF;
        PERFORM partdist.replay_set_locmap(loc::regclass,roles,ords,spcs,dbs,rels,(plan->>'base_plsn')::bigint);
        mapping_created := true;
        mapping := partdist.replay_mapping_status(loc);
    END IF;
    IF mapping->>'state'<>'present' OR mapping->>'base_plsn' IS DISTINCT FROM plan->>'base_plsn' THEN
        RAISE EXCEPTION USING ERRCODE='XX001', MESSAGE='persisted learner replay origin conflicts with its committed baseline';
    END IF;
    SELECT jsonb_agg(jsonb_build_array(x.role,x.ord,x.spc,x.db,x.relnum,l.spc::bigint,l.db::bigint,l.relnum::bigint)
                     ORDER BY x.role,x.ord)
      INTO expected FROM jsonb_to_recordset(plan->'fileset') AS x(role integer,ord integer,spc bigint,db bigint,relnum bigint)
      FULL JOIN partdist.shard_fileset(loc::regclass) l ON x.role=l.role AND x.ord=l.ord;
    SELECT jsonb_agg(jsonb_build_array(x.role,x.ord,x.spc,x.db,x.relnum,x.local_spc,x.local_db,x.local_relnum)
                     ORDER BY x.role,x.ord)
      INTO observed FROM jsonb_to_recordset(mapping->'fileset') AS x(role integer,ord integer,spc bigint,db bigint,relnum bigint,
                                                                 local_spc bigint,local_db bigint,local_relnum bigint);
    IF expected IS DISTINCT FROM observed THEN
        RAISE EXCEPTION USING ERRCODE='XX001', MESSAGE='learner file mapping differs from the source baseline or local relation fileset',
            HINT='Inspect schema, indexes, TOAST and relation identities; do not overwrite the existing mapping.';
    END IF;
    IF NOT mapping_created THEN
        -- The first call may have persisted locmap but failed before its
        -- mandatory PG checkpoint. Repeat only the verified identical map
        -- and complete that checkpoint before arming physical replay.
        PERFORM partdist.replay_set_locmap(loc::regclass,roles,ords,spcs,dbs,rels,(plan->>'base_plsn')::bigint);
    END IF;
    PERFORM partdist.replay_enable(loc::regclass);
    -- Stop at this baseline END. Later catchup/admission has its own fresh
    -- committed upper bound; local flush alone never authorizes replay.
    applied := partdist.replay_catchup(loc::regclass,(plan->>'end_plsn')::bigint,p_timeout_ms);
    baseline := partdist.shard_baseline_status(loc);
    IF baseline->>'state'<>'complete' OR baseline->>'baseline_durable'<>'true' OR
       baseline->>'base_plsn' IS DISTINCT FROM plan->>'base_plsn' OR
       baseline->>'end_plsn' IS DISTINCT FROM plan->>'end_plsn' OR
       (baseline->>'checkpoint_durable')::bigint<(plan->>'end_plsn')::bigint THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='learner replay has not established a matching durable baseline',
            HINT='Inspect replay_status, shard_baseline_status and server logs, then resume the same invitation. Do not switch routing or clean the source.';
    END IF;
    RETURN jsonb_build_object('state','baseline_restored_nonvoting','group_id',p_group,
        'local_oid',loc::bigint,'baseline_plan',plan,'baseline',baseline,'applied_plsn',applied,
        'restart_verified',false,'voting',false,'source_cleanup_allowed',false);
END
$fn$;
REVOKE ALL ON FUNCTION partdist.restore_learner_baseline(bigint,integer,uuid,integer) FROM PUBLIC;

-- This is the fixed Citus metadata phase of node addition. It does not grant
-- Raft membership, provision a replica, move business data or authorize cleanup.
CREATE OR REPLACE FUNCTION partdist.dtx_assert_metadata_command() RETURNS void
AS '$libdir/pg_partdist', 'partdist_dtx_assert_metadata_command' LANGUAGE C VOLATILE;
REVOKE ALL ON FUNCTION partdist.dtx_assert_metadata_command() FROM PUBLIC;

-- Rebuildable address projection, authorized by the committed identity ledger
-- and a fresh authenticated observation of that exact PostgreSQL instance.
-- It conveys no vote, group admission, route, or replica cleanup permission.
CREATE OR REPLACE FUNCTION partdist.reconcile_registered_node_address(p_node integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE v_identity jsonb; v_remote jsonb; v_old partdist.node_map%ROWTYPE;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node address reconciliation requires superuser';
 END IF;
 v_identity:=partdist.pg_raft_registered_node_identity(p_node);
 IF v_identity IS NULL OR v_identity->>'state'<>'active' OR coalesce(v_identity->>'hostname','')=''
    OR (v_identity->>'port')::integer NOT BETWEEN 1 AND 65535 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='committed active node address is unavailable';
 END IF;
 v_remote:=partdist.addr_exec(v_identity->>'hostname',(v_identity->>'port')::integer,
  'SELECT partdist.pg_raft_node_identity_status()::text')::jsonb;
 IF v_remote->>'state' IS DISTINCT FROM 'active'
    OR v_remote->>'node_id' IS DISTINCT FROM v_identity->>'node_id'
    OR v_remote->>'cluster_uuid' IS DISTINCT FROM v_identity->>'cluster_uuid'
    OR v_remote->>'system_identifier' IS DISTINCT FROM v_identity->>'system_identifier'
    OR v_remote->>'incarnation' IS DISTINCT FROM v_identity->>'incarnation' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node address does not resolve to its committed active identity';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,p_node+1);
 SELECT * INTO v_old FROM partdist.node_map WHERE node_id=p_node FOR UPDATE;
 IF FOUND AND (v_old.hostname IS DISTINCT FROM v_identity->>'hostname' OR v_old.port IS DISTINCT FROM (v_identity->>'port')::integer) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='existing node-map endpoint conflicts with committed node identity',
   HINT='Preserve the conflicting mapping and history; do not overwrite a different node or reuse its identifier.';
 END IF;
 IF EXISTS(SELECT 1 FROM partdist.node_map WHERE node_id<>p_node AND hostname=v_identity->>'hostname' AND port=(v_identity->>'port')::integer) THEN
  RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='committed node endpoint is mapped to another node ID';
 END IF;
 INSERT INTO partdist.node_map(node_id,hostname,port,status,last_heartbeat)
 VALUES(p_node,v_identity->>'hostname',(v_identity->>'port')::integer,'active',clock_timestamp())
 ON CONFLICT(node_id) DO UPDATE SET status='active',last_heartbeat=EXCLUDED.last_heartbeat
 WHERE node_map.status<>'active';
 RETURN v_identity;
END $fn$;
REVOKE ALL ON FUNCTION partdist.reconcile_registered_node_address(integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.node_metadata_observation()
RETURNS jsonb LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $q$
SELECT jsonb_build_object(
 'identity',partdist.pg_raft_node_identity_status(),
 'user',current_user,'database',current_database(),
 'superuser',EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper),
 'coordinator',citus_is_coordinator(),
 'vacu',current_setting('shardpg.first_shard_coordinator',true),
 'hooks',partdist.dtx_router_hooks_ready(),
 'fsync',current_setting('fsync'),'full_page_writes',current_setting('full_page_writes'),
 'prepared',(SELECT count(*) FROM pg_prepared_xacts),
 'versions',(SELECT jsonb_object_agg(extname,extversion) FROM pg_extension WHERE extname IN ('citus','pg_raft','pg_partdist')),
 'nodes',coalesce((SELECT jsonb_agg(jsonb_build_array(nodeid,groupid,nodename,nodeport,noderole,isactive,hasmetadata,metadatasynced) ORDER BY nodeid) FROM pg_dist_node),'[]'::jsonb),
 'shards',coalesce((SELECT jsonb_agg(jsonb_build_array(s.shardid,n.nspname,c.relname,s.shardstorage,s.shardminvalue,s.shardmaxvalue,p.partmethod,p.repmodel,p.colocationid,column_to_column_name(p.logicalrelid,p.partkey)) ORDER BY s.shardid)
  FROM pg_dist_shard s JOIN pg_class c ON c.oid=s.logicalrelid JOIN pg_namespace n ON n.oid=c.relnamespace JOIN pg_dist_partition p ON p.logicalrelid=c.oid),'[]'::jsonb))
$q$;
REVOKE ALL ON FUNCTION partdist.node_metadata_observation() FROM PUBLIC;

-- Invoked in its OWN fresh coordinator connection. Only these three fixed
-- Citus calls may use native Citus commit. Reference/replicated tables are
-- rejected: activation can copy their data and is outside this exception.
CREATE OR REPLACE FUNCTION partdist.node_metadata_command(
 p_action text,p_host text,p_port integer,p_identity jsonb,p_user text,p_database text)
RETURNS text LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE v_node integer; v_registered jsonb; v_coord record; v_existing record; v_remote jsonb; v_local jsonb; v_members jsonb;
BEGIN
 PERFORM partdist.dtx_assert_metadata_command();
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR current_user::text IS DISTINCT FROM p_user OR current_database()::text IS DISTINCT FROM p_database
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='metadata command requires the authenticated coordinator connection';
 END IF;
 IF p_action NOT IN ('coordinator','register','sync','remove') OR p_action IS NULL THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='unknown fixed metadata command';
 END IF;
 IF p_action='remove' THEN
  -- The control removal, local drain seal and identity retirement precede
  -- this metadata-only action. Never copy, delete or migrate business data.
  IF current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata removal requires fsync and full_page_writes';
  END IF;
  PERFORM set_config('synchronous_commit','on',true);
  LOCK TABLE pg_catalog.pg_dist_partition IN SHARE MODE;
  PERFORM partdist.node_removal_metadata_guard(p_identity,p_host,p_port);
  SELECT * INTO v_existing FROM pg_dist_node WHERE nodename=p_host AND nodeport=p_port;
  IF FOUND THEN
   IF v_existing.groupid=0 OR v_existing.noderole<>'primary' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata removal cannot remove a coordinator or secondary endpoint';
   END IF;
   PERFORM set_config('shardpg.first_shard_coordinator','off',true);
   PERFORM set_config('citus.metadata_sync_mode','transactional',true);
   PERFORM citus_remove_node(p_host,p_port);
  END IF;
  RETURN 'completed';
 END IF;
 v_node:=(p_identity->>'node_id')::integer;
 v_registered:=partdist.pg_raft_registered_node_identity(v_node);
 IF v_registered IS NULL OR v_registered->>'state'<>'active'
    OR v_registered->>'hostname' IS DISTINCT FROM p_host OR (v_registered->>'port')::integer IS DISTINCT FROM p_port
    OR v_registered->>'cluster_uuid' IS DISTINCT FROM p_identity->>'cluster_uuid'
    OR v_registered->>'system_identifier' IS DISTINCT FROM p_identity->>'system_identifier'
    OR v_registered->>'incarnation' IS DISTINCT FROM p_identity->>'incarnation' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata command target is not the committed active node identity';
 END IF;
 v_members:=partdist.pg_raft_membership_status(0);
 IF v_members->>'phase'<>'stable' OR NOT(v_members->'committed_voters' @> to_jsonb(ARRAY[v_node])) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='fixed metadata command requires the committed stable control voter';
 END IF;
 IF current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata persistence requires fsync and full_page_writes';
 END IF;
 PERFORM set_config('synchronous_commit','on',true);
 IF EXISTS(SELECT 1 FROM pg_prepared_xacts) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='prepared transactions prevent metadata registration';
 END IF;
 -- Prevent a concurrent reference-table definition crossing this fixed phase.
 LOCK TABLE pg_catalog.pg_dist_partition IN SHARE MODE;
 IF EXISTS(SELECT 1 FROM pg_dist_partition WHERE partmethod='n' AND repmodel='t') THEN
  RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='reference-table activation requires a VACU data-copy protocol',
   HINT='This metadata-only phase does not copy reference-table data. Keep the operation pending until reference-table migration is implemented.';
 END IF;
 SELECT hostname,port INTO v_coord FROM partdist.node_map
 WHERE node_id=current_setting('pg_raft.coordinator_node_id')::integer AND status='active';
 IF v_coord.hostname IS NULL THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='active coordinator endpoint is unavailable';
 END IF;
 -- A process-local setting is confined to this independently committed fixed
 -- metadata command. No caller-provided SQL or business relation is executed.
 PERFORM set_config('shardpg.first_shard_coordinator','off',true);
 PERFORM set_config('citus.metadata_sync_mode','transactional',true);
 IF p_action='coordinator' THEN
  SELECT * INTO v_existing FROM pg_dist_node WHERE groupid=0 AND noderole='primary';
  IF FOUND THEN
   IF v_existing.nodename<>v_coord.hostname OR v_existing.nodeport<>v_coord.port OR NOT v_existing.isactive THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='existing Citus coordinator endpoint conflicts with management identity';
   END IF;
  ELSE
   PERFORM citus_set_coordinator_host(v_coord.hostname,v_coord.port);
  END IF;
 ELSE
  SELECT * INTO v_existing FROM pg_dist_node WHERE nodename=p_host AND nodeport=p_port;
  IF FOUND AND (v_existing.noderole<>'primary' OR NOT v_existing.isactive OR v_existing.groupid=0) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='existing Citus target is inactive, secondary or coordinator; automatic activation is refused';
  END IF;
  IF p_action='register' THEN
   IF NOT FOUND THEN PERFORM citus_add_node(p_host,p_port); END IF;
  ELSE
   IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='Citus target registration is not committed'; END IF;
   v_remote:=partdist.addr_exec(p_host,p_port,'SELECT partdist.node_metadata_observation()::text')::jsonb;
   v_local:=partdist.node_metadata_observation();
   IF NOT v_existing.hasmetadata OR NOT v_existing.metadatasynced
      OR v_remote->'nodes' IS DISTINCT FROM v_local->'nodes'
      OR v_remote->'shards' IS DISTINCT FROM v_local->'shards' THEN
    PERFORM start_metadata_sync_to_node(p_host,p_port);
   END IF;
  END IF;
 END IF;
 RETURN 'completed';
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_metadata_command(text,text,integer,jsonb,text,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION shardpg.sync_node_metadata(p_host text,p_port integer)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE
SET search_path=pg_catalog,partdist AS $fn$
DECLARE
 v_target jsonb; v_local jsonb; v_registered jsonb; v_before jsonb; v_after jsonb;
 v_members jsonb; v_coord record; v_node integer; v_key text; v_stage text;
 v_error text; v_code text; v_remote_detail text; v_remote_hint text; v_raw text; v_action text; v_ok boolean; v_fresh jsonb; v_target_members jsonb; v_note_stage text; v_peer jsonb; v_peer_observation jsonb;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node metadata reconciliation must connect to the Citus coordinator';
 END IF;
 IF p_host IS NULL OR p_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$' OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='invalid metadata target endpoint';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,1);
 SELECT hostname,port INTO v_coord FROM partdist.node_map
 WHERE node_id=current_setting('pg_raft.coordinator_node_id')::integer AND status='active';
 IF v_coord.hostname IS NULL THEN RAISE EXCEPTION 'active coordinator address is unavailable'; END IF;
 v_stage:='identity_preflight';
 v_local:=partdist.node_metadata_observation();
 v_target:=partdist.addr_exec(p_host,p_port,'SELECT partdist.node_metadata_observation()::text')::jsonb;
 v_node:=(v_target->'identity'->>'node_id')::integer;
 v_registered:=partdist.pg_raft_registered_node_identity(v_node);
 IF v_node=current_setting('pg_raft.node_id')::integer OR v_registered IS NULL
    OR v_registered->>'state'<>'active' OR v_target->'identity'->>'state'<>'active'
    OR v_registered->>'hostname' IS DISTINCT FROM p_host OR (v_registered->>'port')::integer IS DISTINCT FROM p_port
    OR v_registered->>'cluster_uuid' IS DISTINCT FROM v_target->'identity'->>'cluster_uuid'
    OR v_registered->>'system_identifier' IS DISTINCT FROM v_target->'identity'->>'system_identifier'
    OR v_registered->>'incarnation' IS DISTINCT FROM v_target->'identity'->>'incarnation'
    OR v_target->>'user' IS DISTINCT FROM current_user::text OR v_target->>'database' IS DISTINCT FROM current_database()::text
    OR v_target->>'superuser' IS DISTINCT FROM 'true' OR v_target->>'prepared' IS DISTINCT FROM '0'
    OR v_local->>'prepared' IS DISTINCT FROM '0' OR v_target->>'vacu' IS DISTINCT FROM 'on' OR v_local->>'vacu' IS DISTINCT FROM 'on'
    OR v_target->>'hooks' IS DISTINCT FROM 'true' OR v_local->>'hooks' IS DISTINCT FROM 'true'
    OR v_target->'versions' IS DISTINCT FROM v_local->'versions'
    OR v_target->>'fsync' IS DISTINCT FROM 'on' OR v_local->>'fsync' IS DISTINCT FROM 'on'
    OR v_target->>'full_page_writes' IS DISTINCT FROM 'on' OR v_local->>'full_page_writes' IS DISTINCT FROM 'on' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata preflight failed: identity, address, authentication, VACU hooks, versions or prepared transactions disagree',
   HINT='Inspect node_metadata_observation on both endpoints and the committed registered identity; no metadata registration was attempted.';
 END IF;
 v_members:=partdist.pg_raft_membership_status(0);
 IF v_members->>'phase'<>'stable' OR NOT (v_members->'committed_voters' @> to_jsonb(ARRAY[v_node]))
    OR v_members->'effective_old_voters' IS DISTINCT FROM v_members->'committed_voters'
    OR v_members->'effective_new_voters'<>'[]'::jsonb THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata registration requires a committed stable control voter',
   HINT='Finish authenticated learner catch-up and JOINT/FINAL using the existing request UUID before this phase.';
 END IF;
 v_key:=format('add:%s:%s:%s',v_registered->>'cluster_uuid',v_node,v_registered->>'incarnation');
 v_target_members:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_membership_status(0)::text')::jsonb;
 IF v_target_members->>'local_voter' IS DISTINCT FROM 'true' OR v_target_members->>'phase'<>'stable'
    OR v_target_members->'config_index' IS DISTINCT FROM v_members->'config_index'
    OR v_target_members->'committed_voters' IS DISTINCT FROM v_members->'committed_voters'
    OR (v_target_members->>'last_applied')::bigint < (v_members->>'config_index')::bigint THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='target has not applied the committed stable control membership';
 END IF;
 -- A later caller can reconcile completed joins from actual durable FINAL
 -- and the target's applied configuration. Observations grant no membership.
 FOREACH v_note_stage IN ARRAY ARRAY['intent','address_registered','learner_ready','membership_committed'] LOOP
  PERFORM partdist.scale_operation_note_remote(v_key,'add_node',NULL,v_node,'{}',v_note_stage,'confirmed',
   jsonb_build_object('basis','validated_final_configuration','config_index',v_members->'config_index','identity',v_target->'identity'));
 END LOOP;
 FOREACH v_action IN ARRAY ARRAY['coordinator','register','sync'] LOOP
  v_stage:='citus_'||v_action; v_error:=NULL; v_code:=NULL;
  -- Record unknown BEFORE issuing an independently committed command.
  PERFORM partdist.scale_operation_note_remote(v_key,'add_node',NULL,v_node,'{}','citus_registered','unknown',jsonb_build_object('phase',v_stage));
  BEGIN
   v_raw:=partdist.addr_exec(v_coord.hostname,v_coord.port,format(
     'SELECT partdist.node_metadata_command(%L,%L,%s,%L,%L,%L)',
      v_action,p_host,p_port,(v_target->'identity')::text,current_user,current_database()));
   IF v_raw IS DISTINCT FROM 'completed' THEN v_error:='no confirmed command response'; END IF;
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS v_code=RETURNED_SQLSTATE,v_error=MESSAGE_TEXT,
    v_remote_detail=PG_EXCEPTION_DETAIL,v_remote_hint=PG_EXCEPTION_HINT;
   v_error:=jsonb_build_object('message',left(v_error,800),'detail',left(v_remote_detail,1200),
                             'hint',left(v_remote_hint,800))::text;
  END;
  -- The issuing statement's MVCC snapshot cannot confirm an autonomous commit.
  v_fresh:=partdist.addr_exec(v_coord.hostname,v_coord.port,'SELECT partdist.node_metadata_observation()::text')::jsonb;
  SELECT count(*)=1 INTO v_ok FROM jsonb_array_elements(v_fresh->'nodes') n
   WHERE n->>2=CASE WHEN v_action='coordinator' THEN v_coord.hostname ELSE p_host END
     AND (n->>3)::integer=CASE WHEN v_action='coordinator' THEN v_coord.port ELSE p_port END
     AND n->>4='primary' AND n->>5='true'
     AND (v_action<>'coordinator' OR n->>1='0')
     AND (v_action<>'sync' OR (n->>6='true' AND n->>7='true'));
  IF v_ok IS DISTINCT FROM true THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node metadata phase %s is incomplete or its result is unknown',v_stage),
    DETAIL=format('operation=%s; SQLSTATE=%s; %s',v_key,coalesce(v_code,'none'),coalesce(v_error,'fresh metadata does not confirm the phase')),
    HINT='Inspect the operation journal, coordinator/target logs, authentication and prepared transactions; restore connectivity and repeat the same endpoint. Do not delete registration rows.';
  END IF;
  step:=v_stage;detail:=jsonb_build_object('state','observed_committed','operation_key',v_key,'reply_lost_or_error',v_error IS NOT NULL);RETURN NEXT;
 END LOOP;
 v_stage:='metadata_verification';
 v_before:=partdist.addr_exec(v_coord.hostname,v_coord.port,'SELECT partdist.node_metadata_observation()::text')::jsonb;
 v_after:=partdist.addr_exec(p_host,p_port,'SELECT partdist.node_metadata_observation()::text')::jsonb;
 IF v_after->'identity' IS DISTINCT FROM v_target->'identity' OR v_after->'nodes' IS DISTINCT FROM v_before->'nodes'
    OR v_after->'shards' IS DISTINCT FROM v_before->'shards' OR v_after->>'prepared'<>'0' OR v_before->>'prepared'<>'0'
    OR v_after->>'vacu'<>'on' OR v_before->>'vacu'<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='Citus metadata registration exists but target metadata or transaction state is not converged',
   HINT='Keep the operation pending; verify metadata and prepared transactions, then repeat the same endpoint.';
 END IF;
 -- Verify every active metadata participant, not just coordinator flags.
 FOR v_peer IN SELECT value FROM jsonb_array_elements(v_before->'nodes') LOOP
  IF v_peer->>6='true' THEN
   IF v_peer->>5<>'true' OR v_peer->>7<>'true' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='a Citus metadata participant is inactive or unsynchronized';
   END IF;
   v_peer_observation:=partdist.addr_exec(v_peer->>2,(v_peer->>3)::integer,'SELECT partdist.node_metadata_observation()::text')::jsonb;
   v_raw:=partdist.addr_exec(v_peer->>2,(v_peer->>3)::integer,
    format('SELECT partdist.reconcile_registered_node_address(%s)::text',v_node));
   IF (v_raw::jsonb - 'ledger_commit_index') IS DISTINCT FROM (partdist.pg_raft_registered_node_identity(v_node) - 'ledger_commit_index') THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata participant node address projection is not confirmed';
   END IF;
   IF v_peer_observation->'nodes' IS DISTINCT FROM v_before->'nodes'
      OR v_peer_observation->'shards' IS DISTINCT FROM v_before->'shards'
      OR v_peer_observation->>'prepared' IS DISTINCT FROM '0'
      OR v_peer_observation->>'vacu' IS DISTINCT FROM 'on'
      OR v_peer_observation->>'fsync' IS DISTINCT FROM 'on' OR v_peer_observation->>'full_page_writes' IS DISTINCT FROM 'on' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('metadata participant %s:%s has not converged',v_peer->>2,v_peer->>3);
   END IF;
  END IF;
 END LOOP;
 v_members:=partdist.pg_raft_membership_status(0);
 IF v_members->>'phase'<>'stable' OR NOT(v_members->'committed_voters' @> to_jsonb(ARRAY[v_node])) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='control membership changed during metadata synchronization';
 END IF;
 PERFORM partdist.scale_operation_note_remote(v_key,'add_node',NULL,v_node,'{}','citus_registered','confirmed',
  jsonb_build_object('phase',v_stage,'identity',v_target->'identity','config_index',v_members->'config_index','shard_count',jsonb_array_length(v_after->'shards')));
 step:='metadata_verified';detail:=jsonb_build_object('operation_key',v_key,'node_id',v_node,'state','metadata_verified','replicas_moved',false);RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.sync_node_metadata(text,integer) FROM PUBLIC;

-- SQL projections of committed, versioned replica routes. Never voting state.
ALTER TABLE partdist.partition_map ADD COLUMN IF NOT EXISTS replica_generation bigint NOT NULL DEFAULT 0;
ALTER TABLE partdist.partition_map ADD COLUMN IF NOT EXISTS replica_config_index bigint NOT NULL DEFAULT 0;
ALTER TABLE partdist.partition_map ADD COLUMN IF NOT EXISTS replica_config_term bigint NOT NULL DEFAULT 0;
ALTER TABLE partdist.partition_map ADD COLUMN IF NOT EXISTS replica_primary_term bigint NOT NULL DEFAULT 0;

CREATE OR REPLACE FUNCTION partdist.replica_route_evidence(p_group bigint,p_expected_term bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE a jsonb; b jsonb; ident jsonb; lo oid; bound bigint; secondary jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica route evidence requires superuser'; END IF;
 a:=partdist.pg_raft_membership_status(p_group);
 IF a IS NULL OR a->>'role'<>'leader' OR a->>'phase'<>'stable' OR a->>'local_voter'<>'true'
    OR a->>'source'<>'durable_config_journal' OR a->'committed_voters' IS DISTINCT FROM a->'effective_old_voters'
    OR a->'learners' IS DISTINCT FROM a->'effective_learners' OR a->'effective_new_voters'<>'[]'::jsonb
    OR a->'committed_new_voters'<>'[]'::jsonb THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route requires the stable committed data leader configuration';
 END IF;
 -- Promotion uses the same physical verifier before registering its term.
 -- A caller still observing an older primary report cannot publish a route
 -- for this term. Leave I/O and the journal available to promotion.
 IF p_expected_term IS NOT NULL AND (a->>'current_term')::bigint IS DISTINCT FROM p_expected_term THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='current data leader term awaits its control primary report',
   DETAIL=format('group=%s node=%s registered_term=%s data_term=%s',p_group,a->>'local_node',p_expected_term,a->>'current_term'),
   HINT='Keep the source replica and retry the original route after the primary report applies.';
 END IF;
 SELECT local_oid INTO lo FROM partdist.shard_identity WHERE global_shard_id=p_group;
 bound:=partdist.pg_raft_group_committed_plsn(p_group);
 IF lo IS NULL OR bound IS NULL OR partdist.pg_raft_group_local_primary_ready(p_group,lo,bound) IS DISTINCT FROM true THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='data leader physical recovery proof is pending',
   DETAIL='The baseline, complete physical history and unchanged current leader epoch must all be verified. A failed observation does not establish data corruption.',
   HINT='Keep the original replicas and operation; wait for recovery or lock contention to finish, inspect the recovery logs if it persists, then retry the same request.';
 END IF;
 b:=partdist.pg_raft_membership_status(p_group);ident:=partdist.pg_raft_node_identity_status();
 IF b IS NULL OR b->>'role'<>'leader' OR b->>'phase'<>'stable' OR b->>'local_voter'<>'true'
    OR (a - ARRAY['journal_commit_index','last_log_index','last_applied','configuration_snapshot_index','configuration_snapshot_term'])
       IS DISTINCT FROM (b - ARRAY['journal_commit_index','last_log_index','last_applied','configuration_snapshot_index','configuration_snapshot_term'])
    OR ident->>'state'<>'active' OR ident->>'node_id' IS DISTINCT FROM b->>'local_node' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='data term, identity or membership changed while verifying replica route',HINT='Retry after the same membership transition and leader recovery have finished.';
 END IF;
 SELECT coalesce(jsonb_agg(v::integer ORDER BY v::integer),'[]'::jsonb) INTO secondary
 FROM jsonb_array_elements_text(b->'committed_voters') x(v) WHERE v<>b->>'local_node';
 RETURN jsonb_build_object('identity',ident,'physical_plsn',bound,'payload',jsonb_build_object(
  'cluster_uuid',b->'cluster_uuid','partition_id',p_group,'primary_node',(b->>'local_node')::integer,
  'primary_term',(b->>'current_term')::bigint,'secondary_nodes',secondary,
  'config_generation',(b->>'generation')::bigint,'config_index',(b->>'config_index')::bigint,'config_term',(b->>'config_term')::bigint));
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_route_evidence(bigint,bigint) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.replica_route_evidence(p_group bigint)
RETURNS jsonb LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
 SELECT partdist.replica_route_evidence(p_group,NULL::bigint);
$fn$;
REVOKE ALL ON FUNCTION partdist.replica_route_evidence(bigint) FROM PUBLIC;

-- A committed secondary report can precede its primary's report. Retain
-- the entire command locally until the primary projection reaches its term.
CREATE TABLE IF NOT EXISTS partdist.deferred_replica_route (
 partition_id oid NOT NULL, control_index bigint NOT NULL CHECK (control_index>0),
 control_term bigint NOT NULL CHECK (control_term>0), primary_term bigint NOT NULL,
 payload jsonb NOT NULL, PRIMARY KEY (partition_id,control_index)
);
REVOKE ALL ON partdist.deferred_replica_route FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.raft_apply_replica_route(p jsonb,p_log_index bigint,p_log_term bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE g bigint; gen bigint; ci bigint; ct bigint; pt bigint; leader integer; members integer[]; old partdist.partition_map%ROWTYPE;
BEGIN
 IF p_log_index IS NULL OR p_log_term IS NULL OR p_log_index<=0 OR p_log_term<=0 OR p IS NULL OR jsonb_typeof(p) IS DISTINCT FROM 'object'
    OR (SELECT count(*) FROM jsonb_object_keys(p))<>8 OR p->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR NOT(p ?& ARRAY['cluster_uuid','partition_id','primary_node','primary_term','secondary_nodes','config_generation','config_index','config_term'])
    OR jsonb_typeof(p->'secondary_nodes') IS DISTINCT FROM 'array' THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='invalid committed replica-route envelope';
 END IF;
 g:=(p->>'partition_id')::bigint;gen:=(p->>'config_generation')::bigint;ci:=(p->>'config_index')::bigint;ct:=(p->>'config_term')::bigint;
 leader:=(p->>'primary_node')::integer;pt:=(p->>'primary_term')::bigint;
 SELECT coalesce(array_agg(v::integer ORDER BY v::integer),'{}'::integer[]) INTO members FROM jsonb_array_elements_text(p->'secondary_nodes') x(v);
 IF g IS NULL OR g<=0 OR g>4294967295 OR gen IS DISTINCT FROM g+1 OR ci IS NULL OR ci<0 OR ct IS NULL OR ct<0
    OR (ci=0)<>(ct=0) OR pt IS NULL OR pt<=0 OR ct>pt OR leader IS NULL OR leader NOT BETWEEN 1 AND 65534
    OR leader=current_setting('pg_raft.coordinator_node_id')::integer OR cardinality(members)>31
    OR EXISTS(SELECT 1 FROM unnest(members) n WHERE n IS NULL OR n NOT BETWEEN 1 AND 65534 OR n=leader OR n=current_setting('pg_raft.coordinator_node_id')::integer)
    OR cardinality(members)<>(SELECT count(DISTINCT n) FROM unnest(members) n)
    OR NOT EXISTS(SELECT 1 FROM partdist.raft_group_genesis WHERE group_id=g AND generation=gen AND state='allocated') THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='replica-route group generation or configuration is invalid';
 END IF;
 SELECT * INTO old FROM partdist.partition_map WHERE partition_id=g::oid FOR UPDATE;
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route has no applied primary route'; END IF;
 -- A newer leader report owns the route. Delayed old-term reports are no-ops.
 IF old.primary_term>pt THEN RETURN true; END IF;
 IF old.primary_term<pt THEN
  INSERT INTO partdist.deferred_replica_route(partition_id,control_index,control_term,primary_term,payload)
  VALUES (g::oid,p_log_index,p_log_term,pt,p) ON CONFLICT DO NOTHING;
  IF NOT EXISTS(SELECT 1 FROM partdist.deferred_replica_route
                WHERE partition_id=g::oid AND control_index=p_log_index AND control_term=p_log_term AND payload=p) THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='conflicting deferred route at the same control log index';
  END IF;
  RETURN true;
 END IF;
 IF old.primary_node<>leader THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='same primary term has conflicting data leaders';
 END IF;
 IF old.replica_generation<>0 AND old.replica_generation<>gen THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='replica route conflicts with retained group generation';
 END IF;
 IF old.replica_generation=gen AND old.replica_config_index>ci THEN RETURN true; END IF;
 IF old.replica_generation=gen AND old.replica_config_index=ci THEN
  IF old.replica_config_term<>ct OR (old.replica_primary_term=pt AND old.secondary_nodes IS DISTINCT FROM members) THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='same committed configuration has conflicting replica routes';
  END IF;
  IF old.replica_primary_term=pt THEN RETURN true; END IF;
 END IF;
 UPDATE partdist.partition_map SET secondary_nodes=members,replica_generation=gen,
  replica_config_index=ci,replica_config_term=ct,replica_primary_term=pt,updated_at=clock_timestamp() WHERE partition_id=g::oid;
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.raft_apply_replica_route(jsonb,bigint,bigint) FROM PUBLIC;

-- Run in the transaction applying the primary report. Delayed work and the
-- projection roll back together. Reports superseded by a higher primary term
-- pass through the same monotone apply rule as an in-order stale report.
CREATE OR REPLACE FUNCTION partdist.apply_deferred_replica_routes()
RETURNS trigger LANGUAGE plpgsql SET search_path=pg_catalog,partdist AS $fn$
DECLARE item partdist.deferred_replica_route%ROWTYPE;
BEGIN
 FOR item IN SELECT * FROM partdist.deferred_replica_route
  WHERE partition_id=NEW.partition_id AND primary_term<=NEW.primary_term
  ORDER BY control_index FOR UPDATE LOOP
  IF item.payload->>'partition_id' IS DISTINCT FROM NEW.partition_id::bigint::text
     OR (item.payload->>'primary_term')::bigint IS DISTINCT FROM item.primary_term
     OR (partdist.pg_raft_control_replica_route_proof(item.control_index,item.payload::text)->>'control_term')::bigint
        IS DISTINCT FROM item.control_term THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='deferred replica route conflicts with committed control history';
  END IF;
  PERFORM partdist.raft_apply_replica_route(item.payload,item.control_index,item.control_term);
  DELETE FROM partdist.deferred_replica_route WHERE partition_id=item.partition_id AND control_index=item.control_index;
 END LOOP;
 RETURN NULL;
END $fn$;
REVOKE ALL ON FUNCTION partdist.apply_deferred_replica_routes() FROM PUBLIC;
CREATE OR REPLACE TRIGGER apply_deferred_replica_routes
 AFTER INSERT OR UPDATE OF primary_node,primary_term ON partdist.partition_map
 FOR EACH ROW WHEN (NEW.primary_term>0) EXECUTE FUNCTION partdist.apply_deferred_replica_routes();

-- Confirmation always re-reads exact bytes from the independent RDL through
-- the deduplicating proposer. A SQL intent index is never a commit proof.
CREATE OR REPLACE FUNCTION partdist.replica_route_confirm(p_key text,p_payload jsonb)
RETURNS bigint LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE control_id integer; raw text; idx bigint; item record; applied bigint;
 confirmed boolean; attempt integer; participants integer; cause text;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica route confirmation requires the coordinator superuser';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM partdist.control_proposal_intent WHERE operation_key=p_key
               AND operation_type='OP_PARTITION_SECONDARIES' AND payload=p_payload)
    OR NOT (p_payload ?& ARRAY['config_generation','config_index']) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='versioned replica route intent is unavailable';
 END IF;
 control_id:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
 IF control_id IS NULL OR control_id<=0 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='control leader unavailable; replica route remains pending'; END IF;
 BEGIN
  raw:=partdist.node_exec(control_id,format('SELECT partdist.pg_raft_group_propose(0,''OP_PARTITION_SECONDARIES'',%L)::text',p_payload::text));
 EXCEPTION WHEN OTHERS THEN raw:=NULL;cause:=SQLSTATE||': '||SQLERRM;
 END;
 IF NOT coalesce(raw ~ '^[1-9][0-9]*$',false) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route proposal result is unknown',DETAIL=format('operation=%s reason=%s',p_key,coalesce(cause,raw,'no reply')),
   HINT='Restore connectivity and retry the same group. Exact configuration bytes are deduplicated against committed and pending control RDL; retain the source replica.';
 END IF;
 idx:=raw::bigint;
 PERFORM partdist.control_proposal_observe_remote(p_key,'OP_PARTITION_SECONDARIES',p_payload,idx,false);
 FOR attempt IN 1..30 LOOP
  confirmed:=true;participants:=0;
  FOR item IN SELECT nodename,nodeport FROM pg_dist_node WHERE isactive AND hasmetadata AND noderole='primary' ORDER BY nodeid LOOP
   participants:=participants+1;
   BEGIN
    raw:=partdist.addr_exec(item.nodename,item.nodeport,format(
     'SELECT partdist.pg_raft_membership_status(0)->>''last_applied'' WHERE NOT EXISTS (SELECT 1 FROM partdist.deferred_replica_route WHERE partition_id=%s::oid AND control_index=%s)',
     (p_payload->>'partition_id')::bigint,idx),false);
    applied:=raw::bigint;
   EXCEPTION WHEN OTHERS THEN applied:=NULL;
   END;
   IF applied IS NULL OR applied<idx THEN confirmed:=false; END IF;
  END LOOP;
  confirmed:=confirmed AND participants>0;
  EXIT WHEN confirmed;
  PERFORM pg_sleep(1);
 END LOOP;
 IF NOT confirmed THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route is committed but control application remains pending',
   DETAIL=format('operation=%s control_index=%s',p_key,idx),HINT='Restore the metadata participants and retry. Do not clean the source.';
 END IF;
 RETURN idx;
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_route_confirm(text,jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_committed_replica_route_index(jsonb)
RETURNS bigint AS '$libdir/pg_raft','pg_raft_committed_replica_route_index'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_committed_replica_route_index(jsonb) FROM PUBLIC;

-- A routing phase after FINAL. Retry uses identical canonical payload and the
-- independent RDL coalesces both committed and pending copies. Losing a reply
-- never means that the original control proposal rolled back.
CREATE OR REPLACE FUNCTION shardpg.sync_replica_route(p_group bigint)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE primary_id integer; primary_epoch bigint; primary_host text; primary_port integer; control_id integer;
 evidence jsonb; identity jsonb; registered jsonb; payload jsonb; ticket jsonb; key text;
 idx bigint; raw text; item record; previous record; observed jsonb; expected jsonb; confirmed boolean; attempt integer;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route reconciliation must connect to the Citus coordinator';
 END IF;
 IF p_group IS NULL OR p_group<=0 OR p_group>4294967295 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='invalid replica-route group ID'; END IF;
 PERFORM pg_advisory_xact_lock(1936748898,(p_group%2147483647)::integer);
 -- A committed historical route remains knowable while the next data leader
 -- is recovering. Save only the index. Current route and application still
 -- require the physical and projection checks below.
 FOR previous IN SELECT pending.operation_key,pending.payload
  FROM partdist.control_proposal_intent pending
  WHERE pending.operation_type='OP_PARTITION_SECONDARIES'
    AND pending.journal_index IS NULL AND NOT pending.applied
    AND pending.payload->>'partition_id'=p_group::text LOOP
  IF previous.operation_key IS DISTINCT FROM format('replica-config:%s:%s',p_group,md5(previous.payload::text))
     OR previous.payload->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid() THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='pending replica route has an inconsistent operation key or cluster identity';
  END IF;
  idx:=partdist.pg_raft_committed_replica_route_index(previous.payload);
  IF idx IS NOT NULL THEN
   PERFORM partdist.control_proposal_observe_remote(previous.operation_key,'OP_PARTITION_SECONDARIES',previous.payload,idx,false);
  END IF;
 END LOOP;
 SELECT m.primary_node,m.primary_term,n.hostname,n.port INTO primary_id,primary_epoch,primary_host,primary_port
 FROM partdist.partition_map m JOIN partdist.node_map n ON n.node_id=m.primary_node
 WHERE m.partition_id=p_group::oid AND n.status='active';
 IF primary_host IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='current primary route and active address are unavailable'; END IF;
 evidence:=partdist.addr_exec(primary_host,primary_port,format('SELECT partdist.replica_route_evidence(%s,%s)::text',p_group,primary_epoch))::jsonb;
 identity:=evidence->'identity';payload:=evidence->'payload';registered:=partdist.pg_raft_registered_node_identity(primary_id);
 IF registered IS NULL OR identity->>'node_id' IS DISTINCT FROM primary_id::text
    OR identity->>'state' IS DISTINCT FROM 'active' OR registered->>'state'<>'active'
    OR identity->>'cluster_uuid' IS DISTINCT FROM registered->>'cluster_uuid'
    OR identity->>'system_identifier' IS DISTINCT FROM registered->>'system_identifier'
    OR identity->>'incarnation' IS DISTINCT FROM registered->>'incarnation'
    OR payload->>'partition_id' IS DISTINCT FROM p_group::text OR payload->>'primary_node' IS DISTINCT FROM primary_id::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route evidence does not match the committed source identity';
 END IF;
 IF (payload->>'primary_term')::bigint IS DISTINCT FROM primary_epoch THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='current data leader term awaits its control primary report',
   HINT='Keep the source replica and retry the original route after the primary report applies.';
 END IF;
 key:=format('replica-config:%s:%s',p_group,md5(payload::text));
 -- A lost reply followed by a real election/configuration change is resolved
 -- by committing and applying the exact older intent first. Old reports are
 -- monotone no-ops; this never asserts that their routes are still current.
 FOR previous IN SELECT pending.* FROM partdist.control_proposal_intent pending
  WHERE pending.operation_type='OP_PARTITION_SECONDARIES' AND NOT pending.applied
    AND pending.payload->>'partition_id'=p_group::text AND pending.operation_key<>key
  ORDER BY pending.created_at LOOP
  IF previous.payload->>'cluster_uuid' IS DISTINCT FROM payload->>'cluster_uuid'
     OR previous.payload->>'config_generation' IS DISTINCT FROM payload->>'config_generation'
     OR NOT(previous.payload ?& ARRAY['config_index','config_term','primary_term'])
     OR (previous.payload->>'config_index')::bigint>(payload->>'config_index')::bigint
     OR (previous.payload->>'primary_term')::bigint>(payload->>'primary_term')::bigint
     OR ((previous.payload->>'config_index')::bigint=(payload->>'config_index')::bigint
         AND (previous.payload->>'primary_term')::bigint=(payload->>'primary_term')::bigint) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='pending route intent is not an older version of the verified configuration',
    DETAIL=format('operation=%s',previous.operation_key),HINT='Preserve both replicas and inspect the original intent and durable membership; do not overwrite the pending request.';
  END IF;
  idx:=partdist.replica_route_confirm(previous.operation_key,previous.payload);
  PERFORM partdist.control_proposal_observe_remote(previous.operation_key,'OP_PARTITION_SECONDARIES',previous.payload,idx,true,
   jsonb_build_object('state','superseded','by_route',payload));
 END LOOP;
 ticket:=partdist.control_proposal_reserve_remote(key,'OP_PARTITION_SECONDARIES',payload);
 idx:=partdist.replica_route_confirm(key,payload);
 expected:=payload - 'cluster_uuid';
 FOR attempt IN 1..30 LOOP
  confirmed:=true;
  FOR item IN SELECT nodename,nodeport FROM pg_dist_node WHERE isactive AND hasmetadata AND noderole='primary' ORDER BY nodeid LOOP
   BEGIN
    raw:=partdist.addr_exec(item.nodename,item.nodeport,format(
     'SELECT jsonb_build_object(''partition_id'',partition_id::bigint,''primary_node'',primary_node,''primary_term'',replica_primary_term,''secondary_nodes'',to_jsonb(secondary_nodes),''config_generation'',replica_generation,''config_index'',replica_config_index,''config_term'',replica_config_term)::text FROM partdist.partition_map WHERE partition_id=%s::oid AND primary_term=replica_primary_term',p_group),false);
    observed:=raw::jsonb;
   EXCEPTION WHEN OTHERS THEN observed:=NULL;
   END;
   IF observed IS DISTINCT FROM expected THEN confirmed:=false; END IF;
  END LOOP;
  EXIT WHEN confirmed;
  PERFORM pg_sleep(1);
 END LOOP;
 IF NOT confirmed THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route is committed but its metadata projections are pending or superseded',
   DETAIL=format('operation=%s control_index=%s',key,idx),HINT='Inspect current data membership, primary term and each metadata-node route. Preserve the source replica and retry; a committed control index alone does not authorize cleanup.';
 END IF;
 -- Configuration/leader must still match after the independent apply work.
 evidence:=partdist.addr_exec(primary_host,primary_port,format('SELECT partdist.replica_route_evidence(%s,%s)::text',p_group,primary_epoch))::jsonb;
 IF evidence->'payload' IS DISTINCT FROM payload THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='data leader or membership changed during replica-route publication';
 END IF;
 PERFORM partdist.control_proposal_observe_remote(key,'OP_PARTITION_SECONDARIES',payload,idx,true,jsonb_build_object('route',payload));
 step:='replica_route_verified';detail:=jsonb_build_object('operation_key',key,'control_index',idx,'route',payload,'source_cleanup_allowed',false);RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.sync_replica_route(bigint) FROM PUBLIC;

-- Observations for the final table-activation step; no DDL or voting changes.
-- Citus maintenance RPC otherwise retains only the primary error string.
-- Keep SQLSTATE/detail/hint in a fixed result envelope so orchestration can
-- distinguish retryable readiness from corruption or compatibility failures.
CREATE OR REPLACE FUNCTION partdist.replica_verification_report(p_group bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_replica_verification_report'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.replica_verification_report(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_readiness(p_table regclass)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE
 op partdist.shardpg_onboarding_operation%ROWTYPE;
 sh record; endpoint record; participant record; voter integer;
 proof jsonb; expected jsonb; observed jsonb; ident jsonb; registered jsonb;
 shards jsonb := '[]'::jsonb; members jsonb; raw text; participants integer; pending bigint;
 physical_name text; table_name text;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='table activation readiness requires the coordinator superuser';
 END IF;
 IF current_setting('shardpg.first_shard_coordinator')<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table activation requires the VACU first-shard transaction flow';
 END IF;
 SELECT * INTO op FROM partdist.shardpg_onboarding_operation WHERE table_oid=p_table;
 IF NOT FOUND OR op.cluster_uuid::text IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                  WHERE c.oid=p_table AND c.relfilenode=op.table_relfilenode AND c.relname=op.table_name
                    AND n.nspname=op.table_schema AND c.relkind='r' AND c.relpersistence='p') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table onboarding identity is missing or changed',
   HINT='Preserve the original table and operation UUID. Do not recreate a table to reuse old allocation history.';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=p_table AND conname='shardpg_onboarding_write_fence'
                AND contype='c' AND NOT convalidated AND pg_get_expr(conbin,conrelid)='false') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table onboarding write fence is not intact';
 END IF;
 IF EXISTS(SELECT 1 FROM pg_prepared_xacts) OR
    EXISTS(SELECT 1 FROM partdist.shardpg_onboarding_shard WHERE operation_id=op.operation_id
            AND (stage<>'placement_admitted' OR outcome<>'confirmed')) OR
    NOT EXISTS(SELECT 1 FROM partdist.shardpg_onboarding_shard WHERE operation_id=op.operation_id) OR
    EXISTS((SELECT shardid FROM pg_dist_shard WHERE logicalrelid=p_table EXCEPT
            SELECT shard_id FROM partdist.shardpg_onboarding_shard WHERE operation_id=op.operation_id)
           UNION ALL
           (SELECT shard_id FROM partdist.shardpg_onboarding_shard WHERE operation_id=op.operation_id EXCEPT
            SELECT shardid FROM pg_dist_shard WHERE logicalrelid=p_table)) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='initial admission, shard set or transaction cleanup is incomplete';
 END IF;
 table_name:=format('%I.%I',op.table_schema,op.table_name);
 FOR sh IN SELECT shard_id FROM partdist.shardpg_onboarding_shard WHERE operation_id=op.operation_id ORDER BY shard_id LOOP
  SELECT n.* INTO endpoint FROM partdist.partition_map m JOIN partdist.node_map n ON n.node_id=m.primary_node
   WHERE m.partition_id=sh.shard_id::oid AND n.status='active';
  IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('shard %s has no active primary address',sh.shard_id); END IF;
  -- This source endpoint independently authenticates and verifies every
  -- current voting replica at one fixed committed term/configuration/prefix.
  proof:=partdist.addr_exec(endpoint.hostname,endpoint.port,
    format('SELECT partdist.replica_verification_report(%s)::text',sh.shard_id))::jsonb;
  IF proof->>'state'='verification_failed' THEN
   RAISE EXCEPTION USING ERRCODE=proof->>'sqlstate',MESSAGE=format('shard %s replica verification: %s',sh.shard_id,proof->>'message'),
    DETAIL=coalesce(proof->>'detail','No remote detail'),HINT=coalesce(nullif(proof->>'hint',''),'Restore the reported stage and retry the original operation.');
  END IF;
  IF proof->>'state' IS DISTINCT FROM 'voting_replicas_verified' OR proof->>'role'<>'leader'
     OR proof->>'local_node' IS DISTINCT FROM endpoint.node_id::text
     OR proof->>'cluster_uuid' IS DISTINCT FROM op.cluster_uuid::text
     OR proof->>'group_id' IS DISTINCT FROM sh.shard_id::text
     OR proof->>'phase'<>'stable' OR proof->'learners'<>'[]'::jsonb
     OR jsonb_array_length(proof->'committed_voters')<>op.requested_replicas+1 THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('shard %s does not have the requested physically verified voting replicas',sh.shard_id),
    DETAIL=format('requested_followers=%s observation=%s',op.requested_replicas,proof),
    HINT='Complete learner admission and JOINT/FINAL with the original request UUIDs, then retry.';
  END IF;
  SELECT coalesce(jsonb_agg(v::integer ORDER BY v::integer),'[]'::jsonb) INTO members
   FROM jsonb_array_elements_text(proof->'committed_voters') x(v) WHERE v<>proof->>'local_node';
  expected:=jsonb_build_object('primary_node',(proof->>'local_node')::integer,
    'primary_term',(proof->>'current_term')::bigint,'secondary_nodes',members,
    'replica_generation',(proof->>'generation')::bigint,'replica_config_index',(proof->>'config_index')::bigint,
    'replica_config_term',(proof->>'config_term')::bigint,'replica_primary_term',(proof->>'current_term')::bigint);
  participants:=0;
  FOR participant IN SELECT nodename,nodeport FROM pg_dist_node WHERE isactive AND hasmetadata AND noderole='primary' ORDER BY nodeid LOOP
   participants:=participants+1;
   observed:=partdist.addr_exec(participant.nodename,participant.nodeport,format(
    'SELECT jsonb_build_object(''primary_node'',primary_node,''primary_term'',primary_term,''secondary_nodes'',secondary_nodes,'
    '''replica_generation'',replica_generation,''replica_config_index'',replica_config_index,''replica_config_term'',replica_config_term,'
    '''replica_primary_term'',replica_primary_term)::text FROM partdist.partition_map WHERE partition_id=%s::oid',sh.shard_id))::jsonb;
   IF observed IS DISTINCT FROM expected THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('shard %s replica route is not current at %s:%s',sh.shard_id,participant.nodename,participant.nodeport),
     HINT='Run SELECT * FROM shardpg.sync_replica_route(group_id) on the coordinator, then retry the readiness check.';
   END IF;
   raw:=partdist.addr_exec(participant.nodename,participant.nodeport,format(
    'SELECT (count(*)=1 AND bool_and(n.nodename=%L AND n.nodeport=%s AND n.isactive AND n.noderole=''primary''))::text '
    'FROM pg_dist_placement p JOIN pg_dist_node n ON n.groupid=p.groupid WHERE p.shardid=%s AND p.shardstate=1',endpoint.hostname,endpoint.port,sh.shard_id));
   IF raw IS DISTINCT FROM 'true' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('shard %s Citus placement differs from the verified primary at %s:%s',sh.shard_id,participant.nodename,participant.nodeport);
   END IF;
   raw:=partdist.addr_exec(participant.nodename,participant.nodeport,'SELECT count(*)::text FROM pg_prepared_xacts');
   pending:=raw::bigint;
   IF pending IS NULL OR pending<>0 THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('unresolved prepared transactions at %s:%s prevent table activation',participant.nodename,participant.nodeport),
     HINT='Resolve transactions through their VACU decisions; do not guess COMMIT or ROLLBACK from a management timeout.';
   END IF;
  END LOOP;
  IF participants=0 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='no active Citus metadata participants'; END IF;
  -- New members must remain the identities committed to the control ledger.
  FOR voter IN SELECT v::integer FROM jsonb_array_elements_text(proof->'committed_voters') x(v) LOOP
   registered:=partdist.pg_raft_registered_node_identity(voter);
   ident:=partdist.node_exec(voter,'SELECT partdist.pg_raft_node_identity_status()::text')::jsonb;
   IF registered->>'state' IS DISTINCT FROM 'active' OR ident->>'state' IS DISTINCT FROM 'active'
      OR ident->>'node_id' IS DISTINCT FROM voter::text OR ident->>'cluster_uuid' IS DISTINCT FROM op.cluster_uuid::text
      OR ident->>'system_identifier' IS DISTINCT FROM registered->>'system_identifier'
      OR ident->>'incarnation' IS DISTINCT FROM registered->>'incarnation' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('voting replica %s identity changed during activation readiness',voter);
   END IF;
  END LOOP;
  observed:=partdist.addr_exec(endpoint.hostname,endpoint.port,format('SELECT partdist.pg_raft_membership_status(%s)::text',sh.shard_id))::jsonb;
  -- The native verifier adds recovery evidence to the exact membership image.
  -- Require that evidence and bind its index to the still-applied prefix.
  -- The remaining JSON must match exactly, including the complete voter arrays.
  IF proof->'local_recovery_verified' IS DISTINCT FROM 'true'::jsonb
     OR proof->'baseline_incarnation_verified' IS DISTINCT FROM 'true'::jsonb
     OR proof->'rdl_config_verified' IS DISTINCT FROM 'true'::jsonb
     OR proof->'source_cleanup_allowed' IS DISTINCT FROM 'false'::jsonb
     OR coalesce((proof->>'verified_commit_term')::bigint,0)<=0
     OR coalesce((proof->>'verified_commit_index')::bigint,0)<=0
     OR coalesce((proof->>'physical_plsn')::bigint,-1)<0
     OR proof->'verified_commit_index' IS DISTINCT FROM observed->'last_applied'
     OR proof->'verified_commit_index' IS DISTINCT FROM observed->'last_log_index'
     OR proof->'verified_commit_index' IS DISTINCT FROM observed->'journal_commit_index'
     OR observed IS DISTINCT FROM (proof-ARRAY['state','physical_plsn','verified_commit_index',
          'verified_commit_term','source_cleanup_allowed','local_recovery_verified',
          'baseline_incarnation_verified','rdl_config_verified']) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('shard %s changed during table readiness verification',sh.shard_id),
    HINT='Wait for leader recovery, apply and metadata reconciliation, then retry. No write fence has been removed.';
  END IF;
  shards:=shards||jsonb_build_array(jsonb_build_object('group_id',sh.shard_id,'proof',proof,'route',expected));
 END LOOP;
 RETURN jsonb_build_object('state','table_replicas_verified','operation_id',op.operation_id,
   'table',table_name,'cluster_uuid',op.cluster_uuid,'requested_followers',op.requested_replicas,
   'shards',shards,'write_fence_removed',false,'source_cleanup_allowed',false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_readiness(regclass) FROM PUBLIC;

-- Every invocation verifies the original RLI identity and the locally committed
-- OP_REBASE + FULL/END prefix before physical replay. Ordinary AppendEntries
-- already persisted the complete history; no import or cursor reset is used. The plan comes from that verified RDL, not SQL
-- metadata or a caller-provided source file locator. No business GUC is changed.
CREATE OR REPLACE FUNCTION partdist.restore_original_replica(
    p_group bigint,p_request uuid,p_timeout_ms integer DEFAULT 60000)
RETURNS jsonb LANGUAGE plpgsql VOLATILE STRICT
SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false
AS $fn$
DECLARE
    imported jsonb;
    plan jsonb;
    mapping jsonb;
    baseline jsonb;
    loc oid;
    source_node integer;
    expected jsonb;
    observed jsonb;
    roles integer[];
    ords integer[];
    spcs oid[];
    dbs oid[];
    rels oid[];
    applied bigint;
BEGIN
    IF p_timeout_ms<1 OR p_timeout_ms>300000 THEN
        RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='original replica replay timeout must be between 1 and 300000 ms';
    END IF;
    imported := partdist.pg_raft_group_original_replay_plan(p_group,p_request);
    loc := (imported->>'local_oid')::oid;
    source_node := (partdist.pg_raft_membership_status(p_group)->>'leader_node')::integer;
    IF coalesce(source_node,0)<=0 THEN
        RAISE EXCEPTION USING ERRCODE='55000',
            MESSAGE='original replica recovery is waiting for an elected data leader',
            HINT='Retry the same recovery request after this group has a leader.';
    END IF;
    PERFORM partdist.verify_local_replica_schema(loc,p_group,source_node);
    plan := imported->'baseline_plan';
    IF plan IS NULL OR plan='null'::jsonb THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='no complete committed targeted original replica baseline is available',
            HINT='Run pg_raft_group_prepare_original_baseline alone on the current data leader and retry that same recovery UUID until baseline_committed, then resume here.';
    END IF;
    IF (plan->>'end_plsn')::bigint>(imported->>'physical_plsn')::bigint THEN
        RAISE EXCEPTION USING ERRCODE='XX001', MESSAGE='baseline exceeds the independently durable imported prefix';
    END IF;
    baseline := partdist.shard_baseline_status(loc);
    mapping := partdist.replay_mapping_status(loc);
        SELECT array_agg(x.role ORDER BY x.role,x.ord),array_agg(x.ord ORDER BY x.role,x.ord),
               array_agg(x.spc::oid ORDER BY x.role,x.ord),array_agg(x.db::oid ORDER BY x.role,x.ord),
               array_agg(x.relnum::oid ORDER BY x.role,x.ord)
          INTO roles,ords,spcs,dbs,rels FROM jsonb_to_recordset(plan->'fileset')
          AS x(role integer,ord integer,spc bigint,db bigint,relnum bigint);
    IF mapping->>'state'='missing' THEN
        IF baseline->>'state'<>'missing' OR baseline->>'checkpoint_durable' IS NOT NULL THEN
            RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='original replica has incomplete replay history without its mapping',
                HINT='Preserve the relation, checkpoint, baseline and RDL. Restore the exact verified mapping through controlled recovery; never initialize over this state.';
        END IF;
        PERFORM partdist.replay_set_locmap(loc::regclass,roles,ords,spcs,dbs,rels,(plan->>'base_plsn')::bigint);
        mapping := partdist.replay_mapping_status(loc);
    END IF;
    IF mapping->>'state'<>'present' OR mapping->>'base_plsn' IS DISTINCT FROM plan->>'base_plsn' THEN
        RAISE EXCEPTION USING ERRCODE='XX001', MESSAGE='persisted original replica replay origin conflicts with its committed baseline';
    END IF;
    IF baseline->>'state'<>'complete' THEN
    SELECT jsonb_agg(jsonb_build_array(x.role,x.ord,x.spc,x.db,x.relnum,l.spc::bigint,l.db::bigint,l.relnum::bigint)
                     ORDER BY x.role,x.ord)
      INTO expected FROM jsonb_to_recordset(plan->'fileset') AS x(role integer,ord integer,spc bigint,db bigint,relnum bigint)
      FULL JOIN partdist.shard_fileset(loc::regclass) l ON x.role=l.role AND x.ord=l.ord;
    SELECT jsonb_agg(jsonb_build_array(x.role,x.ord,x.spc,x.db,x.relnum,x.local_spc,x.local_db,x.local_relnum)
                     ORDER BY x.role,x.ord)
      INTO observed FROM jsonb_to_recordset(mapping->'fileset') AS x(role integer,ord integer,spc bigint,db bigint,relnum bigint,
                                                                 local_spc bigint,local_db bigint,local_relnum bigint);
    IF expected IS DISTINCT FROM observed THEN
        RAISE EXCEPTION USING ERRCODE='XX001', MESSAGE='original replica file mapping differs from the source baseline or local relation fileset',
            HINT='Inspect schema, indexes, TOAST and relation identities; do not overwrite the existing mapping.';
    END IF;
    END IF;
    PERFORM partdist.replay_enable(loc::regclass);
    -- Replay through the verified committed prefix captured above. Local flush
    -- alone never authorizes replay.
    applied := partdist.replay_catchup(loc::regclass,(imported->>'physical_plsn')::bigint,p_timeout_ms);
    baseline := partdist.shard_baseline_status(loc);
    IF baseline->>'state'<>'complete' OR baseline->>'baseline_durable'<>'true' OR
       baseline->>'base_plsn' IS DISTINCT FROM plan->>'base_plsn' OR
       baseline->>'end_plsn' IS DISTINCT FROM plan->>'end_plsn' OR
       (baseline->>'checkpoint_durable')::bigint<(plan->>'end_plsn')::bigint THEN
        RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='original replica replay has not established a matching durable baseline',
            HINT='Inspect replay_status, shard_baseline_status and server logs, then resume the same recovery UUID. Do not switch routing or clean the source.';
    END IF;
    imported := partdist.pg_raft_group_original_replay_status(p_group,p_request);
    IF imported->>'recovery_verified' IS DISTINCT FROM 'true' THEN
        RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original replica has not durably replayed the committed recovery prefix';
    END IF;
    RETURN jsonb_build_object('state','original_replica_baseline_restored','group_id',p_group,
        'local_oid',loc::bigint,'baseline_plan',plan,'baseline',baseline,'applied_plsn',applied,
        'restart_verified',false,'membership_changed',false,'source_cleanup_allowed',false);
END
$fn$;
REVOKE ALL ON FUNCTION partdist.restore_original_replica(bigint,uuid,integer) FROM PUBLIC;

-- The input must come from independently validated RDL history. These fixed
-- superuser recovery functions grant no vote and publish no applied cursor.
CREATE OR REPLACE FUNCTION partdist.partwal_verify_and_sync_batch(oid,text[],text[])
RETURNS integer AS '$libdir/pg_partdist', 'pg_partdist_partwal_verify_and_sync_batch'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.partwal_verify_and_sync_batch(oid,text[],text[]) FROM PUBLIC;
COMMENT ON FUNCTION partdist.partwal_verify_and_sync_batch(oid,text[],text[]) IS
'Compare exact RDL descriptors and bytes, sync matching ParWAL segments/directory/checkpoint, or use bounded exact-tail repair; at most 32 records and 1 MiB per batch (one larger record allowed). No cached durability proof.';

-- Activation is a fixed metadata operation after real physical admission.
-- The control RDL is its authority. SQL rows are replayable projections and
-- local PG receipts are atomic with removal of the two known CHECK fences.
-- No business-protocol setting is disabled by any endpoint in this file.
CREATE TABLE IF NOT EXISTS partdist.table_activation_authorization (
 operation_id uuid PRIMARY KEY, payload jsonb NOT NULL,
 control_index bigint NOT NULL CHECK(control_index>0),
 control_term bigint NOT NULL CHECK(control_term>0),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
CREATE TABLE IF NOT EXISTS partdist.table_activation_local (
 operation_id uuid NOT NULL REFERENCES partdist.table_activation_authorization(operation_id),
 relation_id oid NOT NULL, relfilenode oid NOT NULL,
 system_identifier text NOT NULL, incarnation uuid NOT NULL,
 released_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(operation_id,relation_id)
);
REVOKE ALL ON partdist.table_activation_authorization,partdist.table_activation_local FROM PUBLIC;
ALTER TABLE partdist.shardpg_onboarding_operation DROP CONSTRAINT IF EXISTS shardpg_onboarding_operation_state_check;
ALTER TABLE partdist.shardpg_onboarding_operation ADD CONSTRAINT shardpg_onboarding_operation_state_check
 CHECK(state IN ('schema_ready','partial','awaiting_membership','activation_authorized','active'));

CREATE OR REPLACE FUNCTION partdist.table_activation_manifest(p_operation uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.shardpg_onboarding_operation%ROWTYPE; result jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='table activation manifest requires the coordinator superuser';
 END IF;
 SELECT * INTO STRICT op FROM partdist.shardpg_onboarding_operation WHERE operation_id=p_operation;
 IF op.cluster_uuid::text IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
     WHERE c.oid=op.table_oid AND c.relfilenode=op.table_relfilenode AND c.relname=op.table_name
       AND n.nspname=op.table_schema AND c.relkind='r' AND c.relpersistence='p')
    OR EXISTS((SELECT shardid FROM pg_dist_shard WHERE logicalrelid=op.table_oid EXCEPT
               SELECT shard_id FROM partdist.shardpg_onboarding_shard WHERE operation_id=p_operation)
      UNION ALL(SELECT shard_id FROM partdist.shardpg_onboarding_shard WHERE operation_id=p_operation EXCEPT
               SELECT shardid FROM pg_dist_shard WHERE logicalrelid=op.table_oid)) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table activation identity or allocated shard set changed';
 END IF;
 result:=jsonb_build_object('cluster_uuid',op.cluster_uuid,'operation_id',op.operation_id,
  'schema',op.table_schema,'table',op.table_name,'followers',op.requested_replicas,
  'shards',(SELECT jsonb_agg(jsonb_build_array(shard_id,shard_id+1) ORDER BY shard_id)
             FROM partdist.shardpg_onboarding_shard WHERE operation_id=p_operation));
 IF result->'shards' IS NULL OR octet_length(result::text)>767 THEN
  RAISE EXCEPTION USING ERRCODE='54000',MESSAGE='table activation manifest exceeds the current single-record control format',
   HINT='Keep the table fenced. Large manifests require a chunked authorization protocol; do not omit shards from the request.';
 END IF;
 RETURN result;
END $fn$;
REVOKE ALL ON FUNCTION partdist.table_activation_manifest(uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.table_activation_request_check(p jsonb)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE expected jsonb; proof jsonb; relation_id oid;
BEGIN
 expected:=partdist.table_activation_manifest((p->>'operation_id')::uuid);
 IF expected IS DISTINCT FROM p THEN
  RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='table activation request differs from its original immutable manifest';
 END IF;
 SELECT table_oid INTO STRICT relation_id FROM partdist.shardpg_onboarding_operation
  WHERE operation_id=(p->>'operation_id')::uuid;
 -- Schema/layout and the physical TOAST translation must be verified before
 -- an authorization can exist. The matching replay implementation supplies
 -- this verifier; an incomplete SQL/binary upgrade fails before proposal.
 PERFORM partdist.replica_schema_readiness((p->>'operation_id')::uuid);
 proof:=partdist.shardpg_onboarding_readiness(relation_id::regclass);
 RETURN proof->>'state'='table_replicas_verified' AND proof->>'operation_id'=p->>'operation_id';
END $fn$;
REVOKE ALL ON FUNCTION partdist.table_activation_request_check(jsonb) FROM PUBLIC;

-- The control leader obtains fresh checks through an independent coordinator
-- connection. It never trusts a caller-supplied readiness JSON document.
CREATE OR REPLACE FUNCTION partdist.table_activation_validate_request(p jsonb)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE raw text; coordinator integer:=current_setting('pg_raft.coordinator_node_id')::integer;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR p->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid() THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='activation validation requires the matching cluster superuser';
 END IF;
 raw:=partdist.node_exec(coordinator,format('SELECT partdist.table_activation_request_check(%L::jsonb)::text',p::text));
 RETURN raw IS NOT DISTINCT FROM 'true';
END $fn$;
REVOKE ALL ON FUNCTION partdist.table_activation_validate_request(jsonb) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_table_activation_propose(text) RETURNS bigint
AS '$libdir/pg_raft','pg_raft_table_activation_propose' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.pg_raft_table_activation_propose(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.raft_apply_table_activation(p jsonb,p_index bigint,p_term bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE old partdist.table_activation_authorization%ROWTYPE; item jsonb; op uuid; prev bigint:=0;
BEGIN
 IF p_index IS NULL OR p_index<=0 OR p_term IS NULL OR p_term<=0 OR jsonb_typeof(p) IS DISTINCT FROM 'object'
    OR (SELECT count(*) FROM jsonb_object_keys(p))<>6
    OR NOT(p ?& ARRAY['cluster_uuid','operation_id','schema','table','followers','shards'])
    OR p->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR jsonb_typeof(p->'shards') IS DISTINCT FROM 'array'
    OR jsonb_array_length(p->'shards')=0 OR octet_length(p::text)>767
    OR coalesce(p->>'schema','')='' OR coalesce(p->>'table','')=''
    OR (p->>'followers')::integer NOT BETWEEN 1 AND 16 THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='invalid committed table activation manifest';
 END IF;
 op:=(p->>'operation_id')::uuid;
 IF op IS NULL OR op='00000000-0000-0000-0000-000000000000'::uuid THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='invalid table activation operation identity';
 END IF;
 FOR item IN SELECT value FROM jsonb_array_elements(p->'shards') LOOP
  IF jsonb_typeof(item)<>'array' OR jsonb_array_length(item)<>2 OR (item->>0)::bigint<=prev
     OR (item->>1)::bigint<>(item->>0)::bigint+1 OR NOT EXISTS(
      SELECT 1 FROM partdist.raft_group_genesis WHERE group_id=(item->>0)::bigint
       AND generation=(item->>1)::bigint AND state='allocated') THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='table activation allocation history is inconsistent';
  END IF;
  prev:=(item->>0)::bigint;
 END LOOP;
 SELECT * INTO old FROM partdist.table_activation_authorization WHERE operation_id=op;
 IF FOUND THEN
  IF old.payload IS DISTINCT FROM p OR old.control_index<>p_index OR old.control_term<>p_term THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='table activation authorization conflicts with committed history';
  END IF;
  RETURN true;
 END IF;
 INSERT INTO partdist.table_activation_authorization(operation_id,payload,control_index,control_term)
 VALUES(op,p,p_index,p_term);
 UPDATE partdist.shardpg_onboarding_operation SET state='activation_authorized',updated_at=clock_timestamp()
  WHERE operation_id=op AND state<>'active';
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.raft_apply_table_activation(jsonb,bigint,bigint) FROM PUBLIC;

-- A node synchronized AFTER activation receives an unfenced logical metadata
-- table from Citus; it never owned that table's original local fence receipt.
-- Reconstruct that metadata receipt from current coordinator authority only.
-- Physical replica receipts are NOT reconstructible through this endpoint.
CREATE OR REPLACE FUNCTION partdist.table_activation_metadata_authority(p_operation uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.shardpg_onboarding_operation%ROWTYPE;
 auth partdist.table_activation_authorization%ROWTYPE; receipt partdist.table_activation_local%ROWTYPE;
 identity jsonb; registered jsonb; members jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id')
    OR current_setting('shardpg.first_shard_coordinator')<>'on'
    OR current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on'
    OR EXISTS(SELECT 1 FROM pg_prepared_xacts) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata activation authority requires the durable VACU coordinator';
 END IF;
 SELECT * INTO STRICT op FROM partdist.shardpg_onboarding_operation WHERE operation_id=p_operation;
 SELECT * INTO STRICT auth FROM partdist.table_activation_authorization WHERE operation_id=p_operation;
 SELECT * INTO STRICT receipt FROM partdist.table_activation_local WHERE operation_id=p_operation AND relation_id=op.table_oid;
 identity:=partdist.pg_raft_node_identity_status();
 registered:=partdist.pg_raft_registered_node_identity(current_setting('pg_raft.node_id')::integer);
 members:=partdist.pg_raft_membership_status(0);
 IF op.state<>'active' OR auth.payload IS DISTINCT FROM partdist.table_activation_manifest(p_operation)
    OR identity->>'state' IS DISTINCT FROM 'active' OR registered->>'state' IS DISTINCT FROM 'active'
    OR identity->>'system_identifier' IS DISTINCT FROM registered->>'system_identifier'
    OR identity->>'incarnation' IS DISTINCT FROM registered->>'incarnation'
    OR receipt.system_identifier IS DISTINCT FROM identity->>'system_identifier'
    OR receipt.incarnation::text IS DISTINCT FROM identity->>'incarnation'
    OR members->>'phase' IS DISTINCT FROM 'stable' OR members->>'local_voter' IS DISTINCT FROM 'true'
    OR NOT coalesce((members->>'last_applied')::bigint>=auth.control_index,false)
    OR NOT EXISTS(SELECT 1 FROM pg_class WHERE oid=receipt.relation_id AND relfilenode=receipt.relfilenode)
    OR EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=op.table_oid
       AND conname IN ('shardpg_onboarding_write_fence','shardpg_learner_write_fence')) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='coordinator metadata activation authority or original receipt is incomplete';
 END IF;
 RETURN jsonb_build_object('authorization',to_jsonb(auth)-'created_at','metadata',partdist.node_metadata_observation(),
  'schema',partdist.replica_schema_signature(op.table_oid));
END $fn$;
REVOKE ALL ON FUNCTION partdist.table_activation_metadata_authority(uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.activation_wal_ready(bigint,bigint,oid) RETURNS boolean
AS '$libdir/pg_partdist','partdist_activation_wal_ready' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.activation_wal_ready(bigint,bigint,oid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.table_activation_local_check(p_rel oid,p_operation uuid)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false AS $fn$
DECLARE auth partdist.table_activation_authorization%ROWTYPE; receipt partdist.table_activation_local%ROWTYPE;
 identity jsonb; registered jsonb; members jsonb; baseline jsonb; relation_row record;
 authority jsonb; local_metadata jsonb;
 shard bigint; logical_id oid; physical bigint; constraint_row record; fence_count integer:=0;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR current_setting('shardpg.first_shard_coordinator')<>'on'
    OR current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on'
    OR EXISTS(SELECT 1 FROM pg_prepared_xacts) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation release requires VACU, durable writes and no unresolved prepared transactions';
 END IF;
 PERFORM set_config('synchronous_commit','on',true);
 SELECT * INTO STRICT auth FROM partdist.table_activation_authorization WHERE operation_id=p_operation;
 members:=partdist.pg_raft_membership_status(0);
 IF members IS NULL OR auth.payload->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR (members->>'last_applied')::bigint<auth.control_index THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table activation control authorization is not applied locally';
 END IF;
 identity:=partdist.pg_raft_node_identity_status();
 registered:=partdist.pg_raft_registered_node_identity(current_setting('pg_raft.node_id')::integer);
 IF identity->>'state' IS DISTINCT FROM 'active' OR registered->>'state' IS DISTINCT FROM 'active'
    OR identity->>'system_identifier' IS DISTINCT FROM registered->>'system_identifier'
    OR identity->>'incarnation' IS DISTINCT FROM registered->>'incarnation' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation node identity is not current';
 END IF;
 SELECT c.*,n.nspname INTO STRICT relation_row FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE c.oid=p_rel;
 SELECT global_shard_id,logical_relid INTO shard,logical_id FROM partdist.shard_identity WHERE local_oid=p_rel;
 IF shard IS NULL THEN
  IF relation_row.nspname<>auth.payload->>'schema' OR relation_row.relname<>auth.payload->>'table'
     OR NOT EXISTS(SELECT 1 FROM pg_dist_partition WHERE logicalrelid=p_rel AND partmethod='h')
     OR NOT EXISTS(SELECT 1 FROM pg_dist_node WHERE nodename=registered->>'hostname'
          AND nodeport=(registered->>'port')::integer AND isactive AND hasmetadata AND noderole='primary') THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation relation is not the authorized metadata table';
  END IF;
 ELSE
  IF NOT(auth.payload->'shards' @> jsonb_build_array(jsonb_build_array(shard,shard+1)))
     OR NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
          WHERE c.oid=logical_id AND c.relname=auth.payload->>'table' AND n.nspname=auth.payload->>'schema') THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation relation is not an authorized physical shard';
  END IF;
  members:=partdist.pg_raft_membership_status(shard);
  IF members IS NULL OR members->>'phase' IS DISTINCT FROM 'stable' OR members->>'local_voter' IS DISTINCT FROM 'true'
     OR members->'learners'<>'[]'::jsonb OR members->'effective_old_voters' IS DISTINCT FROM members->'committed_voters'
     OR members->'effective_new_voters'<>'[]'::jsonb
     OR jsonb_array_length(members->'committed_voters')<>(auth.payload->>'followers')::integer+1
     OR members->>'last_applied' IS DISTINCT FROM members->>'journal_commit_index'
     OR members->>'last_log_index' IS DISTINCT FROM members->>'journal_commit_index' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation shard is not an applied member of a stable final configuration';
  END IF;
  IF partdist.activation_wal_ready(shard,shard+1,p_rel) IS DISTINCT FROM true THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='physical activation is waiting for its local recovery WAL seal';
  END IF;
  physical:=partdist.pg_raft_group_committed_plsn(shard);
  IF partdist.replay_schema_ready(p_rel) IS DISTINCT FROM true THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation replica tuple-layout recovery metadata is unavailable';
  END IF;
  IF members->>'role'='leader' THEN
   -- Physical bytes and a consensus role alone do not finish the local
   -- handover. Its callback can still be retrying a durable fileset record;
   -- removing the table fence then would publish an active table whose
   -- first ordinary SELECT is rejected as replica-shell access. Observe the
   -- existing native promoted-role proof, without setting that role here.
   IF partdist.pg_raft_group_service_ready(shard) IS DISTINCT FROM true
      OR partdist.shard_promoted_selfheld(p_rel) IS DISTINCT FROM true THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation leader handover is pending',
     DETAIL=format('group=%s local_oid=%s operation=%s',shard,p_rel,p_operation),
     HINT='Wait for the original committed primary-switch callback to complete. Retry the same activation; do not change replay flags or promoted markers.';
   END IF;
   IF NOT partdist.pg_raft_group_local_primary_ready(shard,p_rel,physical) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation leader physical recovery is incomplete';
   END IF;
  ELSE
   baseline:=partdist.shard_baseline_status(p_rel);
   IF baseline->>'state' IS DISTINCT FROM 'complete' OR baseline->>'baseline_durable' IS DISTINCT FROM 'true'
      OR baseline->>'checkpoint_durable' IS NULL OR physical IS NULL
      OR (baseline->>'checkpoint_durable')::bigint<physical THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation follower baseline or durable replay checkpoint is incomplete';
   END IF;
  END IF;
 END IF;
 IF relation_row.relkind<>'r' OR relation_row.relpersistence<>'p' OR relation_row.relfilenode=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation relation storage is incompatible';
 END IF;
 SELECT * INTO receipt FROM partdist.table_activation_local WHERE operation_id=p_operation AND relation_id=p_rel;
 IF FOUND AND (receipt.relfilenode<>relation_row.relfilenode OR receipt.system_identifier<>identity->>'system_identifier'
      OR receipt.incarnation<>(identity->>'incarnation')::uuid) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation receipt belongs to a different relation or node incarnation';
 END IF;
 FOR constraint_row IN SELECT * FROM pg_constraint WHERE conrelid=p_rel
    AND conname IN ('shardpg_onboarding_write_fence','shardpg_learner_write_fence') LOOP
  -- Citus/CREATE LIKE may mark a copied CHECK(false) as validated because
  -- its newly created table is empty. Both forms still enforce all writes.
  IF constraint_row.contype<>'c' OR pg_get_expr(constraint_row.conbin,p_rel)<>'false' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation write fence definition changed';
  END IF;
  fence_count:=fence_count+1;
 END LOOP;
 IF shard IS NULL AND fence_count=0 AND receipt.operation_id IS NULL
    AND NOT citus_is_coordinator() THEN
  -- This is a rebuildable, empty logical metadata object. A physical shard
  -- still requires its original fence or atomic release receipt below. Bind
  -- the reconstruction to authenticated current coordinator state, exact
  -- authorization, complete metadata and the active local incarnation.
  IF pg_relation_size(p_rel)<>0 OR EXISTS(SELECT 1 FROM partdist.shard_identity WHERE local_oid=p_rel)
     OR NOT EXISTS(SELECT 1 FROM pg_dist_node WHERE nodename=registered->>'hostname'
       AND nodeport=(registered->>'port')::integer AND isactive AND hasmetadata AND metadatasynced AND noderole='primary') THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='unreceipted logical activation requires empty synchronized metadata storage';
  END IF;
  authority:=partdist.node_exec(current_setting('pg_raft.coordinator_node_id')::integer,
    format('SELECT partdist.table_activation_metadata_authority(%L::uuid)::text',p_operation))::jsonb;
  local_metadata:=partdist.node_metadata_observation();
  IF authority->'authorization' IS DISTINCT FROM (to_jsonb(auth)-'created_at')
     OR authority->'schema' IS DISTINCT FROM partdist.replica_schema_signature(p_rel)
     OR authority->'metadata'->'nodes' IS DISTINCT FROM local_metadata->'nodes'
     OR authority->'metadata'->'shards' IS DISTINCT FROM local_metadata->'shards'
     OR authority->'metadata'->>'prepared' IS DISTINCT FROM '0'
     OR local_metadata->>'prepared' IS DISTINCT FROM '0' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='logical metadata activation differs from current coordinator authority';
  END IF;
  RETURN true;
 END IF;
 IF (fence_count=0)<>(receipt.operation_id IS NOT NULL) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation fence and durable local receipt disagree',
   DETAIL=format('relation=%s shard=%s fences=%s receipt=%s',p_rel,coalesce(shard::text,'logical metadata'),fence_count,receipt.operation_id IS NOT NULL),
   HINT='Preserve the relation and operation records; do not remove constraints or insert receipt rows manually.';
 END IF;
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.table_activation_local_check(oid,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.table_activation_local_record(p_rel oid,p_operation uuid)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE identity jsonb:=partdist.pg_raft_node_identity_status();
BEGIN
 IF EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=p_rel AND conname IN
    ('shardpg_onboarding_write_fence','shardpg_learner_write_fence')) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='activation fences remain before receipt commit';
 END IF;
 INSERT INTO partdist.table_activation_local(operation_id,relation_id,relfilenode,system_identifier,incarnation)
 SELECT p_operation,p_rel,relfilenode,identity->>'system_identifier',(identity->>'incarnation')::uuid
 FROM pg_class WHERE oid=p_rel ON CONFLICT DO NOTHING;
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.table_activation_local_record(oid,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.release_activation_fences(oid,uuid) RETURNS boolean
AS '$libdir/pg_partdist','partdist_release_activation_fences' LANGUAGE C STRICT VOLATILE
SET citus.enable_ddl_propagation=off SET citus.override_table_visibility=false;
REVOKE ALL ON FUNCTION partdist.release_activation_fences(oid,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.activate_table_oid(p_table oid)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.shardpg_onboarding_operation%ROWTYPE; manifest jsonb; observed jsonb; status jsonb;
 activation_auth partdist.table_activation_authorization%ROWTYPE;
 coordinator record; participant record; item jsonb; endpoint record; voter integer; leader integer;
 idx bigint; raw text; relation_id oid; complete boolean; attempt integer;
 error_code text; error_message text; error_detail text; error_hint text;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table activation must connect to the Citus coordinator';
 END IF;
 SELECT * INTO STRICT op FROM partdist.shardpg_onboarding_operation WHERE table_oid=p_table;
 PERFORM pg_advisory_xact_lock(1936748899,(op.table_oid::bigint%2147483647)::integer);
 manifest:=partdist.table_activation_manifest(op.operation_id);
 SELECT n.hostname,n.port INTO STRICT coordinator FROM partdist.node_map n
 WHERE n.node_id=current_setting('pg_raft.coordinator_node_id')::integer AND n.status='active';
 IF op.state='active' THEN
  -- A completed request is historical completion, not a new activation or
  -- a current-health audit. Recheck the original immutable authorization
  -- against the independent control journal and the coordinator's atomic
  -- fence-release receipt. Do not republish routes or make a completed retry
  -- depend on a fresh full-cluster physical scan. Business access continues
  -- to enforce the current leader/recovery gates independently.
  SELECT * INTO STRICT activation_auth FROM partdist.table_activation_authorization
   WHERE operation_id=op.operation_id;
  IF activation_auth.payload IS DISTINCT FROM manifest
     OR partdist.table_activation_local_check(op.table_oid,op.operation_id) IS DISTINCT FROM true THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed table activation identity or local receipt is inconsistent';
  END IF;
  leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
  raw:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_table_activation_propose(%L)::text',manifest::text));
  IF raw IS DISTINCT FROM activation_auth.control_index::text THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed table activation journal confirmation is pending',
    HINT='Retain the original table and operation. Restore control connectivity and retry the same request.';
  END IF;
  step:='table_active';detail:=jsonb_build_object('operation_id',op.operation_id,
   'control_index',activation_auth.control_index,'table',format('%I.%I',op.table_schema,op.table_name),
   'business_flow','VACU','already_active',true,'historical_completion',true,
   'current_replica_health_checked',false,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
 END IF;
 -- Restart/leadership changes legitimately invalidate a previous route's
 -- term. Reconcile through the normal independent management endpoint before
 -- readiness; never patch partition_map or Citus placements in this caller.
 FOR item IN SELECT value FROM jsonb_array_elements(manifest->'shards') LOOP
  BEGIN
   PERFORM partdist.addr_exec(coordinator.hostname,coordinator.port,
    format('SELECT detail FROM shardpg.sync_replica_route(%s)',item->>0));
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
    error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
   -- Route publication uses independent committed requests. A readiness
   -- race after membership verification is pending work, not permission to
   -- replace the operation or rerun DDL. Preserve hard errors as errors.
   IF error_code NOT IN ('55000','55P03','P0001') OR NOT (
      error_message LIKE '%physical recovery proof is pending%'
      OR error_message LIKE '%transition is busy%'
      OR error_message LIKE '%changed while verifying replica route%'
      OR error_message LIKE '%metadata projections are pending or superseded%'
       OR error_message LIKE '%replica route requires the stable committed data leader configuration%'
      OR error_message LIKE '%changed during replica-route publication%') THEN RAISE; END IF;
   step:='activation_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
    'stage','replica_route','shard_id',(item->>0)::bigint,'outcome','pending',
    'sqlstate',error_code,'message',error_message,'detail',error_detail,'hint',error_hint,
    'retry_same_operation',true,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
  END;
 END LOOP;
 leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
 raw:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_table_activation_propose(%L)::text',manifest::text));
 IF NOT coalesce(raw ~ '^[1-9][0-9]*$',false) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table activation proposal result is unknown',
   HINT='Restore connectivity and retry the same table operation; retain the existing physical replicas.';
 END IF;
 idx:=raw::bigint;
 FOR attempt IN 1..30 LOOP
  complete:=true;
  FOR participant IN SELECT nodename,nodeport FROM pg_dist_node WHERE isactive AND hasmetadata AND noderole='primary' LOOP
   -- An asynchronously applied authorization may not exist on this node
   -- yet. addr_exec represents no row/NULL as empty text; it is pending
   -- observation, never an empty JSON document or permission to activate.
   raw:=partdist.addr_exec(participant.nodename,participant.nodeport,format(
    'SELECT jsonb_build_object(''payload'',payload,''control_index'',control_index)::text FROM partdist.table_activation_authorization WHERE operation_id=%L::uuid',op.operation_id::text),false);
   observed:=nullif(btrim(raw),'')::jsonb;
   IF observed->'payload' IS DISTINCT FROM manifest OR (observed->>'control_index')::bigint IS DISTINCT FROM idx THEN complete:=false; END IF;
  END LOOP;
  EXIT WHEN complete;
  PERFORM pg_sleep(1);
 END LOOP;
 IF NOT complete THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table activation committed; metadata application is pending',
   DETAIL=format('operation=%s control_index=%s',op.operation_id,idx),HINT='Resume the same table after control application and connectivity recover.';
 END IF;
 -- The initial empty-node recovery predates replica creation. Require a
 -- durable local WAL cut for each exact voter before releasing any fence.
 complete:=true;
 FOR item IN SELECT value FROM jsonb_array_elements(manifest->'shards') LOOP
  SELECT n.* INTO STRICT endpoint FROM partdist.partition_map m JOIN partdist.node_map n ON n.node_id=m.primary_node
   WHERE m.partition_id=(item->>0)::oid AND n.status='active';
  status:=partdist.node_exec(endpoint.node_id,format('SELECT partdist.pg_raft_membership_status(%s)::text',item->>0))::jsonb;
  IF status->>'phase' IS DISTINCT FROM 'stable' OR jsonb_array_length(status->'committed_voters') IS DISTINCT FROM op.requested_replicas+1 THEN
   complete:=false; CONTINUE;
  END IF;
  FOR voter IN SELECT value::integer FROM jsonb_array_elements_text(status->'committed_voters') LOOP
   raw:=partdist.node_exec(voter,format('SELECT partdist.activation_wal_ready(%s,%s,local_oid)::text FROM partdist.shard_identity WHERE global_shard_id=%s',item->>0,item->>1,item->>0));
   IF raw IS DISTINCT FROM 'true' THEN complete:=false; END IF;
  END LOOP;
 END LOOP;
 IF NOT complete THEN
  step:='activation_pending';detail:=jsonb_build_object('operation_id',op.operation_id,'stage','replica_wal_seal',
   'retry_same_operation',true,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
 END IF;
 -- Release voting physical shards before logical metadata. Removed copies
 -- keep their fences and are never treated as active replicas by this step.
 FOR item IN SELECT value FROM jsonb_array_elements(manifest->'shards') LOOP
  SELECT n.* INTO STRICT endpoint FROM partdist.partition_map m JOIN partdist.node_map n ON n.node_id=m.primary_node
   WHERE m.partition_id=(item->>0)::oid AND n.status='active';
  status:=partdist.addr_exec(endpoint.hostname,endpoint.port,format('SELECT partdist.pg_raft_group_verify_replicas(%s)::text',item->>0))::jsonb;
  IF status->>'state' IS DISTINCT FROM 'voting_replicas_verified' OR status->>'generation' IS DISTINCT FROM item->>1
     OR jsonb_array_length(status->'committed_voters')<>op.requested_replicas+1 OR status->'learners'<>'[]'::jsonb THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='table replica readiness changed after activation authorization';
  END IF;
  FOR voter IN SELECT value::integer FROM jsonb_array_elements_text(status->'committed_voters') LOOP
   raw:=partdist.node_exec(voter,format('SELECT local_oid::text FROM partdist.shard_identity WHERE global_shard_id=%s',item->>0));
   relation_id:=raw::oid;
   raw:=partdist.node_exec(voter,format('SELECT partdist.release_activation_fences(%s::oid,%L::uuid)::text',relation_id,op.operation_id::text));
   IF raw IS DISTINCT FROM 'true' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='physical fence release result is unknown',
     DETAIL=format('operation=%s shard=%s node=%s',op.operation_id,item->>0,voter),HINT='Retry the same table; the local PG receipt and constraints are committed atomically.';
   END IF;
  END LOOP;
 END LOOP;
 FOR participant IN SELECT nodename,nodeport FROM pg_dist_node WHERE isactive AND hasmetadata AND noderole='primary' ORDER BY nodeid LOOP
  raw:=partdist.addr_exec(participant.nodename,participant.nodeport,format(
   'SELECT partdist.release_activation_fences(%L::regclass::oid,%L::uuid)::text',format('%I.%I',op.table_schema,op.table_name),op.operation_id::text));
  IF raw IS DISTINCT FROM 'true' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='logical table fence release result is unknown',
    DETAIL=format('operation=%s endpoint=%s:%s',op.operation_id,participant.nodename,participant.nodeport),HINT='Retry the same table operation; do not replace the table or its journal.';
  END IF;
 END LOOP;
 UPDATE partdist.shardpg_onboarding_operation SET state='active',updated_at=clock_timestamp() WHERE operation_id=op.operation_id;
 step:='table_active';detail:=jsonb_build_object('operation_id',op.operation_id,'control_index',idx,
  'table',format('%I.%I',op.table_schema,op.table_name),'business_flow','VACU','source_cleanup_allowed',false);RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION partdist.activate_table_oid(oid) FROM PUBLIC;

-- Resolve a relation name in the caller's search path BEFORE entering the
-- fixed internal policy path. Literal customer and schema-qualified names
-- select the same immutable OID; the private implementation still checks its
-- original table receipt, manifest, control authorization and every replica.
CREATE OR REPLACE FUNCTION shardpg.activate_table(p_table text)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE AS $fn$
DECLARE relation_id oid;
BEGIN
 relation_id:=pg_catalog.to_regclass(p_table)::oid;
 IF relation_id IS NULL THEN
  RAISE EXCEPTION USING ERRCODE='42P01',MESSAGE=pg_catalog.format('table %s does not exist in the caller search path',p_table),
   HINT='Use the original schema-qualified table name; do not create a replacement table or operation.';
 END IF;
 RETURN QUERY SELECT * FROM partdist.activate_table_oid(relation_id);
END $fn$;
REVOKE ALL ON FUNCTION shardpg.activate_table(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_status(p_tbl regclass)
RETURNS jsonb LANGUAGE sql STABLE AS $fn$
 SELECT jsonb_build_object('operation_id',o.operation_id,'state',o.state,'table_oid',o.table_oid,
  'cluster_uuid',o.cluster_uuid,'replicas',o.requested_replicas,'admission_ready',o.state='active',
  'activation_control_index',(SELECT control_index FROM partdist.table_activation_authorization a WHERE a.operation_id=o.operation_id),
  'shards',coalesce((SELECT jsonb_agg(jsonb_build_object('shard_id',s.shard_id,'allocation_request',s.allocation_request,
   'placement_node',s.placement_node,'stage',s.stage,'outcome',s.outcome,'control_index',s.control_index,
   'attempts',s.attempts,'detail',s.detail) ORDER BY s.shard_id)
   FROM partdist.shardpg_onboarding_shard s WHERE s.operation_id=o.operation_id),'[]'::jsonb))
 FROM partdist.shardpg_onboarding_operation o WHERE o.table_oid=p_tbl
$fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_status(regclass) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_status(p_tbl regclass)
RETURNS jsonb LANGUAGE sql STABLE AS $fn$
 SELECT jsonb_build_object('operation_id',o.operation_id,'state',o.state,'table_oid',o.table_oid,
  'cluster_uuid',o.cluster_uuid,'replicas',o.requested_replicas,'admission_ready',o.state='active',
  'activation_control_index',(SELECT control_index FROM partdist.table_activation_authorization a WHERE a.operation_id=o.operation_id),
  'shards',coalesce((SELECT jsonb_agg(jsonb_build_object('shard_id',s.shard_id,'allocation_request',s.allocation_request,
   'placement_node',s.placement_node,'stage',s.stage,'outcome',s.outcome,'control_index',s.control_index,
   'attempts',s.attempts,'detail',s.detail) ORDER BY s.shard_id)
   FROM partdist.shardpg_onboarding_shard s WHERE s.operation_id=o.operation_id),'[]'::jsonb))
 FROM partdist.shardpg_onboarding_operation o WHERE o.table_oid=p_tbl
$fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_status(regclass) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_status(p_tbl regclass)
RETURNS jsonb LANGUAGE sql STABLE AS $fn$
 SELECT jsonb_build_object('operation_id',o.operation_id,'state',o.state,'table_oid',o.table_oid,
  'cluster_uuid',o.cluster_uuid,'replicas',o.requested_replicas,'admission_ready',o.state='active',
  'activation_control_index',(SELECT control_index FROM partdist.table_activation_authorization a WHERE a.operation_id=o.operation_id),
  'shards',coalesce((SELECT jsonb_agg(jsonb_build_object('shard_id',s.shard_id,'allocation_request',s.allocation_request,
   'placement_node',s.placement_node,'stage',s.stage,'outcome',s.outcome,'control_index',s.control_index,
   'attempts',s.attempts,'detail',s.detail) ORDER BY s.shard_id)
   FROM partdist.shardpg_onboarding_shard s WHERE s.operation_id=o.operation_id),'[]'::jsonb))
 FROM partdist.shardpg_onboarding_operation o WHERE o.table_oid=p_tbl
$fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_status(regclass) FROM PUBLIC;

-- Binary-compatible heap/btree subset. Unsupported types/access methods are
-- diagnosed before admission; equal file counts or equal SQL row counts are
-- not proofs that raw heap/index bytes can be interpreted on another node.
CREATE OR REPLACE FUNCTION partdist.prepare_replay_schema(oid) RETURNS boolean
AS '$libdir/pg_partdist','pg_partdist_prepare_replay_schema' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.prepare_replay_schema(oid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.replay_schema_ready(oid) RETURNS boolean
AS '$libdir/pg_partdist','pg_partdist_replay_schema_ready' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.replay_schema_ready(oid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_binary_format() RETURNS jsonb
AS '$libdir/pg_partdist','pg_partdist_replica_binary_format' LANGUAGE C STABLE PARALLEL SAFE;
REVOKE ALL ON FUNCTION partdist.replica_binary_format() FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_schema_signature(p_rel oid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false AS $fn$
DECLARE columns jsonb; indexes jsonb; unsupported text;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica binary schema inspection requires superuser';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_am a ON a.oid=c.relam WHERE c.oid=p_rel
   AND c.relkind='r' AND c.relpersistence='p' AND a.amname='heap' AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity)
   OR EXISTS(SELECT 1 FROM pg_inherits WHERE inhrelid=p_rel OR inhparent=p_rel)
   OR EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=p_rel AND contype='f') THEN
  RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='physical replica requires a permanent heap without inheritance, row policies or foreign keys';
 END IF;
 SELECT string_agg(attname,', ' ORDER BY attnum) INTO unsupported FROM pg_attribute
 WHERE attrelid=p_rel AND attnum>0 AND (attisdropped OR atthasmissing OR attgenerated<>'' OR attidentity<>'' OR
  atttypid<>ALL(ARRAY['bool'::regtype,'int2'::regtype,'int4'::regtype,'int8'::regtype,'float4'::regtype,'float8'::regtype,
    'text'::regtype,'varchar'::regtype,'bpchar'::regtype,'bytea'::regtype,'numeric'::regtype,'date'::regtype,
    'time'::regtype,'timetz'::regtype,'timestamp'::regtype,'timestamptz'::regtype,'interval'::regtype,
    'uuid'::regtype,'json'::regtype,'jsonb'::regtype,'inet'::regtype,'cidr'::regtype,'macaddr'::regtype,
    'macaddr8'::regtype,'bit'::regtype,'varbit'::regtype,'money'::regtype]::oid[])
  OR attcollation>=16384);
 IF unsupported IS NOT NULL THEN
  RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='physical replica has unsupported column layout or catalog-dependent values',
   DETAIL='columns='||unsupported,HINT='Inspect types, collations, dropped/missing columns and generated/identity values. This protocol currently supports the listed built-in scalar types; it does not copy catalog OIDs between nodes.';
 END IF;
 IF EXISTS(SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am a ON a.oid=c.relam
  WHERE i.indrelid=p_rel AND (a.amname<>'btree' OR i.indexprs IS NOT NULL OR i.indpred IS NOT NULL OR
    NOT i.indisvalid OR NOT i.indisready OR NOT i.indislive OR i.indisexclusion OR
    EXISTS(SELECT 1 FROM unnest(i.indclass::oid[]) x(v) WHERE v>=16384) OR
    EXISTS(SELECT 1 FROM unnest(i.indcollation::oid[]) x(v) WHERE v>=16384))) THEN
  RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='physical replica index is not a supported ready plain btree',
   HINT='Expression, partial, extension-defined and non-btree indexes need their own physical compatibility and replay validation.';
 END IF;
 SELECT jsonb_agg(jsonb_build_array(a.attnum,a.attname,a.atttypid::bigint,a.atttypmod,a.attlen,
  a.attbyval,a.attalign,a.attstorage,a.attcompression,a.attnotnull,a.attcollation::bigint,
  coalesce(c.collversion,''),coalesce(pg_collation_actual_version(c.oid),''),
  coalesce(pg_get_expr(d.adbin,d.adrelid),'')) ORDER BY a.attnum) INTO columns
 FROM pg_attribute a LEFT JOIN pg_collation c ON c.oid=a.attcollation
 LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum WHERE a.attrelid=p_rel AND a.attnum>0;
 -- fileset ordinals currently enumerate indexes by relation OID. Compare
 -- that exact order, not just a set of definitions. A mismatch is recoverable
 -- by preparing a matching schema, never by swapping physical files blindly.
 SELECT coalesce(jsonb_agg(jsonb_build_array(i.indnatts,i.indnkeyatts,i.indisunique,i.indnullsnotdistinct,
  i.indisprimary,i.indimmediate,i.indkey::text,i.indcollation::text,i.indclass::text,i.indoption::text,
  a.amname,coalesce(c.reloptions,'{}'::text[])) ORDER BY i.indexrelid),'[]'::jsonb) INTO indexes
 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am a ON a.oid=c.relam WHERE i.indrelid=p_rel;
 RETURN jsonb_build_object('format',1,'binary',partdist.replica_binary_format(),'server',current_setting('server_version_num'),
  'block_size',current_setting('block_size'),'encoding',current_setting('server_encoding'),
  'database_locale',(SELECT jsonb_build_array(datlocprovider,datcollate,datctype,daticulocale,
    coalesce(datcollversion,''),coalesce(pg_database_collation_actual_version(oid),''))
    FROM pg_database WHERE datname=current_database()),
  'columns',columns,'indexes',indexes,'toast',(SELECT reltoastrelid<>0 FROM pg_class WHERE oid=p_rel));
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_schema_signature(oid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_schema_source(p_group bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE loc oid;
BEGIN
 SELECT local_oid INTO STRICT loc FROM partdist.shard_identity WHERE global_shard_id=p_group;
 RETURN jsonb_build_object('identity',partdist.pg_raft_node_identity_status(),'group',p_group,
  'schema',partdist.replica_schema_signature(loc));
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_schema_source(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.verify_local_replica_schema(p_local oid,p_group bigint,p_source integer)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE source jsonb; registered jsonb; expected jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) OR NOT EXISTS(
  SELECT 1 FROM partdist.shard_identity WHERE local_oid=p_local AND global_shard_id=p_group) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica schema check requires the registered shard and superuser';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity(p_source);
 IF registered->>'state' IS DISTINCT FROM 'active' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica schema source has no active committed identity';
 END IF;
 source:=partdist.addr_exec(registered->>'hostname',(registered->>'port')::integer,
  format('SELECT partdist.replica_schema_source(%s)::text',p_group))::jsonb;
 IF source->'identity'->>'state' IS DISTINCT FROM 'active'
    OR source->'identity'->>'node_id' IS DISTINCT FROM p_source::text
    OR source->'identity'->>'cluster_uuid' IS DISTINCT FROM registered->>'cluster_uuid'
    OR source->'identity'->>'system_identifier' IS DISTINCT FROM registered->>'system_identifier'
    OR source->'identity'->>'incarnation' IS DISTINCT FROM registered->>'incarnation'
    OR source->>'group' IS DISTINCT FROM p_group::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica schema source identity changed';
 END IF;
 expected:=partdist.replica_schema_signature(p_local);
 IF expected IS DISTINCT FROM source->'schema' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica heap or index layout is not binary-compatible with its source',
   DETAIL=format('group=%s local=%s source=%s expected=%s received=%s',p_group,p_local,p_source,expected,source->'schema');
 END IF;
 -- Recovery can already hold a WAL-logged relation lock and therefore own
 -- an XID. Observe the existing checked immutable tuple manifest instead
 -- of requesting a fresh catalog publication on every schema comparison.
 IF partdist.replay_schema_ready(p_local) THEN RETURN true; END IF;
 RETURN partdist.prepare_replay_schema(p_local);
END $fn$;
REVOKE ALL ON FUNCTION partdist.verify_local_replica_schema(oid,bigint,integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_schema_readiness(p_operation uuid)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.shardpg_onboarding_operation%ROWTYPE; expected jsonb; actual jsonb; status jsonb;
 shard record; voter integer; local_id oid; raw text; owner integer;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='table replica schema verification requires the coordinator';
 END IF;
 SELECT * INTO STRICT op FROM partdist.shardpg_onboarding_operation WHERE operation_id=p_operation;
 expected:=partdist.replica_schema_signature(op.table_oid);
 FOR shard IN SELECT shard_id FROM partdist.shardpg_onboarding_shard WHERE operation_id=p_operation ORDER BY shard_id LOOP
  SELECT primary_node INTO STRICT owner FROM partdist.partition_map WHERE partition_id=shard.shard_id::oid;
  status:=partdist.node_exec(owner,format('SELECT partdist.pg_raft_membership_status(%s)::text',shard.shard_id))::jsonb;
  IF status->>'role' IS DISTINCT FROM 'leader' OR status->>'phase' IS DISTINCT FROM 'stable'
     OR status->'learners'<>'[]'::jsonb OR jsonb_array_length(status->'committed_voters')<>op.requested_replicas+1 THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica schema verification requires stable final members and current primary routing';
  END IF;
  FOR voter IN SELECT value::integer FROM jsonb_array_elements_text(status->'committed_voters') LOOP
   local_id:=partdist.node_exec(voter,format('SELECT local_oid::text FROM partdist.shard_identity WHERE global_shard_id=%s',shard.shard_id))::oid;
   actual:=partdist.node_exec(voter,format('SELECT partdist.replica_schema_signature(%s::oid)::text',local_id))::jsonb;
   IF actual IS DISTINCT FROM expected THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica heap layout, index order or binary compatibility differs',
     DETAIL=format('shard=%s node=%s expected=%s actual=%s',shard.shard_id,voter,expected,actual),
     HINT='Keep the existing replicas. Inspect column layouts, index ordinals, collations and server versions before resuming; do not replace other shards on the target worker.';
   END IF;
   raw:=partdist.node_exec(voter,format('SELECT partdist.prepare_replay_schema(%s::oid)::text',local_id));
   IF raw IS DISTINCT FROM 'true' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica tuple-layout persistence is not confirmed',
     DETAIL=format('shard=%s node=%s operation=%s',shard.shard_id,voter,p_operation),HINT='Retry the unchanged operation after storage and connectivity recover.';
   END IF;
   -- VACU requires the shared shard-XID universe, not a source PostgreSQL
   -- cluster's native CLOG. Existing native-XID rows cannot be relabelled.
   raw:=partdist.node_exec(voter,format('SELECT partdist.shard_mvcc_status(%s::oid)',local_id));
   IF raw IS NULL OR raw NOT LIKE '%evidence=yes%' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica lacks the VACU shard-XID visibility evidence',
     DETAIL=format('shard=%s node=%s observation=%s',shard.shard_id,voter,raw),
     HINT='Register the empty source through shard_mvcc_register and replicate its committed SHARD_MVCC record before activation. Never relabel existing native-XID business rows.';
   END IF;
  END LOOP;
 END LOOP;
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_schema_readiness(uuid) FROM PUBLIC;

-- Verified product node admission support.
-- Product node admission. Address discovery, node authentication and voting
-- membership are distinct transitions. No ALTER SYSTEM / peers mutation.
-- Every independently committed request has a durable, immutable UUID.
CREATE TABLE IF NOT EXISTS partdist.node_admission_intent (
 operation_key text PRIMARY KEY REFERENCES partdist.scale_operation(operation_key),
 identity jsonb NOT NULL,
 hostname text NOT NULL,
 port integer NOT NULL CHECK (port BETWEEN 1 AND 65535),
 stage_id uuid NOT NULL DEFAULT gen_random_uuid(),
 address_id uuid NOT NULL DEFAULT gen_random_uuid(),
 activate_id uuid NOT NULL DEFAULT gen_random_uuid(),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON partdist.node_admission_intent FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.node_admission_reserve(p_key text,p_identity jsonb,p_host text,p_port integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE old partdist.node_admission_intent%ROWTYPE;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node admission intent requires the coordinator superuser';
 END IF;
 IF p_identity IS NULL OR jsonb_typeof(p_identity)<>'object'
    OR (SELECT count(*) FROM jsonb_object_keys(p_identity))<>4
    OR NOT(p_identity ?& ARRAY['cluster_uuid','node_id','system_identifier','incarnation'])
    OR p_identity->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR p_host IS NULL OR p_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
    OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535
    OR NOT EXISTS(SELECT 1 FROM partdist.scale_operation o WHERE o.operation_key=p_key
     AND o.operation_kind='add_node' AND o.target_node=(p_identity->>'node_id')::integer)
    OR p_key IS DISTINCT FROM format('add:%s:%s:%s',p_identity->>'cluster_uuid',p_identity->>'node_id',p_identity->>'incarnation') THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='node admission intent does not match the durable scale operation';
 END IF;
 IF current_setting('fsync')<>'on' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission journal requires fsync'; END IF;
 PERFORM set_config('synchronous_commit','on',true);
 INSERT INTO partdist.node_admission_intent(operation_key,identity,hostname,port)
 VALUES(p_key,p_identity,p_host,p_port) ON CONFLICT DO NOTHING;
 SELECT * INTO STRICT old FROM partdist.node_admission_intent WHERE operation_key=p_key;
 IF old.identity IS DISTINCT FROM p_identity OR old.hostname<>p_host OR old.port<>p_port THEN
  RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='node admission retry changed identity or endpoint',
   HINT='Use the original node identity and endpoint; do not replace its data directory or rewrite the intent.';
 END IF;
 RETURN to_jsonb(old);
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_admission_reserve(text,jsonb,text,integer) FROM PUBLIC;

-- Include real runtime slots and local schema reservations. Independently
-- admitted learners may have no legacy raft_group row. Retired copies with
-- no runtime slot retain their history without reserving a new slot.
CREATE OR REPLACE FUNCTION partdist.node_group_capacity()
RETURNS jsonb LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $q$
 WITH catalog_groups AS MATERIALIZED (
  SELECT group_id::bigint AS id FROM partdist.raft_group WHERE group_id>0
  UNION SELECT global_shard_id::bigint FROM partdist.shard_identity
 ), occupied AS (
  SELECT 0::bigint AS id
  UNION SELECT group_id::bigint FROM partdist.pg_raft_group_status()
  UNION SELECT id FROM catalog_groups
   WHERE partdist.pg_raft_local_incarnation_status(id)->>'state' IS DISTINCT FROM 'retired'
 ), inventory AS (SELECT array_agg(id ORDER BY id) AS ids FROM occupied)
 SELECT jsonb_build_object('group_ids',ids,'groups',cardinality(ids),
  'max_groups',current_setting('pg_raft.max_groups')::integer,
  'free_groups',current_setting('pg_raft.max_groups')::integer-cardinality(ids))
 FROM inventory
$q$;
REVOKE ALL ON FUNCTION partdist.node_group_capacity() FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.node_admission_observation()
RETURNS jsonb LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $q$
SELECT partdist.node_metadata_observation() || jsonb_build_object(
 'protocol',1,'binary',partdist.replica_binary_format(),'in_recovery',pg_is_in_recovery(),
 'node_id',current_setting('pg_raft.node_id'),'coordinator_id',current_setting('pg_raft.coordinator_node_id'),
 'raft_enabled',current_setting('pg_raft.raft_enabled'),
 'max_prepared',current_setting('max_prepared_transactions')::integer,
 'max_workers',current_setting('max_worker_processes')::integer,
 'apply_workers',(SELECT count(*) FROM pg_stat_activity WHERE backend_type='pg_raft apply'),
 'max_groups',capacity->'max_groups','groups',capacity->'groups',
 'group_ids',capacity->'group_ids',
 'vacu_pending',partdist.dtx_pending_count(),
 'coordinator_pending',(SELECT count(*) FROM partdist.dtx_coord_tx),
 'service',partdist.pg_raft_service_connectivity())
 FROM (SELECT partdist.node_group_capacity() AS capacity) observed
$q$;
REVOKE ALL ON FUNCTION partdist.node_admission_observation() FROM PUBLIC;

-- Report the specific incompatible field before reserving or sending a change.
CREATE OR REPLACE FUNCTION partdist.node_admission_check_observation(p_local jsonb,p_remote jsonb,p_label text)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE field text; ident jsonb:=p_remote->'identity';
BEGIN
 FOREACH field IN ARRAY ARRAY['protocol','binary','versions','user','database','coordinator_id'] LOOP
  IF p_remote->field IS NULL OR p_remote->field IS DISTINCT FROM p_local->field THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node preflight failed at %s: %s differs',p_label,field),
    DETAIL=format('expected=%s observed=%s',p_local->field,p_remote->field),
    HINT='Check the endpoint, authenticated role/database, matching extensions, PostgreSQL build and coordinator configuration before retrying.';
  END IF;
 END LOOP;
 IF ident->>'state' IS NULL OR ident->>'state' NOT IN ('active','staging','not_admitted')
    OR ident->>'node_id' IS DISTINCT FROM p_remote->>'node_id'
    OR ident->>'cluster_uuid' IS DISTINCT FROM p_local->'identity'->>'cluster_uuid'
    OR ident->'genesis' IS DISTINCT FROM p_local->'identity'->'genesis' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node preflight failed at %s: persistent identity or common certificate differs',p_label),
   HINT='Preserve identity, RLI and control history. A retired or historical node requires controlled rejoin; never regenerate missing history.';
 END IF;
 FOREACH field IN ARRAY ARRAY['superuser','hooks'] LOOP
  IF p_remote->>field IS DISTINCT FROM 'true' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node preflight failed at %s: %s is not ready',p_label,field),
    HINT='Use the intended administrator and install/restart the matching Citus VACU hooks.';
  END IF;
 END LOOP;
 FOREACH field IN ARRAY ARRAY['fsync','full_page_writes','vacu','raft_enabled'] LOOP
  IF p_remote->>field IS DISTINCT FROM 'on' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node preflight failed at %s: %s must be on',p_label,field),
    HINT='Correct the named configuration and restart if required; business transactions must retain the VACU first-shard flow.';
  END IF;
 END LOOP;
 IF p_remote->>'prepared' IS DISTINCT FROM '0' OR p_remote->>'vacu_pending' IS DISTINCT FROM '0'
    OR p_remote->>'coordinator_pending' IS DISTINCT FROM '0' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node preflight failed at %s: unresolved transactions',p_label),
   DETAIL=format('PG prepared=%s VACU pending=%s coordinator registrations=%s',
    p_remote->>'prepared',p_remote->>'vacu_pending',p_remote->>'coordinator_pending'),
   HINT='Restore transaction recovery and verify decisions; do not manually delete pending state.';
 END IF;
 IF p_remote->>'in_recovery' IS DISTINCT FROM 'false' OR coalesce((p_remote->>'max_prepared')::integer,0)<=0
    OR coalesce((p_remote->>'max_workers')::integer,0)<3 OR p_remote->>'apply_workers' IS DISTINCT FROM '1'
    OR jsonb_typeof(p_remote->'group_ids') IS DISTINCT FROM 'array'
    OR (p_remote->>'groups')::integer IS DISTINCT FROM jsonb_array_length(p_remote->'group_ids')
    OR coalesce((p_remote->>'max_groups')::integer,0)<coalesce((p_remote->>'groups')::integer,0) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node preflight failed at %s: recovery mode or configured process/group capacity',p_label),
   DETAIL=format('recovery=%s max_prepared=%s max_workers=%s apply_workers=%s groups=%s/%s',p_remote->>'in_recovery',p_remote->>'max_prepared',p_remote->>'max_workers',p_remote->>'apply_workers',p_remote->>'groups',p_remote->>'max_groups'),
   HINT='Use a writable instance, enable prepared transactions and reserve worker/group capacity; inspect startup logs for missing background processes.';
 END IF;
 IF p_remote->'service'->>'ok' IS DISTINCT FROM 'true' OR p_remote->'service'->>'uses_server_credentials' IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node preflight failed at %s: server authentication/connectivity',p_label),
   DETAIL=format('reason=%s',p_remote->'service'->>'reason'),
   HINT='Check the actual PostgreSQL service PGPASSFILE, its file permissions, pg_hba.conf and listening port. Client credentials alone do not configure service connections.';
 END IF;
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_admission_check_observation(jsonb,jsonb,text) FROM PUBLIC;

-- Only fixed operations, executed on a fresh authenticated control-leader
-- connection. The independent journal is marked unknown BEFORE transmission.
CREATE OR REPLACE FUNCTION partdist.node_admission_request(p_key text,p_action text,p_identity jsonb,p_host text,p_port integer,p_request uuid)
RETURNS bigint LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE leader integer; command text; raw text; why text; code text; remote_detail text; remote_hint text; phase text; idx bigint;
 node integer:=(p_identity->>'node_id')::integer;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node admission request requires the coordinator superuser';
 END IF;
 IF node > 32767 AND p_action IN ('stage','activate','learner','promote') THEN
  RAISE EXCEPTION USING ERRCODE='0A000',
   MESSAGE='node IDs above 32767 require a signed-GXID VACU transaction and recovery upgrade',
   HINT='Choose a node ID in 1..32767; preserve existing high-ID node data and pending requests.';
 END IF;
 CASE p_action
 WHEN 'stage' THEN command:=format('SELECT partdist.pg_raft_stage_node_identity(%s,%L,%L::uuid,%L::uuid)::text',node,p_identity->>'system_identifier',p_identity->>'incarnation',p_request);
 WHEN 'address' THEN command:=format('SELECT partdist.pg_raft_register_node_address(%s,%L,%L::uuid,%L,%s,%L::uuid)::text',node,p_identity->>'system_identifier',p_identity->>'incarnation',p_host,p_port,p_request);
 WHEN 'activate' THEN command:=format('SELECT partdist.pg_raft_activate_node_identity(%s,%L,%L::uuid,%L::uuid)::text',node,p_identity->>'system_identifier',p_identity->>'incarnation',p_request);
 WHEN 'learner' THEN command:=format('SELECT partdist.pg_raft_control_add_learner(%s,%L::uuid)::text',node,p_request);
 WHEN 'promote' THEN command:=format('SELECT partdist.pg_raft_control_promote_learner(%s,%L::uuid)::text',node,p_request);
 WHEN 'finalize' THEN command:=format('SELECT partdist.pg_raft_control_finalize(%L::uuid)::text',p_request);
 ELSE RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='unknown fixed node admission action';
 END CASE;
 phase:=CASE WHEN p_action IN ('stage','address','activate') THEN 'address_registered' WHEN p_action='learner' THEN 'learner_ready' ELSE 'membership_committed' END;
 PERFORM partdist.scale_operation_note_remote(p_key,'add_node',NULL,node,'{}',phase,'unknown',jsonb_build_object('action',p_action,'request_id',p_request));
 leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
 IF coalesce(leader,0)<=0 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node admission paused: no control leader',HINT='Restore quorum and repeat the same add_node endpoint; existing request IDs are retained.'; END IF;
 BEGIN
  raw:=partdist.node_exec(leader,command);
 EXCEPTION WHEN OTHERS THEN
  GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE,why=MESSAGE_TEXT,
    remote_detail=PG_EXCEPTION_DETAIL,remote_hint=PG_EXCEPTION_HINT;
  -- These fixed RPCs contain identity/endpoint values, never a connection
  -- string or password. Retain bounded error fields, excluding SQL context.
  why:=jsonb_build_object('message',left(why,800),'detail',left(remote_detail,1200),
                         'hint',left(remote_hint,800))::text;
 END;
 IF p_action IN ('stage','address','activate') THEN
  IF raw IS NOT NULL AND (raw::jsonb)->>'state'='control_committed' THEN idx:=(raw::jsonb->>'control_index')::bigint; END IF;
 ELSIF raw ~ '^[1-9][0-9]*$' THEN idx:=raw::bigint;
 END IF;
 IF coalesce(idx,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node admission phase %s is pending or its outcome is unknown',p_action),
   DETAIL=format('operation=%s request=%s leader=%s SQLSTATE=%s reason=%s',p_key,p_request,leader,coalesce(code,'none'),coalesce(why,'no committed index acknowledged')),
   HINT='Preserve the node and journal. Check connectivity, durable control history and learner progress; retry add_node with the identical endpoint. The original UUID is reused, including after a lost reply.';
 END IF;
 RETURN idx;
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_admission_request(text,text,jsonb,text,integer,uuid) FROM PUBLIC;

-- Resumable product preparation for one colocated replica move. The operation
-- journal is an observation, never consensus or permission to delete storage.
CREATE TABLE IF NOT EXISTS partdist.replica_move_intent (
 operation_key text NOT NULL REFERENCES partdist.scale_operation(operation_key),
 group_id bigint NOT NULL CHECK(group_id>0),
 source_leader integer NOT NULL,
 source_identity jsonb NOT NULL,
 target_identity jsonb NOT NULL,
 invitation uuid NOT NULL UNIQUE,
 created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(operation_key,group_id)
);
REVOKE ALL ON partdist.replica_move_intent FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_move_reserve(
 p_key text,p_group bigint,p_leader integer,p_source jsonb,p_target jsonb,p_invitation uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; old partdist.replica_move_intent%ROWTYPE;
 member jsonb; history jsonb; target_state jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica move intent requires the coordinator superuser';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key FOR UPDATE;
 IF op.operation_kind<>'move_replica' OR p_group<>ALL(op.shard_ids)
    OR p_leader IS NULL OR p_leader NOT BETWEEN 1 AND 65534 OR p_leader=op.target_node
    OR p_source->>'node_id' IS DISTINCT FROM p_leader::text
    OR p_target->>'node_id' IS DISTINCT FROM op.target_node::text
    OR p_source->>'state' IS DISTINCT FROM 'active' OR p_target->>'state' IS DISTINCT FROM 'active'
    OR (p_source-'ledger_commit_index') IS DISTINCT FROM
       (partdist.pg_raft_registered_node_identity(p_leader)-'ledger_commit_index')
    OR (p_target-'ledger_commit_index') IS DISTINCT FROM
       (partdist.pg_raft_registered_node_identity(op.target_node)-'ledger_commit_index')
    OR NOT EXISTS(SELECT 1 FROM partdist.scale_operation_change WHERE operation_key=p_key
         AND group_id=p_group AND change_action='learner_add' AND change_id=p_invitation) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica move intent identity or invitation does not match durable registration';
 END IF;
 IF current_setting('fsync')<>'on' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica move journal requires fsync'; END IF;
 PERFORM set_config('synchronous_commit','on',true);
 INSERT INTO partdist.replica_move_intent(operation_key,group_id,source_leader,source_identity,target_identity,invitation)
 VALUES(p_key,p_group,p_leader,p_source,p_target,p_invitation) ON CONFLICT DO NOTHING;
 SELECT * INTO STRICT old FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=p_group;
 -- The tentative sender can change only before the first invitation has
 -- entered the authoritative history. Never reinterpret an imported prefix.
 IF old.source_leader<>p_leader AND old.invitation=p_invitation
    AND op.confirmed_stage='intent'
    AND (old.target_identity-'ledger_commit_index')=(p_target-'ledger_commit_index')
    AND NOT EXISTS(SELECT FROM partdist.scale_operation_event e WHERE e.operation_key=p_key
         AND e.evidence->>'group_id'=p_group::text AND e.evidence ? 'action'
         AND e.evidence->>'action'<>'invite') THEN
  member:=partdist.node_exec(p_leader,format('SELECT partdist.pg_raft_membership_status(%s)::text',p_group))::jsonb;
  IF member->>'role'='leader' AND member->>'phase'='stable'
     AND (member->>'local_node')::integer=p_leader AND NOT(member->'learners' @> to_jsonb(ARRAY[op.target_node]))
     AND partdist.node_exec(p_leader,format('SELECT partdist.pg_raft_group_read_barrier(%s,%s)::text',
         p_group,(member->>'current_term')::bigint))::bigint>0 THEN
   history:=partdist.node_exec(p_leader,format(
     'SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',p_group,p_invitation))::jsonb;
   target_state:=partdist.node_exec(op.target_node,format(
     'SELECT partdist.pg_raft_local_incarnation_status(%s)::text',p_group))::jsonb;
   IF history->>'state'='not_observed_locally' AND (history->>'origin_index')::bigint=0
      AND (history->>'generation')::bigint=(member->>'generation')::bigint
      AND history->>'local_commit_index'=history->>'local_last_index'
      AND target_state->>'status'='never_seen'
      AND (target_state->>'node_id')::integer=op.target_node
      AND target_state->>'cluster_uuid'=p_target->>'cluster_uuid'
      AND target_state->>'system_identifier'=p_target->>'system_identifier' THEN
    INSERT INTO partdist.scale_operation_event(operation_key,attempted_stage,outcome,evidence)
      VALUES(p_key,'intent','confirmed',jsonb_build_object('group_id',p_group,'previous_sender',old.source_identity,
       'current_sender',p_source,'invitation',p_invitation,'verified_history',history));
    UPDATE partdist.replica_move_intent SET source_leader=p_leader,source_identity=p_source
     WHERE operation_key=p_key AND group_id=p_group RETURNING * INTO STRICT old;
   END IF;
  END IF;
 END IF;
 -- The registry's observation cursor can advance without changing identity.
 IF old.source_leader<>p_leader OR old.invitation<>p_invitation
    OR (old.source_identity-ARRAY['ledger_commit_index']) IS DISTINCT FROM (p_source-ARRAY['ledger_commit_index'])
    OR (old.target_identity-ARRAY['ledger_commit_index']) IS DISTINCT FROM (p_target-ARRAY['ledger_commit_index']) THEN
  RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='replica move retry changed the original source or target incarnation',
   HINT='Preserve the original replicas and invitation. A new leader is not permission to overwrite an existing baseline origin.';
 END IF;
 RETURN to_jsonb(old);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_reserve(text,bigint,integer,jsonb,jsonb,uuid) FROM PUBLIC;

-- Only fixed requests, each on an independent normal VACU-enabled connection.
-- Reply loss remains UNKNOWN; the immutable invitation makes a retry safe.
CREATE OR REPLACE FUNCTION partdist.replica_move_prepare_request(
 p_key text,p_group bigint,p_action text)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; intent partdist.replica_move_intent%ROWTYPE;
 node integer; command text; raw text; phase text; answer jsonb;
 code text; why text; detail text; hint text;
 lag text[];
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica move requests require the coordinator superuser';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 SELECT * INTO STRICT intent FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=p_group;
 IF op.operation_kind<>'move_replica' OR p_group<>ALL(op.shard_ids) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica move request is outside its recorded shard set';
 END IF;
 CASE p_action
 WHEN 'invite' THEN
  node:=intent.source_leader;phase:='target_prepared';
  command:=format('SELECT to_jsonb(partdist.pg_raft_group_add_learner(%s,%s,%L::uuid))::text',p_group,op.target_node,intent.invitation);
 WHEN 'storage' THEN
  node:=op.target_node;phase:='target_prepared';
  command:=format('SELECT partdist.prepare_learner_storage(%s,%s,%L::uuid)::text',p_group,intent.source_leader,intent.invitation);
 WHEN 'baseline' THEN
  node:=intent.source_leader;phase:='baseline_replayed';
  command:=format('SELECT partdist.pg_raft_group_prepare_learner_baseline(%s,%s,%L::uuid)::text',p_group,op.target_node,intent.invitation);
 WHEN 'restore' THEN
  node:=op.target_node;phase:='baseline_replayed';
  command:=format('SELECT partdist.restore_learner_baseline(%s,%s,%L::uuid,120000)::text',p_group,intent.source_leader,intent.invitation);
 WHEN 'admit' THEN
  node:=op.target_node;phase:='baseline_replayed';
  command:=format('SELECT partdist.pg_raft_group_admit_learner(%s,%s,%L::uuid)::text',p_group,intent.source_leader,intent.invitation);
 WHEN 'verify' THEN
  -- The immutable source is the provenance of the imported baseline, not
  -- a permanent leader assignment. Admission already sealed that origin;
  -- obtain a fresh proof from the current leader without importing again.
  node:=partdist.group_leader_now(p_group,ARRAY[op.source_node,op.target_node,intent.source_leader]);
  IF node IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica verification is waiting for a current group leader',
    HINT='Retain the original invitation and both replicas, restore quorum, and retry the same endpoints.';
  END IF;
  answer:=partdist.node_exec(op.target_node,format(
   'SELECT partdist.pg_raft_group_learner_admission_status(%s,%s,%L::uuid)::text',
   p_group,intent.source_leader,intent.invitation))::jsonb;
  IF answer->>'state' IS DISTINCT FROM 'admission_recorded' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica verification requires the original durable admission receipt';
  END IF;
  answer:=NULL;phase:='baseline_replayed';
  command:=format('SELECT partdist.pg_raft_group_verify_learner(%s,%s)::text',p_group,op.target_node);
 ELSE RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='unknown replica preparation action';
 END CASE;
 PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
  phase,'unknown',jsonb_build_object('group_id',p_group,'action',p_action,'invitation',intent.invitation));
 BEGIN
  raw:=partdist.node_exec(node,command);answer:=raw::jsonb;
 EXCEPTION WHEN OTHERS THEN
  GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE,why=MESSAGE_TEXT,detail=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
 END;
 -- The target observed this progress while holding the group transition.
 -- Sample it from that precise verification, not two later network requests.
 -- An unrecognized peer diagnostic retains the normal unknown-outcome path.
 IF p_action='verify' AND answer IS NULL THEN
  lag:=regexp_match(why,
   'Target replica readiness failed [(]55000[)]: pg_raft: replica has not applied the exact leader term/configuration/prefix[.] Detail: '
   'group=([0-9]+) local_node=([0-9]+) expected_leader=([0-9]+) expected_term=([0-9]+) expected_commit=([0-9]+) '
   'local_last=([0-9]+) local_commit=([0-9]+) local_applied=([0-9]+) expected_config=([0-9]+/[0-9]+) '
   'local_config=([0-9]+/[0-9]+) follower_matches=true learner=true voting_required=false[.]');
  IF lag[1]=p_group::text AND lag[2]=op.target_node::text AND lag[3]=node::text
     AND lag[5]=lag[6] AND lag[5]=lag[7] AND lag[9]=lag[10]
     AND lag[8]::numeric<lag[5]::numeric THEN
   RETURN jsonb_build_object('state','learner_apply_pending','group_id',p_group,'target',op.target_node,
       'invitation',intent.invitation,'leader',node,'term',lag[4]::numeric,
       'commit_index',lag[5]::numeric,'last_applied',lag[8]::numeric);
  END IF;
 END IF;
 IF answer IS NULL OR answer='null'::jsonb OR (p_action='invite' AND
    (jsonb_typeof(answer)<>'number' OR answer::text !~ '^[1-9][0-9]*$')) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica preparation %s is pending or its outcome is unknown',p_action),
   DETAIL=jsonb_build_object('operation',p_key,'group_id',p_group,'node',node,'invitation',intent.invitation,
       'SQLSTATE',code,'message',left(why,800),'detail',left(detail,1000),'hint',left(hint,800))::text,
   HINT='Retain source and target. Restore connectivity or the diagnosed prerequisite, then repeat the same move endpoints. Do not initialize a new copy or delete data after a timeout.';
 END IF;
 RETURN answer;
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_prepare_request(text,bigint,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION shardpg.prepare_replica_move(
 p_shard text,p_from_host text,p_from_port integer,p_to_host text,p_to_port integer)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE bucket record; coord record; src integer; dst integer; n bigint; g bigint; leader integer; origin integer;
 key text; intent jsonb; invitation uuid; members jsonb; source_ident jsonb; target_ident jsonb;
 current_ident jsonb; storage jsonb; answer jsonb; all_ready boolean:=true;
 pre jsonb; post jsonb; boot text; local_obs jsonb; target_obs jsonb; completed_key text;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica preparation must connect to the coordinator as superuser',
   HINT='The client may run on a management machine; use the coordinator database endpoint.';
 END IF;
 IF p_from_host IS NULL OR p_to_host IS NULL
    OR p_from_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
    OR p_to_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
    OR p_from_port IS NULL OR p_to_port IS NULL
    OR p_from_port NOT BETWEEN 1 AND 65535 OR p_to_port NOT BETWEEN 1 AND 65535 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='invalid replica move endpoints';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,1);
 SELECT * INTO bucket FROM partdist.colocated_bucket(p_shard);
 IF bucket.sids IS NULL OR cardinality(bucket.sids)=0 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='replica move shard has no colocated bucket';
 END IF;
 PERFORM pg_advisory_xact_lock(bucket.colocationid,bucket.minv);
 -- A fully completed request remains observable after the source worker's
 -- address projection is removed. Exact stored incarnations/endpoints and
 -- the original bucket are required; an unknown absent node is not success.
 SELECT o.operation_key INTO completed_key FROM partdist.scale_operation o
  JOIN partdist.replica_move_completion c ON c.operation_key=o.operation_key
  WHERE o.operation_kind='move_replica' AND o.confirmed_stage='complete' AND o.shard_ids=bucket.sids
    AND c.source_identity->>'hostname'=p_from_host AND c.source_identity->>'port'=p_from_port::text
    AND c.target_identity->>'hostname'=p_to_host AND c.target_identity->>'port'=p_to_port::text
    AND (partdist.pg_raft_registered_node_identity(o.source_node)-ARRAY['state','last_index','last_term','ledger_commit_index'])
       = (c.source_identity-ARRAY['state','last_index','last_term'])
    AND (partdist.pg_raft_registered_node_identity(o.target_node)-ARRAY['state','last_index','last_term','ledger_commit_index'])
       = (c.target_identity-ARRAY['state','last_index','last_term'])
  ORDER BY o.created_at DESC LIMIT 1;
 IF completed_key IS NOT NULL THEN
  answer:=partdist.replica_move_completed(completed_key);
  IF answer IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed migration observation changed; retry the same endpoints'; END IF;
  step:='complete';detail:=answer;RETURN NEXT;RETURN;
 END IF;
 SELECT count(*),min(node_id) INTO n,src FROM partdist.node_map WHERE hostname=p_from_host AND port=p_from_port AND status='active';
 IF n<>1 THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source endpoint needs exactly one active node registration'; END IF;
 SELECT count(*),min(node_id) INTO n,dst FROM partdist.node_map WHERE hostname=p_to_host AND port=p_to_port AND status='active';
 IF n<>1 OR src=dst OR current_setting('pg_raft.coordinator_node_id')::integer IN(src,dst) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica move requires two distinct active worker identities';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM pg_dist_node WHERE nodename=p_to_host AND nodeport=p_to_port AND isactive AND hasmetadata AND noderole='primary') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='target worker registration or metadata synchronization is incomplete',HINT='Finish add-node with the original endpoint before preparing a replica.';
 END IF;
 SELECT hostname,port INTO STRICT coord FROM partdist.node_map WHERE node_id=current_setting('pg_raft.coordinator_node_id')::integer;
 local_obs:=partdist.node_admission_observation();
 target_obs:=partdist.node_exec(dst,'SELECT partdist.node_admission_observation()::text')::jsonb;
 PERFORM partdist.node_admission_check_observation(local_obs,target_obs,'replica target');
 IF target_obs->'nodes' IS DISTINCT FROM local_obs->'nodes'
    OR target_obs->'shards' IS DISTINCT FROM local_obs->'shards'
    OR (target_obs->>'groups')::integer +
       (SELECT count(*) FROM unnest(bucket.sids) AS requested(gid)
        WHERE NOT (target_obs->'group_ids' @> jsonb_build_array(requested.gid)))
       > (target_obs->>'max_groups')::integer THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica target metadata or group capacity is insufficient',
   HINT='Synchronize metadata through the coordinator and provide enough Raft group slots before retrying. Existing unrelated shards are preserved.';
 END IF;
 target_ident:=partdist.pg_raft_registered_node_identity(dst);
 IF target_ident->>'state' IS DISTINCT FROM 'active'
    OR target_obs->'identity'->>'node_id' IS DISTINCT FROM dst::text
    OR target_obs->'identity'->>'incarnation' IS DISTINCT FROM target_ident->>'incarnation'
    OR target_obs->'identity'->>'system_identifier' IS DISTINCT FROM target_ident->>'system_identifier' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica target endpoint identity is not the committed active node';
 END IF;
 -- Fail before reserving an invitation or creating any target storage when
 -- an existing table cannot later satisfy the required activation protocol.
 FOREACH g IN ARRAY bucket.sids LOOP
  PERFORM partdist.replica_move_activation_preflight(g,dst);
 END LOOP;
 key:=format('move:%s:%s:%s:%s',bucket.colocationid,bucket.minv,src,dst);
 PERFORM partdist.scale_operation_note_remote(key,'move_replica',src,dst,bucket.sids,'intent','confirmed',
  jsonb_build_object('source_node',src,'target_node',dst,'shards',bucket.sids));
 -- First establish immutable invitations and committed schema for ALL shards.
 FOREACH g IN ARRAY bucket.sids LOOP
  intent:=nullif(partdist.addr_exec(coord.hostname,coord.port,format('SELECT coalesce((SELECT to_jsonb(i)::text FROM partdist.replica_move_intent i WHERE operation_key=%L AND group_id=%s),''null'')',key,g)),'null')::jsonb;
  leader:=partdist.group_leader_now(g,ARRAY[src,dst]);
  IF leader IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica preparation is waiting for a current group leader',
    HINT='Retain the original operation and both replicas, restore quorum, and retry the same endpoints.';
  END IF;
  origin:=coalesce((intent->>'source_leader')::integer,leader);
  IF intent IS NOT NULL AND leader IS DISTINCT FROM (intent->>'source_leader')::integer THEN
   -- Only a sealed admission can outlive its baseline source's leadership.
   -- STAGING without that receipt still needs the original authenticated
   -- prefix source; never reinterpret its partial import as a fresh origin.
   current_ident:=partdist.node_exec(dst,format('SELECT partdist.pg_raft_local_incarnation_status(%s)::text',g))::jsonb;
   answer:=NULL;
   IF current_ident->>'status'='never_seen' THEN
    -- Reservation verifies quorum, the original UUID, absence of storage
    -- requests and the target incarnation before accepting another sender.
    origin:=leader;
   ELSIF current_ident->>'state' IN ('staging','active') THEN
    answer:=partdist.node_exec(dst,format(
     'SELECT partdist.pg_raft_group_learner_admission_status(%s,%s,%L::uuid)::text',
     g,origin,intent->>'invitation'))::jsonb;
   END IF;
   IF origin<>leader AND answer->>'state' IS DISTINCT FROM 'admission_recorded' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica preparation source changed before durable admission',
     DETAIL=format('operation=%s group=%s original_source=%s current_leader=%s',key,g,origin,leader),
     HINT='Preserve the invitation and both copies. Before admission is sealed, resume after verified leadership returns to the original baseline source; do not rebind or overwrite that origin.';
   END IF;
  END IF;
  members:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_membership_status(%s)::text',g))::jsonb;
  IF members->>'role' IS DISTINCT FROM 'leader' OR members->>'phase' IS DISTINCT FROM 'stable'
     OR NOT(members->'committed_voters' @> to_jsonb(ARRAY[src]))
     OR members->'committed_voters' @> to_jsonb(ARRAY[dst]) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica preparation requires the source in the stable voting set and the target not yet voting',
    HINT='Inspect the original membership request; a previously promoted target must resume membership/routing stages rather than create another baseline.';
  END IF;
  IF origin<>leader AND NOT(members->'learners' @> to_jsonb(ARRAY[dst])) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='current configuration no longer contains the originally admitted learner',
    HINT='Retain its storage and invitation. Reconcile the committed membership history before retrying; a previous admission cannot authorize a new invitation.';
  END IF;
  source_ident:=partdist.pg_raft_registered_node_identity(origin);
  invitation:=partdist.scale_operation_change_id_remote(key,g,'learner_add');
  intent:=partdist.addr_exec(coord.hostname,coord.port,format('SELECT partdist.replica_move_reserve(%L,%s,%s,%L::jsonb,%L::jsonb,%L::uuid)::text',
   key,g,origin,source_ident::text,target_ident::text,invitation))::jsonb;
  IF intent IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica intent reservation outcome is unknown'; END IF;
  IF NOT(members->'learners' @> to_jsonb(ARRAY[dst])) THEN
   PERFORM partdist.replica_move_prepare_request(key,g,'invite');
  END IF;
  storage:=partdist.replica_move_prepare_request(key,g,'storage');
  IF storage->>'state' IS NULL OR storage->>'state' NOT IN ('empty_schema_prepared','previously_admitted_storage') THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='target schema preparation did not produce a verified receipt';
  END IF;
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(key,'move_replica',src,dst,bucket.sids,'target_prepared','confirmed',jsonb_build_object('shards',bucket.sids));
 FOREACH g IN ARRAY bucket.sids LOOP
  current_ident:=partdist.node_exec(dst,format('SELECT partdist.pg_raft_local_incarnation_status(%s)::text',g))::jsonb;
  IF current_ident->>'state' IS DISTINCT FROM 'active' THEN
   answer:=partdist.replica_move_prepare_request(key,g,'baseline');
   IF answer->>'state' IS DISTINCT FROM 'baseline_committed' THEN
    step:='baseline_pending';detail:=jsonb_build_object('operation_key',key,'group_id',g,'progress',answer,'retry_same_request',true,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
   END IF;
   PERFORM partdist.replica_move_prepare_request(key,g,'restore');
  END IF;
  answer:=partdist.replica_move_prepare_request(key,g,'admit');
  IF answer->>'state' IS DISTINCT FROM 'learner_admitted' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='learner admission remains unconfirmed'; END IF;
  answer:=partdist.replica_move_prepare_request(key,g,'verify');
  IF answer->>'state'='learner_apply_pending' THEN
   step:='baseline_pending';detail:=jsonb_build_object('operation_key',key,'group_id',g,'progress',answer,
    'retry_same_request',true,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
  END IF;
  IF answer->>'state' IS DISTINCT FROM 'learner_verified' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='learner recovery remains unconfirmed'; END IF;
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(key,'move_replica',src,dst,bucket.sids,'baseline_replayed','confirmed',jsonb_build_object('shards',bucket.sids));
 FOREACH g IN ARRAY bucket.sids LOOP
  pre:=partdist.replica_restart_record_remote(key,g,'pre');
  boot:=partdist.node_exec(dst,'SELECT pg_postmaster_start_time()::text');
  IF boot::timestamptz<=(pre->>'pre_boot')::timestamptz THEN all_ready:=false;
  ELSE
   post:=partdist.replica_restart_record_remote(key,g,'post');
   IF post->>'state' IS DISTINCT FROM 'restarted_observed' THEN all_ready:=false; END IF;
  END IF;
 END LOOP;
 IF NOT all_ready THEN
  step:='await_target_restart';detail:=jsonb_build_object('operation_key',key,'target_node',dst,
   'instruction','Stop and start the target with pg_ctl during its maintenance window, then repeat the identical preparation request.',
   'voting_granted',false,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
 END IF;
 IF partdist.node_exec(dst,'SELECT (partdist.node_recovery_ready() AND partdist.demux_is_ready())::text')::boolean IS DISTINCT FROM true THEN
  step:='target_recovery_pending';detail:=jsonb_build_object('operation_key',key,'target_node',dst,
   'retry_same_request',true,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
 END IF;
 PERFORM partdist.scale_operation_note_remote(key,'move_replica',src,dst,bucket.sids,'restart_verified','confirmed',jsonb_build_object('shards',bucket.sids));
 PERFORM partdist.scale_operation_note_remote(key,'move_replica',src,dst,bucket.sids,'learner_ready','confirmed',jsonb_build_object('shards',bucket.sids));
 step:='learner_ready';detail:=jsonb_build_object('operation_key',key,'target_node',dst,'shards',bucket.sids,
  'voting_granted',false,'source_cleanup_allowed',false);RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.prepare_replica_move(text,text,integer,text,integer) FROM PUBLIC;

-- Check the immutable table authorization before any migration membership
-- change. This is an eligibility check only: the physical target and current
-- routing are still verified independently by the activation/cleanup paths.
CREATE OR REPLACE FUNCTION partdist.replica_move_protocol_preflight(p_group bigint,p_target integer,p_key text)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE leader integer; status jsonb; own jsonb; remote jsonb; node integer;
 old_voters jsonb; new_voters jsonb; transition record; observed jsonb;
 origin_index bigint; final_index bigint := 0; request_state text;
 query text := $q$SELECT jsonb_build_object(
  'raft',partdist.pg_raft_replication_protocol(),
  'partdist',partdist.pg_partdist_replication_protocol(),
  'first_shard_ready',partdist.dtx_router_hooks_ready(),
  'worker_create',partdist.worker_create_capabilities(),
  'voter_physical_status',to_regprocedure('partdist.replica_physical_status(bigint,boolean)') IS NOT NULL,
  'cleanup_lock_target',to_regprocedure('partdist.replica_cleanup_lock_target(text,bigint,uuid)') IS NOT NULL,
  'interfaces',jsonb_build_array(
   to_regprocedure('partdist.dtx_router_hooks_ready()') IS NOT NULL,
   to_regprocedure('partdist.partwal_conflict_durable_intent(oid)') IS NOT NULL,
   to_regprocedure('partdist.shard_storage_fence(oid)') IS NOT NULL,
   to_regprocedure('partdist.partwal_verify_foreign_and_sync_record(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)') IS NOT NULL,
   to_regprocedure('partdist.partwal_verify_and_sync_record(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)') IS NOT NULL,
   to_regprocedure('partdist.pg_raft_verify_committed_parwal(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)') IS NOT NULL,
   to_regprocedure('partdist.pg_raft_group_cleanup_fence_capability(bigint,bigint,bigint,bigint,timestamp with time zone,boolean)') IS NOT NULL,
   to_regprocedure('partdist.pg_raft_group_cleanup_fence_propose(bigint,text,boolean)') IS NOT NULL,
   to_regprocedure('partdist.pg_raft_control_replica_route_proof(bigint,text)') IS NOT NULL,
   to_regprocedure('partdist.replica_cleanup_fence_authority(bigint,text,boolean)') IS NOT NULL))::text$q$;
 expected_raft jsonb := '{"protocol":1,"rdl_data_format":4,"learner_prefix_format":2,"follower_ingress":1,"exact_parwal_callback":1,"foreign_callback":1,"conflict_callback":1,"primary_switch_callback":1,"capture_required":true}'::jsonb;
 expected_partdist jsonb := '{"api_version":1,"exact_record_scoped_proof":1,"foreign_verifier":1,"durable_conflict_intent":1,"primary_switch_scoped_proof":1,"recovery_demote_scoped_proof":1,"partwal_sql_storage_fence":1,"prepare_capture_version":2,"storage_try_hook_installed":true,"storage_held_hook_installed":true,"capture_hook_required":true,"replicate_hook_required_for_touched":true,"prepare_hook_installed":true,"capture_hook_installed":true,"replicate_hook_installed":true}'::jsonb;
 expected_worker jsonb := '{"pg_symbol_present":true,"pg_version":1,"pg_bound":true,"scram_plus_probe_present":true,"scram_plus_probe_version":1,"citus_symbol_present":true,"citus_version":2,"citus_slot_nonnull":true,"citus_consumer_installed":true,"provider_version":2,"provider_callbacks_complete":true,"branch_verifier_present":true,"branch_set_verifier_present":true,"citus_task_provider_present":true,"citus_database_state_provider_present":true,"db_bind_provider_present":true,"recovery_database_provider_present":true,"recovery_fileset_provider_present":true}'::jsonb;
 -- The native immutable-layout implementation has its own actual callback
 -- profile. It does not install the legacy mutable-FSI provider or advertise
 -- that provider's callbacks as present. Both profiles require the real PG/
 -- Citus hook consumers and native database identity/recovery providers;
 -- typed authorization, layout, baseline and each write remain checked in
 -- the worker. This only selects a supported implementation, never an
 -- authorization or a reason to relax the first-shard coordination check.
 expected_native_worker jsonb := '{"pg_symbol_present":true,"pg_version":1,"pg_bound":true,"scram_plus_probe_present":true,"scram_plus_probe_version":1,"citus_symbol_present":true,"citus_version":2,"citus_slot_nonnull":true,"citus_consumer_installed":true,"db_bind_provider_present":true,"recovery_database_provider_present":true,"native_immutable_schema_profile_version":1}'::jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id')
    OR p_group IS NULL OR p_group<=0 OR p_target IS NULL OR p_target NOT BETWEEN 1 AND 65534 THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica protocol preflight requires the coordinator superuser and valid group/target';
 END IF;
 BEGIN
  EXECUTE query INTO own;
  leader:=partdist.group_leader_now(p_group,ARRAY[p_target]);
  IF leader IS NULL THEN RAISE EXCEPTION 'no reachable data-group leader'; END IF;
  status:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_membership_status(%s)::text',p_group))::jsonb;
 EXCEPTION WHEN OTHERS THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: group %s cannot inspect loaded protocol or leader: %s',p_group,SQLERRM),
   HINT='Check matching installed extension binaries, SQL, management authentication and data-group quorum; retry the original operation.';
 END;
 IF own->>'first_shard_ready' IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: group %s first-shard coordination is unavailable',p_group),
   HINT='Check the installed Citus branch and delegation hooks, VACU configuration and fsync; keep the source replica.';
 END IF;
 IF NOT(coalesce(own->'worker_create','{}'::jsonb) @> expected_worker)
    AND NOT(coalesce(own->'worker_create','{}'::jsonb) @> expected_native_worker) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: group %s worker creation prerequisites are incomplete',p_group),
   DETAIL=left(coalesce((own->'worker_create')::text,'no worker capability observation'),2000),
   HINT='Verify PG 0018 hook binding, PG 0020 SCRAM-PLUS probe, Citus 0005 consumers and either the complete legacy provider or native immutable schema profile v1; retain all replicas. A profile does not prove a particular creation authorization.';
 END IF;
 IF own->>'voter_physical_status' IS DISTINCT FROM 'true'
    OR own->'raft'->>'voter_local_recovery_proof' IS DISTINCT FROM '1' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica activation preflight: coordinator lacks the combined voter and target recovery proof',
   HINT='Install matching pg_raft and replica_recovery.sql on all participants before retrying.';
 END IF;
 IF own->>'cleanup_lock_target' IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica activation preflight: coordinator lacks the retired relation lookup required by source cleanup',
   HINT='Install the matching replica_move_cleanup.sql definitions before preparing or switching replicas.';
 END IF;
 IF NOT(coalesce(own->'raft','{}'::jsonb) @> expected_raft)
    OR NOT(coalesce(own->'partdist','{}'::jsonb) @> expected_partdist)
    OR own->'interfaces' IS DISTINCT FROM '[true,true,true,true,true,true,true,true,true,true]'::jsonb
    OR status->>'role' IS DISTINCT FROM 'leader'
    OR coalesce(status->>'phase','') NOT IN ('stable','joint')
    OR coalesce(status->>'committed_phase','') NOT IN ('stable','joint')
    OR status->>'effective_config_index' IS NULL OR status->>'effective_change_id' IS NULL
    OR jsonb_typeof(status->'committed_voters') IS DISTINCT FROM 'array' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: group %s coordinator protocol or committed voter configuration is incompatible',p_group),
   DETAIL=left(coalesce(jsonb_build_object('local_protocol',own,'leader_status',status)::text,'no observation'),2000),
   HINT='Install matching binary and SQL interfaces, enable all capture/replication hooks and restore a stable data leader before retrying.';
 END IF;
 IF jsonb_array_length(status->'committed_voters')=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: group %s has an empty committed voter set',p_group),
   HINT='Recover the verified data-group membership before retrying.';
 END IF;
 old_voters:=status->'committed_voters';
 new_voters:='[]'::jsonb;
 IF status->>'phase'='joint' OR status->>'committed_phase'='joint' THEN
  -- The effective phase changes on append, while the committed phase
  -- changes on commit. Check the protocol on both sets of endpoints until
  -- FINAL commits, and match the journal positions to the original request.
  IF status->>'committed_phase'='stable' THEN
   request_state:='durable_uncommitted';
   origin_index:=(status->>'effective_config_index')::bigint;
   new_voters:=status->'effective_new_voters';
   IF origin_index<=(status->>'journal_commit_index')::bigint
      OR status->'effective_old_voters' IS DISTINCT FROM old_voters THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica activation preflight: inconsistent pending JOINT on data leader';
   END IF;
  ELSE
   origin_index:=(status->>'config_index')::bigint;
   new_voters:=status->'committed_new_voters';
   IF status->>'phase'='stable' THEN
    request_state:='final_durable_uncommitted';
    final_index:=(status->>'effective_config_index')::bigint;
    IF status->'effective_old_voters' IS DISTINCT FROM new_voters
       OR final_index<=(status->>'journal_commit_index')::bigint THEN
     RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica activation preflight: inconsistent pending FINAL on data leader';
    END IF;
   ELSE
    request_state:='joint_committed';
   END IF;
  END IF;
  IF jsonb_typeof(new_voters)='array' THEN
   SELECT c.change_id, c.change_action, op.source_node INTO transition
   FROM partdist.scale_operation op
   JOIN partdist.scale_operation_change c USING(operation_key)
   WHERE op.operation_key=p_key AND op.operation_kind='move_replica'
     AND p_group=ANY(op.shard_ids) AND op.target_node=p_target AND c.group_id=p_group
     AND c.change_id::text=status->>'effective_change_id'
     AND ((c.change_action='learner_promote' AND NOT old_voters @> to_jsonb(ARRAY[p_target])
           AND new_voters @> (old_voters || to_jsonb(ARRAY[p_target]))
           AND jsonb_array_length(new_voters)=jsonb_array_length(old_voters)+1)
       OR (c.change_action='member_remove' AND NOT new_voters @> to_jsonb(ARRAY[op.source_node])
           AND old_voters @> (new_voters || to_jsonb(ARRAY[op.source_node]))
           AND jsonb_array_length(old_voters)=jsonb_array_length(new_voters)+1));
   IF FOUND THEN
    observed:=partdist.node_exec(leader,format(
     'SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',p_group,transition.change_id))::jsonb;
    IF observed->>'group_id' IS DISTINCT FROM p_group::text
       OR observed->>'generation' IS DISTINCT FROM status->>'generation'
       OR observed->>'origin_index' IS DISTINCT FROM origin_index::text
       OR observed->>'final_index' IS DISTINCT FROM final_index::text
       OR observed->>'origin_event' IS DISTINCT FROM (CASE transition.change_action WHEN 'learner_promote' THEN '2' ELSE '3' END)
       OR observed->>'target_node' IS DISTINCT FROM (CASE transition.change_action WHEN 'learner_promote' THEN p_target ELSE transition.source_node END)::text
       OR observed->>'state' IS DISTINCT FROM request_state THEN
     observed:=NULL;
    END IF;
   END IF;
  END IF;
  IF observed IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='55000',
    MESSAGE=format('replica activation preflight: group %s joint configuration does not match the original migration request',p_group),
    DETAIL=format('leader=%s generation=%s expected=%s origin=%s final=%s operation=%s',leader,status->>'generation',request_state,origin_index,final_index,coalesce(p_key,'(none)')),
    HINT='Resume the original migration with its existing operation key after the group leader and committed member history are available.';
  END IF;
 END IF;
 FOR node IN SELECT DISTINCT n FROM (
  SELECT (value #>> '{}')::integer AS n FROM jsonb_array_elements(old_voters || new_voters)
  UNION ALL SELECT p_target) nodes ORDER BY n LOOP
  BEGIN
   remote:=partdist.node_exec(node,query)::jsonb;
  EXCEPTION WHEN OTHERS THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: node %s loaded protocol check failed: %s',node,SQLERRM),
    HINT='Check this node''s installed extensions, preloaded modules, authentication and connectivity; retain the source replica.';
  END;
  IF remote->>'cleanup_lock_target' IS DISTINCT FROM 'true' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: node %s lacks the retired relation lookup required by source cleanup',node),
    HINT='Install the matching replica_move_cleanup.sql definitions on this node and repeat the original operation.';
  END IF;
  IF remote IS DISTINCT FROM own THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: node %s loaded protocol or required SQL interfaces differ from coordinator',node),
    DETAIL=left(coalesce(remote::text,'no observation'),2000),
    HINT='Install matching binary and SQL interfaces and restart this node in a controlled maintenance window before retrying.';
  END IF;
 END LOOP;
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_protocol_preflight(bigint,integer,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_move_protocol_preflight(p_group bigint,p_target integer)
RETURNS void LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
 SELECT partdist.replica_move_protocol_preflight(p_group,p_target,NULL::text)
$fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_protocol_preflight(bigint,integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_move_activation_preflight(p_group bigint,p_target integer,p_key text)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE logical_id oid; onboarding partdist.shardpg_onboarding_operation%ROWTYPE;
 auth partdist.table_activation_authorization%ROWTYPE; manifest jsonb; remote jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id')
    OR p_group IS NULL OR p_group<=0 OR p_target IS NULL OR p_target NOT BETWEEN 1 AND 65534 THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica activation preflight requires the coordinator superuser and valid group/target';
 END IF;
 SELECT logicalrelid INTO logical_id FROM pg_dist_shard WHERE shardid=p_group;
 IF logical_id IS NULL THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica activation preflight: shard %s has no logical table',p_group),
   HINT='Preserve the replicas and reconcile the original Citus shard identity before retrying.';
 END IF;
 SELECT * INTO onboarding FROM partdist.shardpg_onboarding_operation WHERE table_oid=logical_id;
 IF NOT FOUND OR onboarding.state IS DISTINCT FROM 'active' THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE=format('replica activation preflight: shard %s table lacks an active original onboarding record',p_group),
   HINT='Legacy tables need a verified activation-history upgrade before migration. Do not switch members, alter routes, or create authorization rows manually.';
 END IF;
 SELECT * INTO auth FROM partdist.table_activation_authorization WHERE operation_id=onboarding.operation_id;
 IF NOT FOUND THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE=format('replica activation preflight: shard %s has no committed original table activation authorization',p_group),
   HINT='Preserve the existing replicas and recover the original authorization; do not manufacture a replacement.';
 END IF;
 manifest:=partdist.table_activation_manifest(onboarding.operation_id);
 IF auth.payload IS DISTINCT FROM manifest OR auth.control_index<=0 OR auth.control_term<=0
    OR NOT(auth.payload->'shards' @> jsonb_build_array(jsonb_build_array(p_group,p_group+1))) THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE=format('replica activation preflight: shard %s authorization differs from its current immutable table manifest',p_group),
   HINT='Preserve the original table, authorization and replicas; reconcile their recorded identities before retrying.';
 END IF;
 PERFORM partdist.replica_move_protocol_preflight(p_group,p_target,p_key);
 BEGIN
  remote:=partdist.node_exec(p_target,format(
   'SELECT jsonb_build_object(''authorization'',(SELECT to_jsonb(a)-''created_at'' FROM partdist.table_activation_authorization a WHERE operation_id=%L::uuid),''control'',partdist.pg_raft_membership_status(0),''release_interface'',to_regprocedure(''partdist.release_activation_fences(oid,uuid)'') IS NOT NULL,''local_check_interface'',to_regprocedure(''partdist.table_activation_local_check(oid,uuid)'') IS NOT NULL,''local_record_interface'',to_regprocedure(''partdist.table_activation_local_record(oid,uuid)'') IS NOT NULL,''physical_interface'',to_regprocedure(''partdist.replica_physical_status(bigint)'') IS NOT NULL)::text',
   onboarding.operation_id))::jsonb;
 EXCEPTION WHEN OTHERS THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE=format('replica activation preflight: cannot read shard %s target authorization: %s',p_group,SQLERRM),
   HINT='Check target authentication, matching extension SQL/binaries and control-log recovery before switching members.';
 END;
 IF remote->>'release_interface' IS DISTINCT FROM 'true'
    OR remote->>'local_check_interface' IS DISTINCT FROM 'true'
    OR remote->>'local_record_interface' IS DISTINCT FROM 'true'
    OR remote->>'physical_interface' IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE=format('replica activation preflight: shard %s target is missing a required activation or physical verification interface',p_group),
   DETAIL=left(coalesce(remote::text,'no observation'),2000),
   HINT='Install matching verified SQL and binaries on the target before switching members; interface presence alone is not physical recovery proof.';
 END IF;
 IF remote->'authorization' IS DISTINCT FROM (to_jsonb(auth)-'created_at')
    OR remote->'control'->>'cluster_uuid' IS DISTINCT FROM manifest->>'cluster_uuid'
    OR coalesce((remote->'control'->>'last_applied')::bigint,-1)<auth.control_index THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE=format('replica activation preflight: shard %s target has not applied the exact original table authorization',p_group),
   DETAIL=left(coalesce(remote::text,'no observation'),2000),
   HINT='Restore target control-log recovery and matching activation metadata; retain all replicas and retry.';
 END IF;
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_activation_preflight(bigint,integer,text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_move_activation_preflight(p_group bigint,p_target integer)
RETURNS void LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
 SELECT partdist.replica_move_activation_preflight(p_group,p_target,NULL::text)
$fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_activation_preflight(bigint,integer) FROM PUBLIC;

-- Resume the real JOINT/FINAL protocol using the operation's immutable UUIDs.
-- No SQL observation grants voting rights; C validates the independent log,
-- target recovery proof, identity and both majorities at each transition.
CREATE OR REPLACE FUNCTION partdist.replica_move_member_request(
 p_key text,p_group bigint,p_action text)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; leader integer; change uuid;
 action text; target integer; command text; raw text; answer jsonb;
 cause text; why text; detail text; hint text;
 observed_cause text; observed_why text; observed_detail text; observed_hint text;
 pending_reason text;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica membership requests require the coordinator superuser';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 IF op.operation_kind<>'move_replica' OR p_group<>ALL(op.shard_ids)
    OR op.confirmed_stage NOT IN ('learner_ready','membership_committed','route_committed','source_cleaned','complete')
    OR NOT EXISTS(SELECT 1 FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=p_group)
    OR NOT EXISTS(SELECT 1 FROM partdist.replica_restart_evidence WHERE operation_key=p_key
          AND group_id=p_group AND target_node=op.target_node AND state='restarted_observed') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica membership request lacks its verified preparation and restart history';
 END IF;
 -- Probe actual data-group roles, including both endpoints. A delayed route
 -- cannot make the old leader drive a change after an election.
 leader:=partdist.group_leader_now(p_group,ARRAY[op.source_node,op.target_node]);
 IF leader IS NULL OR leader<=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica membership has no reachable data leader',
    HINT='Restore the current quorum and retry the same operation; retain both copies.';
 END IF;
 CASE p_action
 WHEN 'promote' THEN action:='learner_promote';target:=op.target_node;
 WHEN 'promote_final' THEN action:='learner_promote';target:=op.target_node;
 WHEN 'remove' THEN action:='member_remove';target:=op.source_node;
 WHEN 'remove_final' THEN action:='member_remove';target:=op.source_node;
 ELSE RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='invalid replica membership action';
 END CASE;
 change:=partdist.scale_operation_change_id_remote(p_key,p_group,action);
 command:=CASE p_action
  WHEN 'promote' THEN format('SELECT partdist.pg_raft_group_promote_learner(%s,%s,%L::uuid)::text',p_group,target,change)
  WHEN 'remove' THEN format('SELECT partdist.pg_raft_group_remove_voter(%s,%s,%L::uuid)::text',p_group,target,change)
  ELSE format('SELECT partdist.pg_raft_group_finalize(%s,%L::uuid)::text',p_group,change) END;
 PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
  'membership_committed','unknown',jsonb_build_object('group_id',p_group,'action',p_action,'request_id',change));
 BEGIN
  raw:=partdist.node_exec(leader,command);
 EXCEPTION WHEN OTHERS THEN
  GET STACKED DIAGNOSTICS cause=RETURNED_SQLSTATE,why=MESSAGE_TEXT,detail=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
 END;
 -- After either a reply or a disconnect, observe the exact original UUID.
 -- Never allocate a second change because the first connection failed.
 BEGIN
  answer:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',p_group,change))::jsonb;
 EXCEPTION WHEN OTHERS THEN
  GET STACKED DIAGNOSTICS observed_cause=RETURNED_SQLSTATE,observed_why=MESSAGE_TEXT,
    observed_detail=PG_EXCEPTION_DETAIL,observed_hint=PG_EXCEPTION_HINT;
  answer:=NULL;
 END;
 IF answer->>'target_node' IS DISTINCT FROM target::text
    OR answer->>'origin_event' IS DISTINCT FROM (CASE action WHEN 'learner_promote' THEN '2' ELSE '3' END)
    OR answer->>'state' IS NULL
    OR (p_action IN ('promote_final','remove_final') AND answer->>'state'<>'final_committed')
    OR (p_action IN ('promote','remove') AND answer->>'state' NOT IN ('joint_committed','final_committed')) THEN
  -- A zero proposal reply is not an exception and does not prove rollback.
  -- Explain what the independent journal actually showed, while retaining
  -- both the original request error and a separate status-read error.
  pending_reason:=CASE answer->>'state'
   WHEN 'durable_uncommitted' THEN format(
    'original configuration is durable at index %s; observed commit index is %s',
    answer->>'origin_index',answer->>'local_commit_index')
   WHEN 'final_durable_uncommitted' THEN format(
    'final configuration is durable at index %s; observed commit index is %s',
    answer->>'final_index',answer->>'local_commit_index')
   WHEN 'joint_committed' THEN 'joint configuration is committed; final configuration is not confirmed'
   WHEN 'not_observed_locally' THEN 'this node has not observed the original request; this does not prove it was never persisted'
   ELSE CASE WHEN answer IS NULL THEN 'the original request status could not be read; its outcome remains unknown'
    ELSE 'the observed request identity or phase does not satisfy this transition' END END;
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE='replica membership transition remains pending or its result is unknown: '||pending_reason,
   DETAIL=jsonb_build_object('operation_key',p_key,'group_id',p_group,'action',p_action,'request_id',change,
    'leader',leader,'returned_index',raw,'observed',answer,'SQLSTATE',cause,'message',left(why,800),
    'detail',left(detail,1000),'hint',left(hint,800),
    'observation_error',CASE WHEN observed_cause IS NOT NULL THEN jsonb_build_object(
      'SQLSTATE',observed_cause,'message',left(observed_why,800),
      'detail',left(observed_detail,1000),'hint',left(observed_hint,800)) END)::text,
   HINT='Keep the same operation and request UUIDs. Check leader term, both voter sets, durable replication and the reported connection or lock error, then retry; do not remove replicas after a timeout.';
 END IF;
 RETURN answer||jsonb_build_object('request_id',change,'observed_node',leader);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_member_request(text,bigint,text) FROM PUBLIC;

-- Migration activates only its newly admitted copies. The original table
-- must already have committed activation authority; re-running whole-table
-- onboarding here would repeatedly verify unrelated groups and turn one
-- replica retry into a cluster-wide bootstrap. These fixed calls retain the
-- existing C fence-release policy and never change the VACU business path.
CREATE OR REPLACE FUNCTION partdist.replica_move_activate(p_key text,p_group bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; intent partdist.replica_move_intent%ROWTYPE;
 onboarding partdist.shardpg_onboarding_operation%ROWTYPE; auth partdist.table_activation_authorization%ROWTYPE;
 logical_oid oid; qualified text; target_oid oid; target jsonb; registered jsonb; route record; raw text;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica activation requires the coordinator';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 SELECT * INTO STRICT intent FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=p_group;
 IF op.operation_kind<>'move_replica' OR op.confirmed_stage NOT IN ('membership_committed','route_committed') OR p_group<>ALL(op.shard_ids) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica activation requires the original confirmed membership operation';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity(op.target_node);
 IF (registered-'ledger_commit_index') IS DISTINCT FROM (intent.target_identity-'ledger_commit_index') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica activation target identity changed';
 END IF;
 SELECT logicalrelid INTO STRICT logical_oid FROM pg_dist_shard WHERE shardid=p_group;
 SELECT * INTO STRICT onboarding FROM partdist.shardpg_onboarding_operation WHERE table_oid=logical_oid;
 SELECT * INTO STRICT auth FROM partdist.table_activation_authorization WHERE operation_id=onboarding.operation_id;
 IF onboarding.state<>'active' OR auth.payload->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR NOT(auth.payload->'shards' @> jsonb_build_array(jsonb_build_array(p_group,p_group+1))) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='migration cannot activate an unactivated or differently allocated table',
   HINT='Finish the original table onboarding operation before migrating its business replicas.';
 END IF;
 target:=partdist.node_exec(op.target_node,format('SELECT partdist.replica_physical_status(%s)::text',p_group))::jsonb;
 SELECT * INTO STRICT route FROM partdist.partition_map WHERE partition_id=p_group::oid;
 IF target->>'physical_ready' IS DISTINCT FROM 'true'
    OR target->'recovery_proof'->>'local_node' IS DISTINCT FROM op.target_node::text
    OR target->'recovery_proof'->>'local_voter' IS DISTINCT FROM 'true'
    OR target->'recovery_proof'->'committed_voters' @> to_jsonb(ARRAY[op.source_node])
    OR target->'recovery_proof'->>'generation' IS DISTINCT FROM route.replica_generation::text
    OR target->'recovery_proof'->>'config_index' IS DISTINCT FROM route.replica_config_index::text
    OR target->'recovery_proof'->>'config_term' IS DISTINCT FROM route.replica_config_term::text
    OR target->'recovery_proof'->>'current_term' IS DISTINCT FROM route.primary_term::text
    OR route.primary_node=op.source_node OR op.source_node=ANY(route.secondary_nodes)
    OR NOT(route.primary_node=op.target_node OR op.target_node=ANY(route.secondary_nodes))
    OR EXISTS(SELECT 1 FROM pg_dist_placement p JOIN pg_dist_node n ON n.groupid=p.groupid
       JOIN partdist.node_map m ON m.hostname=n.nodename AND m.port=n.nodeport
       WHERE p.shardid=p_group AND m.node_id=op.source_node) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica activation lacks matching current target recovery and published route',
   HINT='Retain both copies and resume the original switch after recovery or routing converges.';
 END IF;
 target_oid:=(target->>'local_oid')::oid;
 raw:=partdist.node_exec(op.target_node,format('SELECT partdist.release_activation_fences(%s::oid,%L::uuid)::text',target_oid,onboarding.operation_id));
 IF raw IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='migrated physical replica activation result is unknown; repeat the same operation';
 END IF;
 qualified:=format('%I.%I',onboarding.table_schema,onboarding.table_name);
 raw:=partdist.node_exec(op.target_node,format('SELECT partdist.release_activation_fences(%L::regclass::oid,%L::uuid)::text',qualified,onboarding.operation_id));
 IF raw IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='target logical table activation result is unknown; repeat the same operation';
 END IF;
 RETURN jsonb_build_object('state','replica_active','group_id',p_group,'target_node',op.target_node,
  'operation_key',p_key,'activation_operation',onboarding.operation_id,'business_flow','VACU','source_cleanup_allowed',false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_activate(text,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.check_replica_promotion_wal(oid)
RETURNS boolean AS '$libdir/pg_partdist','pg_partdist_check_replica_promotion_wal'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.check_replica_promotion_wal(oid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION shardpg.switch_replica_move(p_key text)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; intent partdist.replica_move_intent%ROWTYPE;
 coord record; g bigint; leader integer; proof jsonb; observation jsonb; registered jsonb;
 promoted jsonb; removed jsonb; members jsonb; raw text; answer jsonb; route jsonb;
 change uuid; action text;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica switching must connect to the coordinator';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,1);
 answer:=partdist.replica_move_completed(p_key);
 IF answer IS NOT NULL THEN step:='complete';detail:=answer;RETURN NEXT;RETURN; END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 IF op.operation_kind<>'move_replica' OR op.confirmed_stage NOT IN
    ('learner_ready','membership_committed','route_committed') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica switching requires completed learner preparation and restart verification',
   HINT='Use the same endpoints with shardpg.prepare_replica_move first. A cleaned or retired operation requires its cleanup status endpoint.';
 END IF;
 SELECT hostname,port INTO STRICT coord FROM partdist.node_map WHERE node_id=current_setting('pg_raft.coordinator_node_id')::integer;
 IF partdist.node_exec(op.target_node,'SELECT (partdist.node_recovery_ready() AND partdist.demux_is_ready())::text')::boolean IS DISTINCT FROM true THEN
  step:='target_recovery_pending';detail:=jsonb_build_object('operation_key',p_key,'target_node',op.target_node,
   'retry_same_request',true,'source_cleanup_allowed',false);RETURN NEXT;RETURN;
 END IF;
 -- Validate every colocated table before making even the first membership
 -- proposal. A later group's missing authorization must not strand earlier
 -- groups after their source voters have been removed.
 FOREACH g IN ARRAY op.shard_ids LOOP
  PERFORM partdist.replica_move_activation_preflight(g,op.target_node,p_key);
  IF partdist.node_exec(op.target_node,format(
   'SELECT partdist.check_replica_promotion_wal(local_oid)::text FROM partdist.shard_identity WHERE global_shard_id=%s',g))::boolean IS DISTINCT FROM true THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('replica promotion WAL preflight has no verified target relation for group %s',g);
  END IF;
 END LOOP;
 FOREACH g IN ARRAY op.shard_ids LOOP
  SELECT * INTO STRICT intent FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=g;
  registered:=partdist.pg_raft_registered_node_identity(op.target_node);
  IF (registered-'ledger_commit_index') IS DISTINCT FROM (intent.target_identity-'ledger_commit_index') THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica target identity changed since preparation';
  END IF;
  -- A reply can be lost with JOINT durable but still uncommitted, or after
  -- it committed. Stable-prefix readiness is unavailable in either case.
  -- First resume the exact observed request, using the C journal lookup and
  -- both majorities, then finish its FINAL. Requiring a stable physical proof
  -- before this retry would strand a valid pending JOINT indefinitely.
  FOREACH action IN ARRAY ARRAY['learner_promote','member_remove'] LOOP
   change:=partdist.scale_operation_change_id_remote(p_key,g,action);
   leader:=partdist.group_leader_now(g,ARRAY[op.source_node,op.target_node]);
   answer:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',g,change))::jsonb;
   IF answer->>'state'='durable_uncommitted' THEN
    answer:=partdist.replica_move_member_request(p_key,g,CASE action WHEN 'learner_promote' THEN 'promote' ELSE 'remove' END);
   END IF;
   IF answer->>'state' IN ('joint_committed','final_durable_uncommitted') THEN
    PERFORM partdist.replica_move_member_request(p_key,g,CASE action WHEN 'learner_promote' THEN 'promote_final' ELSE 'remove_final' END);
   END IF;
  END LOOP;
  observation:=partdist.node_exec(op.target_node,format('SELECT partdist.replica_physical_status(%s)::text',g))::jsonb;
  IF observation->>'physical_ready' IS DISTINCT FROM 'true'
     OR NOT EXISTS(SELECT 1 FROM partdist.replica_restart_evidence r WHERE r.operation_key=p_key AND r.group_id=g
        AND r.state='restarted_observed' AND r.target_node=op.target_node
        AND r.post_observation->>'local_oid'=observation->>'local_oid'
        AND r.post_observation->>'registered_relfilenode'=observation->>'registered_relfilenode'
        AND r.post_observation->'local_incarnation'->>'local_incarnation'=observation->'local_incarnation'->>'local_incarnation'
        AND r.post_observation->'local_incarnation'->>'request_id'=observation->'local_incarnation'->>'request_id') THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica target no longer matches its recoverable restarted copy',
    DETAIL=left(observation::text,3000),HINT='Retain both copies and restore target recovery before repeating the same switch.';
  END IF;
  change:=partdist.scale_operation_change_id_remote(p_key,g,'member_remove');
  leader:=partdist.group_leader_now(g,ARRAY[op.source_node,op.target_node]);
  removed:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',g,change))::jsonb;
  IF removed->>'state'='final_committed' THEN
   IF removed->>'target_node' IS DISTINCT FROM op.source_node::text OR removed->>'origin_event' IS DISTINCT FROM '3' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed replica removal does not match its original source and request';
   END IF;
   change:=partdist.scale_operation_change_id_remote(p_key,g,'learner_promote');
   promoted:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',g,change))::jsonb;
   IF promoted->>'state' IS DISTINCT FROM 'final_committed' OR promoted->>'target_node' IS DISTINCT FROM op.target_node::text
      OR promoted->>'origin_event' IS DISTINCT FROM '2' OR NOT coalesce((promoted->>'final_index')::bigint<(removed->>'origin_index')::bigint,false) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed removal lacks its preceding original target promotion';
   END IF;
  ELSE
   -- Each call reuses its independently committed UUID and confirms its RDL
   -- history. Retries after FINAL need no new baseline or invitation.
   PERFORM partdist.replica_move_member_request(p_key,g,'promote');
   promoted:=partdist.replica_move_member_request(p_key,g,'promote_final');
   leader:=partdist.group_leader_now(g,ARRAY[op.source_node,op.target_node]);
   proof:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_verify_replicas(%s)::text',g))::jsonb;
   IF proof->>'state' IS DISTINCT FROM 'voting_replicas_verified'
      OR NOT(proof->'committed_voters' @> to_jsonb(ARRAY[op.target_node])) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='promoted replica configuration or physical catch-up is incomplete';
   END IF;
   IF leader=op.source_node THEN
    PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
     'membership_committed','unknown',jsonb_build_object('group_id',g,'action','transfer_leader','target',op.target_node));
    raw:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_transfer_leader(%s,%s,90000)',g,op.target_node));
    leader:=partdist.group_leader_now(g,ARRAY[op.source_node,op.target_node]);
    IF leader IS DISTINCT FROM op.target_node THEN
     RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica leader transfer remains pending or unknown',
      DETAIL=left(raw,1000),HINT='Retain source storage and retry this operation after election and physical recovery finish.';
    END IF;
   END IF;
   PERFORM partdist.replica_move_member_request(p_key,g,'remove');
   removed:=partdist.replica_move_member_request(p_key,g,'remove_final');
  END IF;
  leader:=partdist.group_leader_now(g,ARRAY[op.source_node,op.target_node]);
  proof:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_verify_replicas(%s)::text',g))::jsonb;
  members:=partdist.node_exec(op.source_node,format('SELECT partdist.pg_raft_membership_status(%s)::text',g))::jsonb;
  IF proof->>'state' IS DISTINCT FROM 'voting_replicas_verified'
     OR proof->>'phase' IS DISTINCT FROM 'stable'
     OR NOT(proof->'committed_voters' @> to_jsonb(ARRAY[op.target_node]))
     OR proof->'committed_voters' @> to_jsonb(ARRAY[op.source_node])
     OR members->>'local_voter' IS DISTINCT FROM 'false'
     OR members->>'role' IS DISTINCT FROM 'follower'
     OR members->'committed_voters' IS DISTINCT FROM proof->'committed_voters'
     OR members->>'config_index' IS DISTINCT FROM proof->>'config_index'
     OR (members->>'last_applied')::bigint<(removed->>'final_index')::bigint THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica removal committed but source fencing or final recovery remains unconfirmed',
    HINT='Keep source files; retry when the removed source has applied the FINAL and the retained voters are recoverable.';
  END IF;
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
  'membership_committed','confirmed',jsonb_build_object('shards',op.shard_ids));
 FOREACH g IN ARRAY op.shard_ids LOOP
  answer:=partdist.addr_exec(coord.hostname,coord.port,format('SELECT detail FROM shardpg.sync_replica_route(%s)',g))::jsonb;
  route:=answer->'route';
  IF route->>'partition_id' IS DISTINCT FROM g::text
     OR route->>'primary_node'=op.source_node::text
     OR route->'secondary_nodes' @> to_jsonb(ARRAY[op.source_node])
     OR NOT(route->>'primary_node'=op.target_node::text OR route->'secondary_nodes' @> to_jsonb(ARRAY[op.target_node])) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica routing confirmation does not match the switched members';
  END IF;
 END LOOP;
 -- The added physical copy still has its learner write fence. Release it
 -- through the normal table authorization and current-replica proof after
 -- the replacement configuration is final, never by dropping constraints
 -- here or changing the VACU setting. Unrelated active buckets keep their
 -- original onboarding authorization and need no new activation request.
 FOREACH g IN ARRAY op.shard_ids LOOP
  answer:=partdist.replica_move_activate(p_key,g);
  IF answer->>'state' IS DISTINCT FROM 'replica_active' OR answer->>'business_flow' IS DISTINCT FROM 'VACU' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica routing committed but target business activation remains unconfirmed',
    HINT='Preserve the source and repeat the same operation; do not release fences manually.';
  END IF;
 END LOOP;
 FOREACH g IN ARRAY op.shard_ids LOOP
  SELECT primary_node INTO STRICT leader FROM partdist.partition_map WHERE partition_id=g;
  IF partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_service_ready(%s)::text',g))
     IS DISTINCT FROM 'true' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('shard %s routed primary %s is still recovering',g,leader),
    HINT='Keep the existing operation and source storage. Retry after physical promotion finishes.';
  END IF;
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
  'route_committed','confirmed',jsonb_build_object('shards',op.shard_ids));
 step:='route_committed';detail:=jsonb_build_object('operation_key',p_key,'shards',op.shard_ids,
  'target_node',op.target_node,'removed_source',op.source_node,'source_storage_retained',true,'source_cleanup_allowed',false);RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.switch_replica_move(text) FROM PUBLIC;




-- An immutable coordinator intent is only the retry identity. The actual
-- fence is a BEGIN/RELEASE in the retained data RDL, enforced by the same
-- state machine that accepts or rejects membership changes.
CREATE TABLE IF NOT EXISTS partdist.replica_cleanup_fence_intent (
 operation_key text NOT NULL REFERENCES partdist.scale_operation(operation_key),
 group_id bigint NOT NULL, removal_request uuid NOT NULL,
 payload text NOT NULL, route_payload jsonb NOT NULL,
 route_index bigint NOT NULL CHECK(route_index>0),
 route_term bigint NOT NULL CHECK(route_term>0),
 evidence jsonb NOT NULL, created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(operation_key,group_id), UNIQUE(group_id,removal_request), UNIQUE(group_id,payload)
);
REVOKE ALL ON partdist.replica_cleanup_fence_intent FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_control_replica_route_proof(bigint,text)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_control_replica_route_proof'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_cleanup_fence_propose(bigint,text,boolean)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_cleanup_fence_propose'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_replica_route_proof(bigint,text),
 partdist.pg_raft_group_cleanup_fence_propose(bigint,text,boolean) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_cleanup_fence_prepare(p_key text,p_group bigint,p_removal uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE saved partdist.replica_cleanup_fence_intent%ROWTYPE;
 op partdist.scale_operation%ROWTYPE; observed jsonb; source_identity jsonb; route_json jsonb;
 route_row partdist.partition_map%ROWTYPE; intent partdist.control_proposal_intent%ROWTYPE;
 route_proof jsonb; control_leader integer; request_payload text; route_key text; publication jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id')
    OR current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='cleanup fence intent requires the durable coordinator';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 IF op.operation_kind<>'move_replica' OR p_group<>ALL(op.shard_ids)
    OR NOT EXISTS(SELECT 1 FROM partdist.scale_operation_change WHERE operation_key=p_key
       AND group_id=p_group AND change_action='member_remove' AND change_id=p_removal) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup fence does not name the original migration and removal';
 END IF;
 SELECT * INTO saved FROM partdist.replica_cleanup_fence_intent WHERE operation_key=p_key AND group_id=p_group;
 IF FOUND THEN
  IF saved.removal_request<>p_removal THEN
   RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='cleanup retry differs from the original immutable removal';
  END IF;
  RETURN to_jsonb(saved);
 END IF;
 observed:=partdist.replica_move_cleanup_evidence(p_key,p_group,p_removal);
 source_identity:=partdist.pg_raft_registered_node_identity(op.source_node);
 IF source_identity->>'state' IS DISTINCT FROM 'active' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup source incarnation is not active';
 END IF;
 SELECT * INTO STRICT route_row FROM partdist.partition_map WHERE partition_id=p_group::oid;
 route_json:=jsonb_build_object('cluster_uuid',partdist.pg_raft_cluster_uuid(),
  'partition_id',p_group,'primary_node',route_row.primary_node,'primary_term',route_row.primary_term,
  'secondary_nodes',to_jsonb(route_row.secondary_nodes),'config_generation',route_row.replica_generation,
  'config_index',route_row.replica_config_index,'config_term',route_row.replica_config_term);
 route_key:=format('replica-config:%s:%s',p_group,md5(route_json::text));
 SELECT * INTO intent FROM partdist.control_proposal_intent WHERE operation_key=route_key;
 IF NOT FOUND OR intent.applied IS NOT TRUE THEN
  -- An election can advance the primary term after switch-replica published
  -- its route. Obtain a new control-log receipt for the exact live route.
  -- The normal publisher checks the data leader, voters and projections.
  publication:=partdist.node_exec(current_setting('pg_raft.coordinator_node_id')::integer,
   format('SELECT detail FROM shardpg.sync_replica_route(%s)',p_group))::jsonb;
  IF publication->>'operation_key' IS DISTINCT FROM route_key OR publication->'route' IS DISTINCT FROM route_json THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica route changed while reserving the cleanup fence',
    DETAIL=format('group=%s expected_route_key=%s observed_route_key=%s',p_group,route_key,publication->>'operation_key'),
    HINT='Retry the same cleanup operation after the data leader and routing projections agree.';
  END IF;
  SELECT * INTO intent FROM partdist.control_proposal_intent WHERE operation_key=route_key;
 END IF;
 IF intent.operation_type IS DISTINCT FROM 'OP_PARTITION_SECONDARIES' OR intent.payload IS DISTINCT FROM route_json
    OR intent.applied IS NOT TRUE OR coalesce(intent.journal_index,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup is waiting for the exact applied replica-route receipt',
   DETAIL=format('group=%s route_key=%s',p_group,route_key),
   HINT='Keep both replicas and retry the same cleanup operation after the control group applies this route.';
 END IF;
 control_leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
 route_proof:=partdist.node_exec(control_leader,format(
  'SELECT partdist.pg_raft_control_replica_route_proof(%s,%L)::text',intent.journal_index,route_json::text))::jsonb;
 IF route_proof->>'state' IS DISTINCT FROM 'committed_replica_route'
    OR route_proof->>'control_index' IS DISTINCT FROM intent.journal_index::text
    OR (route_proof->>'control_term')::bigint<=0
    OR observed->>'generation' IS DISTINCT FROM route_row.replica_generation::text
    OR observed->>'config_index' IS DISTINCT FROM route_row.replica_config_index::text
    OR observed->>'config_term' IS DISTINCT FROM route_row.replica_config_term::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup membership or committed route changed before fence reservation';
 END IF;
 request_payload:=format('"F1:B:%s:%s:%s:%s:%s:%s:%s:%s:%s:%s"',
  replace(p_removal::text,'-',''),replace(source_identity->>'incarnation','-',''),
  replace(observed->'target_identity'->>'incarnation','-',''),op.source_node,op.target_node,
  route_row.replica_generation,route_row.replica_config_index,route_row.replica_config_term,
  intent.journal_index,(route_proof->>'control_term')::bigint);
 observed:=observed||jsonb_build_object('source_identity',source_identity);
 PERFORM set_config('synchronous_commit','on',true);
 INSERT INTO partdist.replica_cleanup_fence_intent(operation_key,group_id,removal_request,payload,
  route_payload,route_index,route_term,evidence) VALUES(p_key,p_group,p_removal,request_payload,
  route_json,intent.journal_index,(route_proof->>'control_term')::bigint,observed) ON CONFLICT DO NOTHING;
 SELECT * INTO STRICT saved FROM partdist.replica_cleanup_fence_intent WHERE operation_key=p_key AND group_id=p_group;
 IF saved.payload IS DISTINCT FROM request_payload OR saved.route_payload IS DISTINCT FROM route_json THEN
  RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='concurrent cleanup reservation differs from the original immutable request';
 END IF;
 RETURN to_jsonb(saved);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_cleanup_fence_prepare(text,bigint,uuid) FROM PUBLIC;

-- Called through an independent fixed coordinator RPC by the native issuer.
-- The request row and a SQL-visible log index alone are never sufficient.
CREATE OR REPLACE FUNCTION partdist.replica_cleanup_fence_authority(p_group bigint,p_payload text,p_release boolean)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE saved partdist.replica_cleanup_fence_intent%ROWTYPE; observed jsonb; proof jsonb;
 control_leader integer; source_identity jsonb; target_identity jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id')
    OR current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='cleanup fence authority requires the durable coordinator';
 END IF;
 SELECT * INTO STRICT saved FROM partdist.replica_cleanup_fence_intent
  WHERE group_id=p_group AND payload=p_payload;
 source_identity:=partdist.pg_raft_registered_node_identity((saved.evidence->>'source_node')::integer);
 target_identity:=partdist.pg_raft_registered_node_identity((saved.evidence->>'target_node')::integer);
 IF source_identity->>'state' IS DISTINCT FROM 'active' OR target_identity->>'state' IS DISTINCT FROM 'active'
    OR source_identity->>'incarnation' IS DISTINCT FROM saved.evidence->'source_identity'->>'incarnation'
    OR target_identity->>'incarnation' IS DISTINCT FROM saved.evidence->'target_identity'->>'incarnation' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup fence source or target incarnation changed';
 END IF;
 control_leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
 proof:=partdist.node_exec(control_leader,format(
  'SELECT partdist.pg_raft_control_replica_route_proof(%s,%L)::text',saved.route_index,saved.route_payload::text))::jsonb;
 IF proof->>'state' IS DISTINCT FROM 'committed_replica_route'
    OR proof->>'control_index' IS DISTINCT FROM saved.route_index::text
    OR proof->>'control_term' IS DISTINCT FROM saved.route_term::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup fence has no exact committed control route';
 END IF;
 IF p_release THEN
  -- This re-enters the source's idempotent C endpoint and verifies both its
  -- durable retirement/physical absence and independently committed PG DROP
  -- receipt before retaining that receipt at the coordinator. No timer or
  -- local SQL intent can authorize RELEASE.
  observed:=partdist.replica_move_record_cleanup(saved.operation_key,p_group);
  RETURN observed->>'operation_key'=saved.operation_key AND observed->>'group_id'=p_group::text
     AND observed->'receipt'->>'removal_request'=saved.removal_request::text;
 END IF;
 observed:=partdist.replica_move_cleanup_evidence(saved.operation_key,p_group,saved.removal_request);
 RETURN observed->>'source_node'=saved.evidence->>'source_node'
    AND observed->>'target_node'=saved.evidence->>'target_node'
    AND observed->>'generation'=saved.evidence->>'generation'
    AND observed->>'config_index'=saved.evidence->>'config_index'
    AND observed->>'config_term'=saved.evidence->>'config_term';
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_cleanup_fence_authority(bigint,text,boolean) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_cleanup_fence_current(p_key text,p_group bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE saved partdist.replica_cleanup_fence_intent%ROWTYPE; leader integer; proof jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='cleanup fence observation requires the coordinator';
 END IF;
 SELECT * INTO STRICT saved FROM partdist.replica_cleanup_fence_intent WHERE operation_key=p_key AND group_id=p_group;
 leader:=partdist.group_leader_now(p_group,ARRAY[(saved.evidence->>'target_node')::integer]);
 proof:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_cleanup_fence_status(%s,%L)::text',p_group,saved.payload))::jsonb;
 IF proof->>'state' IS DISTINCT FROM 'fenced' OR (proof->>'begin_index')::bigint<=0
    OR (proof->>'begin_index')::bigint>(proof->>'commit_index')::bigint THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source deletion awaits its committed unreleased data-group cleanup fence',
   DETAIL=format('operation=%s group=%s observation=%s',p_key,p_group,proof),
   HINT='Preserve source storage and retry the original cleanup request; do not replace its UUID.';
 END IF;
 RETURN proof||jsonb_build_object('payload',saved.payload,'request_id',saved.removal_request,
  'source_node',saved.evidence->'source_node','target_node',saved.evidence->'target_node',
  'generation',saved.evidence->'generation','config_index',saved.evidence->'config_index',
  'config_term',saved.evidence->'config_term','route_index',saved.route_index,'route_term',saved.route_term);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_cleanup_fence_current(text,bigint) FROM PUBLIC;

-- Cleanup is a separate, retryable stage after FINAL, route publication and
-- a normal target restart. A local SQL receipt is atomic with PostgreSQL's
-- physical relation drop. RLI and consensus history are deliberately retained.
CREATE TABLE IF NOT EXISTS partdist.replica_cleanup_receipt (
 group_id bigint NOT NULL,
 removal_request uuid NOT NULL,
 operation_key text NOT NULL,
 local_oid oid NOT NULL,
 relfilenode oid NOT NULL,
 local_incarnation jsonb NOT NULL,
 evidence jsonb NOT NULL,
 cleaned_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(group_id,removal_request),
 UNIQUE(operation_key,group_id)
);
REVOKE ALL ON partdist.replica_cleanup_receipt FROM PUBLIC;

-- Coordinator copy of an independently committed source cleanup receipt.
-- This is completion history, never authority to delete another replica.
-- Keeping the exact source identity/receipt permits observation after the
-- source endpoint is shut down and its node_map projection is retired.
CREATE TABLE IF NOT EXISTS partdist.replica_move_completion (
 operation_key text NOT NULL REFERENCES partdist.scale_operation(operation_key),
 group_id bigint NOT NULL, source_identity jsonb NOT NULL, target_identity jsonb NOT NULL,
 receipt jsonb NOT NULL, recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(operation_key,group_id)
);
REVOKE ALL ON partdist.replica_move_completion FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_move_record_cleanup(p_key text,p_group bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; intent partdist.replica_move_intent%ROWTYPE;
 old partdist.replica_move_completion%ROWTYPE; source jsonb; registered jsonb; target jsonb;
 receipt jsonb; answer jsonb; removal uuid;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id')
    OR current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='cleanup completion recording requires the durable coordinator';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 SELECT * INTO STRICT intent FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=p_group;
 SELECT change_id INTO STRICT removal FROM partdist.scale_operation_change
  WHERE operation_key=p_key AND group_id=p_group AND change_action='member_remove';
 IF op.operation_kind<>'move_replica' OR p_group<>ALL(op.shard_ids)
    OR op.confirmed_stage NOT IN ('route_committed','source_cleaned','complete') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup completion lacks the original confirmed migration';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity(op.source_node);
 target:=partdist.pg_raft_registered_node_identity(op.target_node);
 IF registered->>'state' IS DISTINCT FROM 'active'
    OR (target-'ledger_commit_index') IS DISTINCT FROM (intent.target_identity-'ledger_commit_index') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup receipt endpoint identity is not current';
 END IF;
 source:=partdist.node_exec(op.source_node,'SELECT partdist.pg_raft_node_identity_status()::text')::jsonb;
 IF source->>'state' IS DISTINCT FROM 'active' OR NOT(registered @> (source-'genesis')) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup receipt source differs from the registered incarnation';
 END IF;
 -- Re-enter the fixed idempotent C endpoint: it validates the original RLI,
 -- absent physical/catalog state and durable replay fence before replying.
 answer:=partdist.node_exec(op.source_node,format('SELECT partdist.cleanup_retired_replica(%L,%s,%L::uuid)::text',p_key,p_group,removal))::jsonb;
 receipt:=partdist.node_exec(op.source_node,format(
  'SELECT to_jsonb(r)::text FROM partdist.replica_cleanup_receipt r WHERE operation_key=%L AND group_id=%s AND removal_request=%L::uuid',p_key,p_group,removal))::jsonb;
 IF answer->>'state' IS DISTINCT FROM 'source_cleaned' OR answer->>'already_cleaned' IS DISTINCT FROM 'true'
    OR receipt->>'operation_key' IS DISTINCT FROM p_key OR receipt->>'group_id' IS DISTINCT FROM p_group::text
    OR receipt->>'removal_request' IS DISTINCT FROM removal::text
    OR receipt->'local_incarnation'->>'node_id' IS DISTINCT FROM op.source_node::text
    OR receipt->'local_incarnation'->>'state' IS DISTINCT FROM 'retired'
    OR receipt->'local_incarnation'->>'request_id' IS DISTINCT FROM removal::text
    OR receipt->'evidence'->>'source_node' IS DISTINCT FROM op.source_node::text
    OR receipt->'evidence'->>'target_node' IS DISTINCT FROM op.target_node::text
    OR receipt->'evidence'->>'removal_request' IS DISTINCT FROM removal::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source cleanup receipt does not confirm the original operation';
 END IF;
 PERFORM set_config('synchronous_commit','on',true);
 INSERT INTO partdist.replica_move_completion(operation_key,group_id,source_identity,target_identity,receipt)
 VALUES(p_key,p_group,registered-'ledger_commit_index',target-'ledger_commit_index',receipt) ON CONFLICT DO NOTHING;
 SELECT * INTO STRICT old FROM partdist.replica_move_completion WHERE operation_key=p_key AND group_id=p_group;
 IF old.source_identity IS DISTINCT FROM (registered-'ledger_commit_index')
    OR old.target_identity IS DISTINCT FROM (target-'ledger_commit_index') OR old.receipt IS DISTINCT FROM receipt THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='recorded cleanup completion conflicts with the original source receipt';
 END IF;
 RETURN to_jsonb(old);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_record_cleanup(text,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_move_completed(p_key text)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; g bigint; saved partdist.replica_move_completion%ROWTYPE;
 intent partdist.replica_move_intent%ROWTYPE; removal uuid; identity jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='migration completion observation requires the coordinator';
 END IF;
 SELECT * INTO op FROM partdist.scale_operation WHERE operation_key=p_key;
 IF NOT FOUND OR op.confirmed_stage<>'complete' THEN RETURN NULL; END IF;
 IF op.operation_kind<>'move_replica' OR cardinality(op.shard_ids)=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed operation is not a replica migration';
 END IF;
 FOREACH g IN ARRAY op.shard_ids LOOP
  SELECT * INTO STRICT saved FROM partdist.replica_move_completion WHERE operation_key=p_key AND group_id=g;
  SELECT * INTO STRICT intent FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=g;
  SELECT change_id INTO STRICT removal FROM partdist.scale_operation_change
   WHERE operation_key=p_key AND group_id=g AND change_action='member_remove';
  IF saved.target_identity IS DISTINCT FROM (intent.target_identity-'ledger_commit_index')
     OR saved.source_identity->>'node_id' IS DISTINCT FROM op.source_node::text
     OR saved.receipt->>'removal_request' IS DISTINCT FROM removal::text
     OR saved.receipt->>'operation_key' IS DISTINCT FROM p_key
     OR saved.receipt->>'group_id' IS DISTINCT FROM g::text THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='migration completion history is incomplete or inconsistent';
  END IF;
  identity:=partdist.pg_raft_registered_node_identity(op.source_node);
  IF (identity-ARRAY['state','last_index','last_term','ledger_commit_index']) IS DISTINCT FROM
     (saved.source_identity-ARRAY['state','last_index','last_term']) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed migration source identity was replaced';
  END IF;
 END LOOP;
 RETURN jsonb_build_object('operation_key',p_key,'source_node',op.source_node,'target_node',op.target_node,
  'shards',op.shard_ids,'source_relations_removed',true,'consensus_history_retained',true,'archival_parwal_retained',true,
  'historical_completion',true,'completed_retry',true,'source_probe_required',false,'current_target_health_checked',false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_completed(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_move_cleanup_evidence(
 p_key text,p_group bigint,p_removal uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; intent partdist.replica_move_intent%ROWTYPE;
 leader integer; proof jsonb; target jsonb; request jsonb; route record; registered jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica cleanup evidence requires the coordinator superuser';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 SELECT * INTO STRICT intent FROM partdist.replica_move_intent WHERE operation_key=p_key AND group_id=p_group;
 IF op.operation_kind<>'move_replica' OR p_group<>ALL(op.shard_ids)
    OR op.confirmed_stage NOT IN ('route_committed','source_cleaned','complete')
    OR NOT EXISTS(SELECT 1 FROM partdist.scale_operation_change WHERE operation_key=p_key
       AND group_id=p_group AND change_action='member_remove' AND change_id=p_removal) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source cleanup lacks its original completed membership and routing operation';
 END IF;
 IF partdist.node_exec(op.target_node,'SELECT (partdist.node_recovery_ready() AND partdist.demux_is_ready())::text')::boolean IS DISTINCT FROM true THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source cleanup is waiting for target node recovery',
   HINT='Retain source storage and retry the same operation after target node recovery and WAL demux are ready.';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity(op.target_node);
 IF (registered-'ledger_commit_index') IS DISTINCT FROM (intent.target_identity-'ledger_commit_index') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup target identity differs from the prepared replica';
 END IF;
 leader:=partdist.group_leader_now(p_group,ARRAY[op.target_node]);
 IF leader IS NULL OR leader<=0 OR leader=op.source_node THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup cannot verify a retained data leader';
 END IF;
 IF leader=op.target_node THEN
  -- A migrated target may become leader during the move. Its voter check
  -- already verifies its complete local physical history at the same prefix.
  target:=partdist.node_exec(leader,format('SELECT partdist.replica_physical_status(%s,true)::text',p_group))::jsonb;
  proof:=target->'recovery_proof';
 ELSE
  proof:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_verify_replicas(%s)::text',p_group))::jsonb;
  target:=partdist.node_exec(op.target_node,format('SELECT partdist.replica_physical_status(%s)::text',p_group))::jsonb;
 END IF;
 request:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',p_group,p_removal))::jsonb;
 IF proof->>'state' IS DISTINCT FROM 'voting_replicas_verified'
    OR proof->>'phase' IS DISTINCT FROM 'stable'
    OR NOT(proof->'committed_voters' @> to_jsonb(ARRAY[op.target_node]))
    OR proof->'committed_voters' @> to_jsonb(ARRAY[op.source_node])
    OR proof->'learners' @> to_jsonb(ARRAY[op.source_node])
    OR request->>'state' IS DISTINCT FROM 'final_committed'
    OR request->>'origin_event' IS DISTINCT FROM '3'
    OR request->>'target_node' IS DISTINCT FROM op.source_node::text
    OR target->>'physical_ready' IS DISTINCT FROM 'true'
    OR target->'recovery_proof'->>'config_index' IS DISTINCT FROM proof->>'config_index'
    OR NOT EXISTS(SELECT 1 FROM partdist.replica_restart_evidence r
       WHERE r.operation_key=p_key AND r.group_id=p_group AND r.target_node=op.target_node
       AND r.state='restarted_observed'
       AND r.post_observation->>'local_oid'=target->>'local_oid'
       AND r.post_observation->>'registered_relfilenode'=target->>'registered_relfilenode'
       AND r.post_observation->'local_incarnation'->>'local_incarnation'=target->'local_incarnation'->>'local_incarnation'
       AND r.post_observation->'local_incarnation'->>'request_id'=target->'local_incarnation'->>'request_id') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup cannot confirm retained voting replicas, original FINAL or restarted target recovery',
   HINT='Preserve source storage and retry the same operation after the diagnosed recovery prerequisite is restored.';
 END IF;
 SELECT * INTO STRICT route FROM partdist.partition_map WHERE partition_id=p_group::oid;
 IF route.primary_node<>leader OR route.primary_term<>(proof->>'current_term')::bigint
    OR route.replica_generation<>(proof->>'generation')::bigint
    OR route.replica_config_index<>(proof->>'config_index')::bigint
    OR route.replica_config_term<>(proof->>'config_term')::bigint
    OR route.primary_node=op.source_node OR op.source_node=ANY(route.secondary_nodes)
    OR NOT(route.primary_node=op.target_node OR op.target_node=ANY(route.secondary_nodes))
    OR EXISTS(SELECT 1 FROM pg_dist_placement sp JOIN pg_dist_node n ON n.groupid=sp.groupid
       JOIN partdist.node_map m ON m.hostname=n.nodename AND m.port=n.nodeport
       WHERE sp.shardid=p_group AND m.node_id=op.source_node) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='cleanup route or Citus placement still references the source or an older configuration';
 END IF;
 -- The compact receipt records identity and the actual evidence coordinates;
 -- the evidence is checked again on every local cleanup attempt, not accepted
 -- from a client-provided JSON document.
 RETURN jsonb_build_object('operation_key',p_key,'group_id',p_group,'source_node',op.source_node,
  'target_node',op.target_node,'removal_request',p_removal,'removal_index',request->'final_index',
  'target_identity',registered,'generation',proof->'generation','config_index',proof->'config_index',
  'config_term',proof->'config_term',
  'verified_commit_index',proof->'verified_commit_index','target_physical_plsn',target->'recovery_proof'->'physical_plsn');
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_move_cleanup_evidence(text,bigint,uuid) FROM PUBLIC;

-- Identify the retired local relation before acquiring storage and relation
-- locks. This check cannot authorize deletion or return a recovery proof.
CREATE OR REPLACE FUNCTION partdist.replica_cleanup_lock_target(p_key text,p_group bigint,p_removal uuid)
RETURNS TABLE(local_oid oid,relfilenode oid,already_cleaned boolean,local_identity jsonb)
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false AS $fn$
DECLARE ident jsonb; life jsonb; old partdist.replica_cleanup_receipt%ROWTYPE;
 replica partdist.shard_identity%ROWTYPE;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR current_setting('fsync')<>'on' OR current_setting('shardpg.first_shard_coordinator')<>'on'
    OR EXISTS(SELECT 1 FROM pg_prepared_xacts) OR partdist.dtx_pending_count()<>0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='retired storage cleanup requires durable VACU configuration and no unresolved transactions';
 END IF;
 PERFORM set_config('synchronous_commit','on',true);
 PERFORM pg_advisory_xact_lock(1381190739,(p_group%2147483647)::integer);
 ident:=partdist.pg_raft_local_incarnation_status(p_group);
 life:=partdist.pg_raft_group_lifetime_status(p_group);
 IF ident->>'state' IS DISTINCT FROM 'retired'
    OR ident->>'request_id' IS DISTINCT FROM p_removal::text
    OR ident->>'authorization_group_id' IS DISTINCT FROM p_group::text
    OR ident->>'node_id' IS DISTINCT FROM current_setting('pg_raft.node_id')
    OR life->>'present' IS DISTINCT FROM 'false' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source storage is not independently retired or still has live group holders';
 END IF;
 SELECT * INTO old FROM partdist.replica_cleanup_receipt WHERE group_id=p_group AND removal_request=p_removal;
 IF FOUND THEN
  IF old.operation_key<>p_key OR old.local_incarnation IS DISTINCT FROM ident
     OR EXISTS(SELECT 1 FROM pg_class WHERE oid=old.local_oid)
     OR EXISTS(SELECT 1 FROM partdist.shard_identity WHERE global_shard_id=p_group)
     OR EXISTS(SELECT 1 FROM partdist.raft_group WHERE group_id=p_group)
     OR EXISTS(SELECT 1 FROM partdist.follower_partition_map WHERE global_shard_id=p_group) THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='completed source cleanup receipt conflicts with current local identity or storage';
  END IF;
  RETURN QUERY SELECT old.local_oid,old.relfilenode,true,ident;RETURN;
 END IF;
 SELECT * INTO STRICT replica FROM partdist.shard_identity WHERE global_shard_id=p_group;
 IF NOT EXISTS(SELECT 1 FROM pg_class c WHERE c.oid=replica.local_oid AND c.relfilenode=replica.relfilenode
     AND c.relname=replica.local_relname AND c.relkind='r' AND c.relpersistence='p') THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='retired source physical identity is missing without a committed cleanup receipt';
 END IF;
 RETURN QUERY SELECT replica.local_oid,replica.relfilenode,false,ident;
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_cleanup_lock_target(text,bigint,uuid) FROM PUBLIC;

-- The destructive path obtains full remote evidence after both local locks.
CREATE OR REPLACE FUNCTION partdist.replica_cleanup_local_check(p_key text,p_group bigint,p_removal uuid)
RETURNS TABLE(local_oid oid,relfilenode oid,already_cleaned boolean,evidence jsonb)
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false AS $fn$
DECLARE candidate record; ident jsonb; auth jsonb; coordinator integer;
BEGIN
 SELECT * INTO STRICT candidate FROM partdist.replica_cleanup_lock_target(p_key,p_group,p_removal);
 IF candidate.already_cleaned THEN
  RETURN QUERY SELECT candidate.local_oid,candidate.relfilenode,true,r.evidence
   FROM partdist.replica_cleanup_receipt r WHERE r.group_id=p_group AND r.removal_request=p_removal;
  RETURN;
 END IF;
 ident:=candidate.local_identity;
 coordinator:=current_setting('pg_raft.coordinator_node_id')::integer;
 auth:=partdist.node_exec(coordinator,format('SELECT partdist.replica_move_cleanup_evidence(%L,%s,%L::uuid)::text',p_key,p_group,p_removal))::jsonb;
 IF auth->>'operation_key' IS DISTINCT FROM p_key OR auth->>'group_id' IS DISTINCT FROM p_group::text
    OR auth->>'source_node' IS DISTINCT FROM current_setting('pg_raft.node_id')
    OR auth->>'removal_request' IS DISTINCT FROM p_removal::text
    OR auth->>'removal_index' IS DISTINCT FROM ident->>'authorization_index'
    OR auth->>'generation' IS DISTINCT FROM ident->>'group_generation' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source retirement and current coordinator cleanup evidence disagree';
 END IF;
 auth:=auth||jsonb_build_object('cleanup_fence',partdist.node_exec(coordinator,
  format('SELECT partdist.replica_cleanup_fence_current(%L,%s)::text',p_key,p_group))::jsonb);
 RETURN QUERY SELECT candidate.local_oid,candidate.relfilenode,false,auth;
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_cleanup_local_check(text,bigint,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.cleanup_retired_replica(text,bigint,uuid)
RETURNS jsonb AS '$libdir/pg_partdist','pg_partdist_cleanup_retired_replica'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.cleanup_retired_replica(text,bigint,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION shardpg.cleanup_replica_move(p_key text)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; g bigint; removal uuid; reply jsonb; retired jsonb; raw text; coord record;
 fence jsonb; data_leader integer;
 phase text:='preflight'; cause text; why text; remote_detail text; hint text;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 BEGIN
 IF NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica cleanup must connect to the coordinator';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,1);
 reply:=partdist.replica_move_completed(p_key);
 IF reply IS NOT NULL THEN step:='complete';detail:=reply;RETURN NEXT;RETURN; END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 SELECT hostname,port INTO STRICT coord FROM partdist.node_map
  WHERE node_id=current_setting('pg_raft.coordinator_node_id')::integer;
 IF op.operation_kind<>'move_replica' OR op.confirmed_stage NOT IN ('route_committed','source_cleaned','complete') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica cleanup requires the original completed membership and routing stages';
 END IF;
 FOREACH g IN ARRAY op.shard_ids LOOP
  phase:='retained_replica_verification';
  SELECT change_id INTO STRICT removal FROM partdist.scale_operation_change
   WHERE operation_key=p_key AND group_id=g AND change_action='member_remove';
  phase:='cleanup_fence_intent';
  fence:=partdist.addr_exec(coord.hostname,coord.port,format(
   'SELECT partdist.replica_cleanup_fence_prepare(%L,%s,%L::uuid)::text',p_key,g,removal))::jsonb;
  -- Recheck the current target before fencing the source, unless a previous
  -- attempt has already atomically committed its local deletion receipt.
  phase:='source_cleanup_receipt_lookup';
  raw:=partdist.node_exec(op.source_node,format('SELECT coalesce((SELECT to_jsonb(r)::text FROM partdist.replica_cleanup_receipt r WHERE group_id=%s AND removal_request=%L::uuid),''null'')',g,removal));
  IF raw IS NULL OR raw='null' THEN
   phase:='cleanup_fence_begin';
   data_leader:=partdist.group_leader_now(g,ARRAY[op.target_node]);
   reply:=partdist.node_exec(data_leader,format(
    'SELECT partdist.pg_raft_group_cleanup_fence_propose(%s,%L,false)::text',g,fence->>'payload'))::jsonb;
   IF reply->>'state' IS DISTINCT FROM 'fenced' THEN
    step:='cleanup_fence_pending';detail:=jsonb_build_object('operation_key',p_key,'group_id',g,
     'fence',reply,'retry_same_request',true,'source_storage_retained',true);RETURN NEXT;RETURN;
   END IF;
   -- A lost reply may have already retired this exact source incarnation.
   -- The pre-retirement proof is needed only while retirement is outstanding.
   -- The local C cleanup endpoint STILL obtains fresh coordinator quorum,
   -- target-recovery and route evidence before every physical DROP attempt.
   -- A retired RLI alone never authorizes deleting storage.
   phase:='source_incarnation_lookup';
   retired:=partdist.node_exec(op.source_node,format(
    'SELECT partdist.pg_raft_local_incarnation_status(%s)::text',g))::jsonb;
   IF retired->>'state' IS DISTINCT FROM 'retired'
      OR retired->>'status' IS DISTINCT FROM 'present'
      OR retired->>'group_id' IS DISTINCT FROM g::text
      OR retired->>'node_id' IS DISTINCT FROM op.source_node::text
      OR retired->>'authorization_group_id' IS DISTINCT FROM g::text
      OR retired->>'request_id' IS DISTINCT FROM removal::text THEN
    phase:='source_retirement_verification';
    PERFORM partdist.replica_move_cleanup_evidence(p_key,g,removal);
   END IF;
  END IF;
  PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
   'source_cleaned','unknown',jsonb_build_object('group_id',g,'removal_request',removal));
  phase:='source_retirement';
  reply:=partdist.node_exec(op.source_node,format('SELECT partdist.pg_raft_group_retire_removed(%s,%L::uuid)::text',g,removal))::jsonb;
  IF reply->>'state'='draining' THEN
   step:='source_draining';detail:=jsonb_build_object('operation_key',p_key,'group_id',g,'progress',reply,'retry_same_request',true);RETURN NEXT;RETURN;
  END IF;
  IF reply->>'state' IS DISTINCT FROM 'retired' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source retirement result is unknown; preserve storage and retry the original operation';
  END IF;
  phase:='source_storage_cleanup';
  reply:=partdist.node_exec(op.source_node,format('SELECT partdist.cleanup_retired_replica(%L,%s,%L::uuid)::text',p_key,g,removal))::jsonb;
  IF reply->>'state'='replay_draining' THEN
   step:='source_draining';detail:=jsonb_build_object('operation_key',p_key,'group_id',g,'progress',reply,'retry_same_request',true);RETURN NEXT;RETURN;
  END IF;
  IF reply->>'state' IS DISTINCT FROM 'source_cleaned' OR reply->>'group_id' IS DISTINCT FROM g::text THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='source cleanup result is unknown; inspect the original receipt and retry without reinitializing';
  END IF;
  phase:='completion_receipt';
  reply:=partdist.addr_exec(coord.hostname,coord.port,
   format('SELECT partdist.replica_move_record_cleanup(%L,%s)::text',p_key,g))::jsonb;
  IF reply->>'operation_key' IS DISTINCT FROM p_key OR reply->>'group_id' IS DISTINCT FROM g::text THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='coordinator cleanup completion receipt is unknown; retain the source endpoint and retry';
  END IF;
  phase:='cleanup_fence_release';
  data_leader:=partdist.group_leader_now(g,ARRAY[op.target_node]);
  reply:=partdist.node_exec(data_leader,format(
   'SELECT partdist.pg_raft_group_cleanup_fence_propose(%s,%L,true)::text',g,fence->>'payload'))::jsonb;
  IF reply->>'state' IS DISTINCT FROM 'released' THEN
   step:='cleanup_release_pending';detail:=jsonb_build_object('operation_key',p_key,'group_id',g,
    'fence',reply,'source_cleaned',true,'retry_same_request',true);RETURN NEXT;RETURN;
  END IF;
 END LOOP;
 phase:='completion_journal';
 PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
  'source_cleaned','confirmed',jsonb_build_object('shards',op.shard_ids,'consensus_history_retained',true));
 PERFORM partdist.scale_operation_note_remote(p_key,'move_replica',op.source_node,op.target_node,op.shard_ids,
  'complete','confirmed',jsonb_build_object('shards',op.shard_ids,'consensus_history_retained',true));
 step:='complete';detail:=jsonb_build_object('operation_key',p_key,'source_node',op.source_node,
  'target_node',op.target_node,'shards',op.shard_ids,'source_relations_removed',true,
  'consensus_history_retained',true,'archival_parwal_retained',true);RETURN NEXT;
 EXCEPTION WHEN query_canceled OR OTHERS THEN
  GET STACKED DIAGNOSTICS cause=RETURNED_SQLSTATE,why=MESSAGE_TEXT,remote_detail=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
  -- Older Citus run-command wrappers report a remote error as P0001. Do
  -- not invent its lost remote SQLSTATE or infer rollback from that error.
  -- At this stage it means the original cleanup prerequisite/result remains
  -- unconfirmed; preserve the full message and exact phase for recovery.
  RAISE EXCEPTION USING ERRCODE=CASE WHEN cause='P0001' THEN '55000' ELSE cause END,
   MESSAGE=format('replica cleanup stopped at %s: %s',phase,why),
   DETAIL=jsonb_build_object('operation_key',p_key,'group_id',g,'removal_request',removal,
    'phase',phase,'wrapper_SQLSTATE',cause,'remote_detail',left(remote_detail,2000),
    'remote_outcome_may_be_committed',phase<>'preflight')::text,
   HINT=coalesce(nullif(hint,''),'Retain both replicas and all original request IDs. Restore the reported prerequisite and retry the same cleanup key; a timeout or lost reply does not prove rollback.');
 END;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.cleanup_replica_move(text) FROM PUBLIC;

-- A diagnostic inventory, never a voting or deletion permit. The C control
-- endpoint separately verifies committed membership and the exact identity.
CREATE OR REPLACE FUNCTION partdist.node_retirement_storage_status()
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false AS $fn$
DECLARE receipt record; current_identity jsonb; path text; objects jsonb;
 blockers jsonb:='[]';
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node retirement storage inspection requires superuser';
 END IF;
 IF current_setting('fsync')<>'on' OR current_setting('full_page_writes')<>'on'
    OR current_setting('shardpg.first_shard_coordinator')<>'on' THEN
  blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','configuration',
   'fsync',current_setting('fsync'),'full_page_writes',current_setting('full_page_writes'),
   'first_shard_coordinator',current_setting('shardpg.first_shard_coordinator')));
 END IF;
 SELECT coalesce(jsonb_agg(gid),'[]') INTO objects FROM pg_prepared_xacts;
 IF objects<>'[]' OR partdist.dtx_pending_count()<>0 THEN
  blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','transactions','prepared',objects,'vacu_pending',partdist.dtx_pending_count()));
 END IF;
 SELECT coalesce(jsonb_agg(to_jsonb(t)),'[]') INTO objects FROM partdist.dtx_coord_tx t;
 IF objects<>'[]' THEN
  blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','coordinator_transactions','objects',objects));
 END IF;
 SELECT coalesce(jsonb_agg(jsonb_build_object('group_id',global_shard_id,'local_oid',local_oid)),'[]') INTO objects FROM partdist.shard_identity;
 IF objects<>'[]' THEN blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','shard_identities','objects',objects)); END IF;
 SELECT coalesce(jsonb_agg(to_jsonb(m)),'[]') INTO objects FROM partdist.follower_partition_map m;
 IF objects<>'[]' THEN blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','follower_mappings','objects',objects)); END IF;
 SELECT coalesce(jsonb_agg(group_id),'[]') INTO objects FROM (
  SELECT group_id FROM partdist.raft_group WHERE group_id>0
  UNION SELECT group_id FROM partdist.pg_raft_group_status() WHERE group_id>0
 ) actual_groups;
 IF objects<>'[]' THEN blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','live_data_groups','objects',objects)); END IF;
 SELECT coalesce(jsonb_agg(to_jsonb(r)),'[]') INTO objects FROM partdist.replay_status() r;
 IF objects<>'[]' THEN blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','replay_slots','objects',objects)); END IF;
 SELECT coalesce(jsonb_agg(jsonb_build_object('group_id',s.shardid,'relation',physical.oid::regclass::text)),'[]') INTO objects
  FROM pg_dist_shard s JOIN pg_class logical ON logical.oid=s.logicalrelid
  CROSS JOIN LATERAL (SELECT parse_ident(shard_name(s.logicalrelid,s.shardid),true) parts) name
  JOIN pg_class physical ON physical.relnamespace=logical.relnamespace
   AND physical.relname=name.parts[array_length(name.parts,1)];
 IF objects<>'[]' THEN blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','physical_shard_tables','objects',objects)); END IF;
 FOR receipt IN SELECT * FROM partdist.replica_cleanup_receipt LOOP
  current_identity:=partdist.pg_raft_local_incarnation_status(receipt.group_id);
  IF current_identity IS DISTINCT FROM receipt.local_incarnation
     OR current_identity->>'state' IS DISTINCT FROM 'retired'
     OR EXISTS(SELECT 1 FROM pg_class WHERE oid=receipt.local_oid)
     OR partdist.pg_raft_group_lifetime_status(receipt.group_id)->>'present' IS DISTINCT FROM 'false'
     OR (pg_stat_file('pg_parwal/'||receipt.local_oid::text||'/retired_storage',true)).size IS NULL THEN
   blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','cleanup_receipt_conflict',
    'group_id',receipt.group_id,'operation_key',receipt.operation_key,'local_oid',receipt.local_oid,'actual_incarnation',current_identity));
  END IF;
 END LOOP;
 -- Retired history is required for replay rejection and may remain on disk.
 -- Only the original immutable cleanup receipt explains that history.
 FOR path IN SELECT f FROM pg_ls_dir('pg_parwal',true,false) f WHERE f ~ '^[0-9]+$' LOOP
  IF NOT EXISTS(SELECT 1 FROM partdist.replica_cleanup_receipt WHERE local_oid::text=path) THEN
   blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','unexplained_parwal','path','pg_parwal/'||path));
  END IF;
 END LOOP;
 FOR path IN SELECT f FROM pg_ls_dir('.') f WHERE f ~ '^pg_raft_(hardstate|durable_log)[.][1-9][0-9]*$' LOOP
  IF NOT EXISTS(SELECT 1 FROM partdist.replica_cleanup_receipt
      WHERE group_id::text=regexp_replace(path,'^pg_raft_(hardstate|durable_log)[.]','')) THEN
   blockers:=blockers||jsonb_build_array(jsonb_build_object('kind','unexplained_raft_history','path',path));
  END IF;
 END LOOP;
 RETURN jsonb_build_object('idle',blockers='[]'::jsonb,'node_id',current_setting('pg_raft.node_id')::integer,
  'blockers',blockers,'history_retained',true,
  'repair','Resume original migration/cleanup requests, resolve pending transactions, and retain retired history. Do not delete files or manufacture receipts.');
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_retirement_storage_status() FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.node_retirement_storage_idle()
RETURNS boolean LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
 SELECT (partdist.node_retirement_storage_status()->>'idle')::boolean;
$fn$;
REVOKE ALL ON FUNCTION partdist.node_retirement_storage_idle() FROM PUBLIC;


CREATE OR REPLACE FUNCTION partdist.shard_physical_fingerprint(oid)
RETURNS jsonb AS '$libdir/pg_partdist','partdist_shard_physical_fingerprint'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.shard_physical_fingerprint(oid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.finish_handover_reconciliation(oid,text,jsonb)
RETURNS text AS '$libdir/pg_partdist','partdist_finish_handover_reconciliation'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.finish_handover_reconciliation(oid,text,jsonb) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.handover_recovery_observation(p_group bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false AS $fn$
DECLARE recovery jsonb; local_oid oid; fingerprint jsonb; checkpoint bigint;
BEGIN
 recovery:=partdist.pg_raft_group_local_recovery_status(p_group);
 SELECT i.local_oid INTO STRICT local_oid FROM partdist.shard_identity i WHERE global_shard_id=p_group;
 IF EXISTS(SELECT 1 FROM pg_prepared_xacts) OR partdist.dtx_pending_count()<>0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='handover reconciliation requires resolved transactions';
 END IF;
 fingerprint:=partdist.shard_physical_fingerprint(local_oid);
 checkpoint:=(partdist.shard_baseline_status(local_oid)->>'checkpoint_durable')::bigint;
 RETURN jsonb_build_object('recovery',recovery,'fingerprint',fingerprint,'checkpoint',checkpoint,
   'warning',partdist.shard_divergence(local_oid),'schema',partdist.replica_schema_signature(local_oid));
END $fn$;
REVOKE ALL ON FUNCTION partdist.handover_recovery_observation(bigint) FROM PUBLIC;

-- Durable removal intent. This journal records progress; voting authority
-- still comes exclusively from the committed control RDL and local RLI seal.
CREATE TABLE IF NOT EXISTS partdist.node_removal_intent (
 operation_key text PRIMARY KEY REFERENCES partdist.scale_operation(operation_key),
 identity jsonb NOT NULL,
 hostname text NOT NULL,
 port integer NOT NULL CHECK (port BETWEEN 1 AND 65535),
 created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON partdist.node_removal_intent FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.node_removal_reserve(p_key text,p_identity jsonb,p_host text,p_port integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE old partdist.node_removal_intent%ROWTYPE; registered jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node removal intent requires the coordinator superuser';
 END IF;
 IF p_identity IS NULL OR jsonb_typeof(p_identity)<>'object'
    OR (SELECT count(*) FROM jsonb_object_keys(p_identity))<>4
    OR NOT(p_identity ?& ARRAY['cluster_uuid','node_id','system_identifier','incarnation'])
    OR p_identity->>'cluster_uuid' IS DISTINCT FROM partdist.pg_raft_cluster_uuid()
    OR p_identity->>'node_id'=current_setting('pg_raft.coordinator_node_id')
    OR p_host IS NULL OR p_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
    OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535
    OR NOT EXISTS(SELECT 1 FROM partdist.scale_operation o WHERE o.operation_key=p_key
      AND o.operation_kind='remove_node' AND o.target_node=(p_identity->>'node_id')::integer)
    OR p_key IS DISTINCT FROM format('remove:%s:%s:%s',p_identity->>'cluster_uuid',p_identity->>'node_id',p_identity->>'incarnation') THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='node removal intent does not match the original identity and scale operation';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity((p_identity->>'node_id')::integer);
 IF registered IS NULL OR registered->>'state' NOT IN ('active','retired')
    OR registered->>'hostname' IS DISTINCT FROM p_host OR registered->>'port' IS DISTINCT FROM p_port::text
    OR NOT(registered @> p_identity) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node removal endpoint or incarnation differs from committed history';
 END IF;
 IF current_setting('fsync')<>'on' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node removal journal requires fsync'; END IF;
 PERFORM set_config('synchronous_commit','on',true);
 SELECT * INTO old FROM partdist.node_removal_intent WHERE operation_key=p_key;
 IF NOT FOUND AND registered->>'state'<>'active' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='retired identity has no original removal intent; preserve history and investigate';
 END IF;
 INSERT INTO partdist.node_removal_intent(operation_key,identity,hostname,port)
 VALUES(p_key,p_identity,p_host,p_port) ON CONFLICT DO NOTHING;
 SELECT * INTO STRICT old FROM partdist.node_removal_intent WHERE operation_key=p_key;
 IF old.identity IS DISTINCT FROM p_identity OR old.hostname<>p_host OR old.port<>p_port THEN
  RAISE EXCEPTION USING ERRCODE='23505',MESSAGE='node removal retry changed its identity or endpoint';
 END IF;
 RETURN to_jsonb(old);
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_reserve(text,jsonb,text,integer) FROM PUBLIC;

-- Inspect real recovered configurations, including pending JOINT/learners.
-- Catalog members alone cannot prove that a target has left every data group.
CREATE OR REPLACE FUNCTION partdist.node_removal_cluster_observation(p_target integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE g bigint; m jsonb; local_identity jsonb; lifetime jsonb; endpoint_identity jsonb; groups jsonb:='[]'; blockers jsonb:='[]';
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node removal observation requires superuser';
 END IF;
 FOR g IN SELECT id FROM (
    SELECT group_id::bigint id FROM partdist.raft_group WHERE group_id>0
    UNION SELECT global_shard_id::bigint FROM partdist.shard_identity
    UNION SELECT group_id::bigint FROM partdist.pg_raft_group_status() WHERE group_id>0
   ) all_groups ORDER BY id LOOP
  -- Independently admitted groups may have no legacy raft_group SQL row.
  -- Conversely an archived, locally retired group may retain its shard
  -- identity until cleanup. Its durable RLI seal, not a missing catalog row,
  -- explains why it can no longer vote. Corrupt/missing history still errors.
  local_identity:=partdist.pg_raft_local_incarnation_status(g);
  IF local_identity->>'state'='retired' THEN
   lifetime:=partdist.pg_raft_group_lifetime_status(g);
   IF lifetime->>'present' IS DISTINCT FROM 'false' THEN
    blockers:=blockers||jsonb_build_array(jsonb_build_object('group_id',g,'reason','retired_group_still_live','lifetime',lifetime));
   END IF;
   groups:=groups||jsonb_build_array(jsonb_build_object('group_id',g,'locally_retired',true));
   CONTINUE;
  END IF;
  m:=partdist.pg_raft_membership_status(g);
  IF m IS NULL OR m->>'source' IS DISTINCT FROM 'durable_config_journal'
     OR m->>'phase' IS DISTINCT FROM 'stable'
     OR m->'committed_voters' @> to_jsonb(ARRAY[p_target])
     OR m->'learners' @> to_jsonb(ARRAY[p_target])
     OR m->'effective_old_voters' @> to_jsonb(ARRAY[p_target])
     OR m->'effective_new_voters' @> to_jsonb(ARRAY[p_target])
     OR m->'effective_learners' @> to_jsonb(ARRAY[p_target]) THEN
   blockers:=blockers||jsonb_build_array(jsonb_build_object('group_id',g,'membership',m));
  END IF;
  groups:=groups||jsonb_build_array(jsonb_build_object('group_id',g,'config_index',m->'config_index'));
 END LOOP;
 -- A locally sealed removal target must never regain peer credentials just
 -- to pass administrative preflight. Its immutable drain seal is the proper
 -- identity source for resuming this exact removal, not active membership.
 IF p_target=current_setting('pg_raft.node_id')::integer THEN
  endpoint_identity:=partdist.pg_raft_node_retirement_status();
 END IF;
 IF endpoint_identity IS NULL OR endpoint_identity->>'state'<>'retired' THEN
  endpoint_identity:=partdist.pg_raft_node_identity_status();
 END IF;
 RETURN jsonb_build_object('identity',endpoint_identity,
  'data_groups',groups,'membership_blockers',blockers,
  'routes',(SELECT count(*) FROM partdist.partition_map WHERE primary_node=p_target OR p_target=ANY(secondary_nodes)),
  'placements',(SELECT count(*) FROM pg_dist_placement p JOIN pg_dist_node n ON n.groupid=p.groupid
     JOIN partdist.node_map a ON a.hostname=n.nodename AND a.port=n.nodeport WHERE a.node_id=p_target),
  'prepared',(SELECT count(*) FROM pg_prepared_xacts),'pending',partdist.dtx_pending_count(),
  'coordinator_pending',(SELECT count(*) FROM partdist.dtx_coord_tx));
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_cluster_observation(integer) FROM PUBLIC;

-- Fixed requests on the actual control leader. Repeating a request observes
-- its original UUID after either an answer or an unknown transport outcome.
CREATE OR REPLACE FUNCTION partdist.node_removal_member_request(p_key text,p_final boolean)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; intent partdist.node_removal_intent%ROWTYPE;
 leader integer; change uuid; command text; answer jsonb; raw text;
 cause text; why text; remote_detail text; hint text;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node removal requires the coordinator superuser';
 END IF;
 SELECT * INTO STRICT op FROM partdist.scale_operation WHERE operation_key=p_key;
 SELECT * INTO STRICT intent FROM partdist.node_removal_intent WHERE operation_key=p_key;
 IF op.operation_kind<>'remove_node' OR op.confirmed_stage NOT IN ('drained','membership_committed','citus_removed','complete')
    OR intent.identity->>'node_id' IS DISTINCT FROM op.target_node::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='control removal lacks the original drained node intent';
 END IF;
 change:=partdist.scale_operation_change_id_remote(p_key,0,'member_remove');
 leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
 IF coalesce(leader,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node removal paused: control leader unavailable',HINT='Restore quorum and repeat the same endpoint; retain the original request UUID.';
 END IF;
 command:=CASE WHEN p_final THEN format('SELECT partdist.pg_raft_control_finalize(%L::uuid)::text',change)
  ELSE format('SELECT partdist.pg_raft_control_remove_voter(%s,%L::uuid)::text',op.target_node,change) END;
 PERFORM partdist.scale_operation_note_remote(p_key,'remove_node',NULL,op.target_node,'{}',
  'membership_committed','unknown',jsonb_build_object('request_id',change,'final',p_final));
 BEGIN
  raw:=partdist.node_exec(leader,command);
 EXCEPTION WHEN OTHERS THEN
  GET STACKED DIAGNOSTICS cause=RETURNED_SQLSTATE,why=MESSAGE_TEXT,remote_detail=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
 END;
 -- A removed leader may already have stepped down. Observe through the new
 -- leader when known; otherwise retain the unknown result for a later retry.
 leader:=coalesce(nullif((partdist.pg_raft_membership_status(0)->>'leader_node')::integer,0),leader);
 BEGIN
  answer:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_control_membership_request_status(%L::uuid)::text',change))::jsonb;
 EXCEPTION WHEN OTHERS THEN answer:=NULL;
 END;
 IF answer->>'target_node' IS DISTINCT FROM op.target_node::text OR answer->>'origin_event' IS DISTINCT FROM '3'
    OR answer->>'state' IS NULL
    OR (p_final AND answer->>'state'<>'final_committed')
    OR (NOT p_final AND answer->>'state' NOT IN ('joint_committed','final_committed')) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='control removal is pending or its result is unknown',
   DETAIL=jsonb_build_object('operation_key',p_key,'request_id',change,'leader',leader,'observed',answer,
    'SQLSTATE',cause,'message',left(why,800),'detail',left(remote_detail,1000),'hint',left(hint,800))::text,
   HINT='Restore the diagnosed prerequisite and retry this same operation. A timeout does not authorize metadata removal.';
 END IF;
 RETURN answer||jsonb_build_object('request_id',change);
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_member_request(text,boolean) FROM PUBLIC;

-- A local projection may be removed only after its node incarnation is
-- revoked in committed RDL. All surviving nodes apply this independently;
-- the retired endpoint retains its sealed history for diagnosis.
CREATE OR REPLACE FUNCTION partdist.reconcile_retired_node_address(p_identity jsonb,p_host text,p_port integer)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE registered jsonb; node integer:=(p_identity->>'node_id')::integer; m jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='retired address reconciliation requires superuser';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity(node);m:=partdist.pg_raft_membership_status(0);
 IF node=current_setting('pg_raft.coordinator_node_id')::integer
    OR registered->>'state' IS DISTINCT FROM 'retired' OR NOT(registered @> p_identity)
    OR registered->>'hostname' IS DISTINCT FROM p_host OR registered->>'port' IS DISTINCT FROM p_port::text
    OR m->>'phase' IS DISTINCT FROM 'stable' OR m->'committed_voters' @> to_jsonb(ARRAY[node])
    OR m->'learners' @> to_jsonb(ARRAY[node]) OR m->'effective_old_voters' @> to_jsonb(ARRAY[node])
    OR m->'effective_new_voters' @> to_jsonb(ARRAY[node]) OR m->'effective_learners' @> to_jsonb(ARRAY[node])
    OR EXISTS(SELECT 1 FROM pg_dist_node WHERE nodename=p_host AND nodeport=p_port)
    OR EXISTS(SELECT 1 FROM partdist.partition_map WHERE primary_node=node OR node=ANY(secondary_nodes))
    OR EXISTS(SELECT 1 FROM partdist.node_map WHERE node_id=node AND (hostname<>p_host OR port<>p_port)) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='retired address still has live configuration, Citus registration, route or a different identity';
 END IF;
 PERFORM set_config('synchronous_commit','on',true);
 DELETE FROM partdist.node_map WHERE node_id=node AND hostname=p_host AND port=p_port;
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.reconcile_retired_node_address(jsonb,text,integer) FROM PUBLIC;

-- Called before the only permitted Citus native-commit removal. A receipt
-- from an arbitrary endpoint or a coordinator journal row is not authority.
CREATE OR REPLACE FUNCTION partdist.node_removal_metadata_guard(p_identity jsonb,p_host text,p_port integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE intent partdist.node_removal_intent%ROWTYPE; node integer:=(p_identity->>'node_id')::integer;
 registered jsonb; members jsonb; request jsonb; receipt jsonb; change uuid; leader integer;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node metadata removal requires the coordinator superuser';
 END IF;
 SELECT * INTO STRICT intent FROM partdist.node_removal_intent
  WHERE operation_key=format('remove:%s:%s:%s',p_identity->>'cluster_uuid',node,p_identity->>'incarnation');
 IF intent.identity IS DISTINCT FROM p_identity OR intent.hostname<>p_host OR intent.port<>p_port
    OR node=current_setting('pg_raft.coordinator_node_id')::integer THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata removal differs from its original node intent';
 END IF;
 SELECT change_id INTO STRICT change FROM partdist.scale_operation_change
  WHERE operation_key=intent.operation_key AND group_id=0 AND change_action='member_remove';
 registered:=partdist.pg_raft_registered_node_identity(node);members:=partdist.pg_raft_membership_status(0);
 IF registered->>'state' IS DISTINCT FROM 'retired' OR NOT(registered @> p_identity)
    OR registered->>'hostname' IS DISTINCT FROM p_host OR registered->>'port' IS DISTINCT FROM p_port::text
    OR members->>'phase' IS DISTINCT FROM 'stable' OR members->'committed_voters' @> to_jsonb(ARRAY[node])
    OR members->'learners' @> to_jsonb(ARRAY[node]) OR members->'effective_old_voters' @> to_jsonb(ARRAY[node])
    OR members->'effective_new_voters' @> to_jsonb(ARRAY[node]) OR members->'effective_learners' @> to_jsonb(ARRAY[node]) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata removal lacks committed identity retirement and stable control exclusion';
 END IF;
 leader:=(members->>'leader_node')::integer;
 request:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_control_membership_request_status(%L::uuid)::text',change))::jsonb;
 receipt:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_node_retirement_status()::text')::jsonb;
 IF request->>'state' IS DISTINCT FROM 'final_committed' OR request->>'origin_event' IS DISTINCT FROM '3'
    OR request->>'target_node' IS DISTINCT FROM node::text
    OR receipt->>'state' IS DISTINCT FROM 'retired' OR NOT(receipt @> p_identity)
    OR receipt->>'removal_request' IS DISTINCT FROM change::text
    OR receipt->>'final_index' IS DISTINCT FROM request->>'final_index'
    OR receipt->>'history_retained' IS DISTINCT FROM 'true'
    OR EXISTS(SELECT 1 FROM partdist.partition_map WHERE primary_node=node OR node=ANY(secondary_nodes))
    OR EXISTS(SELECT 1 FROM pg_dist_placement p JOIN pg_dist_node n ON n.groupid=p.groupid WHERE n.nodename=p_host AND n.nodeport=p_port)
    OR EXISTS(SELECT 1 FROM pg_prepared_xacts) OR partdist.dtx_pending_count()<>0
    OR EXISTS(SELECT 1 FROM partdist.dtx_coord_tx) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='metadata removal cannot confirm the original FINAL, durable node seal, empty routes and resolved transactions';
 END IF;
 RETURN receipt;
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_metadata_guard(jsonb,text,integer) FROM PUBLIC;

-- A completed retry must remain observable after the retired service is
-- stopped. Revalidate the immutable intent against local committed RNI and
-- the original control FINAL; no connection to the removed endpoint grants
-- authority here, and no new side effect is performed.
CREATE OR REPLACE FUNCTION partdist.node_removal_completed(p_key text)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.scale_operation%ROWTYPE; intent partdist.node_removal_intent%ROWTYPE;
 registered jsonb; members jsonb; request jsonb; change uuid;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node removal completion observation requires the coordinator superuser';
 END IF;
 SELECT * INTO op FROM partdist.scale_operation WHERE operation_key=p_key;
 IF NOT FOUND OR op.operation_kind<>'remove_node' OR op.confirmed_stage<>'complete' THEN RETURN NULL; END IF;
 SELECT * INTO STRICT intent FROM partdist.node_removal_intent WHERE operation_key=p_key;
 SELECT change_id INTO STRICT change FROM partdist.scale_operation_change
  WHERE operation_key=p_key AND group_id=0 AND change_action='member_remove';
 registered:=partdist.pg_raft_registered_node_identity(op.target_node);
 members:=partdist.pg_raft_membership_status(0);
 request:=partdist.pg_raft_control_membership_request_status(change);
 IF registered->>'state' IS DISTINCT FROM 'retired' OR NOT(registered @> intent.identity)
    OR intent.identity->>'node_id' IS DISTINCT FROM op.target_node::text
    OR registered->>'hostname' IS DISTINCT FROM intent.hostname OR registered->>'port' IS DISTINCT FROM intent.port::text
    OR members->>'phase' IS DISTINCT FROM 'stable'
    OR members->'committed_voters' @> to_jsonb(ARRAY[op.target_node])
    OR members->'learners' @> to_jsonb(ARRAY[op.target_node])
    OR members->'effective_old_voters' @> to_jsonb(ARRAY[op.target_node])
    OR members->'effective_new_voters' @> to_jsonb(ARRAY[op.target_node])
    OR members->'effective_learners' @> to_jsonb(ARRAY[op.target_node])
    OR request->>'state' IS DISTINCT FROM 'final_committed'
    OR request->>'target_node' IS DISTINCT FROM op.target_node::text
    OR request->>'origin_event' IS DISTINCT FROM '3'
    OR EXISTS(SELECT 1 FROM partdist.node_map WHERE node_id=op.target_node OR (hostname=intent.hostname AND port=intent.port))
    OR EXISTS(SELECT 1 FROM pg_dist_node WHERE nodename=intent.hostname AND nodeport=intent.port)
    OR EXISTS(SELECT 1 FROM partdist.partition_map WHERE primary_node=op.target_node OR op.target_node=ANY(secondary_nodes)) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='completed node removal conflicts with current committed identity, configuration or metadata',
   DETAIL=jsonb_build_object('operation_key',p_key,'request_id',change,'registered_identity',registered,'original_request',request)::text,
   HINT='Preserve the original completed record. Investigate the mismatched projection or reused identity; do not initialize or remove this endpoint again.';
 END IF;
 RETURN jsonb_build_object('state','complete','operation_key',p_key,'node_id',op.target_node,'request_id',change,
  'history_retained',true,'retired_endpoint_sealed',true,'completed_retry',true,'target_probe_required',false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_completed(text) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.node_removal_completed_endpoint(p_host text,p_port integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE key text; answer jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node removal completion observation requires the coordinator';
 END IF;
 IF p_host IS NULL OR p_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
    OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='invalid node removal completion endpoint';
 END IF;
 SELECT operation_key INTO key FROM partdist.node_removal_intent
  WHERE hostname=p_host AND port=p_port ORDER BY created_at DESC LIMIT 1;
 IF key IS NULL THEN RETURN NULL; END IF;
 answer:=partdist.node_removal_completed(key);
 IF answer IS NULL THEN RETURN NULL; END IF;
 RETURN answer||jsonb_build_object('hostname',p_host,'port',p_port);
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_completed_endpoint(text,integer) FROM PUBLIC;

-- Observations explain every blocker; they never replace the fresh checks
-- inside remove_node. Retired history with a matching cleanup receipt must
-- remain on disk, so a nonzero file count alone is not a drain failure.
CREATE OR REPLACE FUNCTION shardpg.remove_node_check(p_host text,p_port integer)
RETURNS TABLE(check_name text,ok boolean,detail text)
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE node integer; key text; n bigint; peer record; storage jsonb; observation jsonb;
 why text; registered jsonb; peer_identity jsonb; expected jsonb; unfinished jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RETURN QUERY SELECT 'coordinator',false,'connect as superuser to the configured Citus coordinator';RETURN;
 END IF;
 IF p_host IS NULL OR p_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
    OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
  RETURN QUERY SELECT 'target',false,'invalid DNS/IPv4 endpoint or port';RETURN;
 END IF;
 SELECT count(*),min(node_id) INTO n,node FROM partdist.node_map WHERE hostname=p_host AND port=p_port;
 RETURN QUERY SELECT 'unique_endpoint',n=1,format('%s matching node_map entries; an absent endpoint requires its original completed removal record',n);
 IF n<>1 THEN RETURN QUERY SELECT 'target',false,'target registration unavailable; inspect original removal status, do not initialize or delete metadata';RETURN; END IF;
 RETURN QUERY SELECT 'target',node<>current_setting('pg_raft.coordinator_node_id')::integer,
  format('node %s at %s:%s; only workers may be removed',node,p_host,p_port);
 registered:=partdist.pg_raft_registered_node_identity(node);
 key:=format('remove:%s:%s:%s',registered->>'cluster_uuid',node,registered->>'incarnation');
 SELECT count(*) INTO n FROM pg_dist_node WHERE nodename=p_host AND nodeport=p_port;
 RETURN QUERY SELECT 'citus_registration',n=1 OR (n=0 AND EXISTS(SELECT 1 FROM partdist.node_removal_intent WHERE operation_key=key)),
  format('%s matching Citus registrations; absence requires an original removal intent',n);
 SELECT count(*) INTO n FROM partdist.partition_map WHERE primary_node=node OR node=ANY(secondary_nodes);
 RETURN QUERY SELECT 'registered_shards',n=0,format('%s routes still name this node; finish their original replica moves',n);
 SELECT count(*) INTO n FROM pg_dist_placement p JOIN pg_dist_node d ON d.groupid=p.groupid
  WHERE d.nodename=p_host AND d.nodeport=p_port;
 RETURN QUERY SELECT 'citus_placements',n=0,format('%s Citus placements still name this node',n);
 SELECT coalesce(max(total),0),coalesce(jsonb_agg(to_jsonb(r)-'total' ORDER BY operation_key),'[]'::jsonb)
 INTO n,unfinished
 FROM (SELECT operation_key,operation_kind,confirmed_stage,attempted_stage,outcome,count(*) OVER () AS total
       FROM partdist.scale_operation
       WHERE (source_node=node OR target_node=node) AND operation_key<>key AND confirmed_stage<>'complete'
       ORDER BY operation_key LIMIT 12) r;
 RETURN QUERY SELECT 'unfinished_scale_operations',n=0,
  CASE WHEN n=0 THEN 'No unfinished requests for this node.'
       ELSE format('%s unfinished requests. Inspect operation-status by original key, then resume the recorded add, move or removal before draining. First 12: %s',n,unfinished)
  END;
 SELECT count(*) INTO n FROM partdist.control_proposal_intent
  WHERE operation_type='OP_NODE_STATUS' AND NOT applied AND payload->>'node_id'=node::text
    AND payload ? 'display_name';
 RETURN QUERY SELECT 'unfinished_name_request',n=0,
  format('%s unfinished node-name requests; finish set_node_name with the original endpoint and name before removal',n);
 BEGIN
  storage:=partdist.addr_exec(p_host,p_port,'SELECT partdist.node_retirement_storage_status()::text')::jsonb;
  IF storage->>'node_id' IS DISTINCT FROM node::text OR jsonb_typeof(storage->'blockers') IS DISTINCT FROM 'array' THEN
   RAISE EXCEPTION 'target storage inventory returned a different node or malformed blockers';
  END IF;
 EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS why=MESSAGE_TEXT;storage:=NULL; END;
 RETURN QUERY SELECT 'target_local_replicas',coalesce(storage->>'idle'='true',false),
  coalesce(storage::text,'Cannot inspect target: '||coalesce(why,'no response')||'. Restore connectivity/identity before retrying.');
 RETURN QUERY SELECT 'target_physical_shard_tables',storage IS NOT NULL AND NOT EXISTS(
  SELECT 1 FROM jsonb_array_elements(storage->'blockers') b WHERE b->>'kind'='physical_shard_tables'),
  'Actual local shard relation inventory is included in target_local_replicas; unknown inventory blocks removal';
 RETURN QUERY SELECT 'target_parwal_directories',storage IS NOT NULL AND NOT EXISTS(
  SELECT 1 FROM jsonb_array_elements(storage->'blockers') b WHERE b->>'kind' IN ('unexplained_parwal','cleanup_receipt_conflict')),
  'ParWAL history is retained only with matching retired incarnation, absent storage and committed cleanup receipt; never delete directories to pass';
 RETURN QUERY SELECT 'target_data_hardstate',storage IS NOT NULL AND NOT EXISTS(
  SELECT 1 FROM jsonb_array_elements(storage->'blockers') b WHERE b->>'kind' IN ('unexplained_raft_history','cleanup_receipt_conflict','live_data_groups')),
  'Retained data RDL/hardstate requires the original cleanup receipt; live groups or unexplained history block removal';
 FOR peer IN SELECT node_id,hostname,port FROM partdist.node_map ORDER BY node_id LOOP
  observation:=NULL;why:=NULL;
  BEGIN
   observation:=partdist.addr_exec(peer.hostname,peer.port,
    format('SELECT partdist.node_removal_cluster_observation(%s)::text',node))::jsonb;
   peer_identity:=partdist.pg_raft_registered_node_identity(peer.node_id);
   expected:=jsonb_build_object('cluster_uuid',peer_identity->>'cluster_uuid','node_id',peer.node_id,
    'system_identifier',peer_identity->>'system_identifier','incarnation',peer_identity->>'incarnation');
   IF observation->'identity'->>'node_id' IS DISTINCT FROM peer.node_id::text
      OR peer_identity->>'hostname' IS DISTINCT FROM peer.hostname
      OR peer_identity->>'port' IS DISTINCT FROM peer.port::text
      OR NOT coalesce(observation->'identity' @> expected,false) THEN
    RAISE EXCEPTION 'peer identity differs from its registered endpoint';
   END IF;
   IF observation->'identity'->>'state'='retired' THEN
    IF peer.node_id<>node OR NOT EXISTS(
       SELECT FROM partdist.node_removal_intent i JOIN partdist.scale_operation_change c USING(operation_key)
       WHERE i.operation_key=key AND i.identity=expected AND i.hostname=p_host AND i.port=p_port
         AND c.group_id=0 AND c.change_action='member_remove'
         AND c.change_id::text=observation->'identity'->>'removal_request') THEN
     RAISE EXCEPTION 'sealed endpoint does not match the original removal identity and UUID';
    END IF;
   ELSIF observation->'identity'->>'state' IS DISTINCT FROM 'active'
         OR peer_identity->>'state' IS DISTINCT FROM 'active' THEN
    RAISE EXCEPTION 'surviving endpoint is not an active committed identity';
   END IF;
  EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS why=MESSAGE_TEXT;observation:=NULL; END;
  RETURN QUERY SELECT format('node_%s_raft_groups',peer.node_id),
   coalesce(observation->'membership_blockers'='[]'::jsonb AND observation->>'routes'='0' AND observation->>'placements'='0',false),
   coalesce(observation::text,format('Cannot inspect %s:%s: %s. Restore this peer and retry.',peer.hostname,peer.port,coalesce(why,'no response')));
  RETURN QUERY SELECT format('node_%s_transactions',peer.node_id),
   coalesce(observation->>'prepared'='0' AND observation->>'pending'='0' AND observation->>'coordinator_pending'='0',false),
   format('prepared=%s pending=%s coordinator registrations=%s; resolve through their VACU decisions before removal',
    coalesce(observation->>'prepared','unknown'),coalesce(observation->>'pending','unknown'),
    coalesce(observation->>'coordinator_pending','unknown'));
 END LOOP;
 -- This guarded workflow has exercised FINAL application, durable local
 -- sealing, committed RNI retirement, all-survivor reconciliation and offline
 -- completed retries together. Retain the underlying consensus capability
 -- and every drain/identity check; a capability is never removal authority.
 observation:=partdist.pg_raft_membership_status(0);
 RETURN QUERY SELECT 'control_group_removal_supported',
  coalesce(partdist.pg_raft_group_membership_change_supported(0)
   AND observation->>'source'='durable_config_journal'
   AND observation->>'configuration_snapshot_kind'='retained_prefix_checkpoint'
   AND (observation->>'leader_node')::integer>0,false),
  'Guarded worker removal requires the current control protocol, exact FINAL application, local retirement seal, committed identity retirement and reconciliation on every survivor. Preserve all history; loss of a prerequisite pauses the original request.';
END $fn$;
REVOKE ALL ON FUNCTION shardpg.remove_node_check(text,integer) FROM PUBLIC;

-- FINAL acknowledgement and target application are different milestones.
-- Wait for the exact original removal on the target; a timeout preserves the
-- request and never grants local retirement or metadata deletion authority.
CREATE OR REPLACE FUNCTION partdist.node_removal_wait_final(
 p_identity jsonb,p_host text,p_port integer,p_request uuid,p_final bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE observed jsonb; members jsonb; request jsonb; why text;
 deadline timestamptz:=clock_timestamp()+interval '120 seconds';
 node integer:=(p_identity->>'node_id')::integer;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='removal application wait requires the coordinator administrator';
 END IF;
 LOOP
  observed:=NULL;why:=NULL;
  BEGIN
   observed:=partdist.addr_exec(p_host,p_port,format(
    'SELECT jsonb_build_object(''identity'',partdist.pg_raft_node_identity_status(),''membership'',partdist.pg_raft_membership_status(0),''request'',partdist.pg_raft_control_membership_request_status(%L::uuid))::text',p_request))::jsonb;
  EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS why=MESSAGE_TEXT;
  END;
  IF observed IS NOT NULL THEN
   IF observed->'identity'->>'state' IS DISTINCT FROM 'active'
      OR NOT(observed->'identity' @> p_identity) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='removal target identity changed while waiting for FINAL',DETAIL=observed::text;
   END IF;
   members:=observed->'membership';request:=observed->'request';
   IF request->>'state'='final_committed' AND request->>'target_node'=node::text
      AND request->>'origin_event'='3' AND request->>'final_index'=p_final::text
      AND members->>'source'='durable_config_journal' AND members->>'phase'='stable'
      AND NOT(members->'committed_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'learners' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_old_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_new_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_learners' @> to_jsonb(ARRAY[node]))
      AND (members->>'last_applied')::bigint>=p_final
      AND members->'last_applied'=members->'journal_commit_index'
      AND members->'last_applied'=members->'last_log_index' THEN RETURN observed;
   END IF;
  END IF;
  IF clock_timestamp()>=deadline THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node removal is waiting for target FINAL application',
    DETAIL=jsonb_build_object('request_id',p_request,'required_final',p_final,'observed',observed,'cause',why)::text,
    HINT='Restore target control-log replication/application and repeat the same endpoint. Preserve the original UUID, Citus registration and all history.';
  END IF;
  PERFORM pg_sleep(1);
 END LOOP;
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_wait_final(jsonb,text,integer,uuid,bigint) FROM PUBLIC;

-- A committed retirement can precede a healthy survivor's application.
-- Keep the original identity/configuration predicates, and drive only control
-- replication while waiting. Neither a transport count nor elapsed time is
-- authority to remove an address or Citus registration.
CREATE OR REPLACE FUNCTION partdist.node_removal_wait_survivor(
 p_identity jsonb,p_peer integer,p_host text,p_port integer)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE expected jsonb; local_retired jsonb; observed jsonb; actual jsonb;
 registered jsonb; members jsonb; leader integer; why text;
 node integer:=(p_identity->>'node_id')::integer;
 deadline timestamptz:=clock_timestamp()+interval '120 seconds';
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='survivor retirement wait requires the coordinator administrator';
 END IF;
 expected:=partdist.pg_raft_registered_node_identity(p_peer);
 local_retired:=partdist.pg_raft_registered_node_identity(node);
 IF expected->>'state' IS DISTINCT FROM 'active'
    OR expected->>'hostname' IS DISTINCT FROM p_host OR expected->>'port' IS DISTINCT FROM p_port::text
    OR p_peer=node OR local_retired->>'state' IS DISTINCT FROM 'retired'
    OR NOT coalesce(local_retired @> p_identity,false) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='survivor wait requires the original retired identity and an active registered peer';
 END IF;
 LOOP
  observed:=NULL;why:=NULL;
  BEGIN
   observed:=partdist.addr_exec(p_host,p_port,format(
    'SELECT jsonb_build_object(''identity'',partdist.pg_raft_node_identity_status(),''retired'',partdist.pg_raft_registered_node_identity(%s),''membership'',partdist.pg_raft_membership_status(0))::text',node))::jsonb;
   actual:=observed->'identity';registered:=observed->'retired';members:=observed->'membership';
   IF actual->>'state' IS DISTINCT FROM 'active'
      OR actual->>'node_id' IS DISTINCT FROM p_peer::text
      OR actual->>'cluster_uuid' IS DISTINCT FROM expected->>'cluster_uuid'
      OR actual->>'system_identifier' IS DISTINCT FROM expected->>'system_identifier'
      OR actual->>'incarnation' IS DISTINCT FROM expected->>'incarnation' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='survivor endpoint identity does not match committed history';
   END IF;
   IF registered->>'state'='retired' AND coalesce(registered @> p_identity,false)
      AND members->>'source'='durable_config_journal' AND members->>'phase'='stable'
      AND NOT(members->'committed_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'learners' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_old_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_new_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_learners' @> to_jsonb(ARRAY[node]))
      AND (members->>'last_applied')::bigint>=(registered->>'last_index')::bigint
      AND (members->>'journal_commit_index')::bigint>=(registered->>'last_index')::bigint THEN
    RETURN observed;
   END IF;
  EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS why=MESSAGE_TEXT;
  END;
  IF clock_timestamp()>=deadline THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node %s has not applied the original control and identity retirement',p_peer),
    DETAIL=jsonb_build_object('peer',p_peer,'endpoint',format('%s:%s',p_host,p_port),'observed',observed,'cause',why)::text,
    HINT='Restore the diagnosed identity, connection or control application prerequisite and repeat the same removal endpoint. Keep the original request and all history.';
  END IF;
  -- This fixed native endpoint proves a fresh leader majority and ships only
  -- group zero. It cannot restore/replay business data or finish VACU branches.
  leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
  IF coalesce(leader,0)>0 THEN
   BEGIN
    PERFORM partdist.node_exec(leader,format('SELECT partdist.pg_raft_control_catchup(%s)::text',p_peer));
   EXCEPTION WHEN OTHERS THEN GET STACKED DIAGNOSTICS why=MESSAGE_TEXT;
   END;
  END IF;
  PERFORM pg_sleep(0.25);
 END LOOP;
END $fn$;
REVOKE ALL ON FUNCTION partdist.node_removal_wait_survivor(jsonb,integer,text,integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION shardpg.remove_node(p_host text,p_port integer)
RETURNS text LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE node integer; key text; coord record; peer record; registered jsonb; identity jsonb;
 intent jsonb; receipt jsonb; observation jsonb; members jsonb; answer jsonb; peers jsonb;
 change uuid; leader integer; raw text; phase text:='preflight';
 cause text; why text; remote_detail text; hint text; retirement_deadline timestamptz; retirement_reply text;
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 BEGIN
 IF NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='node removal must connect to the coordinator';
 END IF;
 IF p_host IS NULL OR p_host !~ '^[A-Za-z0-9][A-Za-z0-9_.-]{0,126}$'
    OR p_port IS NULL OR p_port NOT BETWEEN 1 AND 65535 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='node removal requires a valid DNS/IPv4 host and port 1..65535';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,1);
 SELECT hostname,port INTO STRICT coord FROM partdist.node_map
  WHERE node_id=current_setting('pg_raft.coordinator_node_id')::integer AND status='active';
 SELECT node_id INTO node FROM partdist.node_map WHERE hostname=p_host AND port=p_port;
 IF NOT FOUND THEN
  -- After the address projection is removed, only an exact old intent can
  -- identify this retry. Never interpret an absent endpoint as successful.
  SELECT to_jsonb(i) INTO intent FROM partdist.node_removal_intent i
   WHERE hostname=p_host AND port=p_port ORDER BY created_at DESC LIMIT 1;
  node:=(intent->'identity'->>'node_id')::integer;
 END IF;
 IF node IS NULL OR node=current_setting('pg_raft.coordinator_node_id')::integer THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='removal target is unknown or is the coordinator',
   HINT='Use the original worker endpoint. An absent node without a durable removal intent is not an idempotent success.';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity(node);
 IF registered->>'state' IS NULL OR registered->>'state' NOT IN ('active','retired')
    OR registered->>'hostname' IS DISTINCT FROM p_host OR registered->>'port' IS DISTINCT FROM p_port::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='removal target has no matching committed identity and address';
 END IF;
 identity:=jsonb_build_object('cluster_uuid',registered->>'cluster_uuid','node_id',node,
  'system_identifier',registered->>'system_identifier','incarnation',registered->>'incarnation');
 IF intent IS NOT NULL AND intent->'identity' IS DISTINCT FROM identity THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='endpoint was reused for a different node incarnation; original removal cannot continue';
 END IF;
 key:=format('remove:%s:%s:%s',identity->>'cluster_uuid',node,identity->>'incarnation');
 answer:=partdist.node_removal_completed(key);
 IF answer IS NOT NULL THEN RETURN answer::text; END IF;
 IF EXISTS(SELECT 1 FROM partdist.control_proposal_intent
   WHERE operation_type='OP_NODE_STATUS' AND NOT applied AND payload->>'node_id'=node::text
     AND payload ? 'display_name') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node removal is waiting for the original display-name request',
   HINT='Finish set_node_name with the original endpoint and name, then retry this removal. Retain the name intent and control history.';
 END IF;
 receipt:=partdist.addr_exec(p_host,p_port,'SELECT partdist.pg_raft_node_retirement_status()::text')::jsonb;
 IF NOT(receipt @> identity) OR receipt->>'state' IS NULL OR receipt->>'state' NOT IN ('not_retired','retired') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='target service identity or retirement history differs from the original endpoint';
 END IF;
 IF EXISTS(SELECT 1 FROM partdist.scale_operation WHERE (source_node=node OR target_node=node)
    AND operation_key<>key AND confirmed_stage<>'complete') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node has unfinished expansion or replica migration requests',
   HINT='Resume each original request through source cleanup before retrying node removal.';
 END IF;
 observation:=partdist.addr_exec(p_host,p_port,'SELECT partdist.node_retirement_storage_status()::text')::jsonb;
 IF observation->>'idle' IS DISTINCT FROM 'true' OR observation->>'node_id' IS DISTINCT FROM node::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node still has live replicas, pending transactions or unexplained storage',
   DETAIL=observation::text,
   HINT='Finish original replica cleanup requests. Keep their receipts, retired ParWAL and Raft history; do not manually erase directories.';
 END IF;
 SELECT jsonb_agg(jsonb_build_object('node_id',node_id,'hostname',hostname,'port',port) ORDER BY node_id)
  INTO peers FROM partdist.node_map WHERE node_id<>node AND status='active';
 IF peers IS NULL THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='removal has no surviving registered nodes'; END IF;
 FOR peer IN SELECT * FROM jsonb_to_recordset(peers) x(node_id integer,hostname text,port integer) LOOP
  observation:=partdist.addr_exec(peer.hostname,peer.port,format('SELECT partdist.node_removal_cluster_observation(%s)::text',node))::jsonb;
  IF observation->'identity'->>'node_id' IS DISTINCT FROM peer.node_id::text
     OR observation->'identity'->>'state' IS DISTINCT FROM 'active'
     OR observation->'identity'->>'cluster_uuid' IS DISTINCT FROM identity->>'cluster_uuid'
     OR observation->'membership_blockers' IS DISTINCT FROM '[]'::jsonb
     OR observation->>'routes' IS DISTINCT FROM '0' OR observation->>'placements' IS DISTINCT FROM '0'
     OR observation->>'prepared' IS DISTINCT FROM '0' OR observation->>'pending' IS DISTINCT FROM '0'
     OR observation->>'coordinator_pending' IS DISTINCT FROM '0' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node removal drain check failed on node %s',peer.node_id),
    DETAIL=left(observation::text,4000),HINT='Restore the reported node or finish the original group transitions and transactions, then retry the same endpoint.';
  END IF;
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(key,'remove_node',NULL,node,'{}','intent','confirmed',identity);
 intent:=partdist.addr_exec(coord.hostname,coord.port,
  format('SELECT partdist.node_removal_reserve(%L,%L::jsonb,%L,%s)::text',key,identity,p_host,p_port))::jsonb;
 change:=partdist.scale_operation_change_id_remote(key,0,'member_remove');
 IF receipt->>'state'='retired' AND receipt->>'removal_request' IS DISTINCT FROM change::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node seal belongs to a different original removal UUID';
 END IF;
 PERFORM partdist.scale_operation_note_remote(key,'remove_node',NULL,node,'{}','drained','confirmed',jsonb_build_object('request_id',change));
 phase:='control_remove';
 PERFORM partdist.node_removal_member_request(key,false);
 answer:=partdist.node_removal_member_request(key,true);
 IF receipt->>'state'<>'retired' THEN
  phase:='final_application';
  PERFORM partdist.node_removal_wait_final(identity,p_host,p_port,change,(answer->>'final_index')::bigint);
 END IF;
 phase:='local_retirement';
 receipt:=partdist.addr_exec(p_host,p_port,format('SELECT partdist.pg_raft_control_retire_removed(%L::uuid)::text',change))::jsonb;
 IF receipt->>'state' IS DISTINCT FROM 'retired' OR NOT(receipt @> identity)
    OR receipt->>'removal_request' IS DISTINCT FROM change::text
    OR receipt->>'final_index' IS DISTINCT FROM answer->>'final_index' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node local retirement result is unknown; retain the original request and history';
 END IF;
 phase:='identity_retirement';
 leader:=(partdist.pg_raft_membership_status(0)->>'leader_node')::integer;
 BEGIN
  raw:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_retire_node_identity(%s,%L,%L::uuid,%L::uuid)::text',
   node,identity->>'system_identifier',identity->>'incarnation',change));
  retirement_reply:=raw;
 EXCEPTION WHEN OTHERS THEN retirement_reply:=SQLSTATE||': '||SQLERRM;
 END;
 retirement_deadline:=clock_timestamp()+interval '120 seconds';
 LOOP
  -- The original RPC may have appended a valid record before losing its
  -- confirmation. Independently observe current committed RNI, retaining
  -- the same immutable identity and removal UUID; do not append a new intent.
  registered:=partdist.pg_raft_registered_node_identity(node);
  EXIT WHEN registered->>'state'='retired' AND registered @> identity
    AND registered->>'hostname'=p_host AND registered->>'port'=p_port::text;
  IF clock_timestamp()>=retirement_deadline THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='node identity retirement is pending or unknown; retry the same removal UUID',
    DETAIL=jsonb_build_object('original_reply',retirement_reply,'registered',registered,'request_id',change)::text;
  END IF;
  PERFORM pg_sleep(1);
 END LOOP;
 -- Every survivor must apply the original revocation before metadata
 -- removal. A healthy asynchronous applier may lag the committed RNI read.
 phase:='survivor_application';
 FOR peer IN SELECT * FROM jsonb_to_recordset(peers) x(node_id integer,hostname text,port integer) LOOP
  PERFORM partdist.node_removal_wait_survivor(identity,peer.node_id,peer.hostname,peer.port);
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(key,'remove_node',NULL,node,'{}','membership_committed','confirmed',
  jsonb_build_object('request_id',change,'local_seal',receipt));
 phase:='citus_removal';
 PERFORM partdist.scale_operation_note_remote(key,'remove_node',NULL,node,'{}','citus_removed','unknown',jsonb_build_object('request_id',change));
 raw:=partdist.addr_exec(coord.hostname,coord.port,format('SELECT partdist.node_metadata_command(%L,%L,%s,%L,%L,%L)',
  'remove',p_host,p_port,identity,current_user,current_database()));
 IF raw IS DISTINCT FROM 'completed' THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='Citus removal result is unknown; repeat the original node request'; END IF;
 phase:='address_projection';
 FOR peer IN SELECT * FROM jsonb_to_recordset(peers) x(node_id integer,hostname text,port integer) LOOP
  raw:=partdist.addr_exec(peer.hostname,peer.port,format('SELECT partdist.reconcile_retired_node_address(%L::jsonb,%L,%s)::text',identity,p_host,p_port));
  IF raw IS DISTINCT FROM 'true' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('retired address reconciliation remains pending on node %s',peer.node_id);
  END IF;
 END LOOP;
 PERFORM partdist.scale_operation_note_remote(key,'remove_node',NULL,node,'{}','citus_removed','confirmed',jsonb_build_object('request_id',change));
 PERFORM partdist.scale_operation_note_remote(key,'remove_node',NULL,node,'{}','complete','confirmed',jsonb_build_object('request_id',change,'history_retained',true));
 RETURN jsonb_build_object('state','complete','operation_key',key,'node_id',node,'request_id',change,
  'history_retained',true,'retired_endpoint_sealed',true,'surviving_nodes',peers)::text;
 EXCEPTION WHEN query_canceled OR OTHERS THEN
  GET STACKED DIAGNOSTICS cause=RETURNED_SQLSTATE,why=MESSAGE_TEXT,remote_detail=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
  RAISE EXCEPTION USING ERRCODE=cause,MESSAGE=format('node removal stopped at %s: %s',phase,why),
   DETAIL=jsonb_build_object('operation_key',key,'request_id',change,'endpoint',format('%s:%s',p_host,p_port),
    'phase',phase,'cause',left(remote_detail,2000),'remote_outcome_may_be_committed',phase<>'preflight')::text,
   HINT=coalesce(nullif(hint,''),'Preserve the node, original operation and all history. Restore the reported prerequisite and retry the identical endpoint; do not remove Citus entries or files manually.');
 END;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.remove_node(text,integer) FROM PUBLIC;




-- Read-only log image evidence. Raft/RDL authentication remains separate;
-- this function never clears a warning or authorizes membership/cleanup.
CREATE OR REPLACE FUNCTION partdist.shard_log_image_status(oid,bigint)
RETURNS jsonb AS '$libdir/pg_partdist','partdist_shard_log_image_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.shard_log_image_status(oid,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.handover_image_observation(bigint)
RETURNS jsonb AS '$libdir/pg_partdist','partdist_handover_image_observation'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.handover_image_observation(bigint) FROM PUBLIC;

-- Read-only observation or proof-bearing warning archival; never grants membership.
CREATE OR REPLACE FUNCTION partdist.handover_peer_observation(bigint)
RETURNS jsonb AS '$libdir/pg_partdist','partdist_handover_peer_observation'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.handover_peer_observation(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.emit_abort_metadata_repair(oid,jsonb)
RETURNS bigint AS '$libdir/pg_partdist','partdist_emit_abort_metadata_repair'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.emit_abort_metadata_repair(oid,jsonb) FROM PUBLIC;

-- A former leader must not append into its successor's stream. Finish its
-- native PREPARE only after the original branch's exact terminal marker is
-- independently committed, present in local ParWAL and durably replayed.
CREATE OR REPLACE FUNCTION partdist.terminal_marker_replayed(
 oid,bigint,bytea,bigint,bigint,bigint,integer,bigint)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','pg_partdist_terminal_marker_replayed';
REVOKE ALL ON FUNCTION partdist.terminal_marker_replayed(oid,bigint,bytea,bigint,bigint,bigint,integer,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.marker_branch_matches(bytea,bigint,bigint,bigint)
RETURNS boolean LANGUAGE C STRICT IMMUTABLE PARALLEL SAFE
AS '$libdir/pg_partdist','pg_partdist_marker_branch_matches';
REVOKE ALL ON FUNCTION partdist.marker_branch_matches(bytea,bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pending_finish_native_terminal(bigint)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_pending_finish_native_terminal';
REVOKE ALL ON FUNCTION partdist.pending_finish_native_terminal(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pending_verdict_replayed(
 p_oid oid,p_gxid bigint,p_sxid bigint,p_sts bigint,p_verdict integer,p_cts bigint,
 p_dtxid bigint,p_coord bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE g bigint; upto bigint; r record; d record; data bytea; expected_info integer;
 transport_xid bigint; record_xid bigint; prepared boolean:=false; candidate boolean;
 preps jsonb:='{}'::jsonb; prep jsonb;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='pending branch recovery requires superuser';
 END IF;
 IF p_gxid IS NULL OR p_gxid<=0 OR p_sxid IS NULL OR p_sxid<3 OR p_sxid>4294967295
    OR p_sts IS NULL OR p_sts<=0 OR p_verdict IS NULL OR p_verdict NOT IN (1,2)
    OR p_dtxid IS NULL OR p_dtxid<=0 OR p_coord IS NULL OR p_coord<=0
    OR p_cts IS NULL OR (p_verdict=1 AND p_cts<=0) OR (p_verdict=2 AND p_cts<>0) THEN
  RETURN false;
 END IF;
 SELECT global_shard_id INTO g FROM partdist.shard_identity WHERE local_oid=p_oid;
 IF g IS NULL OR g<=0 THEN RETURN false; END IF;
 upto:=partdist.pg_raft_group_committed_plsn(g);
 IF upto IS NULL OR upto<=0 THEN RETURN false; END IF;
 expected_info:=CASE p_verdict WHEN 1 THEN 0 ELSE 32 END; -- XLOG_XACT_COMMIT / ABORT
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_records(g,0,upto)
           WHERE (flags=8 AND info=1) OR (flags=2 AND (info & 112) IN (16,expected_info))
           ORDER BY plsn LOOP
  IF (r.descriptor->>'partition_lsn')::bigint IS DISTINCT FROM r.plsn
     OR (r.descriptor->>'info')::integer IS DISTINCT FROM r.info
     OR (r.descriptor->>'flags')::integer IS DISTINCT FROM r.flags
     OR (r.descriptor->>'rmid')::integer IS DISTINCT FROM 1
     OR r.descriptor->>'orig_lsn' IS NULL OR r.descriptor->>'gxid' IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='terminal marker descriptor has incomplete header identity';
  END IF;
  data:=decode(r.record_hex,'hex');
  candidate:=false;
  record_xid:=(r.descriptor->>'gxid')::bigint;
  IF r.flags=8 THEN
   SELECT * INTO d FROM partdist.partwal_read_dtx_record_required(p_oid,r.plsn,r.info,r.flags,data);
   IF d.kind=1 AND d.dtxid=p_dtxid AND d.coord_gsid=p_coord THEN
    -- A logical transaction may have several native writers on this shard.
    -- Interleaved PREPARE records must not replace the identity of the branch
    -- already selected by its exact sxid and STS.
    IF record_xid IS NULL OR record_xid<=0 THEN
     RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared branch has no physical writer identity';
    END IF;
    preps:=preps || jsonb_build_object(record_xid::text,to_jsonb(r));
   END IF;
   CONTINUE;
  ELSIF (r.info & 112)=16 THEN
   IF partdist.marker_branch_matches(data,p_sxid,p_sts,0) THEN
    prep:=preps->record_xid::text;
    IF prep IS NULL THEN CONTINUE; END IF;
    IF prepared AND transport_xid IS DISTINCT FROM record_xid THEN
     RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared branch changes its original physical writer';
    END IF;
    transport_xid:=record_xid;
    IF partdist.pg_raft_verify_committed_parwal(p_oid,(prep->>'plsn')::bigint,
         (prep->'descriptor'->>'orig_lsn')::pg_lsn,1,1,8,transport_xid,
         decode(prep->>'record_hex','hex')) IS DISTINCT FROM (prep->>'plsn')::bigint THEN
     RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='pending branch PREPARE differs from committed physical history';
    END IF;
    candidate:=true;
   END IF;
  ELSE
   candidate:=prepared AND partdist.marker_branch_matches(data,p_sxid,p_sts,p_cts);
   IF candidate AND record_xid IS DISTINCT FROM transport_xid THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='terminal marker does not retain the original physical writer';
   END IF;
  END IF;
  IF NOT candidate THEN CONTINUE; END IF;
  -- This fixed function compares all header fields and payload and syncs
  -- before returning. It does not publish a peer match or change membership.
  IF partdist.pg_raft_verify_committed_parwal(p_oid,r.plsn,
       (r.descriptor->>'orig_lsn')::pg_lsn,1,r.info,r.flags,
       (r.descriptor->>'gxid')::bigint,data) IS DISTINCT FROM r.plsn THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='terminal marker ParWAL verification did not confirm its committed position';
  END IF;
  IF r.flags=2 AND (r.info & 112)=16 THEN prepared:=true; END IF;
  IF r.flags=2 AND (r.info & 112)=expected_info AND prepared THEN
   IF partdist.terminal_marker_replayed(p_oid,r.plsn,data,p_gxid,p_sxid,p_sts,p_verdict,p_cts)
      OR partdist.terminal_marker_replayed(p_oid,r.plsn,data,transport_xid,p_sxid,p_sts,p_verdict,p_cts) THEN
    RETURN true;
   END IF;
   -- A former leader may still hold the original native PREPARE.
   -- Its heap changes are already protected by PG WAL. Finish just its
   -- logical slot under the original pending/native writer proof; ordinary
   -- physical replay remains necessary before this replica serves traffic.
   IF partdist.pending_finish_native_terminal(transport_xid) THEN RETURN true; END IF;
   -- Followers replay lazily. An original native PREPARE has no client read
   -- routed here to trigger that work. Drive the normal replay worker only
   -- through this independently committed physical position, preserving all
   -- existing mapping, primary-role, structure and durable checkpoint guards.
   -- A timeout/error retains pending/native state; the original retry resumes.
   PERFORM partdist.replay_catchup(p_oid::regclass,r.plsn,30000);
   RETURN partdist.terminal_marker_replayed(p_oid,r.plsn,data,p_gxid,p_sxid,p_sts,p_verdict,p_cts)
      OR partdist.terminal_marker_replayed(p_oid,r.plsn,data,transport_xid,p_sxid,p_sts,p_verdict,p_cts);
  END IF;
 END LOOP;
 RETURN false;
END $fn$;
REVOKE ALL ON FUNCTION partdist.pending_verdict_replayed(oid,bigint,bigint,bigint,integer,bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shard_clog_recovery_identity(oid,bigint)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','pg_partdist_shard_clog_recovery_identity';
REVOKE ALL ON FUNCTION partdist.shard_clog_recovery_identity(oid,bigint) FROM PUBLIC;

-- Locate the original coordinator and physical branch from committed data,
-- even after participant bookkeeping was forgotten on the new leader.
CREATE OR REPLACE FUNCTION partdist.prepared_branch_decision(p_oid oid,p_sxid bigint,p_sts bigint)
RETURNS TABLE(dtxid bigint,coord_gsid bigint,transport_gxid bigint,verdict integer,commit_ts bigint)
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE g bigint; upto bigint; r record; d record; data bytea;
 tx bigint; coord bigint; transport bigint; preps jsonb:='{}'::jsonb; prep jsonb; decided_v integer; decided_cts bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='prepared branch recovery requires superuser';
 END IF;
 IF p_sts IS NULL OR p_sts<=0 OR p_sxid IS NULL OR p_sxid<3 OR p_sxid>4294967295 THEN RETURN; END IF;
 SELECT si.global_shard_id INTO g FROM partdist.shard_identity si WHERE si.local_oid=p_oid;
 IF g IS NULL OR g<=0 THEN RETURN; END IF;
 upto:=partdist.pg_raft_group_committed_plsn(g);
 IF upto IS NULL OR upto<=0 THEN RETURN; END IF;
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_prepare_candidates(g,0,upto)
           WHERE (flags=8 AND info=1) OR (flags=2 AND (info & 112)=16) ORDER BY plsn LOOP
  IF (r.descriptor->>'partition_lsn')::bigint IS DISTINCT FROM r.plsn
     OR (r.descriptor->>'info')::integer IS DISTINCT FROM r.info
     OR (r.descriptor->>'flags')::integer IS DISTINCT FROM r.flags
     OR (r.descriptor->>'rmid')::integer IS DISTINCT FROM 1
     OR r.descriptor->>'orig_lsn' IS NULL OR r.descriptor->>'gxid' IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared branch descriptor header is incomplete';
  END IF;
  data:=decode(r.record_hex,'hex');
  IF r.flags=8 THEN
   transport:=(r.descriptor->>'gxid')::bigint;
   IF coalesce(transport,0)<=0 THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared branch lacks its original physical identity';
   END IF;
   -- Concurrent physical writers may interleave PREPARE records and markers.
   -- Bind by transport identity; never just use the last transaction seen.
   -- Keep a locator in this already verified committed RDL view. Opening
   -- ParWAL separately for every unrelated PREPARE makes an exact read grow
   -- with all historical transactions. Decode and physically verify only
   -- the PREPARE selected by the exact marker/native-writer pair below.
   -- This map is not authority: neither its existence nor SQL visibility
   -- supplies an outcome, and no physical check of the selected pair is lost.
   preps:=preps || jsonb_build_object(transport::text,to_jsonb(r));
  ELSIF partdist.marker_branch_matches(data,p_sxid,p_sts,0) THEN
   transport:=(r.descriptor->>'gxid')::bigint;
   prep:=preps->transport::text;
   IF prep IS NULL THEN RETURN; END IF;
   SELECT * INTO d FROM partdist.partwal_read_dtx_record_required(p_oid,
       (prep->>'plsn')::bigint,1,8,decode(prep->>'record_hex','hex'));
   IF d.kind IS DISTINCT FROM 1 OR coalesce(d.dtxid,0)<=0 OR coalesce(d.coord_gsid,0)<=0 THEN
    RETURN;
   END IF;
   tx:=d.dtxid;coord:=d.coord_gsid;
   IF partdist.pg_raft_verify_committed_parwal(p_oid,(prep->>'plsn')::bigint,
       (prep->'descriptor'->>'orig_lsn')::pg_lsn,1,1,8,transport,
       decode(prep->>'record_hex','hex')) IS DISTINCT FROM (prep->>'plsn')::bigint THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared branch ParWAL did not match committed history';
   END IF;
   IF partdist.pg_raft_verify_committed_parwal(p_oid,r.plsn,
       (r.descriptor->>'orig_lsn')::pg_lsn,1,r.info,r.flags,transport,data) IS DISTINCT FROM r.plsn THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared marker ParWAL did not match committed history';
   END IF;
   -- Local committed coordinator history is the same positive authority as
   -- an identity-bound remote reply. Avoid a bounded self-RPC while this
   -- backend is already doing a checked read of that very replica.
   SELECT i.verdict,i.commit_ts INTO decided_v,decided_cts
    FROM partdist.dtx_peek(coord,tx) i;
   IF (decided_v=1 AND decided_cts>0) OR (decided_v=2 AND decided_cts=0) THEN
    RETURN QUERY SELECT tx,coord,transport,decided_v,decided_cts;
   ELSE
    RETURN QUERY SELECT tx,coord,transport,i.verdict,i.commit_ts
     FROM partdist.dtx_inquire(coord,tx) i
     WHERE (i.verdict=1 AND i.commit_ts>0) OR (i.verdict=2 AND i.commit_ts=0);
   END IF;
   RETURN;
  END IF;
 END LOOP;
END $fn$;
REVOKE ALL ON FUNCTION partdist.prepared_branch_decision(oid,bigint,bigint) FROM PUBLIC;

-- Native PREPARE belongs to its original physical writer even after leadership
-- changes. Closing it must not propose another record on a former leader.
CREATE OR REPLACE FUNCTION partdist.prepared_marker_identity(bytea)
RETURNS jsonb LANGUAGE C STRICT IMMUTABLE PARALLEL SAFE
AS '$libdir/pg_partdist','pg_partdist_prepared_marker_identity';
REVOKE ALL ON FUNCTION partdist.prepared_marker_identity(bytea) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.native_clog_verdict_sync(oid,bigint,bigint,bigint,bigint,boolean,bigint)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','pg_partdist_native_clog_verdict_sync';
REVOKE ALL ON FUNCTION partdist.native_clog_verdict_sync(oid,bigint,bigint,bigint,bigint,boolean,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.readonly_marker_start(bytea)
RETURNS bigint LANGUAGE C STRICT IMMUTABLE PARALLEL SAFE
AS '$libdir/pg_partdist','pg_partdist_readonly_marker_start';
CREATE OR REPLACE FUNCTION partdist.readonly_marker_matches(bytea,bigint,bigint)
RETURNS boolean LANGUAGE C STRICT IMMUTABLE PARALLEL SAFE
AS '$libdir/pg_partdist','pg_partdist_readonly_marker_matches';
CREATE OR REPLACE FUNCTION partdist.confirm_existing_parwal(oid)
RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','pg_partdist_confirm_existing_parwal';
CREATE OR REPLACE FUNCTION partdist.append_readonly_terminal(oid,bigint,bytea,bigint,boolean)
RETURNS void LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','pg_partdist_append_readonly_terminal';
REVOKE ALL ON FUNCTION partdist.readonly_marker_start(bytea),partdist.readonly_marker_matches(bytea,bigint,bigint),
 partdist.confirm_existing_parwal(oid),partdist.append_readonly_terminal(oid,bigint,bytea,bigint,boolean) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.native_branch_verdict_verified(
 p_oid oid,p_dtxid bigint,p_coord bigint,p_transport bigint,p_verdict integer,p_cts bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE g bigint; upto bigint; r record; d record; data bytea; identity jsonb;
 prepared boolean:=false; sxid bigint; sts bigint; candidate_sts bigint; found_terminal boolean:=false; saw_data boolean:=false;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='native branch verification requires superuser';
 END IF;
 IF coalesce(p_dtxid,0)<=0 OR coalesce(p_coord,0)<=0 OR coalesce(p_transport,0)<=0
    OR p_verdict IS NULL OR p_verdict NOT IN (1,2) OR p_cts IS NULL
    OR (p_verdict=1 AND p_cts<=0) OR (p_verdict=2 AND p_cts<>0) THEN RETURN false; END IF;
 SELECT global_shard_id INTO g FROM partdist.shard_identity WHERE local_oid=p_oid;
 IF g IS NULL THEN RETURN false; END IF;
 upto:=partdist.pg_raft_group_committed_plsn(g);
 IF coalesce(upto,0)<=0 THEN RETURN false; END IF;
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_writer_records(g,0,upto,p_transport)
   WHERE (descriptor->>'gxid')::bigint=p_transport
     AND ((flags & 1)=1 OR (flags=8 AND info=1) OR (flags=2 AND (info & 112) IN (0,16,32)))
   ORDER BY plsn LOOP
  IF (r.flags & 1)=1 THEN saw_data:=true;CONTINUE; END IF;
  IF (r.descriptor->>'partition_lsn')::bigint IS DISTINCT FROM r.plsn
     OR (r.descriptor->>'info')::integer IS DISTINCT FROM r.info
     OR (r.descriptor->>'flags')::integer IS DISTINCT FROM r.flags
     OR (r.descriptor->>'rmid')::integer IS DISTINCT FROM 1
     OR r.descriptor->>'orig_lsn' IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native branch descriptor header is incomplete';
  END IF;
  data:=decode(r.record_hex,'hex');
  IF r.flags=8 THEN
   SELECT * INTO d FROM partdist.partwal_read_dtx_record_required(p_oid,r.plsn,r.info,r.flags,data);
   IF d.kind<>1 OR d.dtxid IS DISTINCT FROM p_dtxid OR d.coord_gsid IS DISTINCT FROM p_coord THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native writer PREPARE belongs to another logical branch';
   END IF;
   prepared:=true;
  ELSIF (r.info & 112)=16 THEN
   IF NOT prepared THEN RETURN false; END IF;
   identity:=partdist.prepared_marker_identity(data);
   IF identity IS NULL THEN
    candidate_sts:=partdist.readonly_marker_start(data);
    IF candidate_sts IS NULL OR saw_data THEN RETURN false; END IF;
    identity:=jsonb_build_object('sxid',0,'start_ts',candidate_sts);
   END IF;
   IF sxid IS NOT NULL AND (sxid<>(identity->>'sxid')::bigint OR sts<>(identity->>'start_ts')::bigint) THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native PREPARE has conflicting shard identities';
   END IF;
   sxid:=(identity->>'sxid')::bigint; sts:=(identity->>'start_ts')::bigint;
  ELSE
   IF sxid IS NULL THEN CONTINUE; END IF;
   IF p_verdict=1 AND (r.info & 112)=32 AND (partdist.marker_branch_matches(data,sxid,sts,0) OR (sxid=0 AND partdist.readonly_marker_matches(data,sts,0))) THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native branch ABORT conflicts with its canonical COMMIT';
   END IF;
   IF NOT (partdist.marker_branch_matches(data,sxid,sts,p_cts)
       OR (sxid=0 AND partdist.readonly_marker_matches(data,sts,p_cts))) THEN CONTINUE; END IF;
   IF (r.info & 112)<>(CASE p_verdict WHEN 1 THEN 0 ELSE 32 END) THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native branch terminal conflicts with its canonical decision';
   END IF;
   found_terminal:=true;
  END IF;
  IF partdist.pg_raft_verify_committed_parwal(p_oid,r.plsn,
      (r.descriptor->>'orig_lsn')::pg_lsn,1,r.info,r.flags,p_transport,data) IS DISTINCT FROM r.plsn THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native branch ParWAL differs from its committed descriptor';
  END IF;
 END LOOP;
 IF NOT found_terminal OR (sxid=0 AND saw_data) THEN RETURN false; END IF;
 IF sxid=0 THEN RETURN true; END IF;
 -- These are already fsynced verdict slots. Native PG PREPARE is itself the
 -- original writer's durable heap/WAL proof. This check does not substitute
 -- for follower replay: pending delivery must finish its own replay proof
 -- before removing the pending branch, and the outer verifier checks that.
 RETURN partdist.native_clog_verdict_sync(p_oid,sxid,p_dtxid,p_transport,sts,p_verdict=1,p_cts);
END $fn$;
REVOKE ALL ON FUNCTION partdist.native_branch_verdict_verified(oid,bigint,bigint,bigint,integer,bigint) FROM PUBLIC;

-- Read only the current native finish verifier's original GXACT context.
-- Outside that scope this returns NULL, never a transferable authorization.
CREATE OR REPLACE FUNCTION partdist.native_prepared_finish_verdict(text,boolean)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_native_prepared_finish_verdict';
REVOKE ALL ON FUNCTION partdist.native_prepared_finish_verdict(text,boolean) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.native_prepared_verdict_verified(
 p_gid text,p_origin bigint,p_committed boolean)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE components text[]; tx bigint; coord bigint; native_xid bigint; transport bigint;
 registration record; v integer; cts bigint; group_id bigint; local_partition oid;
 proof jsonb; branch jsonb; shards bigint[]; original_transport bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='native prepared recovery requires superuser';
 END IF;
 components:=regexp_match(p_gid,'^shardpg_fc_([1-9][0-9]*)_([1-9][0-9]*)_([1-9][0-9]*)$');
 IF components IS NULL OR p_committed IS NULL OR p_origin IS NULL OR p_origin NOT BETWEEN 1 AND 2147483647 THEN RETURN false; END IF;
 tx:=components[1]::bigint;coord:=components[2]::bigint;
 proof:=partdist.native_prepared_finish_verdict(p_gid,p_committed);
 IF proof IS NULL AND (partdist.dtx_driver_protocol_status()->>'native_prepared_finish_ready')::boolean THEN
  RAISE LOG 'native prepared finish pending: gid=% stage=original_native_finish_scope',p_gid;
  RETURN false;
 END IF;
 IF proof->>'protocol'='sealed' THEN
  branch:=proof->'manifest'->'participants'->((proof->>'branch_index')::integer);
  IF branch->>'gid' IS DISTINCT FROM p_gid OR branch->>'node' IS DISTINCT FROM p_origin::text
     OR proof->'native'->>'gid' IS DISTINCT FROM p_gid
     OR proof->'manifest'->>'gxid' IS DISTINCT FROM tx::text
     OR proof->'manifest'->>'coordinator_group' IS DISTINCT FROM coord::text THEN RETURN false; END IF;
  native_xid:=mod((proof->'native'->>'full_xid')::numeric,4294967296)::bigint;
  SELECT coalesce(array_agg(value::text::bigint ORDER BY ordinality),'{}'::bigint[]) INTO shards
   FROM jsonb_array_elements(branch->'shards') WITH ORDINALITY;
  v:=(proof->'verified_final'->>'verdict')::integer;cts:=(proof->'verified_final'->>'commit_ts')::bigint;
 ELSE
  SELECT transaction::text::bigint INTO native_xid FROM pg_prepared_xacts
   WHERE gid=p_gid AND database=current_database();
  SELECT * INTO registration FROM partdist.dtx_participant WHERE gid=p_gid;
  IF NOT FOUND OR registration.dtxid<>tx OR registration.coord_gsid IS DISTINCT FROM coord
     OR registration.gsids IS NULL THEN RETURN false; END IF;
  shards:=registration.gsids;
  SELECT verdict,commit_ts INTO v,cts FROM partdist.dtx_peek(coord,tx);
  IF v IS NULL OR v=0 THEN SELECT verdict,commit_ts INTO v,cts FROM partdist.dtx_inquire(coord,tx); END IF;
 END IF;
 IF native_xid IS NULL OR native_xid<3 OR partdist.dtx_pending_exists(tx) THEN
  RAISE LOG 'native prepared finish pending: gid=% stage=native_identity_or_pending_delivery native_xid=%',p_gid,native_xid;
  RETURN false;
 END IF;
 IF v IS DISTINCT FROM (CASE WHEN p_committed THEN 1 ELSE 2 END)
    OR cts IS NULL OR (p_committed AND cts<=0) OR (NOT p_committed AND cts<>0) THEN
  RAISE LOG 'native prepared finish pending: gid=% stage=canonical_decision requested_commit=% verdict=% commit_ts=%',p_gid,p_committed,v,cts;
  RETURN false;
 END IF;
 FOREACH group_id IN ARRAY shards LOOP
  transport:=partdist.native_branch_physical_transport(group_id,tx,coord,native_xid::numeric);
  IF original_transport IS NOT NULL AND original_transport<>transport THEN RETURN false; END IF;
  original_transport:=transport;
  SELECT local_oid INTO local_partition FROM partdist.shard_identity WHERE global_shard_id=group_id;
  IF local_partition IS NULL THEN RETURN false; END IF;
  IF NOT partdist.native_branch_verdict_verified(local_partition,tx,coord,transport,v,cts) THEN
   IF NOT partdist.finish_readonly_branch(group_id,tx,coord,transport,v,cts) THEN
    RAISE LOG 'native prepared finish pending: gid=% stage=original_readonly_terminal group=% transport=%',p_gid,group_id,transport;
    RETURN false;
   END IF;
   IF NOT partdist.native_branch_verdict_verified(local_partition,tx,coord,transport,v,cts) THEN
    RAISE LOG 'native prepared finish pending: gid=% stage=local_terminal_verification group=% transport=%',p_gid,group_id,transport;
    RETURN false;
   END IF;
  END IF;
 END LOOP;
 -- Legacy empty sets require their original registration. A sealed branch's
 -- complete native manifest and checked final replace that SQL authority.
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.native_prepared_verdict_verified(text,bigint,boolean) FROM PUBLIC;

-- A no-write branch still has a quorum PREPARE vote. Complete its physical
-- parent on the current leader, preserving the original writer/STS/CTS.
CREATE OR REPLACE FUNCTION partdist.readonly_branch_prepare(
 p_oid oid,p_tx bigint,p_coord bigint,p_transport bigint)
RETURNS bytea LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE g bigint; upto bigint; r record; d record; data bytea; marker bytea; prepared boolean:=false;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='read-only branch recovery requires superuser';
 END IF;
 SELECT global_shard_id INTO g FROM partdist.shard_identity WHERE local_oid=p_oid;
 IF g IS NULL THEN RETURN NULL; END IF;
 upto:=partdist.pg_raft_group_committed_plsn(g);
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_writer_records(g,0,upto,p_transport)
    WHERE (descriptor->>'gxid')::bigint=p_transport ORDER BY plsn LOOP
  IF (r.flags & 1)=1 THEN RETURN NULL; END IF;
  IF NOT ((r.flags=8 AND r.info=1) OR (r.flags=2 AND (r.info & 112)=16)) THEN CONTINUE; END IF;
  data:=decode(r.record_hex,'hex');
  IF r.flags=8 THEN
   SELECT * INTO d FROM partdist.partwal_read_dtx_record_required(p_oid,r.plsn,r.info,r.flags,data);
   IF d.dtxid IS DISTINCT FROM p_tx OR d.coord_gsid IS DISTINCT FROM p_coord THEN RETURN NULL; END IF;
   prepared:=true;
  ELSE
   IF NOT prepared OR partdist.readonly_marker_start(data) IS NULL THEN RETURN NULL; END IF;
   IF marker IS NOT NULL AND marker<>data THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='read-only branch has conflicting PREPARE markers';
   END IF;
   marker:=data;
  END IF;
  IF partdist.pg_raft_verify_committed_parwal(p_oid,r.plsn,
      (r.descriptor->>'orig_lsn')::pg_lsn,1,r.info,r.flags,p_transport,data) IS DISTINCT FROM r.plsn THEN RETURN NULL; END IF;
 END LOOP;
 RETURN marker;
END $fn$;
REVOKE ALL ON FUNCTION partdist.readonly_branch_prepare(oid,bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.finish_readonly_branch_identity(
 p_identity jsonb,p_group bigint,p_tx bigint,p_coord bigint,p_transport bigint,p_verdict integer,p_cts bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE own jsonb; member jsonb; local_partition oid; marker bytea; v integer; cts bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='read-only branch recovery requires superuser';
 END IF;
 own:=partdist.pg_raft_node_identity_status();
 IF p_identity IS NULL OR jsonb_typeof(p_identity) IS DISTINCT FROM 'object'
    OR NOT(p_identity ?& ARRAY['cluster_uuid','node_id','system_identifier','incarnation'])
    OR (SELECT count(*) FROM jsonb_object_keys(p_identity))<>4
    OR own->>'state' IS DISTINCT FROM 'active' OR NOT(own @> p_identity) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='read-only completion endpoint identity differs from committed registration';
 END IF;
 member:=partdist.pg_raft_membership_status(p_group);
 IF member->>'role' IS DISTINCT FROM 'leader' THEN RETURN false; END IF;
 SELECT local_oid INTO local_partition FROM partdist.shard_identity WHERE global_shard_id=p_group;
 IF local_partition IS NULL THEN RETURN false; END IF;
 -- Settle a prior captured marker after reply loss before considering a new
 -- append. This uses ordinary exact-byte Raft quorum confirmation.
 PERFORM partdist.confirm_existing_parwal(local_partition);
 SELECT verdict,commit_ts INTO v,cts FROM partdist.dtx_peek(p_coord,p_tx);
 IF v IS NULL OR v=0 THEN SELECT verdict,commit_ts INTO v,cts FROM partdist.dtx_inquire(p_coord,p_tx); END IF;
 IF v IS DISTINCT FROM p_verdict OR cts IS DISTINCT FROM p_cts THEN RETURN false; END IF;
 IF partdist.native_branch_verdict_verified(local_partition,p_tx,p_coord,p_transport,v,cts) THEN RETURN true; END IF;
 marker:=partdist.readonly_branch_prepare(local_partition,p_tx,p_coord,p_transport);
 IF marker IS NULL THEN RETURN false; END IF;
 PERFORM partdist.append_readonly_terminal(local_partition,p_transport,marker,cts,v=1);
 RETURN partdist.native_branch_verdict_verified(local_partition,p_tx,p_coord,p_transport,v,cts);
END $fn$;
REVOKE ALL ON FUNCTION partdist.finish_readonly_branch_identity(jsonb,bigint,bigint,bigint,bigint,integer,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.finish_readonly_branch(
 p_group bigint,p_tx bigint,p_coord bigint,p_transport bigint,p_verdict integer,p_cts bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE member jsonb; registered jsonb; expected jsonb; leader integer; reply text;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='read-only branch recovery requires superuser';
 END IF;
 member:=partdist.pg_raft_membership_status(p_group);
 leader:=(member->>'leader_node')::integer;
 IF coalesce(leader,0)<=0 THEN RETURN false; END IF;
 registered:=partdist.pg_raft_registered_node_identity(leader);
 IF registered->>'state' IS DISTINCT FROM 'active' OR registered->>'hostname' IS NULL
    OR registered->>'port' IS NULL THEN RETURN false; END IF;
 expected:=jsonb_build_object('cluster_uuid',registered->>'cluster_uuid','node_id',leader,
    'system_identifier',registered->>'system_identifier','incarnation',registered->>'incarnation');
 IF leader=current_setting('pg_raft.node_id')::integer THEN
  RETURN partdist.finish_readonly_branch_identity(expected,p_group,p_tx,p_coord,p_transport,p_verdict,p_cts);
 END IF;
 reply:=partdist.dtx_rpc(registered->>'hostname',(registered->>'port')::integer,
    format('SELECT partdist.finish_readonly_branch_identity(%L::jsonb,%s,%s,%s,%s,%s,%s)',
      expected,p_group,p_tx,p_coord,p_transport,p_verdict,p_cts));
 RETURN reply='t';
END $fn$;
REVOKE ALL ON FUNCTION partdist.finish_readonly_branch(bigint,bigint,bigint,bigint,integer,bigint) FROM PUBLIC;

-- Upgrade compatibility for an old reply-loss retry: retain the earliest
-- terminal authority and all original bytes. A later empty ABORT is redundant,
-- never permission to replace a COMMIT, its timestamp or its participant set.
CREATE OR REPLACE FUNCTION partdist.dtx_duplicate_terminal_verified(
 p_group bigint,p_oid oid,p_plsn bigint)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE cur_record record; old_record record; cur_decision record; old_decision record;
 projection partdist.dtx_decision;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='decision replay verification requires superuser';
 END IF;
 IF coalesce(p_plsn,0)<=0 OR NOT EXISTS(SELECT FROM partdist.shard_identity
    WHERE global_shard_id=p_group AND local_oid=p_oid) THEN RETURN false; END IF;
 SELECT * INTO cur_record FROM partdist.pg_raft_group_committed_records(p_group,p_plsn-1,p_plsn);
 IF NOT FOUND OR cur_record.flags<>8 OR cur_record.info<>2 THEN RETURN false; END IF;
 SELECT * INTO cur_decision FROM partdist.partwal_read_dtx_record_required(
    p_oid,p_plsn,2,8,decode(cur_record.record_hex,'hex'));
 SELECT * INTO projection FROM partdist.dtx_decision WHERE dtxid=cur_decision.dtxid;
 IF NOT FOUND OR projection.coord_gsid<>p_group OR cur_decision.coord_gsid<>p_group
    OR projection.decided_plsn<=0 OR projection.decided_plsn>=p_plsn
    OR projection.verdict<>cur_decision.verdict OR projection.commit_ts<>cur_decision.commit_ts
    OR (projection.participants IS DISTINCT FROM cur_decision.participants AND NOT (
        projection.verdict=2 AND projection.commit_ts=0 AND cur_decision.participants='{}'::bigint[])) THEN
  RETURN false;
 END IF;
 SELECT * INTO old_record FROM partdist.pg_raft_group_committed_records(
    p_group,projection.decided_plsn-1,projection.decided_plsn);
 IF NOT FOUND OR old_record.flags<>8 OR old_record.info<>2 THEN RETURN false; END IF;
 SELECT * INTO old_decision FROM partdist.partwal_read_dtx_record_required(
    p_oid,projection.decided_plsn,2,8,decode(old_record.record_hex,'hex'));
 IF old_decision.dtxid<>projection.dtxid OR old_decision.coord_gsid<>p_group
    OR old_decision.verdict<>projection.verdict OR old_decision.commit_ts<>projection.commit_ts
    OR old_decision.participants IS DISTINCT FROM projection.participants THEN RETURN false; END IF;
 -- Both records' complete headers/bodies must still be present and durable.
 IF partdist.pg_raft_verify_committed_parwal(p_oid,p_plsn,
     (cur_record.descriptor->>'orig_lsn')::pg_lsn,1,2,8,
     (cur_record.descriptor->>'gxid')::bigint,decode(cur_record.record_hex,'hex')) IS DISTINCT FROM p_plsn
    OR partdist.pg_raft_verify_committed_parwal(p_oid,projection.decided_plsn,
     (old_record.descriptor->>'orig_lsn')::pg_lsn,1,2,8,
     (old_record.descriptor->>'gxid')::bigint,decode(old_record.record_hex,'hex')) IS DISTINCT FROM projection.decided_plsn THEN
  RETURN false;
 END IF;
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.dtx_duplicate_terminal_verified(bigint,oid,bigint) FROM PUBLIC;

-- Rebuild only the address projection from verified committed identities.
-- Control replay can revisit old OP_NODE_STATUS entries. A later local-only
-- registration/removal must not be lost on restart or on learner catch-up.
-- This grants no vote, data-group admission, route or cleanup permission.
CREATE OR REPLACE FUNCTION partdist.reconcile_node_address_inventory()
RETURNS integer LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE item jsonb; inventory jsonb; members jsonb; old partdist.node_map%ROWTYPE;
 node integer; host text; endpoint_port integer; changed integer:=0; affected integer;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='address inventory recovery requires the internal administrator';
 END IF;
 inventory:=partdist.pg_raft_registered_node_identities();
 members:=partdist.pg_raft_membership_status(0);
 FOR item IN SELECT value FROM jsonb_array_elements(inventory) LOOP
  node:=(item->>'node_id')::integer;host:=item->>'hostname';endpoint_port:=(item->>'port')::integer;
  -- Certificate members acquire their endpoints through explicit committed
  -- address registration. No invented host or fallback topology is allowed.
  IF item->>'state'='staging' OR (item->>'state'='active' AND
     (coalesce(host,'')='' OR coalesce(endpoint_port,0)=0)) THEN CONTINUE; END IF;
  SELECT * INTO old FROM partdist.node_map WHERE node_id=node;
  IF FOUND AND item->>'state'='active' AND
     (old.hostname IS DISTINCT FROM host OR old.port IS DISTINCT FROM endpoint_port) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('node %s address projection conflicts with its committed identity',node),
    HINT='Retain the mapping and identity history; do not overwrite an endpoint belonging to a different node.';
  END IF;
  IF item->>'state'='active' THEN
   IF EXISTS(SELECT FROM partdist.node_map WHERE node_id<>node AND hostname=host AND port=endpoint_port) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='committed endpoint is projected under a different node number';
   END IF;
   INSERT INTO partdist.node_map(node_id,hostname,port,status,last_heartbeat)
    VALUES(node,host,endpoint_port,'active',clock_timestamp()) ON CONFLICT(node_id) DO NOTHING;
   GET DIAGNOSTICS affected=ROW_COUNT;changed:=changed+affected;
  ELSIF item->>'state'='retired' THEN
   -- Retirement is irreversible for this incarnation. Preserve an address
   -- while metadata removal is incomplete, but never advertise it as active.
   UPDATE partdist.node_map SET status='down' WHERE node_id=node AND status<>'down';
   GET DIAGNOSTICS affected=ROW_COUNT;changed:=changed+affected;
   IF members->>'phase'='stable'
      AND NOT(members->'committed_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'learners' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_old_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_new_voters' @> to_jsonb(ARRAY[node]))
      AND NOT(members->'effective_learners' @> to_jsonb(ARRAY[node]))
      AND NOT EXISTS(SELECT FROM pg_dist_node WHERE nodename=host AND nodeport=endpoint_port)
      AND NOT EXISTS(SELECT FROM partdist.partition_map WHERE primary_node=node OR node=ANY(secondary_nodes)) THEN
    DELETE FROM partdist.node_map WHERE node_id=node AND hostname=host AND port=endpoint_port;
    GET DIAGNOSTICS affected=ROW_COUNT;changed:=changed+affected;
   END IF;
  ELSE
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='unknown committed node identity state';
  END IF;
 END LOOP;
 IF changed>0 THEN PERFORM partdist.pg_partdist_cache_invalidate(); END IF;
 RETURN changed;
END $fn$;
REVOKE ALL ON FUNCTION partdist.reconcile_node_address_inventory() FROM PUBLIC;

-- Recovery of an already decided physical branch whose historical terminal
-- used the logical transaction id instead of the original native writer.
-- Append the exact terminal through normal Raft quorum; never edit history.
CREATE OR REPLACE FUNCTION partdist.dtx_assert_standalone_recovery() RETURNS void
AS '$libdir/pg_partdist','partdist_dtx_assert_standalone_recovery'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.dtx_assert_standalone_recovery() FROM PUBLIC;

-- The group overload also owns the recovery lock through terminal lookup,
-- normal quorum append and final verification. It grants no business bypass.
CREATE OR REPLACE FUNCTION partdist.dtx_assert_standalone_recovery(bigint) RETURNS void
AS '$libdir/pg_partdist','partdist_dtx_assert_standalone_recovery'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.dtx_assert_standalone_recovery(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.repair_branch_terminal_checked(
 p_group bigint,p_sxid bigint,p_sts bigint,p_tx bigint,p_coord bigint,p_transport bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE member jsonb; local_partition oid; decision record; repaired boolean:=false;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='physical branch recovery requires superuser';
 END IF;
 IF coalesce(p_group,0)<=0 OR coalesce(p_sxid,0)<3 OR p_sxid>4294967295 OR coalesce(p_sts,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='physical branch recovery requires its original group, shard xid and TSO start timestamp';
 END IF;
 PERFORM partdist.dtx_assert_standalone_recovery(p_group);
 member:=partdist.pg_raft_membership_status(p_group);
 IF member->>'role' IS DISTINCT FROM 'leader' OR member->>'phase' IS DISTINCT FROM 'stable'
    OR partdist.pg_raft_group_service_ready(p_group) IS DISTINCT FROM true THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='physical branch recovery requires the current recovered data-group leader';
 END IF;
 SELECT local_oid INTO STRICT local_partition FROM partdist.shard_identity WHERE global_shard_id=p_group;
 -- Quorum-confirm an earlier captured attempt before considering another
 -- append. A response lost after durable commit becomes an idempotent lookup.
 PERFORM partdist.confirm_existing_parwal(local_partition);
 SELECT * INTO decision FROM partdist.prepared_branch_decision(local_partition,p_sxid,p_sts);
 IF NOT FOUND OR decision.transport_gxid IS NULL OR decision.transport_gxid<=0
    OR decision.verdict IS NULL OR decision.verdict NOT IN (1,2) OR decision.commit_ts IS NULL
    OR (decision.verdict=1 AND decision.commit_ts<=0) OR (decision.verdict=2 AND decision.commit_ts<>0) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original PREPARE has no independently verified terminal VACU decision';
 END IF;
 IF (p_tx IS NOT NULL OR p_coord IS NOT NULL OR p_transport IS NOT NULL)
    AND (decision.dtxid IS DISTINCT FROM p_tx OR decision.coord_gsid IS DISTINCT FROM p_coord
         OR decision.transport_gxid IS DISTINCT FROM p_transport) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original branch differs from the requesting participant';
 END IF;
 IF NOT partdist.native_branch_verdict_verified(local_partition,decision.dtxid,decision.coord_gsid,
           decision.transport_gxid,decision.verdict,decision.commit_ts) THEN
  IF partdist.shard_verdict_apply(local_partition,p_sxid,decision.transport_gxid,
           decision.verdict=1,decision.commit_ts) IS DISTINCT FROM true THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original physical terminal could not be quorum-confirmed',
    HINT='Preserve the same branch identity and retry after recovery; do not repeat business writes.';
  END IF;
  repaired:=true;
 END IF;
 IF partdist.native_branch_verdict_verified(local_partition,decision.dtxid,decision.coord_gsid,
        decision.transport_gxid,decision.verdict,decision.commit_ts) IS DISTINCT FROM true THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='physical terminal recovery outcome is not yet verified',
   HINT='The append may already be durable. Retry this same branch recovery request.';
 END IF;
 RETURN jsonb_build_object('state',CASE WHEN repaired THEN 'original_terminal_replicated' ELSE 'original_terminal_already_verified' END,
  'group_id',p_group,'shard_xid',p_sxid,'start_ts',p_sts,'dtxid',decision.dtxid,
  'coord_gsid',decision.coord_gsid,'physical_writer',decision.transport_gxid,
  'verdict',decision.verdict,'commit_ts',decision.commit_ts,
  'warning_retained',true,'source_cleanup_allowed',false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.repair_branch_terminal_checked(bigint,bigint,bigint,bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.repair_branch_terminal(
 p_group bigint,p_sxid bigint,p_sts bigint)
RETURNS jsonb LANGUAGE sql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
 SELECT partdist.repair_branch_terminal_checked(p_group,p_sxid,p_sts,NULL,NULL,NULL)
$fn$;
REVOKE ALL ON FUNCTION partdist.repair_branch_terminal(bigint,bigint,bigint) FROM PUBLIC;

-- Reconstruct only the registered former writer's branch on the recovered
-- leader. Its original coordinator supplies the verdict and timestamp.
CREATE OR REPLACE FUNCTION partdist.repair_moved_branch_identity(
 p_identity jsonb,p_group bigint,p_sxid bigint,p_sts bigint,
 p_tx bigint,p_coord bigint,p_transport bigint)
RETURNS boolean LANGUAGE plpgsql STRICT VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE own jsonb; result jsonb;
BEGIN
 IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='participant recovery requires superuser';
 END IF;
 own:=partdist.pg_raft_node_identity_status();
 IF jsonb_typeof(p_identity) IS DISTINCT FROM 'object' OR own->>'state' IS DISTINCT FROM 'active'
    OR NOT(p_identity ?& ARRAY['cluster_uuid','node_id','system_identifier','incarnation'])
    OR (SELECT count(*) FROM jsonb_object_keys(p_identity))<>4 OR NOT(own @> p_identity) THEN
  RETURN false;
 END IF;
 result:=partdist.repair_branch_terminal_checked(p_group,p_sxid,p_sts,p_tx,p_coord,p_transport);
 RETURN result->>'state' IN ('original_terminal_replicated','original_terminal_already_verified');
END $fn$;
REVOKE ALL ON FUNCTION partdist.repair_moved_branch_identity(jsonb,bigint,bigint,bigint,bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.moved_branch_terminal_rpc(text,integer,jsonb,bigint,bigint,bigint,bigint,bigint,bigint)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_moved_branch_terminal_rpc';
REVOKE ALL ON FUNCTION partdist.moved_branch_terminal_rpc(text,integer,jsonb,bigint,bigint,bigint,bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.request_moved_branch_terminal(
 p_oid oid,p_sxid bigint,p_sts bigint,p_tx bigint,p_coord bigint,p_transport bigint)
RETURNS boolean LANGUAGE plpgsql STRICT VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE g bigint; member jsonb; leader integer; registered jsonb; identity jsonb; receipt boolean;
BEGIN
 IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='participant recovery requires superuser';
 END IF;
 SELECT si.global_shard_id INTO g FROM partdist.shard_identity si WHERE si.local_oid=p_oid;
 IF g IS NULL THEN RETURN false; END IF;
 member:=partdist.pg_raft_membership_status(g);
 leader:=(member->>'leader_node')::integer;
 IF member->>'role' IS DISTINCT FROM 'follower' OR member->>'phase' IS DISTINCT FROM 'stable'
    OR coalesce(leader,0)<=0 OR leader=current_setting('pg_raft.node_id')::integer THEN RETURN false; END IF;
 registered:=partdist.pg_raft_registered_node_identity(leader);
 IF registered->>'state' IS DISTINCT FROM 'active' OR registered->>'hostname' IS NULL
    OR registered->>'port' IS NULL THEN RETURN false; END IF;
 identity:=jsonb_build_object('cluster_uuid',registered->>'cluster_uuid','node_id',leader,
   'system_identifier',registered->>'system_identifier','incarnation',registered->>'incarnation');
 BEGIN
  receipt:=partdist.moved_branch_terminal_rpc(registered->>'hostname',(registered->>'port')::integer,
    identity,g,p_sxid,p_sts,p_tx,p_coord,p_transport);
 EXCEPTION WHEN connection_exception OR lock_not_available OR object_not_in_prerequisite_state THEN
  RAISE DEBUG 'participant terminal request for group %, transaction % remains pending (%): %',g,p_tx,SQLSTATE,SQLERRM;
  RETURN false;
 END;
 RETURN receipt;
END $fn$;
REVOKE ALL ON FUNCTION partdist.request_moved_branch_terminal(oid,bigint,bigint,bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.restore_directed_baseline_commit(bigint,bigint,bigint)
RETURNS bigint AS '$libdir/pg_partdist','partdist_restore_directed_baseline_commit'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.restore_directed_baseline_commit(bigint,bigint,bigint) FROM PUBLIC;

-- Atomic replay recovery observation; release physical lock before Raft reads.
-- A single observation under the replay/checkpoint lock. This grants no vote.
CREATE OR REPLACE FUNCTION partdist.replay_recovery_catalog(oid)
RETURNS jsonb AS '$libdir/pg_partdist','pg_partdist_replay_recovery_catalog'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.replay_recovery_catalog(oid) FROM PUBLIC;

-- Each follower has one durable original invitation and one durable membership
-- change request. A call which creates this row MUST return before making any
-- remote side effect; retries always reuse it after the caller commits.
CREATE OR REPLACE FUNCTION partdist.shard_mvcc_onboarding_register(bigint,uuid)
RETURNS jsonb AS '$libdir/pg_partdist','partdist_shard_mvcc_onboarding_register'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.shard_mvcc_onboarding_register(bigint,uuid) FROM PUBLIC;

CREATE TABLE IF NOT EXISTS partdist.shardpg_onboarding_follower (
 operation_id uuid NOT NULL REFERENCES partdist.shardpg_onboarding_operation(operation_id),
 shard_id bigint NOT NULL REFERENCES partdist.shardpg_onboarding_shard(shard_id),
 source_node integer NOT NULL CHECK(source_node BETWEEN 1 AND 65534),
 target_node integer NOT NULL CHECK(target_node BETWEEN 1 AND 65534 AND target_node<>source_node),
 source_identity jsonb NOT NULL,
 target_identity jsonb NOT NULL,
 invitation uuid NOT NULL DEFAULT pg_catalog.gen_random_uuid() UNIQUE,
 promotion uuid NOT NULL DEFAULT pg_catalog.gen_random_uuid() UNIQUE,
 stage text NOT NULL DEFAULT 'planned' CHECK(stage IN
  ('planned','mvcc_registered','invited','storage_prepared','baseline_committed',
   'baseline_restored','admitted','verified','joint_committed','final_committed')),
 last_result jsonb,
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(operation_id,shard_id,target_node),
 CHECK(invitation<>'00000000-0000-0000-0000-000000000000'::uuid),
 CHECK(promotion<>'00000000-0000-0000-0000-000000000000'::uuid)
);
REVOKE ALL ON partdist.shardpg_onboarding_follower FROM PUBLIC;

-- During initial admission there need not be any partition_map route yet.
-- Probe only nodes named by the durable initial placement and its follower
-- requests. An address or an SQL row by itself does not confer leadership.
CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_leader(p_operation uuid,p_shard bigint)
RETURNS integer LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE node integer;
BEGIN
 FOR node IN
  SELECT candidate FROM (
   SELECT placement_node AS candidate FROM partdist.shardpg_onboarding_shard
    WHERE operation_id=p_operation AND shard_id=p_shard
   UNION SELECT source_node FROM partdist.shardpg_onboarding_follower
    WHERE operation_id=p_operation AND shard_id=p_shard
   UNION SELECT target_node FROM partdist.shardpg_onboarding_follower
    WHERE operation_id=p_operation AND shard_id=p_shard
  ) candidates ORDER BY candidate
 LOOP
  IF partdist.node_group_status(node,p_shard,'state')='leader' THEN RETURN node; END IF;
 END LOOP;
 RETURN NULL;
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_leader(uuid,bigint) FROM PUBLIC;

-- Record the recovery UUID in a separate committed invocation BEFORE any
-- remote effect. This is a progress journal; only the original RLI and the
-- committed OP_REBASE/FULL/END authorize the physical recovery itself.
CREATE TABLE IF NOT EXISTS partdist.shardpg_onboarding_original_recovery (
 operation_id uuid NOT NULL REFERENCES partdist.shardpg_onboarding_operation(operation_id),
 shard_id bigint NOT NULL REFERENCES partdist.shardpg_onboarding_shard(shard_id),
 target_node integer NOT NULL CHECK(target_node BETWEEN 1 AND 65534),
 request_id uuid NOT NULL UNIQUE DEFAULT pg_catalog.gen_random_uuid(),
 stage text NOT NULL DEFAULT 'recorded' CHECK(stage IN ('recorded','baseline_committed','restored')),
 last_result jsonb,
 updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
 PRIMARY KEY(operation_id,shard_id)
);
REVOKE ALL ON partdist.shardpg_onboarding_original_recovery FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_recover_original(p_operation uuid,p_shard bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE
 s partdist.shardpg_onboarding_shard%ROWTYPE;
 r partdist.shardpg_onboarding_original_recovery%ROWTYPE;
 leader integer; candidate integer; members jsonb; proof jsonb; answer jsonb;
 raw text; code text; message text; extra text; hint text; failures jsonb:='[]'::jsonb;
BEGIN
 -- The public resume entry already validated the fresh top-level call.
 -- Its progress-row locks can now own an XID; this private nested helper
 -- must not pretend it is another independent transaction. Every physical
 -- endpoint still runs standalone on its own authenticated connection.
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator() OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='original onboarding recovery must connect to the coordinator';
 END IF;
 PERFORM pg_advisory_xact_lock(1936748897,1);
 SELECT * INTO STRICT s FROM partdist.shardpg_onboarding_shard WHERE operation_id=p_operation AND shard_id=p_shard;
 SELECT * INTO r FROM partdist.shardpg_onboarding_original_recovery WHERE operation_id=p_operation AND shard_id=p_shard FOR UPDATE;
 IF NOT FOUND THEN
  INSERT INTO partdist.shardpg_onboarding_original_recovery(operation_id,shard_id,target_node)
   VALUES(p_operation,p_shard,s.placement_node) RETURNING * INTO r;
  RETURN jsonb_build_object('state','original_recovery_request_recorded','request',r.request_id,
   'target_node',r.target_node,'remote_effect_requested',false,'source_cleanup_allowed',false);
 END IF;
 IF r.target_node<>s.placement_node THEN RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original recovery target differs from the immutable allocation'; END IF;
 IF r.stage='restored' THEN RETURN r.last_result; END IF;
 leader:=partdist.shardpg_onboarding_leader(p_operation,p_shard);
 IF leader IS NULL THEN
  RETURN jsonb_build_object('state','original_recovery_waiting_leader','request',r.request_id,'source_cleanup_allowed',false);
 END IF;
 BEGIN
  members:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_membership_status(%s)::text',p_shard))::jsonb;
  IF members->>'phase' IS DISTINCT FROM 'stable' OR members->>'role' IS DISTINCT FROM 'leader'
     OR NOT(members->'committed_voters' @> to_jsonb(ARRAY[r.target_node])) THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original recovery requires the current stable voting configuration';
  END IF;
  IF leader=r.target_node THEN
   -- A returning original can win an election before its foreign physical
   -- suffix is replayed. Transfer only to an independently verified existing
   -- voter. Neither an SQL route nor a successful transfer reply proves its
   -- recovery or the next leader; rediscover the leader on the next call.
   FOR candidate IN SELECT value::integer FROM jsonb_array_elements_text(members->'committed_voters')
                     WHERE value::integer<>r.target_node ORDER BY value::integer LOOP
    BEGIN
     proof:=partdist.node_exec(candidate,format('SELECT partdist.pg_raft_group_local_recovery_status(%s)::text',p_shard))::jsonb;
    EXCEPTION WHEN OTHERS THEN
     GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE,message=MESSAGE_TEXT,extra=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
     failures:=failures||jsonb_build_array(jsonb_build_object('node',candidate,'stage','recovery_verification',
      'sqlstate',code,'message',message,'detail',extra,'hint',hint));
     proof:=NULL;
     -- A previous primary may have stopped replay on demotion. This native
     -- entry independently proves complete retained images and the original
     -- checkpoint before durably enabling its existing replay instruction.
     -- It grants no readiness, vote or cursor; verify again next invocation.
     BEGIN
      answer:=partdist.node_exec(candidate,format('SELECT partdist.pg_raft_group_resume_verified_replay(%s)::text',p_shard))::jsonb;
      IF answer->>'state'='replay_resumed_verified_images' THEN
       RETURN answer||jsonb_build_object('request',r.request_id,'target_node',r.target_node,'candidate',candidate,
        'state','original_recovery_voter_replay_resumed','source_cleanup_allowed',false);
      END IF;
     EXCEPTION WHEN OTHERS THEN
      GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE,message=MESSAGE_TEXT,extra=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
      failures:=failures||jsonb_build_array(jsonb_build_object('node',candidate,'stage','verified_replay_resume',
       'sqlstate',code,'message',message,'detail',extra,'hint',hint));
     END;
    END;
    IF proof->>'local_recovery_verified'='true' AND proof->>'local_node'=candidate::text
       AND proof->'committed_voters'=members->'committed_voters' THEN
     raw:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_transfer_leader(%s,%s,10000)',p_shard,candidate));
     RETURN jsonb_build_object('state','original_recovery_leadership_pending','request',r.request_id,
      'target_node',r.target_node,'candidate',candidate,'reply',raw,'source_cleanup_allowed',false);
    END IF;
   END LOOP;
   RETURN jsonb_build_object('state','original_recovery_requires_healthy_voter','request',r.request_id,
    'target_node',r.target_node,'replica_diagnostics',failures,'hint','Recover an existing voter with its exact baseline and committed replay prefix; no identity, log or page was reset.','source_cleanup_allowed',false);
  ELSIF r.stage='recorded' THEN
   answer:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_group_prepare_original_baseline(%s,%s,%L::uuid)::text',p_shard,r.target_node,r.request_id))::jsonb;
   IF answer->>'state'='baseline_committed' THEN
    UPDATE partdist.shardpg_onboarding_original_recovery SET stage='baseline_committed',last_result=answer,updated_at=clock_timestamp()
     WHERE operation_id=p_operation AND shard_id=p_shard;
   END IF;
  ELSE
   answer:=partdist.node_exec(r.target_node,format('SELECT partdist.restore_original_replica(%s,%L::uuid,60000)::text',p_shard,r.request_id))::jsonb;
   IF answer->>'state'='original_replica_baseline_restored' THEN
    UPDATE partdist.shardpg_onboarding_original_recovery SET stage='restored',last_result=answer,updated_at=clock_timestamp()
     WHERE operation_id=p_operation AND shard_id=p_shard;
   END IF;
  END IF;
 EXCEPTION WHEN OTHERS THEN
  GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE,message=MESSAGE_TEXT,extra=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
  RETURN jsonb_build_object('state','original_recovery_pending','stage',r.stage,'request',r.request_id,
   'target_node',r.target_node,'leader_node',leader,'sqlstate',code,'message',message,'detail',extra,'hint',hint,
   'retry_same_operation',true,'source_cleanup_allowed',false);
 END;
 RETURN answer||jsonb_build_object('request',r.request_id,'target_node',r.target_node,'retry_same_operation',true,'source_cleanup_allowed',false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_recover_original(uuid,bigint) FROM PUBLIC;

-- Resume an established voter only through the native, image-verifying
-- demotion endpoint. A historical promoted flag is never cleared by SQL.
CREATE OR REPLACE FUNCTION partdist.shardpg_onboarding_resume_replay(
 p_operation uuid,p_shard bigint,p_leader integer,p_voters jsonb)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE candidate integer; answer jsonb; outcomes jsonb:='[]'::jsonb;
 code text; message text; extra text; hint text;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper)
    OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id')
    OR NOT EXISTS(SELECT FROM partdist.shardpg_onboarding_operation o
       JOIN partdist.shardpg_onboarding_shard s USING(operation_id)
       WHERE o.operation_id=p_operation AND o.state='awaiting_membership' AND s.shard_id=p_shard)
    OR jsonb_typeof(p_voters) IS DISTINCT FROM 'array'
    OR NOT(p_voters @> to_jsonb(ARRAY[p_leader])) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='voter replay resume requires the original pending onboarding and observed voter set';
 END IF;
 FOR candidate IN SELECT value::integer FROM jsonb_array_elements_text(p_voters)
   WHERE value::integer<>p_leader ORDER BY value::integer LOOP
  BEGIN
   answer:=partdist.node_exec(candidate,format(
    'SELECT partdist.pg_raft_group_resume_verified_replay(%s)::text',p_shard))::jsonb;
   outcomes:=outcomes||jsonb_build_array(jsonb_build_object('node',candidate,'result',answer));
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS code=RETURNED_SQLSTATE,message=MESSAGE_TEXT,
    extra=PG_EXCEPTION_DETAIL,hint=PG_EXCEPTION_HINT;
   outcomes:=outcomes||jsonb_build_array(jsonb_build_object('node',candidate,
    'sqlstate',code,'message',message,'detail',extra,'hint',hint));
  END;
 END LOOP;
 RETURN jsonb_build_object('state','voter_replay_resume_observed','replicas',outcomes,
  'retry_same_operation',true,'source_cleanup_allowed',false);
END $fn$;
REVOKE ALL ON FUNCTION partdist.shardpg_onboarding_resume_replay(uuid,bigint,integer,jsonb) FROM PUBLIC;

-- Advance one independently committed stage. Only the original request UUIDs
-- authorize retries; stage rows are progress hints, never consensus evidence.
CREATE OR REPLACE FUNCTION shardpg.resume_table_onboarding(p_request text)
RETURNS TABLE(step text,detail jsonb) LANGUAGE plpgsql VOLATILE
SET search_path=pg_catalog,partdist AS $fn$
DECLARE
 op partdist.shardpg_onboarding_operation%ROWTYPE;
 f partdist.shardpg_onboarding_follower%ROWTYPE;
 s partdist.shardpg_onboarding_shard%ROWTYPE;
 leader integer; target integer; status jsonb; target_status jsonb; answer jsonb;
 allocation jsonb; route jsonb;
 local_obs jsonb; source_obs jsonb; target_obs jsonb; source_ident jsonb; target_ident jsonb;
 raw text; command text; next_stage text; error_code text; error_message text;
 error_detail text; error_hint text; n integer; voters integer[];
BEGIN
 PERFORM partdist.dtx_assert_standalone_add();
 IF NOT citus_is_coordinator() OR
    current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',
   MESSAGE='table onboarding must connect to the Citus coordinator as superuser';
 END IF;
 IF current_setting('fsync')<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='onboarding request journal requires fsync=on';
 END IF;
 PERFORM set_config('synchronous_commit','on',true);
 PERFORM pg_advisory_xact_lock(1936748897,1);
 SELECT * INTO op FROM partdist.shardpg_onboarding_operation WHERE operation_id=p_request::uuid;
 IF NOT FOUND THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='unknown onboarding operation UUID'; END IF;
 IF op.cluster_uuid::text IS DISTINCT FROM partdist.pg_raft_cluster_uuid() THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='onboarding operation belongs to another durable cluster';
 END IF;
 IF op.state='active' THEN
  step:='table_active';detail:=partdist.shardpg_onboarding_status(op.table_oid::regclass);RETURN NEXT;RETURN;
 END IF;
 IF op.state='activation_authorized' THEN
  step:='activation_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
   'hint','Retry shardpg.activate_table using this original table.');RETURN NEXT;RETURN;
 END IF;
 IF NOT EXISTS(SELECT 1 FROM partdist.shardpg_table_creation_receipt r
                WHERE r.operation_id=op.operation_id AND r.table_oid=op.table_oid
                  AND r.table_relfilenode=op.table_relfilenode AND r.cluster_uuid=op.cluster_uuid) THEN
  RAISE EXCEPTION USING ERRCODE='55000',
   MESSAGE='onboarding operation lacks its original committed logical-table creation receipt',
   HINT='Keep the table and original history. Legacy tables require a separately verified upgrade or logical rebuild.';
 END IF;
 -- This also checks the table OID/relfilenode, shard set, fence and original
 -- initial-placement identities before any follower work starts.
 IF op.state<>'awaiting_membership' THEN
  detail:=partdist.shardpg_onboarding_resume(op.operation_id);
  step:=coalesce(detail->>'state','initial_placement_pending');RETURN NEXT;RETURN;
 END IF;
 -- Only acquire a row lock after the initial-placement helper's standalone
 -- guard. A FOR UPDATE before that check would assign a top transaction XID.
 SELECT * INTO STRICT op FROM partdist.shardpg_onboarding_operation
  WHERE operation_id=p_request::uuid FOR UPDATE;
 PERFORM partdist.table_activation_manifest(op.operation_id);
 IF NOT EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=op.table_oid AND contype='c'
   AND NOT convalidated AND conname='shardpg_onboarding_write_fence'
   AND pg_get_expr(conbin,conrelid)='false')
    OR EXISTS(SELECT 1 FROM partdist.shardpg_onboarding_shard
              WHERE operation_id=op.operation_id AND stage<>'placement_admitted') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='onboarding initial admission or write fence is missing';
 END IF;

 -- Finish native MVCC initialization on all original placements first.
 -- Otherwise unrelated singleton promotion workers repeatedly try to recover
 -- an allocator that has not been initialized, while learner admission is
 -- already changing other groups. The original allocation UUID is the only
 -- initialization/retry identity, including after a lost coordinator reply.
 FOR s IN SELECT * FROM partdist.shardpg_onboarding_shard
           WHERE operation_id=op.operation_id AND mvcc_registration IS NULL ORDER BY shard_id LOOP
  BEGIN
   answer:=partdist.node_exec(s.placement_node,format(
    'SELECT partdist.pg_raft_mvcc_install_initial_receipt(%s,%L::uuid)::text',s.shard_id,s.allocation_request))::jsonb;
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
    error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
   answer:=NULL;
  END;
  IF answer->>'state' IS DISTINCT FROM 'registration_durable' OR answer->>'group_id' IS DISTINCT FROM s.shard_id::text THEN
   step:='mvcc_registration_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
    'shard_id',s.shard_id,'source_node',s.placement_node,'allocation_request',s.allocation_request,
    'result',answer,'sqlstate',error_code,'message',error_message,'detail',error_detail,'hint',error_hint,
    'retry_same_operation',true,'source_cleanup_allowed',false);
   RETURN NEXT;RETURN;
  END IF;
  UPDATE partdist.shardpg_onboarding_shard SET mvcc_registration=answer,updated_at=clock_timestamp()
   WHERE shard_id=s.shard_id AND operation_id=op.operation_id;
  step:='mvcc_registered';detail:=jsonb_build_object('operation_id',op.operation_id,'shard_id',s.shard_id,
   'source_node',s.placement_node,'allocation_request',s.allocation_request,'result',answer,
   'retry_same_operation',true,'source_cleanup_allowed',false);
  RETURN NEXT;RETURN;
 END LOOP;

 SELECT * INTO f FROM partdist.shardpg_onboarding_follower
  WHERE operation_id=op.operation_id AND stage<>'final_committed'
  ORDER BY shard_id,target_node LIMIT 1 FOR UPDATE;
 IF NOT FOUND THEN
  -- Decide from the committed Raft membership, not address registration or
  -- the number of journal rows. Never silently accept extra voters/learners.
  FOR s IN SELECT * FROM partdist.shardpg_onboarding_shard
             WHERE operation_id=op.operation_id ORDER BY shard_id LOOP
   -- Complete the immutable local tuple-layout metadata before asking the
   -- original placement to report itself as a physically recovered primary.
   -- The strict zero-prefix inventory retains its storage fence through this
   -- RPC transaction: a missing historical directory is never recreated.
   raw:=partdist.node_exec(s.placement_node,format(
    'SELECT CASE WHEN partdist.replay_schema_ready(local_oid) THEN true '
    'WHEN (partdist.partwal_verify_prefix_inventory(local_oid,0)->>''physical_max_plsn'')::bigint=0 '
    'THEN partdist.prepare_replay_schema(local_oid) ELSE false END::text '
    'FROM partdist.shard_identity WHERE global_shard_id=%s',s.shard_id));
   IF raw IS DISTINCT FROM 'true' THEN
    step:='initial_layout_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
     'shard_id',s.shard_id,'source_node',s.placement_node,
     'hint','Recover the original tuple-layout manifest and physical prefix; no primary route or voting membership was changed.');
    RETURN NEXT;RETURN;
   END IF;
   leader:=partdist.shardpg_onboarding_leader(op.operation_id,s.shard_id);
   IF leader IS NULL THEN
    step:='waiting_data_leader';detail:=jsonb_build_object('operation_id',op.operation_id,
     'shard_id',s.shard_id,'source_node',s.placement_node,
     'hint','The original layout is prepared. Wait for election and verified physical promotion; if this persists, inspect the data-group promotion logs and restore its committed quorum. Retry this same operation.');
    RETURN NEXT;RETURN;
   END IF;
   status:=partdist.node_exec(leader,format('SELECT partdist.pg_raft_membership_status(%s)::text',s.shard_id))::jsonb;
   allocation:=partdist.node_exec(s.placement_node,format(
    'SELECT partdist.pg_raft_group_allocation_status(%s,%s,%L::uuid)::text',
    s.shard_id,s.placement_node,s.allocation_request))::jsonb;
   IF allocation->>'state' IS DISTINCT FROM 'committed_projected'
      OR (allocation->>'control_index')::bigint IS DISTINCT FROM s.control_index
      OR status->>'generation' IS DISTINCT FROM (s.shard_id+1)::text THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='the original committed data-group allocation is unavailable or changed',
     DETAIL=jsonb_build_object('shard',s.shard_id,'allocation',allocation,'membership',status)::text,
     HINT='Retain the original group allocation and replicas; restore their matching committed control history.';
   END IF;
   SELECT to_jsonb(m) INTO route FROM partdist.partition_map m WHERE m.partition_id=s.shard_id::oid;
   IF status->>'role' IS DISTINCT FROM 'leader'
      OR status->>'leader_node' IS DISTINCT FROM leader::text
      OR route->>'primary_node' IS DISTINCT FROM leader::text
      OR route->>'primary_term' IS DISTINCT FROM status->>'current_term' THEN
    -- Data leaders report through their committed control log after the
    -- current-term and physical recovery barrier. Never synthesize a route
    -- from the original Citus placement or a stale SQL progress row.
    step:='initial_route_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
     'shard_id',s.shard_id,'allocation',allocation,'leader',leader,'membership',status,
     'route',route,'hint','Wait for the current verified data leader to report through the control quorum, then retry the same operation.');
    RETURN NEXT;RETURN;
   END IF;
   IF jsonb_typeof(status->'committed_voters') IS DISTINCT FROM 'array'
      OR jsonb_typeof(status->'learners') IS DISTINCT FROM 'array' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='shard membership response is incomplete';
   END IF;
   n:=jsonb_array_length(status->'committed_voters');
   voters:=ARRAY(SELECT value::integer FROM jsonb_array_elements_text(status->'committed_voters'));
   IF status->>'role' IS DISTINCT FROM 'leader' OR status->>'phase' IS DISTINCT FROM 'stable'
      OR status->'learners' IS DISTINCT FROM '[]'::jsonb OR n>op.requested_replicas+1
      OR NOT(status->'committed_voters' @> to_jsonb(ARRAY[s.placement_node])) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='unexpected shard membership during onboarding',
     DETAIL=jsonb_build_object('shard',s.shard_id,'membership',status)::text,
     HINT='Keep the existing operation and replicas; reconcile the actual committed membership before retrying.';
   END IF;
   IF n-1<>(SELECT count(*) FROM partdist.shardpg_onboarding_follower x
               WHERE x.operation_id=op.operation_id AND x.shard_id=s.shard_id AND x.stage='final_committed')
      OR EXISTS(SELECT 1 FROM jsonb_array_elements_text(status->'committed_voters') v
        WHERE v.value::integer<>s.placement_node AND NOT EXISTS(
         SELECT 1 FROM partdist.shardpg_onboarding_follower x
          WHERE x.operation_id=op.operation_id AND x.shard_id=s.shard_id
            AND x.target_node=v.value::integer AND x.stage='final_committed')) THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='committed voters do not match the original onboarding requests',
     DETAIL=jsonb_build_object('shard',s.shard_id,'membership',status)::text,
     HINT='Preserve all copies and reconcile their original membership request history.';
   END IF;
   IF n=op.requested_replicas+1 THEN
    -- FINAL is durable history, not a perpetual physical-readiness lease.
    -- A later ordinary election/restart may leave the original voter needing
    -- replay. Resume its exact recovery UUID even when all follower journal
    -- rows already say final_committed; do not strand table activation.
    IF EXISTS(SELECT FROM partdist.shardpg_onboarding_original_recovery r
      WHERE r.operation_id=op.operation_id AND r.shard_id=s.shard_id AND r.stage<>'restored') THEN
     answer:=partdist.shardpg_onboarding_recover_original(op.operation_id,s.shard_id);
     step:='original_replica_recovery';detail:=jsonb_build_object('operation_id',op.operation_id,
      'shard_id',s.shard_id,'result',answer,'retry_same_operation',true,'source_cleanup_allowed',false);
     RETURN NEXT;RETURN;
    END IF;
    target_status:=NULL;error_message:=NULL;
    BEGIN
     target_status:=partdist.node_exec(leader,format(
       'SELECT partdist.pg_raft_group_verify_replicas(%s)::text',s.shard_id))::jsonb;
    EXCEPTION WHEN OTHERS THEN
     GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
      error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
    END;
    IF target_status->>'state' IS DISTINCT FROM 'voting_replicas_verified'
       OR target_status->'committed_voters' IS DISTINCT FROM status->'committed_voters' THEN
     answer:=NULL;
     IF error_message LIKE '%original replica requires a verified replay baseline after demotion%'
        OR error_message LIKE '%leader physical recovery proof is incomplete%' THEN
      answer:=partdist.shardpg_onboarding_recover_original(op.operation_id,s.shard_id);
     ELSIF error_message LIKE '%已升主，不再回放别人的流%' THEN
      answer:=partdist.shardpg_onboarding_resume_replay(op.operation_id,s.shard_id,leader,status->'committed_voters');
     END IF;
     step:='replica_recovery_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
      'shard_id',s.shard_id,'proof',target_status,'original_recovery',answer,
      'sqlstate',error_code,'message',error_message,'detail',error_detail,'hint',error_hint,
      'retry_same_operation',true,'source_cleanup_allowed',false);
     RETURN NEXT;RETURN;
    END IF;
   END IF;
   IF n<op.requested_replicas+1 THEN
    SELECT m.node_id INTO target FROM partdist.node_map m
     JOIN pg_dist_node d ON d.nodename=m.hostname AND d.nodeport=m.port
      AND d.isactive AND d.hasmetadata AND d.metadatasynced AND d.noderole='primary'
     WHERE m.status='active' AND m.node_id<>current_setting('pg_raft.coordinator_node_id')::integer
       AND NOT(m.node_id=ANY(voters))
       AND NOT EXISTS(SELECT 1 FROM partdist.shardpg_onboarding_follower x
         WHERE x.operation_id=op.operation_id AND x.shard_id=s.shard_id AND x.target_node=m.node_id)
     ORDER BY m.node_id LIMIT 1;
    IF target IS NULL THEN
     RAISE EXCEPTION USING ERRCODE='55000',MESSAGE=format('no eligible target worker for shard %s',s.shard_id),
      HINT='Register and synchronize enough distinct workers, then retry this same onboarding operation.';
    END IF;
    source_ident:=partdist.pg_raft_registered_node_identity(leader);
    target_ident:=partdist.pg_raft_registered_node_identity(target);
    local_obs:=partdist.node_admission_observation();
    PERFORM partdist.node_admission_check_observation(local_obs,local_obs,'coordinator');
    source_obs:=partdist.node_exec(leader,'SELECT partdist.node_admission_observation()::text')::jsonb;
    PERFORM partdist.node_admission_check_observation(local_obs,source_obs,'onboarding source');
    target_obs:=partdist.node_exec(target,'SELECT partdist.node_admission_observation()::text')::jsonb;
    PERFORM partdist.node_admission_check_observation(local_obs,target_obs,'onboarding target');
    IF source_ident->>'state' IS DISTINCT FROM 'active'
       OR source_obs->'identity'->>'node_id' IS DISTINCT FROM leader::text
       OR source_obs->'identity'->>'incarnation' IS DISTINCT FROM source_ident->>'incarnation'
       OR source_obs->'identity'->>'system_identifier' IS DISTINCT FROM source_ident->>'system_identifier'
       OR source_obs->'nodes' IS DISTINCT FROM local_obs->'nodes'
       OR source_obs->'shards' IS DISTINCT FROM local_obs->'shards'
       OR target_ident->>'state' IS DISTINCT FROM 'active'
       OR target_obs->'identity'->>'node_id' IS DISTINCT FROM target::text
       OR target_obs->'identity'->>'incarnation' IS DISTINCT FROM target_ident->>'incarnation'
       OR target_obs->'identity'->>'system_identifier' IS DISTINCT FROM target_ident->>'system_identifier'
       OR target_obs->'nodes' IS DISTINCT FROM local_obs->'nodes'
       OR target_obs->'shards' IS DISTINCT FROM local_obs->'shards'
       OR ((target_obs->>'groups')::integer+
         CASE WHEN target_obs->'group_ids' @> jsonb_build_array(s.shard_id) THEN 0 ELSE 1 END)
          > (target_obs->>'max_groups')::integer THEN
     RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='onboarding target identity, metadata or capacity is not ready',
      DETAIL=jsonb_build_object('shard',s.shard_id,'target',target)::text,
      HINT='Repair the reported node identity, metadata synchronization or group capacity without replacing existing data.';
    END IF;
    INSERT INTO partdist.shardpg_onboarding_follower
      (operation_id,shard_id,source_node,target_node,source_identity,target_identity)
     VALUES(op.operation_id,s.shard_id,leader,target,source_ident,target_ident)
     RETURNING * INTO f;
    step:='follower_request_recorded';detail:=jsonb_build_object('operation_id',op.operation_id,
     'shard_id',s.shard_id,'source_node',leader,'target_node',target,
     'invitation',f.invitation,'promotion',f.promotion,
     'hint','Commit this standalone statement, then retry the same operation UUID.');
    RETURN NEXT;RETURN;
   END IF;
  END LOOP;
  step:='membership_ready';detail:=jsonb_build_object('operation_id',op.operation_id,
   'hint','Run shardpg.activate_table for the original table; activation rechecks routing, membership and every physical replica.');
  RETURN NEXT;RETURN;
 END IF;

 -- Reject identity changes even if an address is reused. The original source
 -- stays the baseline origin; a newer leader may drive verification/FINAL only.
 IF (partdist.pg_raft_registered_node_identity(f.source_node)-'ledger_commit_index')
       IS DISTINCT FROM (f.source_identity-'ledger_commit_index')
    OR (partdist.pg_raft_registered_node_identity(f.target_node)-'ledger_commit_index')
       IS DISTINCT FROM (f.target_identity-'ledger_commit_index') THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='onboarding source or target registered identity changed',
   DETAIL=jsonb_build_object('shard',f.shard_id,'source',f.source_node,'target',f.target_node)::text,
   HINT='Keep both copies and the original invitation; reconcile the node incarnation before retrying.';
 END IF;
 leader:=partdist.shardpg_onboarding_leader(op.operation_id,f.shard_id);
 IF leader IS NULL THEN
  step:='waiting_data_leader';detail:=jsonb_build_object('operation_id',op.operation_id,
   'shard_id',f.shard_id,'stage',f.stage,'source_node',f.source_node,'target_node',f.target_node,
   'invitation',f.invitation,'retry_same_operation',true,'source_cleanup_allowed',false,
   'hint','Wait for the original data group to recover and elect its leader; inspect membership, identity and endpoint connectivity before retrying this unchanged request.');
  RETURN NEXT;RETURN;
 END IF;
 -- Once a recovery UUID is recorded, resume that physical request before
 -- repeating the expensive all-voter readiness scan. A later election or
 -- barrier timeout cannot hide or replace the already-started operation.
 IF EXISTS(SELECT FROM partdist.shardpg_onboarding_original_recovery r
            WHERE r.operation_id=op.operation_id AND r.shard_id=f.shard_id AND r.stage<>'restored') THEN
  answer:=partdist.shardpg_onboarding_recover_original(op.operation_id,f.shard_id);
  step:='original_replica_recovery';detail:=jsonb_build_object('operation_id',op.operation_id,
   'shard_id',f.shard_id,'result',answer,'retry_same_operation',true,'source_cleanup_allowed',false);
  RETURN NEXT;RETURN;
 END IF;
 IF f.stage IN ('planned','mvcc_registered','invited','storage_prepared','baseline_committed','baseline_restored')
    AND leader<>f.source_node THEN
  -- The table is still fenced and both exact node identities were checked
  -- above. Restore its fixed baseline source through normal log catchup and
  -- the committed-voter election protocol. Never rewrite the source identity
  -- or invitation after an uncertain remote result. A transfer response alone
  -- authorizes no baseline work: the next call rediscovers the actual leader,
  -- and every following storage/membership endpoint retains its own checks.
  BEGIN
   raw:=partdist.node_exec(leader,format(
    'SELECT partdist.pg_raft_group_transfer_leader(%s,%s,10000)',f.shard_id,f.source_node));
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
    error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
   raw:=NULL;
  END;
  step:='baseline_source_leadership_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
   'shard_id',f.shard_id,'stage',f.stage,'source_node',f.source_node,'target_node',f.target_node,
   'observed_leader',leader,'invitation',f.invitation,'transfer_result',raw,
   'sqlstate',error_code,'message',error_message,'detail',error_detail,'hint',error_hint,
   'retry_same_operation',true,'source_cleanup_allowed',false);
  RETURN NEXT;RETURN;
 END IF;
 IF f.stage IN ('admitted','verified','joint_committed') THEN
  answer:=partdist.node_exec(f.target_node,format(
   'SELECT partdist.pg_raft_group_learner_admission_status(%s,%s,%L::uuid)::text',
   f.shard_id,f.source_node,f.invitation))::jsonb;
  IF answer->>'state' IS DISTINCT FROM 'admission_recorded' THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original learner admission receipt is unavailable';
  END IF;
 END IF;

 IF f.stage='planned' THEN
  SELECT * INTO STRICT s FROM partdist.shardpg_onboarding_shard
   WHERE operation_id=f.operation_id AND shard_id=f.shard_id;
  BEGIN
   -- Initialization belongs to the immutable CREATE placement, even when
   -- another committed voter now leads and supplies this learner's baseline.
   -- A learner-origin source has no original allocation receipt to observe.
   raw:=partdist.node_exec(s.placement_node,format(
    'SELECT partdist.pg_raft_mvcc_install_initial_receipt(%s,%L::uuid)::text',
    f.shard_id,s.allocation_request));
   answer:=raw::jsonb;
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
    error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
   answer:=NULL;
  END;
  IF answer->>'state' IS DISTINCT FROM 'registration_durable'
     OR answer->>'group_id' IS DISTINCT FROM f.shard_id::text THEN
   step:='mvcc_registration_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
    'shard_id',f.shard_id,'source_node',f.source_node,'target_node',f.target_node,
    'allocation_request',s.allocation_request,'invitation',f.invitation,
    'observation',answer,'sqlstate',error_code,'message',error_message,
    'detail',error_detail,'hint',error_hint,'retry_same_operation',true,'source_cleanup_allowed',false);
   RETURN NEXT;RETURN;
  END IF;
  UPDATE partdist.shardpg_onboarding_follower SET stage='mvcc_registered',
   last_result=answer,updated_at=clock_timestamp()
   WHERE operation_id=f.operation_id AND shard_id=f.shard_id AND target_node=f.target_node;
  step:='mvcc_registered';detail:=jsonb_build_object('operation_id',op.operation_id,
   'shard_id',f.shard_id,'source_node',f.source_node,'target_node',f.target_node,
   'allocation_request',s.allocation_request,'invitation',f.invitation,'result',answer,
   'retry_same_operation',true,'source_cleanup_allowed',false);
  RETURN NEXT;RETURN;
 END IF;
 CASE f.stage
 WHEN 'mvcc_registered' THEN
  target:=f.source_node;
  command:=format('SELECT to_jsonb(partdist.pg_raft_group_add_learner(%s,%s,%L::uuid))::text',
   f.shard_id,f.target_node,f.invitation);
  next_stage:='invited';
 WHEN 'invited' THEN
  target:=f.target_node;
  command:=format('SELECT partdist.prepare_learner_storage(%s,%s,%L::uuid)::text',
   f.shard_id,f.source_node,f.invitation);
  next_stage:='storage_prepared';
 WHEN 'storage_prepared' THEN
  target:=f.source_node;
  command:=format('SELECT partdist.pg_raft_group_prepare_learner_baseline(%s,%s,%L::uuid)::text',
   f.shard_id,f.target_node,f.invitation);
  next_stage:='baseline_committed';
 WHEN 'baseline_committed' THEN
  target:=f.target_node;
  command:=format('SELECT partdist.restore_learner_baseline(%s,%s,%L::uuid,120000)::text',
   f.shard_id,f.source_node,f.invitation);
  next_stage:='baseline_restored';
 WHEN 'baseline_restored' THEN
  target:=f.target_node;
  command:=format('SELECT partdist.pg_raft_group_admit_learner(%s,%s,%L::uuid)::text',
   f.shard_id,f.source_node,f.invitation);
  next_stage:='admitted';
 WHEN 'admitted' THEN
  target:=leader;
  command:=format('SELECT partdist.pg_raft_group_verify_learner(%s,%s)::text',f.shard_id,f.target_node);
  next_stage:='verified';
 WHEN 'verified' THEN
  target:=leader;
  command:=format('SELECT partdist.pg_raft_group_promote_learner(%s,%s,%L::uuid)::text',
   f.shard_id,f.target_node,f.promotion);
  next_stage:='joint_committed';
 WHEN 'joint_committed' THEN
  target:=leader;
  command:=format('SELECT partdist.pg_raft_group_finalize(%s,%L::uuid)::text',f.shard_id,f.promotion);
  next_stage:='final_committed';
 ELSE RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='invalid follower onboarding stage';
 END CASE;
 BEGIN
  raw:=partdist.node_exec(target,command);
 EXCEPTION WHEN OTHERS THEN
  GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
   error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
 END;
 -- A lost membership reply is resolved by observing the exact original
 -- request. A positive SQL return alone is not a committed configuration.
 IF f.stage IN ('verified','joint_committed') THEN
  BEGIN
   answer:=partdist.node_exec(leader,format(
    'SELECT partdist.pg_raft_group_membership_request_status(%s,%L::uuid)::text',
    f.shard_id,f.promotion))::jsonb;
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
    error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
  END;
  IF answer->>'target_node' IS DISTINCT FROM f.target_node::text OR answer->>'origin_event' IS DISTINCT FROM '2'
     OR (f.stage='verified' AND coalesce(answer->>'state','') NOT IN ('joint_committed','final_committed'))
     OR (f.stage='joint_committed' AND answer->>'state' IS DISTINCT FROM 'final_committed') THEN
   answer:=NULL;
  END IF;
 ELSIF f.stage='mvcc_registered' THEN
  IF raw ~ '^[1-9][0-9]*$' THEN answer:=jsonb_build_object('invitation_index',raw::bigint); END IF;
 ELSE
  BEGIN answer:=raw::jsonb; EXCEPTION WHEN OTHERS THEN answer:=NULL; END;
  IF (f.stage='invited' AND coalesce(answer->>'state','') NOT IN ('empty_schema_prepared','previously_admitted_storage'))
     OR (f.stage='storage_prepared' AND answer->>'state' IS DISTINCT FROM 'baseline_committed')
     OR (f.stage='baseline_committed' AND answer->>'state' IS DISTINCT FROM 'baseline_restored_nonvoting')
     OR (f.stage='baseline_restored' AND answer->>'state' IS DISTINCT FROM 'learner_admitted')
     OR (f.stage='admitted' AND answer->>'state' IS DISTINCT FROM 'learner_verified') THEN answer:=NULL; END IF;
 END IF;
 IF answer IS NULL THEN
  step:='pending';detail:=jsonb_build_object('operation_id',op.operation_id,'shard_id',f.shard_id,
   'source_node',f.source_node,'target_node',f.target_node,'stage',f.stage,
   'invitation',f.invitation,'promotion',f.promotion,'remote_reply',raw,
   'sqlstate',error_code,'message',error_message,'detail',error_detail,'hint',error_hint,
   'retry_same_operation',true,'source_cleanup_allowed',false);
  RETURN NEXT;RETURN;
 END IF;
 IF next_stage='final_committed' THEN
  BEGIN
   status:=nullif(partdist.node_exec(leader,format('SELECT partdist.pg_raft_membership_status(%s)::text',f.shard_id)),'')::jsonb;
   target_status:=nullif(partdist.node_exec(f.target_node,format('SELECT partdist.pg_raft_membership_status(%s)::text',f.shard_id)),'')::jsonb;
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
    error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
   status:=NULL;target_status:=NULL;
  END;
  IF status->>'role' IS DISTINCT FROM 'leader' OR status->>'phase' IS DISTINCT FROM 'stable'
     OR target_status->>'phase' IS DISTINCT FROM 'stable'
     OR status->'committed_voters' IS DISTINCT FROM target_status->'committed_voters'
     OR NOT(status->'committed_voters' @> to_jsonb(ARRAY[f.target_node]))
     OR target_status->>'local_voter' IS DISTINCT FROM 'true' THEN
   step:='final_configuration_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
    'shard_id',f.shard_id,'leader_status',status,'target_status',target_status,'request',answer,
    'stage','final_configuration_observation','sqlstate',error_code,'message',error_message,
    'detail',error_detail,'retry_same_operation',true,'source_cleanup_allowed',false,
    'hint','The final record may already be committed. Retry this same operation after the target catches up.');
   RETURN NEXT;RETURN;
  END IF;
  -- This independent RPC verifies the leader's committed/applied prefix and
  -- every current voter's physical replay position, not only membership.
  BEGIN
   target_status:=partdist.node_exec(leader,format(
    'SELECT partdist.pg_raft_group_verify_replicas(%s)::text',f.shard_id))::jsonb;
  EXCEPTION WHEN OTHERS THEN
   GET STACKED DIAGNOSTICS error_code=RETURNED_SQLSTATE,error_message=MESSAGE_TEXT,
    error_detail=PG_EXCEPTION_DETAIL,error_hint=PG_EXCEPTION_HINT;
   target_status:=NULL;
  END;
  IF target_status->>'state' IS DISTINCT FROM 'voting_replicas_verified'
     OR target_status->'committed_voters' IS DISTINCT FROM status->'committed_voters' THEN
   IF error_message LIKE '%original replica requires a verified replay baseline after demotion%'
      OR error_message LIKE '%leader physical recovery proof is incomplete%' THEN
    answer:=answer||jsonb_build_object('original_recovery',
     partdist.shardpg_onboarding_recover_original(op.operation_id,f.shard_id));
   ELSIF error_message LIKE '%已升主，不再回放别人的流%' THEN
    answer:=answer||jsonb_build_object('voter_replay',
     partdist.shardpg_onboarding_resume_replay(op.operation_id,f.shard_id,leader,status->'committed_voters'));
   END IF;
   step:='replica_recovery_pending';detail:=jsonb_build_object('operation_id',op.operation_id,
    'shard_id',f.shard_id,'request',answer,'proof',target_status,'sqlstate',error_code,
    'message',error_message,'detail',error_detail,'hint',error_hint,
    'retry_same_operation',true,'source_cleanup_allowed',false);
   RETURN NEXT;RETURN;
  END IF;
  answer:=answer||jsonb_build_object('replica_proof',target_status);
 END IF;
 UPDATE partdist.shardpg_onboarding_follower SET stage=next_stage,last_result=answer,updated_at=clock_timestamp()
  WHERE operation_id=f.operation_id AND shard_id=f.shard_id AND target_node=f.target_node;
 step:=next_stage;detail:=jsonb_build_object('operation_id',op.operation_id,'shard_id',f.shard_id,
  'source_node',f.source_node,'target_node',f.target_node,'invitation',f.invitation,
  'promotion',f.promotion,'result',answer,'retry_same_operation',true,'source_cleanup_allowed',false);
 RETURN NEXT;
END $fn$;
REVOKE ALL ON FUNCTION shardpg.resume_table_onboarding(text) FROM PUBLIC;

-- Internal worker protocol endpoints. The C implementation refuses operation
-- until a compatible, authenticated and durable admission provider is loaded.
CREATE OR REPLACE FUNCTION partdist.worker_create_begin(uuid) RETURNS void
AS '$libdir/pg_partdist', 'partdist_worker_create_begin' LANGUAGE C STRICT VOLATILE;
CREATE OR REPLACE FUNCTION partdist.worker_create_finish(uuid) RETURNS void
AS '$libdir/pg_partdist', 'partdist_worker_create_finish' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.worker_create_begin(uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.worker_create_finish(uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.worker_create_capabilities() RETURNS jsonb
AS '$libdir/pg_partdist', 'partdist_worker_create_capabilities' LANGUAGE C VOLATILE;
REVOKE ALL ON FUNCTION partdist.worker_create_capabilities() FROM PUBLIC;

-- PG-transactional half of an authenticated, committed DB_BIND. The control
-- provider is mandatory; old filesets cannot synthesize this identity.
CREATE TABLE IF NOT EXISTS partdist.managed_database_identity (
 singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
 database_uuid uuid NOT NULL, cluster_uuid uuid NOT NULL,
 database_oid oid NOT NULL, database_name name NOT NULL,
 node_id integer NOT NULL CHECK (node_id BETWEEN 1 AND 65534),
 system_identifier numeric(20,0) NOT NULL CHECK (system_identifier > 0),
 node_incarnation uuid NOT NULL, bind_request uuid NOT NULL,
 control_index bigint NOT NULL CHECK (control_index > 0),
 control_term bigint NOT NULL CHECK (control_term > 0)
);
REVOKE ALL ON TABLE partdist.managed_database_identity FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.verified_managed_database_binding(uuid)
RETURNS jsonb AS '$libdir/pg_partdist','partdist_verified_managed_database_binding'
LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.verified_managed_database_binding(uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.install_managed_database_binding(request uuid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE AS $dbbind$
DECLARE proof jsonb;
BEGIN
 proof := partdist.verified_managed_database_binding(request);
 INSERT INTO partdist.managed_database_identity(singleton,database_uuid,cluster_uuid,
   database_oid,database_name,node_id,system_identifier,node_incarnation,
   bind_request,control_index,control_term)
 VALUES (true,(proof->>'database')::uuid,(proof->>'cluster')::uuid,
   (proof->>'database_oid')::oid,current_database(),(proof->>'node_id')::integer,
   (proof->>'system_identifier')::numeric,(proof->>'node_incarnation')::uuid,
   request,(proof->>'control_index')::bigint,(proof->>'control_term')::bigint)
 ON CONFLICT (singleton) DO NOTHING;
 IF NOT EXISTS (SELECT 1 FROM partdist.managed_database_identity i WHERE i.singleton
   AND i.database_uuid=(proof->>'database')::uuid AND i.cluster_uuid=(proof->>'cluster')::uuid
   AND i.database_oid=(proof->>'database_oid')::oid AND i.database_name=current_database()
   AND i.node_id=(proof->>'node_id')::integer AND i.system_identifier=(proof->>'system_identifier')::numeric
   AND i.node_incarnation=(proof->>'node_incarnation')::uuid AND i.bind_request=request
   AND i.control_index=(proof->>'control_index')::bigint AND i.control_term=(proof->>'control_term')::bigint) THEN
  RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='managed database identity conflicts with existing history',
   HINT='Preserve this database and its original binding; use the verified recovery or retirement process.';
 END IF;
 RETURN proof;
END $dbbind$;
REVOKE ALL ON FUNCTION partdist.install_managed_database_binding(uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.dtx_driver_wire_decode(bytea)
RETURNS jsonb LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE
AS 'MODULE_PATHNAME', 'pg_partdist_dtx_driver_wire_decode';
CREATE OR REPLACE FUNCTION partdist.partwal_append_dtx_driver(oid, bytea)
RETURNS bigint LANGUAGE C VOLATILE STRICT PARALLEL UNSAFE
AS 'MODULE_PATHNAME', 'pg_partdist_partwal_append_dtx_driver';
REVOKE ALL ON FUNCTION partdist.partwal_append_dtx_driver(oid, bytea) FROM PUBLIC;

-- This row is inserted only inside the worker's original physical CREATE
-- transaction. It proves neither current authorization nor complete history.
CREATE TABLE IF NOT EXISTS partdist.shardpg_worker_creation_receipt (
    operation uuid PRIMARY KEY,
    cluster uuid NOT NULL,
    database_uuid uuid NOT NULL,
    allocation uuid NOT NULL,
    source_incarnation uuid NOT NULL,
    target_incarnation uuid NOT NULL,
    shard_id bigint NOT NULL,
    data_group bigint NOT NULL,
    group_generation bigint NOT NULL,
    local_incarnation bigint NOT NULL,
    source_system_identifier bigint NOT NULL,
    target_system_identifier bigint NOT NULL,
    control_index bigint NOT NULL,
    control_term bigint NOT NULL,
    -- high 32 bits: source node; low 32 bits: target node
    node_pair bigint NOT NULL,
    database_oid oid NOT NULL,
    relation_oid oid NOT NULL,
    tablespace_oid oid NOT NULL,
    locator_database_oid oid NOT NULL,
    relfilenumber oid NOT NULL,
    control_digest bytea NOT NULL CHECK (octet_length(control_digest) = 32),
    source_principal text NOT NULL,
    source_session_role text NOT NULL,
    creation_xid xid NOT NULL,
    source_auth_method integer NOT NULL CHECK (source_auth_method IN (1,2)),
    schema_name text NOT NULL,
    relation_name text NOT NULL
);
REVOKE ALL ON partdist.shardpg_worker_creation_receipt FROM PUBLIC;

-- Native image evidence is not participant/decision authorization.
CREATE OR REPLACE FUNCTION partdist.native_prepared_proof(text)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS 'MODULE_PATHNAME', 'partdist_native_prepared_proof';
REVOKE ALL ON FUNCTION partdist.native_prepared_proof(text) FROM PUBLIC;

-- Driver indexes are rebuildable projections. Neither these rows nor the
-- pure transition helper grant a vote, a decision, visibility or cleanup.
CREATE OR REPLACE FUNCTION partdist.partwal_read_dtx_driver_required(
 oid,bigint,integer,integer,bytea)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS 'MODULE_PATHNAME','pg_partdist_partwal_read_dtx_driver_required';
REVOKE ALL ON FUNCTION partdist.partwal_read_dtx_driver_required(oid,bigint,integer,integer,bytea) FROM PUBLIC;

CREATE TABLE IF NOT EXISTS partdist.dtx_driver_replay (
 coord_gsid bigint PRIMARY KEY CHECK(coord_gsid>0),
 local_oid oid NOT NULL,
 cluster_uuid uuid NOT NULL,
 database_uuid uuid NOT NULL,
 generation bigint NOT NULL CHECK(generation>0),
 plsn bigint NOT NULL DEFAULT 0 CHECK(plsn>=0)
);
CREATE TABLE IF NOT EXISTS partdist.dtx_driver_state (
 coord_gsid bigint NOT NULL CHECK(coord_gsid>0),
 gxid bigint NOT NULL UNIQUE CHECK(gxid>0),
 state jsonb NOT NULL CHECK(jsonb_typeof(state)='object'),
 updated_plsn bigint NOT NULL CHECK(updated_plsn>0),
 PRIMARY KEY(coord_gsid,gxid)
);
REVOKE ALL ON partdist.dtx_driver_replay,partdist.dtx_driver_state FROM PUBLIC;

-- Deterministic validation only. Inputs to this helper are not evidence of
-- committed history. The actual replayer below reads the native committed
-- RDL and verifies exact physical ParWAL before projecting any transition.
CREATE OR REPLACE FUNCTION partdist.dtx_driver_transition(
 p_state jsonb,p_frame bytea,p_plsn bigint)
RETURNS jsonb LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,partdist AS $driver$
DECLARE j jsonb; m jsonb; k integer; wire text; slot text; old jsonb; branch jsonb;
 excluded text[]:=ARRAY['kind','digest','seal','native_xid','prepare_evidence','verdict','commit_ts','participants'];
BEGIN
 IF p_frame IS NULL OR coalesce(p_plsn,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='driver transition requires a frame and positive physical position';
 END IF;
 j:=partdist.dtx_driver_wire_decode(p_frame); k:=(j->>'kind')::integer;
 wire:=encode(p_frame,'hex');
 IF p_state IS NOT NULL THEN
  IF jsonb_typeof(p_state) IS DISTINCT FROM 'object'
     OR NOT(p_state ?& ARRAY['manifest','manifest_frame','manifest_plsn','votes','choice','terminal'])
     OR (SELECT count(*) FROM jsonb_object_keys(p_state))<>6
     OR jsonb_typeof(p_state->'manifest') IS DISTINCT FROM 'object'
     OR jsonb_typeof(p_state->'votes') IS DISTINCT FROM 'object'
     OR jsonb_typeof(p_state->'choice') NOT IN ('object','null')
     OR jsonb_typeof(p_state->'terminal') NOT IN ('object','null')
     OR coalesce((p_state->>'manifest_plsn')::bigint,0)<=0 THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver projection state is incomplete or malformed';
  END IF;
  m:=partdist.dtx_driver_wire_decode(decode(p_state->>'manifest_frame','hex'));
  IF m->>'kind' IS DISTINCT FROM '7' OR m IS DISTINCT FROM p_state->'manifest' THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver projection differs from its original canonical participant set';
  END IF;
 END IF;
 IF k=7 THEN
  IF NOT EXISTS(SELECT FROM jsonb_array_elements(j->'participants') b
                CROSS JOIN LATERAL jsonb_array_elements(b->'shards') s
                WHERE s=(j->'coordinator_group')) THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver participant set does not contain its coordinator shard';
  END IF;
  IF p_state IS NOT NULL THEN
   IF p_state->>'manifest_frame' IS DISTINCT FROM wire THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver participant set changed after sealing';
   END IF;
   RETURN p_state;
  END IF;
  RETURN jsonb_build_object('manifest',j,'manifest_frame',wire,'manifest_plsn',p_plsn,
                            'votes','{}'::jsonb,'choice',NULL,'terminal',NULL);
 END IF;
 IF p_state IS NULL OR jsonb_typeof(p_state)<>'object'
    OR jsonb_typeof(p_state->'manifest') IS DISTINCT FROM 'object'
    OR jsonb_typeof(p_state->'votes') IS DISTINCT FROM 'object' THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver record has no original sealed participant set';
 END IF;
 m:=p_state->'manifest';
 IF j->'seal' IS DISTINCT FROM m->'digest' OR (j-excluded) IS DISTINCT FROM (m-excluded) THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver record identity or seal differs from its original participant set';
 END IF;
 IF k=8 THEN
  branch:=j->'participants'->0;
  SELECT (ordinality-1)::text INTO slot
   FROM jsonb_array_elements(m->'participants') WITH ORDINALITY b(value,ordinality)
   WHERE value=branch;
  IF slot IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared vote does not match an original complete branch identity';
  END IF;
  old:=p_state->'votes'->slot;
  IF old IS NOT NULL THEN
   IF old->>'frame' IS DISTINCT FROM wire THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared vote changed its original native transaction or evidence';
   END IF;
   RETURN p_state;
  END IF;
  IF p_state->'choice'<>'null'::jsonb OR p_state->'terminal'<>'null'::jsonb THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='new prepared vote follows an already chosen outcome';
  END IF;
  RETURN jsonb_set(p_state,ARRAY['votes',slot],jsonb_build_object(
     'frame',wire,'plsn',p_plsn,'native_xid',j->'native_xid','evidence',j->'prepare_evidence'),true);
 ELSIF k=9 THEN
  old:=p_state->'choice';
  IF old<>'null'::jsonb THEN
   IF old->>'frame' IS DISTINCT FROM wire THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver COMMIT choice changed its original bytes';
   END IF;
   RETURN p_state;
  END IF;
  IF p_state->'terminal'<>'null'::jsonb OR
     (SELECT count(*) FROM jsonb_object_keys(p_state->'votes'))<>jsonb_array_length(m->'participants') THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver COMMIT choice requires every original prepared branch and no terminal outcome';
  END IF;
  RETURN jsonb_set(p_state,'{choice}',jsonb_build_object('frame',wire,'plsn',p_plsn));
 ELSIF k=10 THEN
  old:=p_state->'terminal';
  IF old<>'null'::jsonb THEN
   IF old->>'frame' IS DISTINCT FROM wire THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver terminal decision changed its verdict or timestamp';
   END IF;
   RETURN p_state;
  END IF;
  IF ((j->>'verdict')::integer=1 AND p_state->'choice'='null'::jsonb)
     OR ((j->>'verdict')::integer=2 AND p_state->'choice'<>'null'::jsonb) THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver terminal decision contradicts its irreversible COMMIT choice';
  END IF;
  RETURN jsonb_set(p_state,'{terminal}',jsonb_build_object(
        'frame',wire,'plsn',p_plsn,'verdict',j->'verdict','commit_ts',j->'commit_ts'));
 END IF;
 RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='unsupported driver transition';
END $driver$;
REVOKE ALL ON FUNCTION partdist.dtx_driver_transition(jsonb,bytea,bigint) FROM PUBLIC;

-- Cursor, complete branch set, votes and outcome are one SQL transaction.
-- A PostgreSQL rollback loses only this projection; the committed native
-- RDL/ParWAL prefix remains its sole reconstruction source. Decision writers
-- must still establish a fresh quorum and verify original records, rather
-- than treating a SQL row or an absent row as decision authority.
CREATE OR REPLACE FUNCTION partdist.dtx_driver_reindex_committed(
 p_coord bigint,p_oid oid,p_upto bigint)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $driver$
DECLARE membership jsonb; binding jsonb; cursor_row partdist.dtx_driver_replay;
 r record; j jsonb; previous jsonb; next_state jsonb; from_plsn bigint; xid bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='driver recovery requires the internal administrator';
 END IF;
 IF coalesce(p_coord,0)<=0 OR p_oid IS NULL OR p_upto IS NULL OR p_upto<0
    OR NOT EXISTS(SELECT FROM partdist.shard_identity WHERE global_shard_id=p_coord AND local_oid=p_oid)
    OR p_upto>partdist.pg_raft_group_committed_plsn(p_coord) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='driver recovery requires the exact shard and native committed prefix';
 END IF;
 membership:=partdist.pg_raft_membership_status(p_coord);
 binding:=partdist.pg_raft_recovery_database_binding();
 IF membership IS NULL OR membership->>'group_id' IS DISTINCT FROM p_coord::text
    OR coalesce((membership->>'generation')::bigint,0)<=0 OR membership->>'cluster_uuid' IS NULL
    OR binding->>'database' IS NULL OR binding->>'cluster' IS DISTINCT FROM membership->>'cluster_uuid'
    OR (binding->>'database_oid')::oid IS DISTINCT FROM
       (SELECT oid FROM pg_database WHERE datname=current_database()) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='driver recovery native group or managed database identity is unavailable';
 END IF;
 INSERT INTO partdist.dtx_driver_replay(coord_gsid,local_oid,cluster_uuid,database_uuid,generation)
  VALUES(p_coord,p_oid,(binding->>'cluster')::uuid,(binding->>'database')::uuid,(membership->>'generation')::bigint)
  ON CONFLICT DO NOTHING;
 SELECT * INTO STRICT cursor_row FROM partdist.dtx_driver_replay WHERE coord_gsid=p_coord FOR UPDATE;
 IF cursor_row.local_oid<>p_oid OR cursor_row.cluster_uuid<>(binding->>'cluster')::uuid
    OR cursor_row.database_uuid<>(binding->>'database')::uuid
    OR cursor_row.generation<>(membership->>'generation')::bigint OR cursor_row.plsn>p_upto THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver recovery cursor identity or progress conflicts with native history';
 END IF;
 from_plsn:=cursor_row.plsn;
 IF from_plsn=p_upto THEN RETURN; END IF;
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_data(p_coord,from_plsn,p_upto) ORDER BY plsn LOOP
  j:=partdist.partwal_read_dtx_driver_required(p_oid,r.plsn,r.info,r.flags,decode(r.record_hex,'hex'));
  IF j IS NULL THEN CONTINUE; END IF;
  IF j->>'coordinator_group' IS DISTINCT FROM p_coord::text
     OR j->>'generation' IS DISTINCT FROM cursor_row.generation::text
     OR j->>'cluster_uuid' IS DISTINCT FROM replace(cursor_row.cluster_uuid::text,'-','')
     OR j->>'database_uuid' IS DISTINCT FROM replace(cursor_row.database_uuid::text,'-','') THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver frame belongs to another native group generation or database';
  END IF;
  xid:=(j->>'gxid')::bigint;
  SELECT state INTO previous FROM partdist.dtx_driver_state WHERE coord_gsid=p_coord AND gxid=xid FOR UPDATE;
  next_state:=partdist.dtx_driver_transition(previous,decode(r.record_hex,'hex'),r.plsn);
  INSERT INTO partdist.dtx_driver_state(coord_gsid,gxid,state,updated_plsn)
   VALUES(p_coord,xid,next_state,r.plsn)
   ON CONFLICT(coord_gsid,gxid) DO UPDATE SET state=EXCLUDED.state,updated_plsn=EXCLUDED.updated_plsn;
 END LOOP;
 UPDATE partdist.dtx_driver_replay SET plsn=p_upto WHERE coord_gsid=p_coord;
END $driver$;
REVOKE ALL ON FUNCTION partdist.dtx_driver_reindex_committed(bigint,oid,bigint) FROM PUBLIC;

-- Complete original driver manifest, read inside the held native GXACT.
-- A NULL expected seal is diagnostic only. This does not authorize a vote.
CREATE OR REPLACE FUNCTION partdist.native_prepared_driver_proof(text,bytea DEFAULT NULL)
RETURNS jsonb LANGUAGE C VOLATILE PARALLEL UNSAFE
AS 'MODULE_PATHNAME', 'partdist_native_prepared_driver_proof';
REVOKE ALL ON FUNCTION partdist.native_prepared_driver_proof(text,bytea) FROM PUBLIC;

-- A positive immutable fact is read back from the complete native committed
-- prefix, not from the replay cursor or SQL projection. Absence remains an
-- observation of this replica; a decision writer must establish its fresh
-- quorum and settle captured history before using the returned bound.
CREATE OR REPLACE FUNCTION partdist.dtx_driver_inspect_committed(p_coord bigint,p_xid bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $driver$
DECLARE membership jsonb; binding jsonb; local_oid oid; bound bigint; r record;
 j jsonb; state jsonb; legacy boolean:=false; d record;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='committed driver inspection requires the internal administrator';
 END IF;
 IF coalesce(p_coord,0)<=0 OR coalesce(p_xid,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='driver inspection requires positive coordinator and transaction identifiers';
 END IF;
 membership:=partdist.pg_raft_membership_status(p_coord);
 binding:=partdist.pg_raft_recovery_database_binding();
 SELECT si.local_oid INTO local_oid FROM partdist.shard_identity si WHERE si.global_shard_id=p_coord;
 IF membership IS NULL OR membership->>'group_id' IS DISTINCT FROM p_coord::text
    OR coalesce((membership->>'generation')::bigint,0)<=0 OR local_oid IS NULL
    OR binding->>'database' IS NULL OR binding->>'cluster' IS DISTINCT FROM membership->>'cluster_uuid'
    OR (binding->>'database_oid')::oid IS DISTINCT FROM (SELECT oid FROM pg_database WHERE datname=current_database()) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='committed driver inspection native group or database identity is unavailable';
 END IF;
 bound:=partdist.pg_raft_group_committed_plsn(p_coord);
 IF bound IS NULL OR bound<0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='committed driver inspection cannot determine its native log boundary';
 END IF;
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_dtx(p_coord,0,bound) ORDER BY plsn LOOP
  IF r.info BETWEEN 1 AND 6 THEN
   SELECT * INTO d FROM partdist.partwal_read_dtx_record_required(local_oid,r.plsn,r.info,r.flags,decode(r.record_hex,'hex'));
   IF d.dtxid=p_xid AND d.coord_gsid=p_coord AND d.kind IN (2,5,6) THEN legacy:=true; END IF;
  ELSE
   j:=partdist.partwal_read_dtx_driver_required(local_oid,r.plsn,r.info,r.flags,decode(r.record_hex,'hex'));
   IF j IS NULL OR j->>'coordinator_group' IS DISTINCT FROM p_coord::text
      OR j->>'generation' IS DISTINCT FROM membership->>'generation'
      OR j->>'cluster_uuid' IS DISTINCT FROM replace(binding->>'cluster','-','')
      OR j->>'database_uuid' IS DISTINCT FROM replace(binding->>'database','-','') THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='committed driver frame differs from its original native identity';
   END IF;
   IF j->>'gxid'=p_xid::text THEN
    state:=partdist.dtx_driver_transition(state,decode(r.record_hex,'hex'),r.plsn);
   END IF;
  END IF;
 END LOOP;
 IF state IS NOT NULL AND legacy THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='transaction history mixes legacy and sealed-driver decisions';
 END IF;
 RETURN jsonb_build_object('coordinator',p_coord,'gxid',p_xid,'generation',membership->'generation',
   'cluster',binding->'cluster','database',binding->'database','committed_plsn',bound,
   'driver_state',state,'legacy_outcome',legacy,'absence_authoritative',false);
END $driver$;
REVOKE ALL ON FUNCTION partdist.dtx_driver_inspect_committed(bigint,bigint) FROM PUBLIC;

-- Hold native completion exclusion across commands in an explicit verifier
-- transaction. Commit/abort/disconnect releases only the verification scope;
-- the original prepared transaction remains. No Raft vote is authorized.
CREATE OR REPLACE FUNCTION partdist.native_prepared_scope_proof(text)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_native_prepared_scope_proof';
CREATE OR REPLACE FUNCTION partdist.native_prepared_driver_scope_proof(text,bytea)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_native_prepared_driver_scope_proof';
CREATE OR REPLACE FUNCTION partdist.native_prepared_scope_held(text,text)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_native_prepared_scope_held';
REVOKE ALL ON FUNCTION partdist.native_prepared_scope_proof(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.native_prepared_driver_scope_proof(text,bytea) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.native_prepared_scope_held(text,text) FROM PUBLIC;

-- Exact original participant branch, including non-driver native GIDs.
-- The driver-only API retains its stricter driver-role contract.
CREATE OR REPLACE FUNCTION partdist.native_prepared_branch_proof(text,bytea DEFAULT NULL)
RETURNS jsonb LANGUAGE C VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_native_prepared_branch_proof';
CREATE OR REPLACE FUNCTION partdist.native_prepared_branch_scope_proof(text,bytea)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_native_prepared_branch_scope_proof';
REVOKE ALL ON FUNCTION partdist.native_prepared_branch_proof(text,bytea) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.native_prepared_branch_scope_proof(text,bytea) FROM PUBLIC;

-- No SQL registration/vote row supplies a preparation receipt. Every byte
-- below is read from the original committed native RDL and exact ParWAL.
CREATE OR REPLACE FUNCTION partdist.native_clog_prepare_sync(oid,bigint,bigint,bigint)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','pg_partdist_native_clog_prepare_sync';
REVOKE ALL ON FUNCTION partdist.native_clog_prepare_sync(oid,bigint,bigint,bigint) FROM PUBLIC;

-- Locate the ORIGINAL physical writer by its retained logical PREPARE and
-- native XID, never by the current Raft node number or Citus configuration.
-- This is only a locator: callers still verify the complete writer prefix,
-- physical PREPARE, native image/manifest and persistent shard outcome.
CREATE OR REPLACE FUNCTION partdist.native_branch_physical_transport(
 p_group bigint,p_xid bigint,p_coord bigint,p_native_xid numeric)
RETURNS bigint LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $transport$
DECLARE local_oid oid; bound bigint; r record; d record; writer bigint; found_writer bigint;
 native_low bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='physical prepared writer lookup requires the internal administrator';
 END IF;
 IF p_group IS NULL OR p_group<=0 OR p_xid IS NULL OR p_xid<=0 OR p_coord IS NULL OR p_coord<=0
    OR p_native_xid IS NULL OR p_native_xid<3 OR p_native_xid<>trunc(p_native_xid) THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='physical prepared writer lookup requires the complete original transaction identity';
 END IF;
 native_low:=mod(p_native_xid,4294967296)::bigint;
 IF native_low<3 THEN RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='physical prepared writer has no normal native transaction id'; END IF;
 SELECT si.local_oid INTO local_oid FROM partdist.shard_identity si WHERE si.global_shard_id=p_group;
 bound:=partdist.pg_raft_group_committed_plsn(p_group);
 IF local_oid IS NULL OR coalesce(bound,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='physical prepared writer has no recovered local committed prefix';
 END IF;
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_prepare_candidates(p_group,0,bound) ORDER BY plsn LOOP
  IF r.flags<>8 OR r.info<>1 THEN CONTINUE; END IF;
  writer:=(r.descriptor->>'gxid')::bigint;
  IF writer IS NULL OR writer<=0 OR (writer & 281474976710655)<>native_low THEN CONTINUE; END IF;
  SELECT * INTO d FROM partdist.partwal_read_dtx_record_required(local_oid,r.plsn,r.info,r.flags,decode(r.record_hex,'hex'));
  IF d.kind IS DISTINCT FROM 1 OR d.dtxid IS DISTINCT FROM p_xid OR d.coord_gsid IS DISTINCT FROM p_coord THEN CONTINUE; END IF;
  IF partdist.pg_raft_verify_committed_parwal(local_oid,r.plsn,
       (r.descriptor->>'orig_lsn')::pg_lsn,(r.descriptor->>'rmid')::integer,
       r.info,r.flags,writer,decode(r.record_hex,'hex')) IS DISTINCT FROM r.plsn THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='original physical prepared writer differs from its exact committed record';
  END IF;
  IF found_writer IS NOT NULL AND found_writer<>writer THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='original native preparation has conflicting physical writer namespaces';
  END IF;
  found_writer:=writer;
 END LOOP;
 IF found_writer IS NULL THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='original native preparation has no matching committed physical writer',
   DETAIL=format('group=%s transaction=%s coordinator=%s native_xid=%s',p_group,p_xid,p_coord,p_native_xid),
   HINT='Retain the original native prepared transaction and restore its exact RDL/ParWAL preparation prefix; do not derive a replacement writer from the current node number.';
 END IF;
 RETURN found_writer;
END $transport$;
REVOKE ALL ON FUNCTION partdist.native_branch_physical_transport(bigint,bigint,bigint,numeric) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.native_driver_shard_prepared(
 p_group bigint,p_xid bigint,p_coord bigint,p_transport bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $vote$
DECLARE local_oid oid; bound bigint; r record; d record; descriptor jsonb;
 identity jsonb; sxid bigint; sts bigint; prepared_at bigint; marker_at bigint;
 saw_data boolean:=false; kind integer; native_rmid integer;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='native driver prepare verification requires the internal administrator';
 END IF;
 IF coalesce(p_group,0)<=0 OR coalesce(p_xid,0)<=0 OR coalesce(p_coord,0)<=0 OR coalesce(p_transport,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='native driver prepare requires its complete original writer identity';
 END IF;
 SELECT si.local_oid INTO local_oid FROM partdist.shard_identity si WHERE si.global_shard_id=p_group;
 bound:=partdist.pg_raft_group_committed_plsn(p_group);
 IF local_oid IS NULL OR coalesce(bound,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='driver shard has no recoverable original committed prepare prefix';
 END IF;
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_writer_records(p_group,0,bound,p_transport) ORDER BY plsn LOOP
  descriptor:=r.descriptor;
  IF (descriptor->>'partition_lsn')::bigint IS DISTINCT FROM r.plsn
     OR (descriptor->>'gxid')::bigint IS DISTINCT FROM p_transport
     OR (descriptor->>'info')::integer IS DISTINCT FROM r.info
     OR (descriptor->>'flags')::integer IS DISTINCT FROM r.flags
     OR descriptor->>'orig_lsn' IS NULL OR descriptor->>'rmid' IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver prepare descriptor differs from its original physical writer';
  END IF;
  native_rmid:=(descriptor->>'rmid')::integer;
  -- DATA is verified too: a readable marker cannot attest missing bytes.
  IF partdist.pg_raft_verify_committed_parwal(local_oid,r.plsn,
       (descriptor->>'orig_lsn')::pg_lsn,native_rmid,r.info,r.flags,p_transport,decode(r.record_hex,'hex'))
       IS DISTINCT FROM r.plsn THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver prepare ParWAL differs from its original committed descriptor';
  END IF;
  IF (r.flags & 1)<>0 THEN
   IF marker_at IS NOT NULL THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver wrote data after its physical PREPARE marker';
   END IF;
   saw_data:=true;
  ELSIF r.flags=8 THEN
   SELECT * INTO d FROM partdist.partwal_read_dtx_record_required(local_oid,r.plsn,r.info,r.flags,decode(r.record_hex,'hex'));
   IF d.kind IS DISTINCT FROM 1 OR d.dtxid IS DISTINCT FROM p_xid OR d.coord_gsid IS DISTINCT FROM p_coord THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver writer contains another transaction marker or an already chosen outcome';
   END IF;
   IF marker_at IS NOT NULL THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver logical PREPARE followed its physical preparation';
   END IF;
   prepared_at:=r.plsn;
  ELSIF r.flags=2 THEN
   kind:=r.info & 112;
   IF native_rmid<>1 OR kind<>16 OR prepared_at IS NULL THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver has a terminal or unordered physical transaction marker';
   END IF;
   identity:=partdist.prepared_marker_identity(decode(r.record_hex,'hex'));
   IF identity IS NULL THEN
    sts:=partdist.readonly_marker_start(decode(r.record_hex,'hex'));
    IF sts IS NULL OR saw_data THEN
     RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver physical PREPARE has no complete shard identity';
    END IF;
    identity:=jsonb_build_object('sxid',0,'start_ts',sts);
   END IF;
   IF marker_at IS NOT NULL AND (sxid<>(identity->>'sxid')::bigint OR sts<>(identity->>'start_ts')::bigint) THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver has conflicting physical preparation identities';
   END IF;
   sxid:=(identity->>'sxid')::bigint;sts:=(identity->>'start_ts')::bigint;marker_at:=r.plsn;
  ELSE
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver writer contains an unsupported prepare record';
  END IF;
 END LOOP;
 IF prepared_at IS NULL OR marker_at IS NULL OR sxid IS NULL OR sts IS NULL
    OR (sxid=0 AND saw_data) OR
       (sxid<>0 AND NOT partdist.native_clog_prepare_sync(local_oid,sxid,p_xid,sts)) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='driver data, preparation markers and persistent prepared state do not agree',
   DETAIL=format('group=%s local_oid=%s committed_plsn=%s logical_prepare=%s physical_prepare=%s sxid=%s start_ts=%s',
                  p_group,local_oid,bound,prepared_at,marker_at,sxid,sts);
 END IF;
 RETURN jsonb_build_object('group',p_group,'local_oid',local_oid,'committed_plsn',bound,
   'logical_prepare_plsn',prepared_at,'physical_prepare_plsn',marker_at,'sxid',sxid,'start_ts',sts);
END $vote$;
REVOKE ALL ON FUNCTION partdist.native_driver_shard_prepared(bigint,bigint,bigint,bigint) FROM PUBLIC;

-- Called only on a private identity-bound source connection in an explicit
-- transaction. Its native GXACT stays held while the coordinator writes the
-- exact prepared vote. The original driver seal is produced by the native
-- authorized AtPrepare path; this function cannot register a replacement.
CREATE OR REPLACE FUNCTION partdist.native_prepared_branch_vote_source(p_gid text,p_seal bytea)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $vote$
DECLARE observed jsonb; manifest jsonb; node jsonb; binding jsonb; native jsonb;
 branch jsonb; group_id bigint; receipt jsonb; receipts jsonb:='[]';
 transport bigint; original_xid numeric; protocol jsonb; original_transport bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='participant prepared source requires the internal administrator';
 END IF;
 IF p_gid IS NULL OR p_seal IS NULL OR octet_length(p_seal)<>32 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='prepared branch source requires its original GID and 32-byte seal';
 END IF;
 protocol:=partdist.dtx_driver_protocol_status();
 IF protocol->>'native_prepared_finish_ready' IS DISTINCT FROM 'true'
    OR protocol->>'native_prepared_finish_policy_version' IS DISTINCT FROM '1' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='prepared participant requires its installed native finish verifier',
   HINT='Use matching PostgreSQL 0023/0024 patches and preloaded pg_partdist. A temporary image hold or an optional hook cannot protect this original PREPARE after the receipt is persisted.';
 END IF;
 observed:=partdist.native_prepared_branch_scope_proof(p_gid,p_seal);
 manifest:=observed->'manifest';native:=observed->'native';
 branch:=manifest->'participants'->((observed->>'branch_index')::integer);
 IF jsonb_typeof(branch) IS DISTINCT FROM 'object' THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native prepared source has no unique original participant branch';
 END IF;
 node:=partdist.pg_raft_node_identity_status();binding:=partdist.pg_raft_recovery_database_binding();
 IF node->>'state' IS DISTINCT FROM 'active' OR binding->>'database' IS NULL
    OR node->>'node_id' IS DISTINCT FROM branch->>'node'
    OR node->>'system_identifier' IS DISTINCT FROM native->>'system_identifier'
    OR replace(node->>'incarnation','-','') IS DISTINCT FROM branch->>'incarnation'
    OR replace(node->>'cluster_uuid','-','') IS DISTINCT FROM manifest->>'cluster_uuid'
    OR replace(binding->>'database','-','') IS DISTINCT FROM manifest->>'database_uuid'
    OR native->>'database_oid' IS DISTINCT FROM binding->>'database_oid'
    OR current_setting('fsync')<>'on' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='prepared participant source native node or database identity is unavailable or changed';
 END IF;
 IF branch->>'gid' IS DISTINCT FROM p_gid OR branch->>'node' IS DISTINCT FROM node->>'node_id'
    OR branch->>'database_oid' IS DISTINCT FROM native->>'database_oid' THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native prepared source differs from its original participant branch';
 END IF;
 original_xid:=(native->>'full_xid')::numeric;
 IF jsonb_array_length(branch->'shards')>0 THEN
  FOR group_id IN SELECT value::text::bigint FROM jsonb_array_elements(branch->'shards') LOOP
   transport:=partdist.native_branch_physical_transport(group_id,(manifest->>'gxid')::bigint,
     (manifest->>'coordinator_group')::bigint,original_xid);
   IF original_transport IS NOT NULL AND original_transport<>transport THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='one original native branch has inconsistent physical writer namespaces across its shards';
   END IF;
   original_transport:=transport;
   receipt:=partdist.native_driver_shard_prepared(group_id,(manifest->>'gxid')::bigint,
     (manifest->>'coordinator_group')::bigint,transport);
   receipts:=receipts||jsonb_build_array(receipt);
  END LOOP;
 END IF;
 IF partdist.native_prepared_scope_held(p_gid,native->>'full_xid') IS DISTINCT FROM true THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='prepared participant source lost its original native scope';
 END IF;
 RETURN observed||jsonb_build_object('finish_policy_version',1,'shard_receipts',receipts,
  'physical_transport',original_transport,'source_identity',node,'source_binding',binding);
END $vote$;
REVOKE ALL ON FUNCTION partdist.native_prepared_branch_vote_source(text,bytea) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.native_prepared_driver_vote_source(p_gid text,p_seal bytea)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $vote$
DECLARE observed jsonb; branch jsonb;
BEGIN
 observed:=partdist.native_prepared_branch_vote_source(p_gid,p_seal);
 branch:=observed->'manifest'->'participants'->((observed->>'branch_index')::integer);
 IF branch->>'is_driver' IS DISTINCT FROM 'true' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='driver-only prepared source cannot substitute another participant branch';
 END IF;
 RETURN observed;
END $vote$;
REVOKE ALL ON FUNCTION partdist.native_prepared_driver_vote_source(text,bytea) FROM PUBLIC;

-- Native history, not dtx_driver_state, authorizes visibility and delivery.
-- A row without decided_plsn is a sealed-but-undecided transaction; neither
-- an absent row nor an untimestamped COMMIT choice grants visibility.
CREATE OR REPLACE FUNCTION partdist.dtx_driver_outcome_committed(p_coord bigint,p_xid bigint)
RETURNS TABLE(request_uuid uuid,verdict integer,commit_ts bigint,participants bigint[],
 chosen_plsn bigint,decided_plsn bigint)
LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $driver$
DECLARE inspection jsonb; state jsonb; manifest jsonb; terminal jsonb; bound bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='native driver outcome requires the internal administrator';
 END IF;
 inspection:=partdist.pg_raft_dtx_driver_history(p_coord,p_xid);
 IF inspection IS NULL THEN RETURN; END IF;
 state:=inspection->'driver_state';
 IF inspection->>'coordinator' IS DISTINCT FROM p_coord::text
    OR inspection->>'gxid' IS DISTINCT FROM p_xid::text
    OR inspection->>'legacy_outcome' IS DISTINCT FROM 'false'
    OR jsonb_typeof(state) IS DISTINCT FROM 'object' THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native driver outcome has inconsistent original history';
 END IF;
 bound:=(inspection->>'committed_plsn')::bigint;
 manifest:=partdist.dtx_driver_wire_decode(decode(state->>'manifest_frame','hex'));
 IF manifest IS DISTINCT FROM state->'manifest' OR manifest->>'kind' IS DISTINCT FROM '7'
    OR manifest->>'gxid' IS DISTINCT FROM p_xid::text
    OR manifest->>'coordinator_group' IS DISTINCT FROM p_coord::text
    OR coalesce(bound,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native driver outcome lost its complete committed manifest';
 END IF;
 request_uuid:=(manifest->>'request_uuid')::uuid;
 SELECT array_agg(DISTINCT shard::bigint ORDER BY shard::bigint) INTO participants
  FROM jsonb_array_elements(manifest->'participants') b
  CROSS JOIN LATERAL jsonb_array_elements_text(b->'shards') shard;
 IF coalesce(cardinality(participants),0)=0 OR NOT p_coord=ANY(participants) THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native driver outcome lost its original coordinator shard';
 END IF;
 chosen_plsn:=coalesce((state->'choice'->>'plsn')::bigint,0);
 decided_plsn:=coalesce((state->'terminal'->>'plsn')::bigint,0);
 IF chosen_plsn<0 OR chosen_plsn>bound OR decided_plsn<0 OR decided_plsn>bound THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native driver outcome exceeds its committed prefix';
 END IF;
 verdict:=CASE WHEN chosen_plsn>0 THEN 1 ELSE NULL END;commit_ts:=0;
 IF decided_plsn>0 THEN
  terminal:=partdist.dtx_driver_wire_decode(decode(state->'terminal'->>'frame','hex'));
  verdict:=(terminal->>'verdict')::integer;commit_ts:=(terminal->>'commit_ts')::bigint;
  IF terminal->>'kind' IS DISTINCT FROM '10' OR terminal->>'seal' IS DISTINCT FROM manifest->>'digest'
     OR terminal->>'gxid' IS DISTINCT FROM p_xid::text
     OR terminal->>'coordinator_group' IS DISTINCT FROM p_coord::text
     OR verdict NOT IN (1,2) OR (verdict=1 AND (commit_ts<=0 OR chosen_plsn=0))
     OR (verdict=2 AND (commit_ts<>0 OR chosen_plsn<>0)) THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native driver final contradicts its original committed choice';
  END IF;
 END IF;
 RETURN NEXT;
END $driver$;
REVOKE ALL ON FUNCTION partdist.dtx_driver_outcome_committed(bigint,bigint) FROM PUBLIC;

-- The original Raft prefix is also the outbox. Projection rows locate work
-- only; each attempt re-reads native history before choosing a timestamp or
-- delivering a final. Pre-choice transactions are never presumed aborted.
CREATE OR REPLACE FUNCTION partdist.dtx_dispatch_driver_terminals()
RETURNS integer LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $driver$
DECLARE locator record; canonical record; delivery record; cursor_id bigint;
 original_request uuid; reply text; delivered integer:=0; completed boolean;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='native driver dispatch requires the internal administrator';
 END IF;
 IF NOT pg_try_advisory_xact_lock(1936745540,2) THEN RETURN 0; END IF;
 SELECT last_driver_id INTO STRICT cursor_id FROM partdist.dtx_dispatch_cursor WHERE singleton;
 FOR locator IN
  SELECT s.coord_gsid,s.gxid FROM partdist.dtx_driver_state s
  JOIN partdist.pg_raft_group_status() g ON g.group_id=s.coord_gsid AND g.state='leader'
  LEFT JOIN partdist.dtx_dispatch_retry retry ON retry.dtxid=s.gxid
  WHERE (jsonb_typeof(s.state->'choice')='object' OR jsonb_typeof(s.state->'terminal')='object')
   AND (s.state->'terminal'='null'::jsonb OR retry.dtxid IS NULL OR retry.coord_gsid<>s.coord_gsid
        OR retry.decided_plsn IS DISTINCT FROM (s.state->'terminal'->>'plsn')::bigint
        OR retry.next_attempt<=clock_timestamp())
  ORDER BY (s.gxid<=cursor_id),s.gxid LIMIT 1
 LOOP
  UPDATE partdist.dtx_dispatch_cursor SET last_driver_id=locator.gxid WHERE singleton;
  BEGIN
   SELECT * INTO STRICT canonical FROM partdist.dtx_driver_outcome_committed(locator.coord_gsid,locator.gxid);
   IF canonical.decided_plsn=0 AND canonical.chosen_plsn>0 THEN
    original_request:=canonical.request_uuid;
    -- Independent native request; kind 9 was committed before requesting
    -- a timestamp. Lost replies retain that choice and the original UUID.
    PERFORM partdist.dtx_self(format('SELECT partdist.pg_raft_dtx_driver_final(%s,%s,1,%L::uuid)',
       locator.coord_gsid,locator.gxid,original_request));
    SELECT * INTO STRICT canonical FROM partdist.dtx_driver_outcome_committed(locator.coord_gsid,locator.gxid);
    IF canonical.request_uuid IS DISTINCT FROM original_request THEN
     RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='native driver retry changed its original request';
    END IF;
   END IF;
   IF canonical.decided_plsn=0 THEN CONTINUE; END IF;
   SELECT * INTO STRICT delivery FROM partdist.dtx_deliver_terminal(
      locator.gxid,locator.coord_gsid,canonical.verdict,canonical.commit_ts);
   completed:=delivery.complete;delivered:=delivered+delivery.delivered;
   IF completed THEN
    reply:=partdist.dtx_tso_rpc(format(
      'WITH removed AS (DELETE FROM partdist.dtx_route WHERE gxid=%s AND coord_gsid=%s RETURNING 1) SELECT true',
      locator.gxid,locator.coord_gsid));
    IF reply IS DISTINCT FROM 't' THEN
     RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='native driver route cleanup outcome is unknown';
    END IF;
    DELETE FROM partdist.dtx_coord_branch WHERE dtxid=locator.gxid;
    DELETE FROM partdist.dtx_coord_tx WHERE dtxid=locator.gxid;
   END IF;
   -- This is a retry hint, never an acknowledgement or a cleanup authority.
   -- Keep the immutable native final and periodically revisit late PREPAREs.
   INSERT INTO partdist.dtx_dispatch_retry(dtxid,coord_gsid,decided_plsn,next_attempt)
    VALUES(locator.gxid,locator.coord_gsid,canonical.decided_plsn,
       clock_timestamp()+CASE WHEN completed THEN interval '60 seconds' ELSE interval '1 second' END)
    ON CONFLICT(dtxid) DO UPDATE SET coord_gsid=EXCLUDED.coord_gsid,
       decided_plsn=EXCLUDED.decided_plsn,next_attempt=EXCLUDED.next_attempt;
  EXCEPTION WHEN OTHERS THEN
   RAISE LOG 'VACU native transaction % on coordinator % awaits dispatch retry (SQLSTATE %): %',
      locator.gxid,locator.coord_gsid,SQLSTATE,SQLERRM;
  END;
 END LOOP;
 RETURN delivered;
END $driver$;
REVOKE ALL ON FUNCTION partdist.dtx_dispatch_driver_terminals() FROM PUBLIC;

-- Empty schema receipts are PG WAL state, committed atomically with the
-- physical CREATE by Citus native 2PC. They grant neither active data access
-- nor Raft membership. Data admission must independently verify the native
-- database identity, committed Citus placement, empty baseline and allocation.
CREATE TABLE IF NOT EXISTS partdist.shardpg_schema_creation_receipt (
    request uuid PRIMARY KEY,
    authorization_frame jsonb NOT NULL,
    shard_id bigint NOT NULL CHECK(shard_id>0),
    relation_oid oid NOT NULL UNIQUE,
    tablespace_oid oid NOT NULL,
    database_oid oid NOT NULL,
    relfilenumber oid NOT NULL CHECK(relfilenumber<>0),
    creation_xid xid8 NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON partdist.shardpg_schema_creation_receipt FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.schema_create_grant(uuid)
RETURNS jsonb AS '$libdir/pg_partdist','partdist_schema_create_grant'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.schema_create_begin(uuid)
RETURNS void AS '$libdir/pg_partdist','partdist_schema_create_begin'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.schema_create_finish(uuid)
RETURNS void AS '$libdir/pg_partdist','partdist_schema_create_finish'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.schema_create_grant(uuid),
    partdist.schema_create_begin(uuid),partdist.schema_create_finish(uuid) FROM PUBLIC;
