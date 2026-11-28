#!/usr/bin/env python3
"""Manage ShardPG membership through its coordinator; never operates on arbitrary PGDATA."""
from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time
import uuid


class ScaleError(Exception):
    def __init__(self, message: str, *, database_error: str | None = None,
                 database_stdout: str | None = None, database_returncode: int | None = None):
        super().__init__(message)
        self.database_error = database_error
        self.database_stdout = database_stdout
        self.database_returncode = database_returncode


class _QuorumNotObserved(ScaleError):
    """A well-formed observation reports a leader without a recent quorum."""


def host_name(value: str) -> str:
    # pg_raft.peers uses ':' as its port delimiter and has no IPv6 escaping.
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', value) or len(value) > 127:
        raise argparse.ArgumentTypeError('地址须为 1～127 字符的 IPv4 地址或主机名；当前 peers 格式不支持 IPv6')
    return value


def port_number(value: str) -> int:
    try:
        n = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError('端口必须是整数') from None
    if not 1 <= n <= 65535:
        raise argparse.ArgumentTypeError('端口必须在 1～65535 之间')
    return n


def node_display_name(value: str) -> str:
    if not re.fullmatch(r'[A-Za-z][A-Za-z0-9_.-]{0,62}', value):
        raise argparse.ArgumentTypeError('节点名须以 ASCII 字母开头，只能包含字母、数字、点、下划线或连字符，长度 1～63')
    return value


def canonical_cluster_uuid(value: object, label: str) -> str:
    if not isinstance(value, str):
        raise ScaleError(f'{label} 未返回可信的集群 UUID；检查 pg_raft 身份文件与 SQL 接口。')
    try:
        parsed = uuid.UUID(value)
    except (ValueError, AttributeError):
        raise ScaleError(f'{label} 返回的集群 UUID 无效；保留 PGDATA 并检查身份文件。') from None
    if value != str(parsed) or parsed.int == 0:
        raise ScaleError(f'{label} 返回的集群 UUID 不是规范格式；保留 PGDATA 并检查身份文件。')
    return value


def require_supported_vacu_node(node_id: int, label: str) -> None:
    if node_id >= 32768:
        raise ScaleError(f'{label}节点号 {node_id} 暂不支持：当前 VACU 事务协调和恢复尚未完整支持 '
                         'GXID 的有符号 bigint 位模式。请选择 1～32767，或等待完整兼容升级；不要重置已有节点。')


def canonical_bootstrap_voters(value: object, label: str) -> str:
    if not isinstance(value, str) or not re.fullmatch(r'[1-9][0-9]*(,[1-9][0-9]*)*', value):
        raise ScaleError(f'{label} 未返回规范的初始投票成员集；应为升序逗号分隔的节点号。')
    ids = [int(item) for item in value.split(',')]
    if any(item > 65534 for item in ids) or ids != sorted(set(ids)):
        raise ScaleError(f'{label} 的初始投票成员集含重复、乱序或越界节点号。')
    return value


def sql_literal(value: str) -> str:
    # Use PostgreSQL escape-string syntax regardless of standard_conforming_strings.
    if '\x00' in value:
        raise ScaleError('参数包含不允许的 NUL 字符')
    return "E'" + value.replace('\\', '\\\\').replace("'", "''") + "'"


def explain_failure(err: str) -> str:
    raw = err.strip() or 'psql 未返回错误详情'
    low = raw.lower()
    if ('password authentication failed' in low or 'no pg_hba.conf entry' in low
            or 'pg_hba.conf rejects connection' in low or 'no password supplied' in low):
        hint = '认证失败：检查 pg_hba.conf、用户及 PGPASSFILE；不要把密码写入命令行。'
    elif re.search(r'role .+ does not exist', low):
        hint = '数据库连接用户不存在：请确认各节点均已创建对应管理角色；prepare-node 默认只初始化 postgres。'
    elif 'ssl' in low and ('required' in low or 'not support' in low or 'certificate' in low):
        hint = 'SSL 连接失败：检查发起节点 citus.node_conninfo、目标 ssl 配置和证书；保持集群的 TLS 安全策略。'
    elif 'connection refused' in low or 'could not connect to server' in low:
        hint = '连接失败：检查 PostgreSQL 是否启动、监听地址、端口、防火墙及网络。'
    elif 'could not translate host name' in low:
        hint = '地址解析失败：检查主机名及 DNS；peers 中应使用所有节点均可解析的地址。'
    elif re.search(r'psql: error: connection to server .*timeout expired', low, re.S):
        hint = ('建立数据库连接超时，本次 SQL 尚未发送；检查地址、认证握手、连接数和服务器负载，'
                '必要时使用 --connect-timeout 调整连接等待时间。此前步骤可能已完成，请保留原请求并按原参数续做。')
    elif 'cleanup protocol is not verified on every voter' in low:
        hint = ('数据组尚未取得全体投票成员的清理格式证明。检查数据组 leader、稳定配置和各成员的'
                '回放进度，再在当前 leader 查询 pg_raft_group_cleanup_fence_voters。'
                '若本机诊断显示缺少持久格式标记，请按扩缩容指南的维护流程核验每个投票成员，'
                '保留源文件并使用原操作键续做 cleanup-replica。')
    elif 'timed out' in low or 'timeout expired' in low:
        hint = '连接或操作超时：检查网络、节点健康、日志和 Raft 多数派。'
    elif 'promotion wal capacity' in low or 'free space on target pg wal volume' in low:
        hint = ('目标升主 WAL 容量预检失败。核对目标 pg_wal 所在卷的可用空间、所需 WAL 段数、'
                'wal_keep_size 和 max_wal_size。补足容量并确认参数重载生效后，使用原操作键重试。')
    elif 'no space left on device' in low or 'disk full' in low or 'max_groups' in low:
        hint = '容量不足：检查目标数据目录剩余空间、inode、pg_raft.max_groups 与后台工作进程容量；清理或扩容后按原参数续做。'
    elif 'original replica requires a verified replay baseline after demotion' in low:
        hint = ('原始副本卸任主节点后缺少已验证的回放基线。'
                '在当前数据组主节点执行 pg_raft_group_prepare_original_baseline，'
                '确认 baseline_committed 后，在报错的原始副本用同一恢复 UUID 执行 restore_original_replica。'
                '确认恢复成功后，用原操作键续做成员切换。')
    elif 'replica cleanup stopped at' in low and 'local leader recovery is incomplete' in low:
        hint = ('数据组主节点尚未通过本地物理恢复核验。按详情中的分片、节点、任期和 stage '
                '检查物理基线、回放与文件映射交接，再用同一操作键重试 cleanup-replica。')
    elif ('replica cleanup stopped at' in low
          and ('replica has not applied the exact leader term/configuration/prefix' in low
               or 'replica verification requires a stable applied source prefix' in low)):
        hint = ('清理正在核验保留副本。请核对数据主节点的任期，以及投票副本的提交和应用位置。'
                '待同一配置的副本追平后，用原操作键重试 cleanup-replica。')
    elif ('replica preparation storage is pending or its outcome is unknown' in low
          and ('learner intent persistence outcome is uncertain' in low
               or 'original learner history is waiting for its control anchor' in low)):
        hint = ('准备目标存储时，非投票副本的持久身份尚待确认。请在目标节点核对本地副本身份，'
                '检查控制组对同一邀请的身份记录。保留两个副本，用相同端点重试 prepare-replica。')
    elif 'log_unavailable' in low or 'durable log' in low or 'raft_log' in low:
        hint = 'Raft 日志恢复或持久化失败：保留 PG WAL、Raft 描述符和错误日志；不要清空硬状态或将该副本计入多数派。'
    elif 'hardstate' in low or 'seen marker' in low or 'node history' in low:
        hint = '节点或组身份历史不完整：保留现有 PGDATA 和日志，核对节点号及历史文件；不要按新组重新初始化。'
    elif 'pg_raft_cluster_uuid' in low or 'cluster uuid' in low:
        hint = '集群身份接口或身份文件不可用：安装一致的 pg_raft SQL/二进制，并核对节点的不可变集群 UUID；不要补造新身份覆盖旧目录。'
    elif 'node admission paused at passive control-prefix catch-up' in low:
        hint = ('新节点正在追赶控制组历史，尚未获得投票权；检查详情中的提交和应用位置、'
                '目标节点日志及节点间连接。保留原节点和操作键，恢复或等待追平后以相同参数续做。')
    elif 'node admission paused at stable membership catch-up' in low:
        hint = ('控制组最终配置尚未在目标应用，本次调用尚未开始 Citus 元数据登记；'
                '检查两端配置与应用位置、目标日志和连接，保留原节点及操作键后按相同参数续做。')
    elif 'node admission target identity changed during stable membership catch-up' in low:
        hint = ('最终配置确认期间目标身份发生变化；检查地址、端口与原节点身份，'
                '保留现有数据和原操作键，不能用新节点身份覆盖。')
    elif 'target has not durably acknowledged the fixed control prefix in the current leader term' in low:
        hint = ('节点身份激活尚未确认：Leader 没有收到目标对当前任期固定控制日志前缀的持久确认；'
                '目标提交和应用位置追平本身不足以证明确认已收到。检查 Leader 与目标的连接、任期、'
                '控制日志和持久化错误；此错误不能单独判定磁盘故障或节点离线。'
                '远程步骤可能已部分完成，请保留原节点、操作键和请求 UUID，核对实际状态后按原参数续做。')
    elif preparation := re.search(
            r'\breplica preparation (invite|storage|baseline|restore|admit|verify) '
            r'is pending or its outcome is unknown\b', low):
        step = {'invite': '登记非投票成员邀请', 'storage': '准备目标存储',
                'baseline': '生成物理基线', 'restore': '恢复目标基线',
                'admit': '接纳目标非投票副本', 'verify': '核验目标副本恢复进度'}[preparation[1]]
        hint = (f'副本准备停在“{step}”。核对详情中的分片、节点和原邀请 UUID，'
                '保留双方数据，按相同端点重试 prepare-replica。')
    elif 'learner' in low or 'joint configuration' in low or 'membership change' in low:
        hint = '成员切换未确认：检查 learner 追平、联合配置、Leader 任期和持久请求 ID；结果未知时查询现状并用同一请求续做。'
    elif 'baseline' in low or 'parwal' in low or 'replay' in low:
        hint = '副本基线或回放未就绪：检查目标物理副本、ParWAL、Raft 日志与应用进度；保留源副本后按原请求续做。'
    elif 'prepared transaction' in low or 'pending transaction' in low:
        hint = '存在未决事务：核对各节点 pg_prepared_xacts 和 VACU 事务状态，完成收尾后再执行扩缩容。'
    elif 'outcome is unknown' in low or 'result is unknown' in low or 'reply was lost' in low:
        hint = '结果未知：远程操作可能已提交；查询操作阶段记录和各节点实际状态，使用相同参数续做。'
    elif 'error while loading shared libraries' in low:
        hint = '客户端动态库缺失：请检查 psql 对应的 PostgreSQL lib 目录、系统动态库配置或 LD_LIBRARY_PATH。'
    elif 'must be run on the coordinator' in low or 'not a coordinator' in low:
        hint = '必须连接 Citus 协调者；检查 --coordinator-host 和 --coordinator-port。'
    elif 'citus-0004' in low or 'first-shard' in low:
        hint = '首分片事务接口不可用：检查 Citus 0004 补丁、兼容扩展和 SQL 安装；请勿切换或混用旧事务流程。'
    elif 'permission denied' in low or 'must be superuser' in low:
        hint = '权限不足：使用具有安装扩展、访问元数据和执行集群管理函数权限的管理用户。'
    else:
        hint = '数据库返回错误；请结合下方原始详情及各节点日志检查。'
    return hint + '\n数据库详情：' + raw


class Psql:
    def __init__(self, args):
        self.args = args

    def run(self, host: str, port: int, sql: str, *, timeout: float | None = None,
            verbose: bool = False) -> str:
        env = dict(os.environ)
        env.update(PGHOST=host, PGPORT=str(port), PGDATABASE=self.args.database,
                   PGCONNECT_TIMEOUT=str(self.args.connect_timeout),
                   PGAPPNAME='shardpgctl')
        if self.args.user:
            env['PGUSER'] = self.args.user
        command = [self.args.psql, '-X', '-qAt', '-v', 'ON_ERROR_STOP=1']
        if verbose:
            command.extend(['-v', 'VERBOSITY=verbose'])
        command.extend(['-c', sql])
        try:
            p = subprocess.run(command, env=env, text=True, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, timeout=self.args.timeout if timeout is None else timeout,
                               check=False)
        except FileNotFoundError:
            raise ScaleError(f'找不到 psql：{self.args.psql}；请安装 PostgreSQL 客户端或使用 --psql 指定路径。') from None
        except subprocess.TimeoutExpired:
            raise ScaleError('操作超过等待时间；远程步骤可能已提交，请先检查节点状态，再用相同参数续做。') from None
        if p.returncode:
            raise ScaleError(explain_failure(p.stderr), database_error=p.stderr,
                             database_stdout=p.stdout, database_returncode=p.returncode)
        return p.stdout.strip()

    def json(self, host: str, port: int, sql: str) -> object:
        raw = self.run(host, port, sql)
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            raise ScaleError('节点返回了非预期结果，无法可靠完成检查；请检查客户端输出与服务端日志。') from None


BASE_PROBE = r"""
SELECT json_build_object(
 'server_version_num',current_setting('server_version_num')::int,
 'in_recovery',pg_is_in_recovery(),
 'node_id',current_setting('pg_raft.node_id',true),
 'identity_status_fn',to_regprocedure('partdist.pg_raft_node_identity_status()') IS NOT NULL,
 'service_probe_fn',to_regprocedure('partdist.pg_raft_service_connectivity()') IS NOT NULL,
 'cluster_uuid',partdist.pg_raft_cluster_uuid()::text,
 'bootstrap_voters',partdist.pg_raft_bootstrap_voters()::text,
 'data_directory',current_setting('data_directory'),
 'listen_addresses',current_setting('listen_addresses'),
 'port',current_setting('port')::int,
 'tso_conninfo',current_setting('pg_partdist.tso_conninfo',true),
 'peers',current_setting('pg_raft.peers',true),
 'coordinator_id',current_setting('pg_raft.coordinator_node_id',true),
 'raft_enabled',current_setting('pg_raft.raft_enabled',true),
 'first_shard',current_setting('shardpg.first_shard_coordinator',true),
 'protocol_timeouts',(SELECT json_object_agg(name,setting::bigint) FROM pg_settings
   WHERE name IN ('pg_raft.election_timeout_ms','pg_raft.heartbeat_ms',
                  'shardpg.prepare_timeout_ms','shardpg.coordinate_timeout_ms')),
 'preload',current_setting('shared_preload_libraries'),
 'prepared',current_setting('max_prepared_transactions')::int,
 'max_wal_mb',(SELECT setting::bigint FROM pg_settings WHERE name='max_wal_size'),
 'workers',current_setting('max_worker_processes')::int,
 'raft_election_workers',(SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE backend_type='pg_raft election'),
 'raft_apply_workers',(SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE backend_type='pg_raft apply'),
 'max_groups',current_setting('pg_raft.max_groups')::int,
 'group_rows',(partdist.node_group_capacity()->>'groups')::integer,
 'native_pending',(SELECT count(*) FROM pg_catalog.pg_prepared_xacts),
 'vacu_pending',partdist.dtx_pending_count(),
 'coordinator_pending',(SELECT count(*) FROM partdist.dtx_coord_tx),
 'tso_configured',coalesce(current_setting('pg_partdist.tso_conninfo',true),'') <> '',
 'extensions',(SELECT coalesce(json_object_agg(extname,extversion),'{}'::json)
               FROM pg_extension WHERE extname IN ('citus','pg_partdist','pg_raft')),
 'node_map',to_regclass('partdist.node_map') IS NOT NULL,
 'dist_node',to_regclass('pg_catalog.pg_dist_node') IS NOT NULL,
 'local_group',to_regclass('pg_catalog.pg_dist_local_group') IS NOT NULL,
 'coordinate_fn',to_regprocedure('partdist.dtx_coordinate(bigint)') IS NOT NULL,
 'reindex_fn',to_regprocedure('partdist.dtx_reindex_committed(bigint,oid,bigint)') IS NOT NULL,
 'hooks_ready_fn',to_regprocedure('partdist.dtx_router_hooks_ready()') IS NOT NULL,
 'add_fn',to_regprocedure('shardpg.add_node(text,integer)') IS NOT NULL,
 'set_name_fn',to_regprocedure('shardpg.set_node_name(text,integer,text)') IS NOT NULL,
 'move_fn',to_regprocedure('shardpg.move_replica(text,integer,integer)') IS NOT NULL,
 'move_check_fn',to_regprocedure('shardpg.move_replica_check(text,integer,integer)') IS NOT NULL,
 'move_endpoint_fn',to_regprocedure('shardpg.move_replica(text,text,integer,text,integer)') IS NOT NULL,
 'move_endpoint_check_fn',to_regprocedure('shardpg.move_replica_check(text,text,integer,text,integer)') IS NOT NULL,
 'remove_fn',to_regprocedure('shardpg.remove_node(text,integer)') IS NOT NULL,
 'remove_check_fn',to_regprocedure('shardpg.remove_node_check(text,integer)') IS NOT NULL,
 'remove_completed_fn',to_regprocedure('partdist.node_removal_completed_endpoint(text,integer)') IS NOT NULL
)::text;
"""
MEMBERS_PROBE = r"""
SELECT json_build_object(
 'local_group',(SELECT groupid FROM pg_catalog.pg_dist_local_group LIMIT 1),
 'nodes',(SELECT coalesce(json_agg(json_build_object('id',node_id,'host',hostname,
                         'port',port,'status',status,'name',display_name) ORDER BY node_id),'[]'::json)
          FROM partdist.node_map),
 'citus',(SELECT coalesce(json_agg(json_build_object('host',nodename,'port',nodeport,
                         'active',isactive,'role',noderole::text)),'[]'::json)
          FROM pg_catalog.pg_dist_node)
)::text;
"""
GROUP_PROBE = """SELECT coalesce(json_agg(row_to_json(x)), '[]'::json)::text
FROM (SELECT state, current_term, leader_node_id, cluster_size, commit_index,
             last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0) AS x"""
# Sample the term once. The native read barrier counts durable current-term
# acknowledgements against the effective configuration, including both JOINT
# majorities, and rechecks leadership before returning a positive floor.
QUORUM_PROBE = """WITH observed AS MATERIALIZED (
 SELECT partdist.pg_raft_membership_status(0) AS member
)
SELECT json_build_object('leader', member->>'role'='leader', 'membership', member,
 'quorum', CASE WHEN member->>'role'='leader' THEN
     partdist.pg_raft_group_read_barrier(0,(member->>'current_term')::bigint)>0 ELSE false END)::text
FROM observed"""
HOOK_PROBE = "SELECT json_build_object('ready',partdist.dtx_router_hooks_ready())::text"
CITUS_ROLE_PROBE = "SELECT json_build_object('coordinator',pg_catalog.citus_is_coordinator())::text"
SERVICE_PROBE = "SELECT partdist.pg_raft_service_connectivity()::text"
# Probe the available runtime interfaces in dependency order on one backend.
# Only substitute known function expressions after inspecting the catalog.
NODE_RUNTIME_PROBE = """WITH hooks AS MATERIALIZED (
 SELECT partdist.dtx_router_hooks_ready() AS ready
), identity AS MATERIALIZED (
 SELECT ready, CASE WHEN ready THEN partdist.pg_raft_node_identity_status() END AS id FROM hooks
)
SELECT json_build_object('ready',ready,'node_identity',id,
 'service_connectivity', CASE WHEN ready THEN {service} END)::text FROM identity"""
# The identity inventory comes from a verified committed Raft prefix, not the
# mutable node_map projection. Reading it can trigger recovery/file sync.
ADD_ADDRESS_INVENTORY_PROBE = """
SELECT pg_catalog.jsonb_build_object(
  'identities', partdist.pg_raft_registered_node_identities(),
  'projection', (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
       'node_id', node_id, 'hostname', hostname, 'port', port, 'status', status)
       ORDER BY node_id), '[]'::jsonb) FROM partdist.node_map))::text
"""
# These are interfaces used on ordinary members, rather than coordinator-only
# entry points. Version this manifest when its membership or semantics change.
# Catalog agreement does not establish the ABI or identity of a loaded DSO.
ADD_SQL_CONTRACT_VERSION = 4
ADD_SQL_CONTRACT = (
    'partdist.prepared_branch_decision(oid,bigint,bigint)',
    'partdist.drop_local_replicas(integer,bigint[],text[])',
    'partdist.dtx_coordinate(bigint)',
    'partdist.dtx_wait_votes(bigint,integer)',
    'partdist.dtx_refresh_required(bigint)',
    'partdist.dtx_deliver_terminal(bigint,bigint,integer,bigint)',
    'partdist.dtx_router_hooks_ready()',
    'partdist.dtx_branch_ready()',
    'partdist.pg_raft_membership_status(bigint)',
    'partdist.pg_raft_node_identity_status()',
    'partdist.node_admission_observation()',
    'partdist.reconcile_node_address_inventory()',
    'partdist.replica_physical_status(bigint)',
    'partdist.partwal_conflict_durable_intent(oid)',
    'partdist.shard_storage_fence(oid)',
    'partdist.partwal_verify_foreign_and_sync_record(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)',
    'partdist.partwal_verify_and_sync_record(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)',
    'partdist.pg_raft_verify_committed_parwal(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)',
    'partdist.pg_raft_group_cleanup_fence_status(bigint,text)',
    'partdist.pg_raft_group_cleanup_fence_capability(bigint,bigint,bigint,bigint,timestamp with time zone,boolean)',
    'partdist.pg_raft_group_cleanup_fence_voters(bigint)',
    'partdist.pg_raft_replication_protocol()',
    'partdist.pg_partdist_replication_protocol()',
    'partdist.worker_create_capabilities()',
)
ADD_SQL_CONTRACT_PROBE = """
SELECT pg_catalog.jsonb_build_object('manifest_version', 4, 'functions',
  pg_catalog.jsonb_object_agg(expected.signature,
    CASE WHEN p.oid IS NULL THEN NULL ELSE pg_catalog.jsonb_build_object(
      'definition_sha256', pg_catalog.encode(pg_catalog.sha256(pg_catalog.convert_to(pg_catalog.pg_get_functiondef(p.oid), 'UTF8')), 'hex'),
      'owner', pg_catalog.pg_get_userbyid(p.proowner),
      'acl', (SELECT coalesce(pg_catalog.jsonb_agg(pg_catalog.jsonb_build_object(
                    'grantor', pg_catalog.pg_get_userbyid(a.grantor),
                    'grantee', CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE pg_catalog.pg_get_userbyid(a.grantee) END,
                    'privilege', a.privilege_type, 'grantable', a.is_grantable)
                  ORDER BY pg_catalog.pg_get_userbyid(a.grantor),
                    CASE WHEN a.grantee = 0 THEN 'PUBLIC' ELSE pg_catalog.pg_get_userbyid(a.grantee) END,
                    a.privilege_type, a.is_grantable), '[]'::jsonb)
              FROM pg_catalog.aclexplode(coalesce(p.proacl, pg_catalog.acldefault('f', p.proowner))) a),
      'security_definer', p.prosecdef, 'volatility', p.provolatile::text,
      'parallel', p.proparallel::text, 'configuration', pg_catalog.to_jsonb(p.proconfig)) END
    ORDER BY expected.signature))::text
FROM (VALUES %s) AS expected(signature)
LEFT JOIN pg_catalog.pg_proc p ON p.oid = pg_catalog.to_regprocedure(expected.signature)
""" % ','.join('(' + sql_literal(signature) + ')' for signature in ADD_SQL_CONTRACT)
ADD_BINARY_PROTOCOL_PROBE = """SELECT pg_catalog.jsonb_build_object(
 'raft',partdist.pg_raft_replication_protocol(),
 'partdist',partdist.pg_partdist_replication_protocol(),
 'first_shard',jsonb_build_object('router_hooks_ready',partdist.dtx_router_hooks_ready()),
 'worker_create',partdist.worker_create_capabilities())::text"""
ADD_BINARY_PROTOCOL_REQUIRED = {
    'raft': {'protocol': 1, 'rdl_data_format': 4, 'follower_ingress': 1,
             'exact_parwal_callback': 1, 'foreign_callback': 1,
             'conflict_callback': 1, 'primary_switch_callback': 1, 'capture_required': True},
    'partdist': {'api_version': 1, 'exact_record_scoped_proof': 1,
                 'foreign_verifier': 1, 'durable_conflict_intent': 1,
                 'primary_switch_scoped_proof': 1, 'recovery_demote_scoped_proof': 1,
                 'partwal_sql_storage_fence': 1, 'prepare_capture_version': 2,
                 'storage_try_hook_installed': True, 'storage_held_hook_installed': True,
                 'capture_hook_required': True, 'replicate_hook_required_for_touched': True,
                 'prepare_hook_installed': True, 'capture_hook_installed': True,
                 'replicate_hook_installed': True},
    'first_shard': {'router_hooks_ready': True},
    'worker_create': {'pg_symbol_present': True, 'pg_version': 1, 'pg_bound': True,
                      'scram_plus_probe_present': True, 'scram_plus_probe_version': 1,
                      'citus_symbol_present': True, 'citus_version': 2,
                      'citus_slot_nonnull': True, 'citus_consumer_installed': True,
                      'provider_version': 2, 'provider_callbacks_complete': True,
                      'branch_verifier_present': True, 'branch_set_verifier_present': True,
                      'citus_task_provider_present': True, 'citus_database_state_provider_present': True,
                      'db_bind_provider_present': True,
                      'recovery_database_provider_present': True, 'recovery_fileset_provider_present': True},
}
GROUP0_CAPABILITY_EXISTS = """SELECT json_build_object('present',
 to_regprocedure('partdist.pg_raft_group_membership_change_supported(bigint)') IS NOT NULL)::text"""
GROUP0_CAPABILITY = """SELECT json_build_object('supported',
 partdist.pg_raft_group_membership_change_supported(0::bigint))::text"""
CONTROL_MEMBERSHIP_PROBE = "SELECT partdist.pg_raft_membership_status(0)::text"
CONTROL_CONFIG_FIELDS = ('group_id', 'cluster_uuid', 'generation', 'config_index', 'config_term', 'phase',
                         'committed_voters', 'committed_new_voters', 'effective_old_voters',
                         'effective_new_voters', 'learners', 'effective_learners')
CONTROL_IDENTITIES_PROBE = """WITH s AS MATERIALIZED (
 SELECT partdist.pg_raft_membership_status(0) j), ids AS (
 SELECT DISTINCT value::integer id FROM s,
 jsonb_array_elements_text((j->'committed_voters') || (j->'committed_new_voters') ||
                          (j->'effective_old_voters') || (j->'effective_new_voters') ||
                          (j->'learners') || (j->'effective_learners')))
SELECT jsonb_build_object('membership',(SELECT j FROM s),
 'retired_ids',(SELECT coalesce(jsonb_agg((entry->>'node_id')::integer),'[]'::jsonb)
                FROM jsonb_array_elements(partdist.pg_raft_registered_node_identities()) entry
                WHERE entry->>'state'='retired'),
 'identities',(SELECT jsonb_agg(partdist.pg_raft_registered_node_identity(id) ORDER BY id) FROM ids))::text"""
TLS_CLASSIFICATION_PROBE = r"""SELECT json_build_object(
 'ssl_required',coalesce(current_setting('citus.node_conninfo',true),'') ~*
   '(^|[[:space:]])sslmode[[:space:]]*=[[:space:]]*''?(require|verify-ca|verify-full)(''|[[:space:]]|$)',
 'server_ssl',current_setting('ssl',true) = 'on')::text"""


def check_group0_change_supported(psql: Psql, host: str, port: int, *, already: bool = False) -> None:
    """An address-book entry alone cannot authorize a control-group voter."""
    suffix = ('本次未修改 pg_raft.peers；此前的状态查询可能已触发 Raft 组恢复、写盘或隔离。'
              '如之前的扩容失败，远程配置也可能已经改变；请保留文件和日志，'
              '并检查全部节点的 peers、node_map、Citus 登记和控制组状态。')
    try:
        available = psql.json(host, port, GROUP0_CAPABILITY_EXISTS)
    except ScaleError as exc:
        raise ScaleError('无法检查控制组成员变更能力：' + str(exc) + '\n' + suffix) from None
    if not isinstance(available, dict) or available.get('present') is not True:
        raise ScaleError('协调者缺少控制组成员变更能力检查接口；请先升级兼容的 pg_raft SQL 和二进制。' + suffix)
    try:
        capability = psql.json(host, port, GROUP0_CAPABILITY)
    except ScaleError as exc:
        raise ScaleError('无法读取控制组成员变更能力：' + str(exc) + '\n' + suffix) from None
    if not isinstance(capability, dict) or capability.get('supported') is not True:
        raise ScaleError('当前版本尚不支持安全的控制组成员变更，不能追加节点。'
                         '需先实现并验证成员变更、持久化与故障恢复。' + suffix)

# Classify the verifier entirely in the server; never return or log it.
POSTGRES_PASSWORD_PROBE = """SELECT json_build_object(
 'password_kind',coalesce((SELECT CASE
     WHEN rolpassword IS NULL OR rolpassword = '' THEN 'none'
     WHEN rolpassword LIKE 'SCRAM-SHA-256$%' THEN 'scram'
     WHEN rolpassword ~ '^md5[0-9a-f]{32}$' THEN 'md5'
     ELSE 'other' END FROM pg_catalog.pg_authid WHERE rolname='postgres'),'none'))::text"""


def check_prepare_password(psql: Psql, args) -> None:
    """The new instance requires SCRAM; Citus can copy the coordinator role to it."""
    try:
        status = psql.json(args.coordinator_host, args.coordinator_port, POSTGRES_PASSWORD_PROBE)
    except ScaleError as exc:
        raise ScaleError('无法检查协调者 postgres 角色是否配置了密码；初始化的目标使用 SCRAM，'
                         '需要有权读取该角色状态的管理员完成检查。' + str(exc)) from None
    kind = status.get('password_kind') if isinstance(status, dict) else None
    if kind != 'scram':
        detail = {'none': '没有数据库密码', 'md5': '只有 MD5 密码验证信息',
                  'other': '密码验证信息不是可识别的 SCRAM 格式'}.get(kind, '密码状态无法确定')
        raise ScaleError(f'协调者 postgres 角色{detail}：新节点使用 SCRAM，Citus 角色同步可能使目标无法认证。'
                         '请先在协调者按现有安全策略配置 SCRAM 密码，'
                         '并配置服务进程的 PGPASSFILE；未创建数据目录。')


def peer_entries(peers: str) -> list[str]:
    if not peers:
        raise ScaleError('协调者 peers 为空，无法进行成员变更。')
    entries = peers.split(',')
    seen_ids, seen_endpoints = set(), set()
    for entry in entries:
        match = re.fullmatch(r'([0-9]+)@([A-Za-z0-9][A-Za-z0-9_.-]*):([0-9]+)', entry)
        if not match or not 1 <= int(match.group(1)) <= 65534 or not 1 <= int(match.group(3)) <= 65535:
            raise ScaleError(f'pg_raft.peers 中包含无法识别的成员：{entry}；请核对格式和编号。')
        nid, endpoint = int(match.group(1)), (match.group(2), int(match.group(3)))
        if nid in seen_ids or endpoint in seen_endpoints:
            raise ScaleError('pg_raft.peers 中的节点号或主机端口组合重复；无法安全识别控制组成员。')
        seen_ids.add(nid)
        seen_endpoints.add(endpoint)
    return entries


def discovery_bindings(peers: str) -> dict[int, tuple[str, int]]:
    """Discovery seeds provide addresses, never voting authority."""
    result = {}
    for entry in peer_entries(peers):
        node, endpoint = entry.split('@')
        host, port = endpoint.rsplit(':', 1)
        result[int(node)] = (host, int(port))
    return result


def check_discovery_bindings(peers: str, identities: dict[int, dict], label: str) -> None:
    for nid, endpoint in discovery_bindings(peers).items():
        registered = identities.get(nid)
        if registered and endpoint != (registered['hostname'], registered['port']):
            raise ScaleError(f'{label} 的发现地址与节点 {nid} 的持久地址登记冲突；'
                             '核对端口与身份，不能用 peers 覆盖已提交的地址。')


def join_state(coord: dict, members: dict, host: str, port: int, nid: int, already: bool) -> str:
    state = members.get('control_membership', {})
    voter = nid in state.get('committed_voters', [])
    learner = nid in state.get('learners', [])
    return (f"协调者视图{'已登记' if already else '尚未完成 Citus 登记'}："
            f"目标控制组角色={'投票成员' if voter else 'learner' if learner else '未入投票组'}，"
            f"配置阶段={state.get('phase', '待核验')}。"
            '登记状态不等于扩容完成；add-node 将按持久请求核验并续做，check 不发起变更。')


def control_members(psql: Psql, coord: dict, members: dict, allow_resume: bool, target_id: int) -> tuple[dict, dict[int, dict], list[dict]]:
    own = next(n for n in members['nodes'] if str(n['id']) == str(coord['node_id']))
    print('正在读取持久控制组配置与身份；查询可能触发恢复或隔离损坏组，请保留原有文件和服务日志。'
          '该预检不会主动修改 pg_raft.peers 或发起成员变更。', file=sys.stderr, flush=True)
    try:
        result = psql.json(own['host'], own['port'], CONTROL_IDENTITIES_PROBE)
    except ScaleError as exc:
        raise ScaleError('无法读取持久控制组配置及地址：' + str(exc)) from None
    state = result.get('membership') if isinstance(result, dict) else None
    rows = result.get('identities') if isinstance(result, dict) else None
    arrays = ('committed_voters', 'committed_new_voters', 'effective_old_voters',
              'effective_new_voters', 'learners', 'effective_learners')
    if (not isinstance(state, dict) or type(state.get('group_id')) is not int or state['group_id'] != 0 or
            any(type(state.get(k)) is not int or state[k] < 0 for k in ('generation', 'config_index', 'config_term')) or
            state.get('cluster_uuid') != coord['cluster_uuid'] or
            state.get('phase') not in ('stable', 'joint') or not state.get('committed_voters') or
            any(not isinstance(state.get(k), list) or
                any(type(n) is not int or not 1 <= n <= 65534 for n in state[k]) or
                state[k] != sorted(set(state[k])) for k in arrays) or not isinstance(rows, list)):
        raise ScaleError('持久控制组配置或身份清单缺失、损坏或格式无效；保留历史并检查恢复日志。')
    retired = result.get('retired_ids')
    if not isinstance(retired, list) or any(type(n) is not int or not 1 <= n <= 65534 for n in retired):
        raise ScaleError('无法验证已退役节点号清单；请核对控制组身份账本。')
    if target_id in retired:
        raise ScaleError(f'目标节点号 {target_id} 在控制组身份账本中已退役；'
                         '为全新节点选择未使用的编号，保留旧身份的目录及记录。')
    if not allow_resume and (state['phase'] != 'stable' or
            state['committed_voters'] != state['effective_old_voters'] or
            state['committed_new_voters'] != state['effective_new_voters'] or
            state['learners'] != state['effective_learners']):
        raise ScaleError('初始化新数据目录前须先处理未完成的成员变更；用原节点和原请求续做。')
    identities, endpoints = {}, set()
    for row in rows:
        if (not isinstance(row, dict) or type(row.get('node_id')) is not int or
                row.get('state') != 'active' or row.get('cluster_uuid') != coord['cluster_uuid'] or
                not isinstance(row.get('hostname'), str) or not row['hostname'] or
                type(row.get('port')) is not int or not 1 <= row['port'] <= 65535):
            raise ScaleError('控制组成员缺少已提交的活跃身份或地址；不能根据 peers 补造投票成员。')
        nid, endpoint = row['node_id'], (row['hostname'], row['port'])
        if nid in identities or endpoint in endpoints:
            raise ScaleError('持久控制组身份或地址重复；保留历史并检查节点身份。')
        identities[nid] = row
        endpoints.add(endpoint)
    expected = {n for k in arrays for n in state[k]}
    if set(identities) != expected:
        raise ScaleError('控制组成员与持久身份清单不对应；不允许遗漏投票成员。')
    check_discovery_bindings(coord['peers'], identities, '协调者')
    merged = {n['id']: dict(n) for n in members['nodes']}
    for nid, row in identities.items():
        prior = merged.get(nid)
        if prior and (prior['host'], prior['port']) != (row['hostname'], row['port']):
            raise ScaleError(f'node_map 中节点 {nid} 的地址与持久成员身份冲突。')
        if any(n['id'] != nid and (n['host'], n['port']) == (row['hostname'], row['port']) for n in merged.values()):
            raise ScaleError('node_map 的地址已被不同持久节点占用。')
        merged[nid] = dict(id=nid, host=row['hostname'], port=row['port'], status='active')
    members['control_membership'] = state
    members['control_nodes'] = list(merged.values())
    return state, identities, members['control_nodes']


def citus_link_probe(host: str, port: int) -> str:
    """Return a categorical result only: remote conninfo may contain secrets."""
    return ("SELECT json_build_object('ok',r.success,'kind',CASE WHEN r.success THEN 'ok' "
            "WHEN lower(coalesce(r.result,'')) LIKE '%password authentication failed%' "
            "  OR lower(coalesce(r.result,'')) LIKE '%no pg_hba.conf entry%' "
            "  OR lower(coalesce(r.result,'')) LIKE '%no password supplied%' THEN 'auth' "
            "WHEN lower(coalesce(r.result,'')) LIKE '%ssl%' OR lower(coalesce(r.result,'')) LIKE '%certificate%' THEN 'ssl' "
            "WHEN lower(coalesce(r.result,'')) LIKE '%connection refused%' OR lower(coalesce(r.result,'')) LIKE '%timed out%' THEN 'network' "
            "ELSE 'unknown' END)::text FROM pg_catalog.master_run_on_worker("
            f"ARRAY[{sql_literal(host)}],ARRAY[{port}],ARRAY['SELECT 1'],false) AS r")


def check_citus_links(psql: Psql, members: dict, target_host: str, target_port: int) -> None:
    """Exercise both directions using Citus's own server-side connection settings."""
    target = (target_host, target_port)
    def inspect(existing):
        for source, destination in ((existing, target), (target, existing)):
            label = f'{source[0]}:{source[1]} → {destination[0]}:{destination[1]}'
            try:
                result = psql.json(source[0], source[1], citus_link_probe(*destination))
            except ScaleError as exc:
                raise ScaleError(f'无法从 {source[0]}:{source[1]} 检查 Citus 节点间连接；'
                                 '检查管理权限、节点日志及首分片接口。' + str(exc)) from None
            if not isinstance(result, dict) or result.get('ok') is not True:
                kind = result.get('kind') if isinstance(result, dict) else None
                if kind not in ('auth', 'ssl', 'network'):
                    # Citus can return only "failed to connect to host:port"
                    # without exposing libpq's TLS error. Classify obvious
                    # incompatibility using booleans evaluated in the servers;
                    # never send node_conninfo or authentication details to the
                    # client. Per-node authinfo may override this setting.
                    try:
                        source_tls = psql.json(source[0], source[1], TLS_CLASSIFICATION_PROBE)
                        dest_tls = psql.json(destination[0], destination[1], TLS_CLASSIFICATION_PROBE)
                    except ScaleError:
                        source_tls = dest_tls = None
                    if (isinstance(source_tls, dict) and source_tls.get('ssl_required') is True
                            and isinstance(dest_tls, dict) and dest_tls.get('server_ssl') is False):
                        kind = 'ssl_config'
                hint = {
                    'auth': '认证失败：检查目标 pg_hba.conf、postgres 角色密码和发起节点服务进程的 PGPASSFILE。',
                    'ssl': 'SSL 不兼容：检查发起节点的 citus.node_conninfo、目标 ssl 及证书；保持所需的 TLS 安全策略。',
                    'ssl_config': 'SSL 不兼容：发起节点的 citus.node_conninfo 要求 SSL，而目标节点 ssl=off；'
                                  '请核对各节点 TLS 配置，单节点连接参数可能覆盖该设置；保持所需的 TLS 安全策略。',
                    'network': '网络连接失败：检查地址、监听端口、防火墙和节点状态。',
                }.get(kind, 'Citus 仅返回连接失败，未提供具体原因；请检查源节点和目标节点日志中的认证、SSL 与网络详情。')
                raise ScaleError(f'Citus 节点间连接 {label} 失败。{hint}')

    peers = [(row['host'], row['port']) for row in members.get('control_nodes', members['nodes'])]
    collect_node_probes(inspect, [peer for peer in peers if peer != target])
    # A slow link may span an election or reconfiguration. Use the same
    # durable membership and term witnessed at the quorum barrier.
    leader, term = members['control_leader']
    confirmed = psql.json(leader['host'], leader['port'], CONTROL_MEMBERSHIP_PROBE)
    check_control_leader(confirmed, members['control_membership'], leader['id'], term)


def probe(psql: Psql, host: str, port: int, label: str) -> dict:
    try:
        info = psql.json(host, port, BASE_PROBE)
    except ScaleError as exc:
        raise ScaleError(f'{label} {host}:{port} 检查失败：{exc}') from None
    if not isinstance(info, dict):
        raise ScaleError(f'{label} {host}:{port} 返回了非预期节点信息。')
    # Do not reference the new function in BASE_PROBE itself: older installs
    # must return an actionable missing-SQL error rather than a parse error.
    info['hooks_ready'] = None
    if info.get('hooks_ready_fn') is not True:
        return info
    has_identity = info.get('identity_status_fn') is True
    has_service = info.get('service_probe_fn') is True
    sql = HOOK_PROBE
    if has_identity:
        sql = NODE_RUNTIME_PROBE.format(service='partdist.pg_raft_service_connectivity()' if has_service else 'NULL::jsonb')
    try:
        runtime = psql.json(host, port, sql)
    except ScaleError as exc:
        raise ScaleError(f'{label} {host}:{port} 无法核验事务钩子、持久身份或服务自连接：{exc}') from None
    if not isinstance(runtime, dict) or type(runtime.get('ready')) is not bool:
        raise ScaleError(f'{label} {host}:{port} 返回了无效的首分片事务钩子状态。')
    info['hooks_ready'] = runtime['ready']
    if runtime['ready'] and has_identity:
        info['node_identity'] = runtime.get('node_identity')
        if has_service:
            info['service_connectivity'] = runtime.get('service_connectivity')
    return info


def check_service_connectivity(info: dict, label: str) -> None:
    if info.get('service_probe_fn') is not True:
        raise ScaleError(f'{label} 缺少服务自连接检查接口 pg_raft_service_connectivity()；'
                         '需要安装匹配的 pg_raft 二进制和 service_connectivity.sql。')
    health = info.get('service_connectivity')
    if not isinstance(health, dict) or health.get('uses_server_credentials') is not True or \
       type(health.get('node_id')) is not int or str(health['node_id']) != str(info.get('node_id')):
        raise ScaleError(f'{label} 服务自连接检查返回无效身份或非服务认证结果；检查扩展版本和端口映射。')
    if health.get('ok') is True and health.get('reason') == 'ok':
        return
    suggestions = {
        'password_missing': 'PostgreSQL 服务没有取得自连接密码；在实际启动服务的环境配置可读的 PGPASSFILE（权限0600），包含127.0.0.1、本机端口、postgres数据库及postgres角色，按运维流程重启后复检。仅在管理终端设置密码无效。',
        'authentication_rejected': '检查本机 TCP 的 pg_hba.conf、postgres 角色密码与服务 PGPASSFILE 是否一致；修复后复检。',
        'connection_refused': '检查 PostgreSQL 是否监听127.0.0.1和配置端口；核对listen_addresses、port及服务状态。',
        'tls_failure': '检查服务进程的 libpq TLS 设置、证书路径及本机服务端SSL配置；不要通过关闭认证掩盖错误。',
        'identity_mismatch': '自连接到的实例身份与当前实例不一致；检查端口、代理及 pg_raft.node_id，保留原有数据目录。',
        'timeout': '服务自连接或只读身份查询超时；检查本机连接数、资源占用和服务日志，然后复检。',
        'query_failed': '服务已建连但身份查询失败；检查postgres数据库中的扩展、权限及服务日志。',
    }
    reason = health.get('reason')
    hint = suggestions.get(reason, '服务无法建立自连接；检查实际服务进程的认证、监听配置和日志，再执行预检。')
    raise ScaleError(f'{label} 服务自连接阶段失败：{reason if reason in suggestions else "connection_failed"}。{hint}')


def basic_check(info: dict, label: str) -> None:
    canonical_cluster_uuid(info.get('cluster_uuid'), label)
    canonical_bootstrap_voters(info.get('bootstrap_voters'), label)
    if info['in_recovery']:
        raise ScaleError(f'{label} 处于 PostgreSQL 恢复状态；需要可写的主实例。')
    if str(info['raft_enabled']).lower() not in ('on', 'true'):
        raise ScaleError(f'{label} 未启用 pg_raft.raft_enabled。')
    missing = {'citus', 'pg_partdist', 'pg_raft'} - set(info['extensions'])
    if missing:
        raise ScaleError(f'{label} 缺少数据库扩展：{", ".join(sorted(missing))}；请先安装并 CREATE EXTENSION。')
    if not info['node_map'] or not info['dist_node']:
        raise ScaleError(f'{label} 缺少 ShardPG 或 Citus 元数据；请检查扩展 SQL 是否完整安装。')
    preload = {x.strip().strip('"') for x in info['preload'].split(',')}
    if not {'citus', 'pg_partdist', 'pg_raft'} <= preload:
        raise ScaleError(f'{label} 的 shared_preload_libraries 未包含 citus、pg_partdist、pg_raft；配置后须重启。')
    if info['prepared'] <= 0:
        raise ScaleError(f'{label} 的 max_prepared_transactions 为 0；分布式事务无法 PREPARE。')
    if info['workers'] < 4:
        raise ScaleError(f'{label} 的 max_worker_processes 不足；仅 Raft 就需要心跳、选举、维护和独立应用四个进程，还须为 Citus、回放与事务进程预留容量。')
    if info.get('raft_election_workers') != 1:
        raise ScaleError(f'{label} 未发现唯一的 pg_raft election 后台进程；检查二进制版本、max_worker_processes 和启动日志。')
    if info.get('raft_apply_workers') != 1:
        raise ScaleError(f'{label} 未发现唯一的 pg_raft apply 后台进程；检查已加载二进制是否匹配、max_worker_processes 容量和启动日志，等待进程启动或修复后复检。')
    if not isinstance(info.get('max_groups'), int) or not 2 <= info['max_groups'] <= 4096:
        raise ScaleError(f'{label} 的 pg_raft.max_groups 无效；请核对 Raft 组槽位配置并重启。')
    if not isinstance(info.get('group_rows'), int) or info['group_rows'] < 0 or info['group_rows'] > info['max_groups']:
        raise ScaleError(f'{label} 的 Raft 实际占用及预留组数与槽位容量不一致；请检查 partdist.node_group_capacity() 和 pg_raft.max_groups。')
    for key, kind in (('native_pending', 'PostgreSQL prepared'), ('vacu_pending', 'VACU'),
                      ('coordinator_pending', 'VACU 协调登记')):
        count = info.get(key)
        if not isinstance(count, int) or count < 0:
            raise ScaleError(f'{label} 无法验证 {kind} 未决事务数量；停止扩容并检查事务状态。')
        if count:
            raise ScaleError(f'{label} 存在 {count} 个 {kind} 未决事务；先完成或恢复事务收尾，再重试扩缩容。')
    if not info['tso_configured']:
        raise ScaleError(f'{label} 未配置 pg_partdist.tso_conninfo；请指定可达的时间戳服务。')
    if str(info['first_shard']).lower() not in ('on', 'true'):
        raise ScaleError(f'{label} 未启用首分片事务协议；请先核实全集群协议配置，不能混用旧协议。')
    if not info['coordinate_fn'] or not info['reindex_fn']:
        raise ScaleError(f'{label} 缺少首分片事务 SQL 对象；请按升级文档安装配套定义。')
    if not info.get('hooks_ready_fn'):
        raise ScaleError(f'{label} 缺少 partdist.dtx_router_hooks_ready()；请先升级对应事务 SQL 和扩展二进制。')
    if info.get('hooks_ready') is not True:
        raise ScaleError(f'{label} 的首分片事务钩子未就绪；请检查 Citus 0004 补丁、动态符号导出与共享库加载顺序。')
    if info.get('identity_status_fn') is not True:
        raise ScaleError(f'{label} 缺少 pg_raft_node_identity_status()；需要匹配的严格身份扩展及可验证初始化。')
    identity = info.get('node_identity')
    if not isinstance(identity, dict) or type(identity.get('node_id')) is not int or str(identity['node_id']) != str(info['node_id']) or \
       identity.get('cluster_uuid') != info['cluster_uuid'] or \
       identity.get('state') not in ('active', 'staging', 'not_admitted'):
        raise ScaleError(f'{label} 的持久节点身份无效、不匹配或已经退役；拒绝继续扩缩容。')
    sid = identity.get('system_identifier')
    if not isinstance(sid, str) or not re.fullmatch(r'[1-9][0-9]{0,19}', sid) or int(sid) > 2**64-1:
        raise ScaleError(f'{label} 的持久 system identifier 无效。')
    canonical_cluster_uuid(identity.get('incarnation'), label + ' incarnation')
    certificate_members(dict(identity, state='active'), info)
    check_service_connectivity(info, label)



def check_add(coord: dict, target: dict, members: dict, host: str, port: int) -> tuple[int, bool]:
    for info, label in ((coord, '协调者'), (target, '目标')):
        try:
            candidate = int(info.get('node_id'))
        except (TypeError, ValueError):
            continue  # basic_check reports the missing or malformed identity
        require_supported_vacu_node(candidate, label)
    basic_check(coord, '协调者')
    basic_check(target, '目标节点')
    if coord['cluster_uuid'] != target['cluster_uuid']:
        raise ScaleError('目标集群 UUID 与协调者不一致；不能加入不同集群或克隆来的数据目录。')
    if coord['bootstrap_voters'] != target['bootstrap_voters']:
        raise ScaleError('目标初始投票成员清单与协调者不一致；检查不可变节点身份清单。')
    if coord['node_identity']['genesis'] != target['node_identity']['genesis']:
        raise ScaleError('目标与协调者的共同初始证书不同；相同 UUID 和节点号清单不能证明身份兼容。')
    if coord['node_identity']['system_identifier'] == target['node_identity']['system_identifier'] or \
       coord['node_identity']['incarnation'] == target['node_identity']['incarnation']:
        raise ScaleError('目标复用了协调者的持久数据库身份；拒绝加入。')
    if not coord['add_fn']:
        raise ScaleError('协调者没有 shardpg.add_node(text, integer)；请安装配套的扩容 SQL。')
    if members['local_group'] != 0:
        raise ScaleError('当前连接不是 Citus 协调者（pg_dist_local_group.groupid 非 0）。')
    if coord['server_version_num'] != target['server_version_num']:
        raise ScaleError(f"PostgreSQL 版本不兼容：协调者 {coord['server_version_num']}，目标 {target['server_version_num']}。")
    for ext in ('citus', 'pg_partdist', 'pg_raft'):
        if coord['extensions'][ext] != target['extensions'][ext]:
            raise ScaleError(f"扩展 {ext} 版本不一致：协调者 {coord['extensions'][ext]}，目标 {target['extensions'][ext]}。")
    try:
        nid = int(target['node_id'])
        coord_id = int(coord['node_id'])
    except (ValueError, TypeError):
        raise ScaleError('无法读取节点号；请确认扩展已预加载、pg_raft.node_id 已设置。') from None
    if not 1 <= nid <= 65534:
        raise ScaleError(f'目标节点号 {nid} 不在允许范围 1～65534。')
    require_supported_vacu_node(nid, '目标')
    require_supported_vacu_node(coord_id, '协调者')
    for existing in members['nodes']:
        if (isinstance(existing, dict) and existing.get('status') != 'removed' and
                type(existing.get('id')) is int):
            require_supported_vacu_node(existing['id'], '现有')
    if nid in {int(x) for x in coord['bootstrap_voters'].split(',')} and not any(
            row['id'] == nid for row in members['nodes']):
        raise ScaleError(f'节点号 {nid} 属于不可变初始投票成员集；不能把新的 PGDATA 当成原成员重新加入。')
    if nid == coord_id or str(target['coordinator_id']) != str(coord['coordinator_id']):
        raise ScaleError('目标节点号与协调者冲突，或 pg_raft.coordinator_node_id 不一致。')
    if not isinstance(coord['peers'], str) or not isinstance(target['peers'], str):
        raise ScaleError('无法读取 pg_raft.peers；请检查扩展是否预加载。')
    seeds = discovery_bindings(coord['peers'])
    target_seeds = discovery_bindings(target['peers'])
    for seed_id, endpoint in target_seeds.items():
        if seed_id in seeds and seeds[seed_id] != endpoint:
            raise ScaleError('目标发现地址与协调者的同号地址冲突；请核对 pg_raft.peers。')
    for bindings in (seeds, target_seeds):
        if nid in bindings and bindings[nid] != (host, port):
            raise ScaleError('目标节点号的发现地址与请求端点冲突。')
        if any(i != nid and endpoint == (host, port) for i, endpoint in bindings.items()):
            raise ScaleError('目标地址已被另一个发现节点号使用。')
    for node in members['nodes']:
        if node['id'] == nid and (node['host'], node['port']) != (host, port):
            raise ScaleError(f'节点号 {nid} 已被 {node["host"]}:{node["port"]} 使用。')
        if (node['host'], node['port']) == (host, port) and node['id'] != nid:
            raise ScaleError(f'{host}:{port} 已被节点号 {node["id"]} 使用。')
    mapped = [n for n in members['nodes'] if n['id'] == nid and (n['host'], n['port']) == (host, port)]
    registered = [n for n in members['citus'] if n['host'] == host and n['port'] == port]
    if registered and (not mapped or not any(n['active'] and n['role'] == 'primary' for n in registered)):
        raise ScaleError('目标已出现在 Citus 中，但 node_map 缺失或目标不是活跃 primary；请先检查半程状态。')
    if mapped and mapped[0]['status'] != 'active':
        raise ScaleError('目标已在 node_map 中登记但状态不是 active；请先检查节点状态。')
    already = bool(mapped and registered)
    # A completed add does not reserve another data-group slot. Preserve the
    # normal new-node spare-capacity policy without blocking an exact retry
    # merely because subsequent legitimate migrations filled the node.
    if not already and target['group_rows'] >= target['max_groups']:
        raise ScaleError(f"目标 Raft 组槽位已满（{target['group_rows']}/{target['max_groups']}）；"
                         '迁入分片前须提高 pg_raft.max_groups 并重启，或选择有空余槽位的节点。')
    return nid, already


def _add_sql_contract(psql: Psql, host: str, port: int, label: str) -> dict:
    """Read a narrowly scoped catalog contract, not executable library bytes."""
    try:
        value = psql.json(host, port, ADD_SQL_CONTRACT_PROBE)
    except ScaleError as exc:
        raise ScaleError(f'{label} ({host}:{port}) 无法读取版本化 SQL 接口清单：{exc}；'
                         '检查 PostgreSQL/扩展 SQL 安装及管理用户权限。') from None
    if (not isinstance(value, dict) or type(value.get('manifest_version')) is not int or
            value['manifest_version'] != ADD_SQL_CONTRACT_VERSION or
            not isinstance(value.get('functions'), dict) or
            set(value['functions']) != set(ADD_SQL_CONTRACT)):
        raise ScaleError(f'{label} ({host}:{port}) 返回的 SQL 接口清单版本或签名无效；停止扩容。')
    required = {'definition_sha256', 'owner', 'acl', 'security_definer',
                'volatility', 'parallel', 'configuration'}
    for signature in ADD_SQL_CONTRACT:
        item = value['functions'][signature]
        if item is None:
            raise ScaleError(f'{label} ({host}:{port}) 缺少必要 SQL 函数 {signature}；'
                             '请安装与现有节点匹配的完整扩展 SQL 和二进制后复检。')
        if (not isinstance(item, dict) or set(item) != required or
                not isinstance(item['definition_sha256'], str) or
                not re.fullmatch(r'[0-9a-f]{64}', item['definition_sha256']) or
                not isinstance(item['owner'], str) or not item['owner'] or
                type(item['security_definer']) is not bool or
                item['volatility'] not in ('i', 's', 'v') or item['parallel'] not in ('s', 'r', 'u') or
                (item['configuration'] is not None and
                 (not isinstance(item['configuration'], list) or
                  any(not isinstance(x, str) for x in item['configuration']))) or
                not isinstance(item['acl'], list)):
            raise ScaleError(f'{label} ({host}:{port}) 的 SQL 函数 {signature} 指纹或安全属性无效；停止扩容。')
        for acl in item['acl']:
            if (not isinstance(acl, dict) or set(acl) != {'grantor', 'grantee', 'privilege', 'grantable'} or
                    any(not isinstance(acl[k], str) or not acl[k] for k in ('grantor', 'grantee', 'privilege')) or
                    type(acl['grantable']) is not bool):
                raise ScaleError(f'{label} ({host}:{port}) 的 SQL 函数 {signature} 权限信息无效；停止扩容。')
    return value['functions']


def _add_binary_protocol(psql: Psql, host: str, port: int, label: str,
                         *, require_business_ready: bool = True) -> dict:
    """Read actual loaded C-library ABI markers and this backend's hooks.

    This is an interface/version check, not proof of identical binaries or
    successful member change, recovery, migration or source cleanup.
    """
    try:
        value = psql.json(host, port, ADD_BINARY_PROTOCOL_PROBE)
    except ScaleError as exc:
        raise ScaleError(f'{label} ({host}:{port}) 无法读取加载中扩展的复制协议：{exc}；'
                         '请安装与集群配套的 pg_raft、pg_partdist 二进制和 SQL，'
                         '并检查 shared_preload_libraries、服务重启和管理权限。') from None
    if not isinstance(value, dict):
        raise ScaleError(f'{label} ({host}:{port}) 返回的二进制复制协议格式无效。')
    for component, required in ADD_BINARY_PROTOCOL_REQUIRED.items():
        actual = value.get(component)
        if not isinstance(actual, dict):
            raise ScaleError(f'{label} ({host}:{port}) 缺少 {component} 二进制协议报告；请检查匹配扩展和 SQL 安装。')
        for field, expected in required.items():
            observed = actual.get(field)
            # Admission changes the control voter set and fixed Citus metadata;
            # it neither prepares a business driver nor creates a data replica.
            # Still validate the entire report's types/known ABI versions and
            # compare it byte-for-value across all nodes below. Readiness for
            # these separate data operations remains mandatory in their server
            # preflights. Never advertise an unimplemented provider as ready.
            if not require_business_ready and component in ('first_shard', 'worker_create'):
                if type(observed) is not type(expected):
                    raise ScaleError(f'{label} ({host}:{port}) 的 {component} 协议字段 {field} 类型无效。')
                allowed = (expected,) if field == 'api_version' else (0, expected)
                if type(expected) is int and observed not in allowed:
                    raise ScaleError(f'{label} ({host}:{port}) 的 {component} 协议版本 {field} '
                                     f'为 {observed!r}，不属于支持的版本 {allowed!r}；请核对配套构建。')
                continue
            if type(observed) is not type(expected) or observed != expected:
                raise ScaleError(f'{label} ({host}:{port}) 的 {component} 二进制协议 {field} '
                                 f'为 {observed!r}，要求 {expected!r}；'
                                 '请检查 PG 0018、PG 0020 SCRAM-PLUS 认证探针、Citus 0005、worker provider、配套二进制、扩展 SQL、'
                                 '预加载及实际连接后端的钩子；这些接口的存在仍不证明创建授权已通过。')
    return value


def _check_add_sql_contract(psql: Psql, coord: dict, nodes: list[dict], identities: dict,
                            target_host: str, target_port: int) -> None:
    own = next((n for n in nodes if str(n['id']) == str(coord['node_id'])), None)
    if own is None:
        raise ScaleError('找不到已验证的协调者地址；无法比较 SQL 兼容性。')
    reference = _add_sql_contract(psql, own['host'], own['port'], '协调者')
    reference_binary = _add_binary_protocol(psql, own['host'], own['port'], '协调者',
                                            require_business_ready=False)
    def compare(endpoint):
        host, port, label = endpoint
        other = _add_sql_contract(psql, host, port, label)
        other_binary = _add_binary_protocol(psql, host, port, label, require_business_ready=False)
        for signature in ADD_SQL_CONTRACT:
            changed = [field for field in reference[signature] if reference[signature][field] != other[signature][field]]
            if changed:
                raise ScaleError(f'{label} ({host}:{port}) 的 SQL 函数 {signature} 与协调者不一致：'
                                 f'{", ".join(changed)}；请核对配套扩展 SQL、权限与发布/升级记录，'
                                 '不要仅凭相同版本号加入节点。')
        if other_binary != reference_binary:
            changed = [f'{component}.{field}'
                       for component, required in ADD_BINARY_PROTOCOL_REQUIRED.items()
                       for field in required
                       if other_binary[component].get(field) != reference_binary[component].get(field)]
            raise ScaleError(f'{label} ({host}:{port}) 的加载中复制协议与协调者不一致；'
                             f'差异字段：{", ".join(changed) or "附加协议字段"}；'
                             '请核对扩展二进制、服务预加载与一致的升级记录。')
    endpoints = {(n['host'], n['port']): f"控制组节点 {n['id']}"
                 for n in nodes if n['id'] in identities}
    endpoints.setdefault((target_host, target_port), '目标节点')
    endpoints.pop((own['host'], own['port']), None)
    collect_node_probes(compare, [(h, p, label) for (h, p), label in endpoints.items()])
    worker = reference_binary['worker_create']
    if not reference_binary['first_shard']['router_hooks_ready']:
        print('VACU 首分片协调尚未就绪。请核对 Citus 分支及委托钩子、VACU 配置和 fsync。',
              file=sys.stderr)
    if any(worker[field] != expected for field, expected in ADD_BINARY_PROTOCOL_REQUIRED['worker_create'].items()):
        print(f"worker 创建能力报告 native_immutable_schema_profile_version="
              f"{worker.get('native_immutable_schema_profile_version', 0)}，"
              f"provider_version={worker['provider_version']}。"
              "原生表结构协议和通用提供程序分别报告版本。"
              "本次预检覆盖控制组接纳和固定 Citus 登记，业务写入和迁移按请求核验。",
              file=sys.stderr)


def _local_address_inventory(psql: Psql, host: str, port: int, label: str,
                             cluster_uuid: str) -> list[str]:
    """Diagnose only conflicts proven by this node's committed identity ledger.

    The SQL projection and RDL are observations, not one atomic cluster-wide
    snapshot. Reading the ledger can run recovery and sync files. Nothing here
    updates the projection, adds a node, or decides a previous request outcome.
    """
    endpoint_label = f'{label} ({host}:{port})'
    try:
        sample = psql.json(host, port, ADD_ADDRESS_INVENTORY_PROBE)
    except ScaleError as exc:
        raise ScaleError(f'{endpoint_label} 无法读取本地已提交身份账本及 node_map：{exc}') from None
    if (not isinstance(sample, dict) or not isinstance(sample.get('identities'), list) or
            not sample['identities'] or not isinstance(sample.get('projection'), list)):
        raise ScaleError(f'{endpoint_label} 返回的本地身份账本或 node_map 格式无效。')

    ledger, mapping, commit_index, bound_endpoints = {}, {}, None, set()
    for identity in sample['identities']:
        if not isinstance(identity, dict):
            raise ScaleError(f'{endpoint_label} 返回的已提交节点身份不是有效对象。')
        nid, state = identity.get('node_id'), identity.get('state')
        name, endpoint_port = identity.get('hostname'), identity.get('port')
        sid, incarnation = identity.get('system_identifier'), identity.get('incarnation')
        index, term, committed = (identity.get('last_index'), identity.get('last_term'),
                                  identity.get('ledger_commit_index'))
        if (type(nid) is not int or not 1 <= nid <= 65534 or nid in ledger or
                state not in ('active', 'staging', 'retired') or
                identity.get('cluster_uuid') != cluster_uuid or
                not isinstance(sid, str) or not re.fullmatch(r'[1-9][0-9]{0,19}', sid) or int(sid) > 2**64-1 or
                type(index) is not int or type(term) is not int or type(committed) is not int or
                min(index, term, committed) < 0 or index > committed or (index == 0) != (term == 0)):
            raise ScaleError(f'{endpoint_label} 返回的已提交身份 {nid!r} 无效、重复或不属于当前集群。')
        canonical_cluster_uuid(incarnation, f'{endpoint_label} 节点 {nid} incarnation')
        if commit_index is not None and commit_index != committed:
            raise ScaleError(f'{endpoint_label} 返回的身份账本提交位置不一致。')
        commit_index = committed
        no_name = name is None or name == ''
        no_port = endpoint_port is None or (type(endpoint_port) is int and endpoint_port == 0)
        if no_name != no_port or (not no_name and
                (not isinstance(name, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,126}', name) or
                 type(endpoint_port) is not int or not 1 <= endpoint_port <= 65535)):
            raise ScaleError(f'{endpoint_label} 的已提交身份 {nid} 地址信息不完整或无效。')
        if not no_name:
            if (name, endpoint_port) in bound_endpoints:
                raise ScaleError(f'{endpoint_label} 的已提交身份账本包含重复端点（节点号 {nid}）。')
            bound_endpoints.add((name, endpoint_port))
        ledger[nid] = identity
    for row in sample['projection']:
        if not isinstance(row, dict):
            raise ScaleError(f'{endpoint_label} 返回的 node_map 条目无效。')
        nid, name, endpoint_port, state = (row.get('node_id'), row.get('hostname'),
                                           row.get('port'), row.get('status'))
        if (type(nid) is not int or not 1 <= nid <= 65534 or nid in mapping or
                not isinstance(name, str) or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]{0,126}', name) or
                type(endpoint_port) is not int or
                not 1 <= endpoint_port <= 65535 or state not in ('active', 'down', 'syncing')):
            node_label = str(nid) if type(nid) is int else '无效'
            raise ScaleError(f'{endpoint_label} 的 node_map 条目（节点号 {node_label}）格式无效或节点号重复；'
                             '检查受支持的主机名、端口及节点状态。')
        mapping[nid] = row

    issues = []
    for nid, identity in ledger.items():
        row = mapping.get(nid)
        if row is None:
            continue  # A removed or not-yet-projected address can be legitimate.
        state, trusted_name, trusted_port = (identity['state'], identity.get('hostname'), identity.get('port'))
        # A staged identity may be replacing a retired incarnation while its
        # old row still exists. node_map has no incarnation; don't infer that
        # row belongs to the staged identity or require it to be active.
        if state == 'staging':
            continue
        reasons = []
        address_conflict = bool(trusted_name and trusted_port and
                                (row['hostname'], row['port']) != (trusted_name, trusted_port))
        if address_conflict:
            reasons.append('地址不一致')
        if state == 'retired' and row['status'] != 'down':
            if address_conflict:
                detail = '地址不一致会阻止后台自动标记为 down'
            elif trusted_name and trusted_port:
                detail = '后台可能自动标记为 down'
            else:
                detail = '身份尚无已提交地址，当前后台恢复会跳过该身份'
            reasons.append(f"退休状态投影尚未收敛（当前 {row['status']}，{detail}）")
        if reasons:
            trusted = f'{trusted_name!r}:{trusted_port}' if trusted_name and trusted_port else '尚无已提交地址'
            issues.append(f"{endpoint_label} 节点 {nid} 的本地投影与已提交身份暂不一致（{', '.join(reasons)}）："
                          f"node_map={row['hostname']!r}:{row['port']} status={row['status']}；"
                          f'已提交身份={trusted} state={state}。')

    for nid, identity in ledger.items():
        if identity['state'] not in ('active', 'staging') or not identity.get('hostname') or not identity.get('port'):
            continue
        endpoint = (identity['hostname'], identity['port'])
        for other_id, row in mapping.items():
            if other_id == nid or (row['hostname'], row['port']) != endpoint:
                continue
            # The production reconciler rejects any other node_map row using
            # an ACTIVE identity's endpoint, even a retired/down row.  A
            # staging identity is skipped by the reconciler for now, but its
            # activation would expose the same unresolved projection collision.
            consequence = ('后台地址投影恢复会拒绝不同节点号占用同一端点。'
                           if identity['state'] == 'active' else
                           '该身份仍为 staging；若占用未先收敛，激活后的后台地址投影恢复可能拒绝。')
            issues.append(f"{endpoint_label} 的节点 {nid} 已提交地址 {endpoint[0]!r}:{endpoint[1]} "
                          f"被本地 node_map 节点 {other_id} 占用（status={row['status']}）；"
                          + consequence)
    return issues


def _check_add_address_inventory(psql: Psql, coord: dict, nodes: list[dict], identities: dict,
                                 target_host: str, target_port: int) -> None:
    own = next((n for n in nodes if str(n['id']) == str(coord['node_id'])), None)
    if own is None:
        raise ScaleError('找不到已验证的协调者地址；无法核对本地地址投影。')
    candidates = [(own['host'], own['port'], '协调者')]
    candidates.extend((n['host'], n['port'], f"控制组节点 {n['id']}")
                      for n in nodes if n['id'] in identities)
    candidates.append((target_host, target_port, '目标节点'))
    seen, issues = set(), []
    for host, port, label in candidates:
        if (host, port) in seen:
            continue
        seen.add((host, port))
        try:
            issues.extend(_local_address_inventory(psql, host, port, label, coord['cluster_uuid']))
        except ScaleError as exc:
            # Continue sampling other endpoints so the caller can diagnose all
            # observed conflicts. Preserve the original database error text.
            issues.append(str(exc))
    if issues:
        raise ScaleError('扩容前本地地址投影核对未通过：\n' + '\n'.join(issues) +
                         '\n请检查各节点已提交身份、控制日志与后台投影恢复，保留 PGDATA 和原操作键；'
                         '不要手工覆盖或删除映射。此处是一次非原子状态观察，不能判断此前请求结果；'
                         '身份查询可能触发恢复和文件同步，本检查未主动更改 node_map 或发起加入。')


def collect_node_probes(inspect, rows):
    # Each task uses one management connection at a time. Finish the whole
    # round before another round or an admission RPC can start.
    pool = ThreadPoolExecutor(max_workers=3)
    try:
        futures = [pool.submit(inspect, row) for row in rows]
        return [future.result() for future in futures]
    finally:
        pool.shutdown(wait=True, cancel_futures=True)


def check_control_leader(state, expected, node_id, term):
    if (not isinstance(state, dict) or type(state.get('current_term')) is not int or state['current_term'] != term or
            type(state.get('local_node')) is not int or state['local_node'] != node_id or state.get('local_voter') is not True or
            state.get('role') != 'leader' or any(state.get(k) != expected.get(k) for k in CONTROL_CONFIG_FIELDS)):
        raise ScaleError('收集探测结果期间控制组任期、身份或配置发生变化，请重新预检。')


def check_existing(psql: Psql, coord: dict, members: dict, target_host: str, target_port: int, nid: int, already: bool,
                   *, allow_resume: bool = True, verify_add_sql: bool = False) -> None:
    """Verify authoritative voters, including a committed join not yet in Citus."""
    expected, identities, nodes = control_members(psql, coord, members, allow_resume, nid)
    def inspect(row):
        # node_map may already contain the target on an idempotent call or
        # after a partially completed add. It can also be the control-group
        # leader, so inspect it exactly like every other registered member.
        node = probe(psql, row['host'], row['port'], f"已有节点 {row['id']}")
        basic_check(node, f"已有节点 {row['id']} ({row['host']}:{row['port']})")
        if str(node['node_id']) != str(row['id']):
            raise ScaleError(f"已有节点 {row['host']}:{row['port']} 的 node_id 与 node_map 不一致。")
        if node['server_version_num'] != coord['server_version_num'] or node['extensions'] != coord['extensions']:
            raise ScaleError(f"已有节点 {row['host']}:{row['port']} 的 PostgreSQL 或扩展版本与协调者不一致。")
        if node['cluster_uuid'] != coord['cluster_uuid']:
            raise ScaleError(f"已有节点 {row['host']}:{row['port']} 的集群 UUID 与协调者不一致；停止扩容并检查身份。")
        if node['bootstrap_voters'] != coord['bootstrap_voters']:
            raise ScaleError(f"已有节点 {row['host']}:{row['port']} 的初始投票成员清单与协调者不一致；停止扩容。")
        if node['node_identity']['genesis'] != coord['node_identity']['genesis']:
            raise ScaleError(f"已有节点 {row['host']}:{row['port']} 的共同初始证书与协调者不一致。")
        if verify_add_sql and str(row['id']) == str(coord['node_id']) and any(
                node['node_identity'].get(k) != coord['node_identity'].get(k)
                for k in ('node_id', 'cluster_uuid', 'system_identifier', 'incarnation')):
            raise ScaleError('node_map 的协调者地址与管理连接的持久身份不一致；停止扩容。')
        check_discovery_bindings(node['peers'], identities, f"已有节点 {row['host']}:{row['port']}")
        registered = identities.get(row['id'])
        if registered and any(node['node_identity'].get(k) != registered.get(k)
                              for k in ('node_id', 'cluster_uuid', 'system_identifier', 'incarnation')):
            raise ScaleError(f"已有节点 {row['host']}:{row['port']} 的持久身份与控制组登记不同。")
        if node['coordinator_id'] != coord['coordinator_id']:
            raise ScaleError(f"已有节点 {row['host']}:{row['port']} 的协调者节点号不一致。")
        if row['id'] not in identities:
            return None  # Address-only/retired projections cannot supply a vote.
        try:
            state = psql.json(row['host'], row['port'], CONTROL_MEMBERSHIP_PROBE)
        except ScaleError as exc:
            raise ScaleError(f"无法检查节点 {row['host']}:{row['port']} 的控制组状态：{exc}") from None
        if not isinstance(state, dict) or any(state.get(k) != expected.get(k) for k in CONTROL_CONFIG_FIELDS):
            raise ScaleError(f"节点 {row['host']}:{row['port']} 的持久控制组配置尚未一致；检查追平后按原请求重试。")
        if state.get('role') == 'leader':
            if state.get('local_voter') is not True or state.get('local_node') != row['id']:
                raise ScaleError('控制组 Leader 的本机身份或投票资格无效。')
            term = state.get('current_term')
            if type(term) is not int or term <= 0:
                raise ScaleError('控制组 Leader 未返回有效任期。')
            return row, term
        return None

    leaders = [result for result in collect_node_probes(inspect, nodes) if result is not None]
    if len(leaders) != 1:
        raise ScaleError(f'控制组当前检测到 {len(leaders)} 个 Leader；请等待选举稳定后再执行。')
    leader, term = leaders[0]
    try:
        quorum = psql.json(leader['host'], leader['port'], QUORUM_PROBE)
    except ScaleError as exc:
        raise ScaleError(f"无法核对控制组 Leader {leader['host']}:{leader['port']} 的多数派：{exc}") from None
    if not isinstance(quorum, dict) or any(type(quorum.get(k)) is not bool for k in ('leader', 'quorum')):
        raise ScaleError(f"阶段 control_quorum：节点 {leader['id']} ({leader['host']}:{leader['port']}) "
                         '返回了无效的 Leader/多数派观测，未发起成员变更；核对服务端接口版本与日志后按原参数重试。')
    if quorum['leader'] is not True or quorum['quorum'] is not True:
        detail = ('控制组 Leader 不稳定或本次读屏障没有观察到多数派应答；'
                  f"阶段 control_quorum，节点 {leader['id']} ({leader['host']}:{leader['port']})，"
                  f"leader={quorum['leader']}，quorum={quorum['quorum']}，"
                  f"配置 index={expected.get('config_index')}、phase={expected.get('phase')}，"
                  f"投票集={expected.get('committed_voters')}，联合新集={expected.get('effective_new_voters')}。"
                  '这不是某个节点离线的确定结论；检查该 Leader 的任期、复制/持久化错误、'
                  '节点间连接及负载，等当前配置的持久应答恢复后按原参数重试。未发起新的成员变更。')
        if quorum['leader'] is True and quorum['quorum'] is False:
            raise _QuorumNotObserved(detail)
        raise ScaleError(detail)
    check_control_leader(quorum.get('membership'), expected, leader['id'], term)
    members['control_leader'] = (leader, term)
    if verify_add_sql:
        _check_add_sql_contract(psql, coord, nodes, identities, target_host, target_port)
        _check_add_address_inventory(psql, coord, nodes, identities, target_host, target_port)


def coordinator(psql: Psql, args) -> tuple[dict, dict]:
    info = probe(psql, args.coordinator_host, args.coordinator_port, '协调者')
    basic_check(info, '协调者')
    try:
        role = psql.json(args.coordinator_host, args.coordinator_port, CITUS_ROLE_PROBE)
    except ScaleError as exc:
        raise ScaleError('无法核对管理入口的 Citus 协调者角色；检查扩展 SQL、连接地址及权限。' + str(exc)) from None
    if not isinstance(role, dict) or role.get('coordinator') is not True:
        raise ScaleError('所连管理入口不是 Citus 协调者；请核对 --coordinator-host/--coordinator-port 和 Citus 节点角色。')
    if not info['local_group']:
        raise ScaleError('协调者缺少 pg_dist_local_group，不能验证 Citus 节点身份。')
    members = psql.json(args.coordinator_host, args.coordinator_port, MEMBERS_PROBE)
    if (not isinstance(members, dict) or type(members.get('local_group')) is not int or
            not isinstance(members.get('nodes'), list) or not members['nodes'] or
            not isinstance(members.get('citus'), list)):
        raise ScaleError('管理入口返回的 node_map 或 Citus 节点元数据格式无效；停止管理操作并核对扩展版本。')
    if members['local_group'] != 0:
        raise ScaleError('所连节点不是 Citus 协调者；请指定协调者主机和端口。')
    seen_ids, seen_endpoints = set(), set()
    for item in members['nodes']:
        if (not isinstance(item, dict) or type(item.get('id')) is not int or
                not 1 <= item['id'] <= 65534 or
                not isinstance(item.get('host'), str) or
                not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', item['host']) or
                type(item.get('port')) is not int or not 1 <= item['port'] <= 65535 or
                not isinstance(item.get('status'), str) or not item['status']):
            raise ScaleError('node_map 返回无效的节点号、地址、端口或状态；停止管理操作并核对节点映射。')
        endpoint = (item['host'], item['port'])
        if item['id'] in seen_ids or endpoint in seen_endpoints:
            raise ScaleError('node_map 的节点号或地址重复；停止管理操作并核对元数据。')
        seen_ids.add(item['id'])
        seen_endpoints.add(endpoint)
    for item in members['citus']:
        if (not isinstance(item, dict) or not isinstance(item.get('host'), str) or
                type(item.get('port')) is not int or not 1 <= item['port'] <= 65535 or
                not isinstance(item.get('active'), bool) or
                not isinstance(item.get('role'), str)):
            raise ScaleError('Citus 节点目录返回无效行；停止管理操作并核对 pg_dist_node。')
    try:
        own_id = int(info['node_id'])
    except (TypeError, ValueError):
        raise ScaleError('管理入口未返回有效 pg_raft.node_id；检查 Raft 预加载和节点配置。') from None
    if not any(item['id'] == own_id and item['status'] == 'active' for item in members['nodes']):
        raise ScaleError('管理入口的节点号在 node_map 中没有唯一活跃登记；停止管理操作并核对协调者身份。')
    return info, members


_ADD_PENDING_MESSAGES = frozenset({
    'node admission paused at passive control-prefix catch-up',
    'node admission paused at learner catch-up',
    'node admission paused at stable membership catch-up',
})

# Apply this bound only after the server has explicitly paused the original
# operation. A false observation can represent a persistent failure as well as
# a short gap, so neither this limit nor the overall deadline is optional.
_ADD_QUORUM_RECHECK_LIMIT = 30
_ADD_QUORUM_RECHECK_INTERVAL = 2


def _confirmed_add_pause(raw: object, operation_key: str, stdout: object,
                         returncode: object) -> str | None:
    """Recognize only one unambiguous top-level server pause for this identity."""
    if (not isinstance(raw, str) or not isinstance(stdout, str) or stdout != ''
            or type(returncode) is not int or returncode not in (1, 3)):
        return None
    # The expected verbose psql output consists solely of PostgreSQL's
    # single-line diagnostic fields in their normal order. Refuse unknown or
    # continuation lines: they could be transport diagnostics following the
    # server error, so the client cannot safely decide to send the request again.
    lines = raw.splitlines()
    if not lines:
        return None
    fields = []
    for line in lines:
        match = re.fullmatch(r'(ERROR|DETAIL|HINT|CONTEXT|LOCATION):[ \t]+([^\r\n]+)', line)
        if not match:
            return None
        fields.append((match.group(1), match.group(2).strip()))
    names = [name for name, _ in fields]
    if (names[:2] != ['ERROR', 'DETAIL'] or len(set(names)) != len(names)
            or names[2:] != [n for n in ('HINT', 'CONTEXT', 'LOCATION') if n in names]):
        return None
    transport = re.compile(r'(?:server closed the connection|connection (?:to server )?was lost|'
                           r'connection reset by peer|could not (?:send|receive) data|'
                           r'terminating connection|ssl syscall error|timeout expired|'
                           r'canceling statement due to)', re.I)
    if any(transport.search(value) for _, value in fields):
        return None
    match = re.fullmatch(r'55000:[ \t]+(.+)', fields[0][1])
    if not match or match.group(1) not in _ADD_PENDING_MESSAGES:
        return None
    if (len(re.findall(r'(?i)operation\s*=', fields[1][1])) != 1
            or not re.match(r'^operation=' + re.escape(operation_key) + r'(?:\s|$)', fields[1][1])):
        return None
    return match.group(1)


class _DeadlinePsql:
    """Limit each call, including retry preflight, to the same add budget."""
    def __init__(self, inner: Psql, deadline: float):
        self.inner = inner
        self.deadline = deadline

    def remaining(self) -> float:
        remaining = self.deadline - time.monotonic()
        if remaining <= 0:
            raise ScaleError('扩容等待预算已耗尽；保留原操作键并检查当前状态后按相同参数续做。')
        return remaining

    def run(self, host: str, port: int, sql: str, *, verbose: bool = False) -> str:
        return self.inner.run(host, port, sql, timeout=self.remaining(), verbose=verbose)

    def json(self, host: str, port: int, sql: str) -> object:
        raw = self.run(host, port, sql)
        try:
            return json.loads(raw)
        except json.JSONDecodeError:
            raise ScaleError('节点返回了非预期结果，无法可靠完成检查；请检查客户端输出与服务端日志。') from None


def _admission_identity(info: dict, label: str) -> tuple:
    identity = info.get('node_identity')
    if not isinstance(identity, dict):
        raise ScaleError(f'{label} 无法核对原节点身份；停止自动续做。')
    keys = ('cluster_uuid', 'node_id', 'system_identifier', 'incarnation', 'genesis')
    if any(k not in identity or identity[k] is None for k in keys):
        raise ScaleError(f'{label} 原节点身份不完整；停止自动续做。')
    return tuple(identity[k] for k in keys)


_ADD_PREFLIGHT_QUORUM_WAIT_SECONDS = 60
_ADD_PREFLIGHT_QUORUM_RECHECK_LIMIT = 30
_ADD_PREFLIGHT_QUORUM_RECHECK_INTERVAL = 2


def recheck_add_preflight_quorum(psql: Psql, args, coord: dict, target: dict,
                                 nid: int, already: bool, first_error: _QuorumNotObserved):
    """Recheck only an explicit no-quorum observation before the first add SQL."""
    coord_identity = _admission_identity(coord, '协调者')
    target_identity = _admission_identity(target, '目标节点')
    bounded = _DeadlinePsql(psql, time.monotonic() + min(args.timeout, _ADD_PREFLIGHT_QUORUM_WAIT_SECONDS))
    last_error = first_error
    try:
        for attempt in range(_ADD_PREFLIGHT_QUORUM_RECHECK_LIMIT):
            if bounded.remaining() <= _ADD_PREFLIGHT_QUORUM_RECHECK_INTERVAL:
                raise ScaleError('初次预检的多数派重验等待预算不足。')
            print(f'初次预检尚未观察到控制组多数派；本次尚未发出 add SQL，'
                  f'将重新核对身份和配置（第 {attempt + 1} 次等待）。', file=sys.stderr, flush=True)
            time.sleep(_ADD_PREFLIGHT_QUORUM_RECHECK_INTERVAL)
            bounded.remaining()
            current_coord, members = coordinator(bounded, args)
            current_target = probe(bounded, args.host, args.port, '目标节点')
            if (_admission_identity(current_coord, '协调者') != coord_identity or
                    _admission_identity(current_target, '目标节点') != target_identity):
                raise ScaleError('节点或协调者持久身份与初次预检不一致。')
            if args.node_name and not current_coord.get('set_name_fn'):
                raise ScaleError('协调者缺少 shardpg.set_node_name(text,integer,text)；请先安装配套扩容 SQL。')
            current_nid, current_already = check_add(current_coord, current_target, members,
                                                     args.host, args.port)
            if current_nid != nid or current_already != already:
                raise ScaleError('目标节点号或登记状态与初次预检不一致；请检查并发管理操作。')
            try:
                check_existing(bounded, current_coord, members, args.host, args.port, nid, already,
                               verify_add_sql=True)
            except _QuorumNotObserved as exc:
                last_error = exc
                continue
            bounded.remaining()
            return current_coord, members, current_target, current_nid, current_already
        raise ScaleError('初次预检的多数派重验次数已耗尽。')
    except ScaleError as exc:
        raise ScaleError('初次扩容预检未通过；本次尚未发出 add SQL。'
                         '此前的原扩容请求可能已经部分完成，请保留原身份和操作键并检查状态。'
                         f'{exc}\n最近一次多数派观测：{last_error}') from None


def finish_managed_node_binding(db: Psql, args, coord: dict, target: dict, nid: int) -> None:
    """Use the original managed database and independently verified target identity."""
    coord_endpoint = (args.coordinator_host, args.coordinator_port)
    target_endpoint = (args.host, args.port)
    projected = ("SELECT coalesce((SELECT partdist.verified_managed_database_binding(bind_request) "
                 "FROM partdist.managed_database_identity WHERE singleton),'null'::jsonb);")
    try:
        source = db.json(*coord_endpoint, projected)
        if source is None:
            source = db.json(*coord_endpoint, 'SELECT partdist.pg_raft_recovery_database_binding();')
            if not isinstance(source, dict) or not source.get('database'):
                empty = db.json(*coord_endpoint,
                    'SELECT to_jsonb(NOT EXISTS(SELECT FROM partdist.partition_map) '
                    'AND NOT EXISTS(SELECT FROM pg_catalog.pg_dist_shard));')
                if empty is True:
                    print('控制组入簇完成。协调数据库尚无受管分片或已核验的业务数据库绑定。')
                    return
                raise ScaleError('已有分片，但协调数据库的原绑定不可验证；请先恢复原数据库身份。')
        database = canonical_cluster_uuid(source.get('database'), '协调数据库')
        cluster = canonical_cluster_uuid(coord['cluster_uuid'], '协调者')
        if source.get('cluster') != cluster or int(source['node_id']) != int(coord['node_id']):
            raise ScaleError('协调数据库绑定与本节点身份不一致。')
        incarnation = canonical_cluster_uuid(target['node_identity']['incarnation'], '目标节点')
        expected = {'cluster': cluster, 'database': database, 'node_incarnation': incarnation,
                    'node_id': nid, 'system_identifier': str(target['node_identity']['system_identifier'])}
        prior = db.json(*target_endpoint, projected)
        if prior is None:
            prior = db.json(*target_endpoint, 'SELECT partdist.pg_raft_recovery_database_binding();')
        if isinstance(prior, dict) and prior.get('request'):
            if any(prior.get(k) != v for k, v in expected.items()):
                raise ScaleError('目标已有不同的业务数据库绑定；请核对原节点和数据库。')
            request = canonical_cluster_uuid(prior['request'], '目标绑定请求')
        else:
            request = str(uuid.uuid5(uuid.UUID(incarnation), 'initial-db-bind:' + database))
            leader = db.json(*coord_endpoint,
                "SELECT partdist.pg_raft_registered_node_identity("
                "(partdist.pg_raft_membership_status(0)->>'leader_node')::int);")
            if not isinstance(leader, dict) or leader.get('state') != 'active' or leader.get('cluster_uuid') != cluster:
                raise ScaleError('控制组暂时无法认证当前 leader，请待其恢复后续做原请求。')
            result = db.json(leader['hostname'], int(leader['port']),
                f"SELECT partdist.pg_raft_control_bind_database({nid},'{database}'::uuid,'{request}'::uuid);")
            if (not isinstance(result, dict) or result.get('state') != 'control_committed'
                    or result.get('request') != request or result.get('database_uuid') != database
                    or result.get('node_id') != nid):
                raise ScaleError(f'绑定尚待确认。保留请求 {request} 并按原参数重试。')
        proof = db.json(*target_endpoint,
            f"SELECT partdist.install_managed_database_binding('{request}'::uuid);")
        if (not isinstance(proof, dict) or proof.get('request') != request or
                any(proof.get(k) != v for k, v in expected.items())):
            raise ScaleError('目标未返回匹配的数据库、节点及持久控制日志凭据。')
        print(f'已核验目标节点 {nid} 的业务数据库绑定，控制日志索引 {proof["control_index"]}。')
    except (ScaleError, KeyError, TypeError, ValueError) as exc:
        raise ScaleError('节点控制组入簇已完成，业务数据库绑定阶段未确认。'
                         '保留原数据目录，恢复控制组、认证或数据库身份后按相同 add-node 参数续做。'
                         + str(exc)) from None


def run_add_with_retry(psql: Psql, args, sql: str, coord: dict, target: dict, nid: int) -> str:
    """Retry only an explicit server pause, never a lost or ambiguous reply."""
    coord_identity = _admission_identity(coord, '协调者')
    target_identity = _admission_identity(target, '目标节点')
    operation_key = f'add:{target_identity[0]}:{nid}:{target_identity[3]}'
    print(f'本次原操作键：{operation_key}；该键由目标持久身份推导，'
          '不代表服务端已登记。结果未知时先查询状态；未观察到记录也不能证明远程未执行。',
          file=sys.stderr, flush=True)
    bounded = _DeadlinePsql(psql, time.monotonic() + args.timeout)
    attempts = 0
    while True:
        attempts += 1
        try:
            return bounded.run(args.coordinator_host, args.coordinator_port, sql, verbose=True)
        except ScaleError as exc:
            phase = _confirmed_add_pause(exc.database_error, operation_key,
                                         exc.database_stdout, exc.database_returncode)
            if phase is None:
                raise
            print(f'服务端确认原扩容操作 {operation_key} 暂停于 {phase}；'
                  f'正在核对原身份和集群状态后续做（第 {attempts} 次调用）。',
                  file=sys.stderr, flush=True)
            try:
                for rechecks in range(_ADD_QUORUM_RECHECK_LIMIT + 1):
                    # Re-read all identities and membership on every attempt;
                    # the previous quorum sample isn't an atomic lease.
                    current_coord, members = coordinator(bounded, args)
                    current_target = probe(bounded, args.host, args.port, '目标节点')
                    if (_admission_identity(current_coord, '协调者') != coord_identity or
                            _admission_identity(current_target, '目标节点') != target_identity):
                        raise ScaleError('节点或协调者持久身份与原请求不一致；停止自动续做。')
                    current_nid, already = check_add(current_coord, current_target, members,
                                                     args.host, args.port)
                    if current_nid != nid:
                        raise ScaleError('目标节点号与原请求不一致；停止自动续做。')
                    try:
                        check_existing(bounded, current_coord, members, args.host, args.port, nid, already,
                                       verify_add_sql=True)
                    except _QuorumNotObserved as quorum_error:
                        if rechecks >= _ADD_QUORUM_RECHECK_LIMIT:
                            raise ScaleError(f'控制组多数派重验次数已耗尽；{quorum_error}') from None
                        if bounded.remaining() <= _ADD_QUORUM_RECHECK_INTERVAL:
                            raise ScaleError(f'扩容等待预算不足以重验多数派；{quorum_error}') from None
                        print(f'原扩容操作 {operation_key} 暂停后尚未观察到控制组多数派；'
                              f'未发出续做，将重新核对身份和状态（第 {rechecks + 1} 次等待）。',
                              file=sys.stderr, flush=True)
                        time.sleep(_ADD_QUORUM_RECHECK_INTERVAL)
                        bounded.remaining()
                        continue
                    check_group0_change_supported(bounded, args.coordinator_host, args.coordinator_port,
                                                  already=already)
                    check_citus_links(bounded, members, args.host, args.port)
                    break
                remaining = bounded.remaining()
                if remaining <= 2:
                    raise ScaleError('扩容等待预算不足以再次调用；保留原操作键并检查状态后续做。')
                time.sleep(2)
                bounded.remaining()
            except ScaleError as recheck_error:
                raise ScaleError(f'原扩容操作 {operation_key} 已报告暂停；自动续做未发出，'
                                 f'请保留身份和操作键并检查状态：{recheck_error}\n原暂停详情：{exc}') from None


def run_local(command: list[str], timeout: int, env: dict | None = None) -> str:
    try:
        result = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                                text=True, timeout=timeout, env=env, check=False)
    except FileNotFoundError:
        raise ScaleError(f'找不到 PostgreSQL 程序 {command[0]}；请检查 --pg-bin。') from None
    except subprocess.TimeoutExpired:
        raise ScaleError('本机初始化/启动超时；数据目录可能已创建，请检查本机日志和进程。') from None
    if result.returncode:
        raise ScaleError('本机初始化/启动失败：' + (result.stderr.strip() or result.stdout.strip() or '无错误详情'))
    return result.stdout


def pg_quote(value: str) -> str:
    if '\n' in value or '\r' in value or '\x00' in value:
        raise ScaleError('配置值不能包含换行或 NUL。')
    return "'" + value.replace('\\', '\\\\').replace("'", "''") + "'"


PREPARE_MARKER = '.shardpgctl_prepare.json'


NODE_IDENTITY_PROBE = 'SELECT partdist.pg_raft_node_identity_status()'


def certificate_members(info: object, coord: dict) -> str:
    """Validate the server's durable common certificate before local initdb."""
    if not isinstance(info, dict) or info.get('state') != 'active' or \
       info.get('cluster_uuid') != coord['cluster_uuid'] or \
       str(info.get('node_id')) != str(coord['node_id']):
        raise ScaleError('协调者未提供有效的已接纳节点身份；先检查本地身份证明和控制日志恢复。')
    nodes = info.get('genesis')
    expected = [int(n) for n in coord['bootstrap_voters'].split(',')]
    if not isinstance(nodes, list) or len(nodes) != len(expected):
        raise ScaleError('协调者初始成员证书与 bootstrap_voters 不一致；拒绝初始化新节点。')
    members, system_ids, incarnations = [], set(), set()
    for n, wanted in zip(nodes, expected):
        if not isinstance(n, dict) or type(n.get('node_id')) is not int or n['node_id'] != wanted:
            raise ScaleError('协调者初始成员证书存在错序或重复节点。')
        sid = n.get('system_identifier')
        if not isinstance(sid, str) or not re.fullmatch(r'[1-9][0-9]{0,19}', sid) or int(sid) > 2**64-1:
            raise ScaleError('协调者初始成员证书的 system identifier 无效。')
        incarnation = canonical_cluster_uuid(n.get('incarnation'), '节点 incarnation')
        if sid in system_ids or incarnation in incarnations:
            raise ScaleError('协调者初始成员证书存在重复数据库身份或 incarnation。')
        system_ids.add(sid); incarnations.add(incarnation)
        members.append(f'{wanted}:{sid}:{incarnation}')
    return ','.join(members)


def load_node_certificate(psql: Psql, args, coord: dict) -> dict:
    try:
        info = psql.json(args.coordinator_host, args.coordinator_port, NODE_IDENTITY_PROBE)
    except ScaleError as exc:
        raise ScaleError(f'准备节点预检阶段：无法读取协调者的持久节点证书。原因：{exc}。'
                         '需要安装匹配的严格身份版本并完成可验证的身份初始化；不会新建 PGDATA。') from None
    certificate_members(info, coord)
    return info


def initialize_node_certificate(args, binary: Path, data: Path, certificate: dict,
                                coord: dict) -> None:
    # This runs only on the newly created, still stopped PGDATA. The UUID is
    # saved by the native immutable-store helper before the server may start.
    raw = run_local([str(binary / 'pg_controldata'), str(data)], args.timeout,
                    dict(os.environ, LC_ALL='C', LANG='C'))
    matches = re.findall(r'^Database system identifier:\s*([1-9][0-9]*)\s*$', raw, re.M)
    if len(matches) != 1 or int(matches[0]) > 2**64-1:
        raise ScaleError('pg_controldata 未返回唯一有效的 system identifier；保留未启动的 PGDATA。')
    bundle = data / 'shardpg-node-certificate'
    bundle.mkdir(mode=0o700)
    fd = os.open(data, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)
    tool = str(binary / 'pg_raft_node_genesis')
    run_local([tool, 'create', str(bundle), coord['cluster_uuid'],
               certificate_members(certificate, coord)], args.timeout)
    run_local([tool, 'install', str(data), str(bundle), str(args.node_id),
               matches[0], str(uuid.uuid4())], args.timeout)


def preparation_timeouts(info: dict, label: str) -> dict:
    """Read numeric pg_settings values; current_setting may render '2min'.

    New directories inherit the management entry's operating profile. This
    changes no existing member, quorum threshold or ACK durability rule.
    """
    limits = {'pg_raft.election_timeout_ms': (200, 60000),
              'pg_raft.heartbeat_ms': (50, 10000),
              'shardpg.prepare_timeout_ms': (100, 600000),
              'shardpg.coordinate_timeout_ms': (1000, 3600000)}
    profile = info.get('protocol_timeouts')
    if not isinstance(profile, dict) or profile.keys() != limits.keys():
        raise ScaleError(f'{label}缺少完整的 Raft/VACU 超时配置；请检查扩展与补丁版本，不会新建或重写 PGDATA。')
    for name, (low, high) in limits.items():
        value = profile[name]
        if type(value) is not int or not low <= value <= high:
            raise ScaleError(f'{label}的 {name} 不是合法的毫秒数；请核对 pg_settings.setting，不会新建或重写 PGDATA。')
    if profile['pg_raft.heartbeat_ms'] >= profile['pg_raft.election_timeout_ms']:
        raise ScaleError(f'{label}的 Raft 心跳间隔不小于选举超时；请先修正运行配置，不会新建或重写 PGDATA。')
    return dict(profile)


def prepare_identity(args, cluster_uuid: str, bootstrap_voters: str,
                     cidrs: list[str], data: Path, timeouts: dict | None = None) -> dict:
    """Non-secret parameters fixed by one local PGDATA preparation."""
    identity = {
        'version': 1, 'node_id': args.node_id,
        'node_name': args.node_name if isinstance(getattr(args, 'node_name', None), str) else None,
        'host': args.host, 'port': args.port, 'cluster_uuid': cluster_uuid,
        'bootstrap_voters': bootstrap_voters, 'allow_cidr': sorted(set(cidrs)),
        'listen_address': args.listen_address, 'tso_host': args.tso_host,
        'tso_port': args.tso_port, 'max_prepared_transactions': args.max_prepared_transactions,
        'max_worker_processes': args.max_worker_processes, 'max_groups': args.max_groups,
    }
    if type(getattr(args, 'wal_keep_mb', None)) is int:
        identity['wal_keep_mb'] = args.wal_keep_mb
    if timeouts is not None:
        identity['protocol_timeouts'] = dict(timeouts)
    for filename in ('postgresql.conf', 'pg_hba.conf'):
        path = data / filename
        if path.is_symlink():
            raise ScaleError(f'{path} 是符号链接；无法验证本地配置。')
        try:
            identity[filename + '_sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
        except OSError:
            raise ScaleError(f'无法读取 {path}；保留目录并核对准备状态。') from None
    return identity


def verify_prepared_service(args, binary: Path, local_env: dict) -> None:
    # The socket client authenticates the management query. The PostgreSQL
    # backend opens a separate TCP connection with its own service credentials.
    try:
        raw = run_local([str(binary / 'psql'), '-X', '-qAt', '-v', 'ON_ERROR_STOP=1',
                         '-c', SERVICE_PROBE], args.timeout, local_env)
        health = json.loads(raw)
        check_service_connectivity({'node_id': args.node_id, 'service_probe_fn': True,
                                    'service_connectivity': health}, '新节点')
        if type(health.get('port')) is not int or health['port'] != args.port:
            raise ScaleError('服务自连接返回的端口与准备请求不一致。')
    except (ScaleError, ValueError) as exc:
        raise ScaleError(f'本地初始化已完成，服务自连接核验失败：{exc}\n'
                         '保留现有 PGDATA 和准备标记，修复服务环境后以原参数重试 prepare-node。') from None


def verify_prepared_local(args, coord: dict, members: dict, data: Path,
                          binary: Path, password: str, cidrs: list[str],
                          cluster_uuid: str, bootstrap_voters: str, peers: list[str], certificate: dict) -> None:
    """Read-only retry: marker, live PGDATA, immutable identity and effective configuration."""
    marker = data / PREPARE_MARKER
    if marker.is_symlink() or not marker.is_file():
        raise ScaleError(f'{data} 已存在但缺少可信的完成标记 {PREPARE_MARKER}；'
                         '可能是其他实例或上次准备未完成。保留目录并检查日志，不会重新 initdb。')
    try:
        saved = json.loads(marker.read_text(encoding='utf-8'))
    except (OSError, UnicodeError, json.JSONDecodeError):
        raise ScaleError(f'{data} 的准备完成标记损坏；保留目录并检查原始初始化记录。') from None
    # Historical v1 markers omitted timing. Keep their original comparison;
    # never rewrite them or claim that an unrecorded profile was inherited.
    saved_timeouts = (preparation_timeouts(saved, '原准备完成标记')
                      if isinstance(saved, dict) and 'protocol_timeouts' in saved else None)
    expected = prepare_identity(args, cluster_uuid, bootstrap_voters, cidrs, data, saved_timeouts)
    if saved != expected:
        differing = ', '.join(sorted(k for k in expected if saved.get(k) != expected[k])) if isinstance(saved, dict) else 'format'
        raise ScaleError(f'{data} 已由不同准备参数创建（{differing}）；保留 PGDATA，不修改或重新初始化。')
    entry = f'{args.node_id}@{args.host}:{args.port}'
    for member in members['nodes']:
        if member['id'] == args.node_id or (member['host'], member['port']) == (args.host, args.port):
            if (member['id'], member['host'], member['port'], member['status']) != (
                    args.node_id, args.host, args.port, 'active'):
                raise ScaleError('协调者已有冲突的节点号或地址登记；保留目标 PGDATA。')
    local_env = dict(os.environ, PGPASSWORD=password, PGHOST='/tmp', PGPORT=str(args.port),
                     PGDATABASE=args.database, PGUSER='postgres',
                     PGCONNECT_TIMEOUT=str(args.connect_timeout))
    try:
        raw = run_local([str(binary / 'psql'), '-X', '-qAt', '-v', 'ON_ERROR_STOP=1',
                         '-c', BASE_PROBE], args.timeout, local_env)
        info = json.loads(raw.strip())
        map_raw = run_local([str(binary / 'psql'), '-X', '-qAt', '-v', 'ON_ERROR_STOP=1',
                             '-c', MEMBERS_PROBE], args.timeout, local_env)
        local_map = json.loads(map_raw.strip())
        hooks_raw = run_local([str(binary / 'psql'), '-X', '-qAt', '-v', 'ON_ERROR_STOP=1',
                               '-c', HOOK_PROBE], args.timeout, local_env)
        hooks = json.loads(hooks_raw.strip())
        identity_raw = run_local([str(binary / 'psql'), '-X', '-qAt', '-v', 'ON_ERROR_STOP=1',
                                  '-c', NODE_IDENTITY_PROBE], args.timeout, local_env)
        local_identity = json.loads(identity_raw.strip())
    except (ScaleError, ValueError, TypeError) as exc:
        raise ScaleError(f'不能只凭完成标记确认现有 PGDATA；无法读取运行中的本地实例：{exc}。'
                         '保留目录，检查认证、端口和服务状态。') from None
    if not isinstance(info, dict) or not isinstance(local_map, dict) or not isinstance(hooks, dict) or not isinstance(local_identity, dict):
        raise ScaleError('现有 PGDATA 返回无效的本地身份或地址表；保留目录。')
    actual_seeds = discovery_bindings(info.get('peers', ''))
    expected_seeds = discovery_bindings(','.join(peers if entry in peers else peers + [entry]))
    expected_tso = f'host={args.tso_host} port={args.tso_port} dbname=postgres user=postgres'
    local_nodes = local_map.get('nodes') if isinstance(local_map.get('nodes'), list) else []
    own_rows = [n for n in local_nodes if isinstance(n, dict) and n.get('id') == args.node_id]
    checks = {
        'data_directory': str(Path(str(info.get('data_directory', ''))).resolve()) == str(data.resolve()),
        'node_id': str(info.get('node_id')) == str(args.node_id),
        'durable_node_identity': local_identity.get('node_id') == args.node_id and
            local_identity.get('cluster_uuid') == cluster_uuid and
            local_identity.get('state') in ('not_admitted', 'staging', 'active') and
            local_identity.get('genesis') == certificate['genesis'],
        'cluster_uuid': info.get('cluster_uuid') == cluster_uuid,
        'bootstrap_voters': info.get('bootstrap_voters') == bootstrap_voters,
        'port': info.get('port') == args.port,
        'listen_addresses': info.get('listen_addresses') == args.listen_address,
        'coordinator_id': str(info.get('coordinator_id')) == str(coord.get('coordinator_id')),
        'peers': actual_seeds.get(args.node_id) == (args.host, args.port) and
                 all(n not in expected_seeds or expected_seeds[n] == endpoint
                     for n, endpoint in actual_seeds.items()),
        'raft_enabled': str(info.get('raft_enabled', '')).lower() in ('on', 'true'),
        'prepared': info.get('prepared') == args.max_prepared_transactions,
        'workers': info.get('workers') == args.max_worker_processes,
        'max_groups': info.get('max_groups') == args.max_groups,
        'tso_conninfo': info.get('tso_conninfo') == expected_tso,
        'server_version_num': info.get('server_version_num') == coord.get('server_version_num'),
        'extensions': info.get('extensions') == coord.get('extensions'),
        'in_recovery': info.get('in_recovery') is False,
        'router_hooks': info.get('hooks_ready_fn') is True and hooks.get('ready') is True,
        'node_map': isinstance(local_map.get('nodes'), list) and
                    all(isinstance(n, dict) for n in local_map['nodes']) and
                    sum(1 for n in local_map['nodes']
                        if (n.get('id'), n.get('host'), n.get('port'), n.get('status')) ==
                        (args.node_id, args.host, args.port, 'active')) == 1 and
                    not any((n.get('id') == args.node_id or
                             (n.get('host'), n.get('port')) == (args.host, args.port)) and
                            (n.get('id'), n.get('host'), n.get('port'), n.get('status')) !=
                            (args.node_id, args.host, args.port, 'active')
                            for n in local_map['nodes']),
        # prepare-node only records the requested display name locally. The
        # later add-node may not have applied that control entry yet.
        'node_name': len(own_rows) == 1 and own_rows[0].get('name') in (None, args.node_name),
    }
    preload = {x.strip().strip('"') for x in str(info.get('preload', '')).split(',')}
    checks['preload'] = {'citus', 'pg_partdist', 'pg_raft'} <= preload
    checks['first_shard'] = str(info.get('first_shard', '')).lower() in ('on', 'true')
    if saved_timeouts is not None:
        checks['protocol_timeouts'] = preparation_timeouts(info, '现有本地实例') == saved_timeouts
    try:
        hba = (data / 'pg_hba.conf').read_text(encoding='utf-8')
    except (OSError, UnicodeError):
        hba = ''
    hba_lines = {line.strip() for line in hba.splitlines() if not line.lstrip().startswith('#')}
    checks['hba'] = all(f'host all all {cidr} scram-sha-256' in hba_lines for cidr in cidrs)
    failed = sorted(k for k, ok in checks.items() if not ok)
    if failed:
        raise ScaleError(f'现有 PGDATA 与重复准备请求不一致（{", ".join(failed)}）；'
                         '保留目录，核对本地身份、配置和协调者扩展版本；不会修改现有数据。')
    verify_prepared_service(args, binary, local_env)
    print(f'already_prepared: {data} 的节点 {args.node_id} ({args.host}:{args.port}) 已按相同参数准备并通过本地身份、扩展和配置核对；未修改 PGDATA。')


def prepare_local(psql: Psql, args, coord: dict, members: dict) -> None:
    """Run on target host as the future server OS user; never overwrite a path."""
    cluster_uuid = canonical_cluster_uuid(coord.get('cluster_uuid'), '协调者')
    bootstrap_voters = canonical_bootstrap_voters(coord.get('bootstrap_voters'), '协调者')
    if args.node_id < 1 or args.node_id > 65534:
        raise ScaleError('节点号必须在 1～65534 之间。')
    require_supported_vacu_node(args.node_id, '准备的')
    require_supported_vacu_node(int(coord['node_id']), '协调者')
    for voter in bootstrap_voters.split(','):
        require_supported_vacu_node(int(voter), '初始投票成员')
    for existing in members['nodes']:
        if (isinstance(existing, dict) and existing.get('status') != 'removed' and
                type(existing.get('id')) is int):
            require_supported_vacu_node(existing['id'], '现有')
    if args.node_id == int(coord['node_id']):
        raise ScaleError('新节点号与协调者相同。')
    if args.node_id in {int(x) for x in bootstrap_voters.split(',')}:
        raise ScaleError('该节点号属于不可变初始投票成员集；新建 PGDATA 不能冒充旧成员。')
    data = Path(args.data_dir).expanduser()
    if not data.is_absolute():
        raise ScaleError('--data-dir 必须是绝对路径。')
    if data.is_symlink():
        raise ScaleError(f'数据目录 {data} 是符号链接；为保护现有数据，拒绝操作。')
    existing = data.exists()
    if existing and not data.is_dir():
        raise ScaleError(f'数据目录路径 {data} 已存在但不是目录；拒绝操作。')
    if existing and ((data / PREPARE_MARKER).is_symlink() or
                     not (data / PREPARE_MARKER).is_file()):
        raise ScaleError(f'数据目录 {data} 已存在但缺少可信的完成标记；保留现有数据，拒绝 initdb。')
    if any((n['id'] == args.node_id or (n['host'], n['port']) == (args.host, args.port))
           and (not existing or (n['id'], n['host'], n['port'], n['status']) !=
                (args.node_id, args.host, args.port, 'active'))
           for n in members['nodes']):
        raise ScaleError('节点号或主机端口组合已被不同身份占用；保留目标目录并核对协调者登记。')
    if not isinstance(coord['peers'], str) or not coord['peers']:
        raise ScaleError('协调者 peers 为空或不可读取，无法准备新节点。')
    peers = peer_entries(coord['peers'])
    if len(peers) >= 32 and not existing:
        raise ScaleError('控制面 peers 已达到 32 项上限。')
    entry = f'{args.node_id}@{args.host}:{args.port}'
    if any((v.split('@', 1)[0] == str(args.node_id) or
            v.split('@', 1)[1] == f'{args.host}:{args.port}') and (not existing or v != entry)
           for v in peers):
        raise ScaleError('节点号或主机端口组合已在 pg_raft.peers 中；请先检查是否有未完成的扩容。')
    cidrs = []
    for s in args.allow_cidr:
        try:
            cidrs.append(str(ipaddress.ip_network(s, strict=False)))
        except ValueError:
            raise ScaleError(f'无效的授权网段：{s}') from None
    if not cidrs:
        raise ScaleError('请至少用 --allow-cidr 指定一个允许数据库节点访问的网段。')
    if not data.parent.is_dir():
        raise ScaleError(f'数据目录的父目录不存在：{data.parent}。')
    if not existing:
        try:
            space = os.statvfs(data.parent)
        except OSError as exc:
            raise ScaleError(f'无法检查新数据目录父目录的可用容量：{exc}。') from None
        free_bytes = space.f_bavail * space.f_frsize
        free_inodes = space.f_favail
        if free_bytes < 256 * 1024 * 1024 or (free_inodes >= 0 and free_inodes < 1024):
            raise ScaleError(f'新节点数据目录容量不足：可用 {free_bytes} 字节、{free_inodes} 个 inode；'
                             '初始化至少需 256 MiB 和 1024 个 inode，实际分片迁移还需按业务数据另行估算。')
        max_wal_mb = coord.get('max_wal_mb')
        if type(max_wal_mb) is not int or not 1 <= max_wal_mb <= 2147483647:
            raise ScaleError('无法核对协调数据库的 max_wal_size，请检查 pg_settings 后重试。')
        keep_mb = getattr(args, 'wal_keep_mb', None)
        if type(keep_mb) is not int:
            keep_mb = max_wal_mb
        if free_bytes < keep_mb * 1024 * 1024:
            raise ScaleError(f'目标可用空间 {free_bytes} 字节，配置的 WAL 保留量为 {keep_mb} MiB。'
                             '请增加空间或按实际迁移跨度指定 --wal-keep-mb。')
    secret = Path(args.password_file).expanduser()
    try:
        password = secret.read_text().splitlines()[0]
    except (OSError, IndexError):
        raise ScaleError('无法读取 --password-file；请使用私有文件保存 PostgreSQL 管理用户口令。') from None
    if not password:
        raise ScaleError('密码文件为空。')
    binary = Path(args.pg_bin).expanduser()
    if not binary.is_absolute():
        raise ScaleError('--pg-bin 必须是绝对路径。')
    initdb, ctl = binary / 'initdb', binary / 'pg_ctl'
    for program in (initdb, ctl, binary / 'pg_controldata',
                    binary / 'pg_raft_init_history', binary / 'pg_raft_initdb', binary / 'pg_raft_node_genesis'):
        if not program.is_file() or not os.access(program, os.X_OK):
            raise ScaleError(f'PostgreSQL 安装不完整：{program} 不存在或不可执行。')
    if not (binary / 'psql').is_file() or not os.access(binary / 'psql', os.X_OK):
        raise ScaleError(f'PostgreSQL 安装不完整：{binary / "psql"} 不存在或不可执行。')
    certificate = load_node_certificate(psql, args, coord)
    if existing:
        verify_prepared_local(args, coord, members, data, binary, password, cidrs,
                              cluster_uuid, bootstrap_voters, peers, certificate)
        return
    timeouts = preparation_timeouts(coord, '协调管理入口')
    # Citus synchronizes role definitions during node registration. If the
    # coordinator's postgres role has no password, that synchronization can
    # clear the new node's bootstrap password and lock out SCRAM connections.
    # Check before creating any directory or starting a process.
    # Preparation creates a new, nonvoting PGDATA. The immutable genesis voter
    # list excludes this node, and this command does not register it in Citus
    # or propose a control-group membership change. The capability gate stays
    # on add-node, before that operation can change existing membership.
    check_prepare_password(psql, args)
    # A brand-new PGDATA cannot be used to repair an earlier incomplete
    # membership change. All existing nodes must still show the same peers.
    check_existing(psql, coord, members, args.host, args.port, args.node_id, False,
                   allow_resume=False)
    if any(n['id'] == args.node_id or (n['host'], n['port']) == (args.host, args.port)
           for n in members.get('control_nodes', members['nodes'])):
        raise ScaleError('节点号或地址已属于持久控制组；不能用新 PGDATA 代替旧身份。')
    if len(members.get('control_nodes', members['nodes'])) >= 32:
        raise ScaleError('当前地址登记已达到 32 个节点的实现上限；未创建数据目录。')
    new_peers = ','.join(peers + [entry])
    print(f'将在本机新建 {data} 并初始化节点 {entry}；不会覆盖已有目录。', flush=True)
    # pg_raft_initdb atomically claims the path, syncs its parent, invokes
    # initdb, then binds the new system identifier, node ID and cluster UUID.
    # It rejects even an existing empty directory and retains partial output.
    stage = '节点身份与组历史初始化'
    start_attempted = False
    started = False
    try:
        run_local([str(binary / 'pg_raft_initdb'), '--pg-bin', str(binary),
                   '--node-id', str(args.node_id), '--cluster-uuid', cluster_uuid,
                   '--bootstrap-voters', bootstrap_voters,
                   '-D', str(data), '--', '-U', 'postgres', '--no-locale',
                   '--encoding=UTF8', '--auth=scram-sha-256', '--pwfile', str(secret)],
                  args.timeout)
        stage = '持久化集群证书与本节点 incarnation'
        initialize_node_certificate(args, binary, data, certificate, coord)
        stage = '写入节点配置'
        config = [
            f'listen_addresses = {pg_quote(args.listen_address)}', f'port = {args.port}',
            "unix_socket_directories = '/tmp'",
            "shared_preload_libraries = 'citus,pg_partdist,pg_raft'",
            f'max_prepared_transactions = {args.max_prepared_transactions}',
            f'max_worker_processes = {args.max_worker_processes}',
            f"max_wal_size = '{max_wal_mb}MB'", f"wal_keep_size = '{keep_mb}MB'",
            f'pg_raft.max_groups = {args.max_groups}', 'pg_raft.raft_enabled = on',
            f'pg_raft.node_id = {args.node_id}',
            f'pg_raft.coordinator_node_id = {int(coord["coordinator_id"])}',
            f'pg_raft.peers = {pg_quote(new_peers)}',
            'shardpg.first_shard_coordinator = on',
            f"pg_partdist.tso_conninfo = {pg_quote('host='+args.tso_host+' port='+str(args.tso_port)+' dbname=postgres user=postgres')}",
        ]
        config.extend(f'{name} = {value}' for name, value in sorted(timeouts.items()))
        with (data / 'postgresql.conf').open('a') as f:
            f.write('\n# shardpgctl: new node\n' + '\n'.join(config) + '\n')
            f.flush()
            os.fsync(f.fileno())
        with (data / 'pg_hba.conf').open('a') as f:
            f.write('\n# shardpgctl: cluster endpoints\n')
            for cidr in cidrs:
                f.write(f'host all all {cidr} scram-sha-256\n')
            f.flush()
            os.fsync(f.fileno())
        stage = '启动节点'
        start_attempted = True
        run_local([str(ctl), '-D', str(data), '-l', str(data / 'shardpgctl.log'),
                   '-w', '-t', str(args.timeout), 'start'], args.timeout + 5)
        started = True
        stage = '初始化扩展'
        # A private in-memory environment is used for local bootstrap; no password
        # appears in argv, generated config, output or SQL.
        bootstrap = dict(os.environ, PGPASSWORD=password, PGHOST='/tmp',
                         PGPORT=str(args.port), PGDATABASE=args.database,
                         PGUSER='postgres', PGCONNECT_TIMEOUT=str(args.connect_timeout))
        for sql in ('CREATE EXTENSION IF NOT EXISTS citus',
                    'SET citus.enable_ddl_propagation=off; CREATE EXTENSION IF NOT EXISTS pg_partdist',
                    'SET citus.enable_ddl_propagation=off; CREATE EXTENSION IF NOT EXISTS pg_raft'):
            run_local([str(binary / 'psql'), '-X', '-q', '-v', 'ON_ERROR_STOP=1', '-c', sql], args.timeout, bootstrap)
        rows = members['nodes'] + [{'id': args.node_id, 'host': args.host, 'port': args.port, 'status': 'active'}]
        stage = '初始化本地地址元数据'
        values = ','.join(f"({int(x['id'])},{sql_literal(x['host'])},{int(x['port'])},{sql_literal(x['status'])},now())" for x in rows)
        run_local([str(binary / 'psql'), '-X', '-q', '-v', 'ON_ERROR_STOP=1', '-c',
                   'INSERT INTO partdist.node_map(node_id,hostname,port,status,last_heartbeat) VALUES ' + values],
                  args.timeout, bootstrap)
        stage = '持久化准备完成标记'
        marker = data / PREPARE_MARKER
        with marker.open('x', encoding='utf-8') as f:
            json.dump(prepare_identity(args, cluster_uuid, bootstrap_voters, cidrs, data, timeouts),
                      f, sort_keys=True, separators=(',', ':'))
            f.write('\n')
            f.flush()
            os.fsync(f.fileno())
        directory_fd = os.open(data, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory_fd)
        finally:
            os.close(directory_fd)
    except (ScaleError, OSError) as exc:
        state = ('实例已启动，但初始化未完成' if started else
                 '已发起启动，结果需用 pg_ctl status 和日志核对' if start_attempted else
                 '尚未发起实例启动')
        raise ScaleError(f'准备节点失败阶段：{stage}。原因：{exc}\n'
                         f'{state}；已保留 {data}，不会覆盖或自动删除。'
                         f'请检查 {data}/shardpgctl.log 和以上原因；不要对已有目录重复 initdb，'
                         '也不要通过补造空节点历史恢复旧数据。') from None
    verify_prepared_service(args, binary, bootstrap)
    print('节点实例已初始化并通过服务自连接核验。从管理机运行 add-node --check 检查节点间连接，再执行 add-node。')
    if isinstance(args.node_name, str) and args.node_name:
        print(f'节点显示名 {args.node_name} 尚未写入控制组；执行 add-node 时须再次指定 --node-name {args.node_name}。')
    print('Citus 会同步角色定义；请确保 --password-file 与协调者 postgres 角色密码相容，且服务进程的 PGPASSFILE 可用。')
    print('注意：initdb 不会验证共享库补丁或协议 ABI；须先部署与现有节点一致的完整安装产物。')
    print(f'初始化前本机父目录可用 {free_bytes} 字节、{free_inodes} 个 inode；这不保证容纳后续迁入分片。')


def operation_status_command(db: Psql, args) -> int:
    """Observe original request history without requiring all nodes healthy."""
    if not args.operation_key or len(args.operation_key) > 256:
        raise ScaleError('operation-key 必须为返回的原操作键，长度 1～256；不要生成新键。')
    value = db.json(args.coordinator_host, args.coordinator_port,
                    'SELECT partdist.scale_operation_status('
                    + sql_literal(args.operation_key) + ');')
    if (not isinstance(value, dict) or type(value.get('version')) is not int
            or value['version'] != 1 or value.get('operation_key') != args.operation_key
            or value.get('state') not in ('recorded', 'not_observed')
            or value.get('scope') != 'coordinator_management_journal'
            or value.get('current_consensus_checked') is not False
            or value.get('source_cleanup_authorized') is not False
            or any(not isinstance(value.get(k), list)
                   for k in ('changes', 'recent_events', 'restart_observations'))):
        raise ScaleError('操作观察返回无效或不匹配的结果；保留原请求，检查协调者接口版本。')
    op = value.get('operation')
    if value['state'] == 'not_observed':
        if op is not None or any(value[k] for k in ('changes', 'recent_events', 'restart_observations')):
            raise ScaleError('未观察到操作的答复包含冲突记录；保留原请求并检查协调者日志。')
        print(json.dumps(value, ensure_ascii=False))
        print('协调者未观察到该操作记录；不表示远程操作从未执行。核对原操作键、管理入口和集群，保留副本。')
        return 2
    if (not isinstance(op, dict) or op.get('operation_key') != args.operation_key
            or op.get('operation_kind') not in ('add_node', 'remove_node', 'move_replica')
            or op.get('outcome') not in ('confirmed', 'unknown', 'failed')
            or any(not isinstance(op.get(k), str) or not op[k]
                   for k in ('confirmed_stage', 'attempted_stage'))):
        raise ScaleError('操作阶段记录无效或不匹配；保留原请求并检查协调者日志。')
    print(json.dumps(value, ensure_ascii=False))
    print(f"记录的已确认阶段：{op['confirmed_stage']}；最近尝试：{op['attempted_stage']}；"
          f"结果：{op['outcome']}。")
    print('这是协调者的持久管理记录，未检查当前 Raft 配置、目标健康或清理条件。'
          '返回码 0 只表示查询成功；继续使用原命令参数及内部 UUID 续做。')
    return 0


def staged_replica_command(db: Psql, args) -> int:
    """Execute exactly one fixed product stage on the coordinator.

    Keep the standalone SELECT shape required by the VACU metadata exception.
    A stage observation is not a capability or permission to delete storage.
    """
    if args.action == 'prepare-replica':
        function = 'prepare_replica_move'
        values = (f'{sql_literal(args.shard)}, {sql_literal(args.from_host)}, {args.from_port}, '
                  f'{sql_literal(args.to_host)}, {args.to_port}')
        allowed = {'target_recovery_pending', 'baseline_pending', 'await_target_restart', 'learner_ready', 'complete'}
        finished = 'learner_ready'
        retry = '使用完全相同的分片及源、目标地址重试 prepare-replica；不要重新初始化目标。'
    else:
        if not re.fullmatch(r'move:[0-9]+:-?[0-9]+:[1-9][0-9]*:[1-9][0-9]*', args.operation_key):
            raise ScaleError('operation-key 必须使用 prepare-replica 返回的完整 move 操作键。')
        function = {'switch-replica': 'switch_replica_move',
                    'cleanup-replica': 'cleanup_replica_move'}[args.action]
        values = sql_literal(args.operation_key)
        allowed = ({'target_recovery_pending', 'route_committed', 'complete'} if args.action == 'switch-replica'
                   else {'source_draining', 'cleanup_fence_pending', 'cleanup_release_pending', 'complete'})
        finished = 'route_committed' if args.action == 'switch-replica' else 'complete'
        retry = f'使用原操作键 {args.operation_key} 重试 {args.action}。'
    try:
        raw = db.run(args.coordinator_host, args.coordinator_port,
                     f'SELECT * FROM shardpg.{function}({values});')
    except ScaleError as exc:
        if args.action in ('prepare-replica', 'switch-replica') and 'replica activation preflight:' in str(exc):
            raise ScaleError(f'失败阶段：{args.action} 的表激活兼容性预检。'
                             '本次调用在新的副本成员切换之前退出；此前请求可能已有进度，'
                             f'请保留原操作记录和现有副本。{retry}\n{exc}') from None
        raise ScaleError(f'失败阶段：{args.action}。远程结果可能已持久化；保留现有副本和请求记录。'
                         f'{retry}\n{exc}') from None
    step, separator, payload = raw.partition('|')
    try:
        detail = json.loads(payload) if separator else None
    except json.JSONDecodeError:
        detail = None
    if (step not in allowed or not isinstance(detail, dict)
            or not isinstance(detail.get('operation_key'), str)
            or not re.fullmatch(r'move:[0-9]+:-?[0-9]+:[1-9][0-9]*:[1-9][0-9]*', detail['operation_key'])
            or (args.action != 'prepare-replica' and detail['operation_key'] != args.operation_key)):
        raise ScaleError(f'{args.action} 返回无法核对的阶段或操作键；结果未知。{retry}')
    expected_flags = {
        'baseline_pending': {'source_cleanup_allowed': False, 'retry_same_request': True},
        'target_recovery_pending': {'source_cleanup_allowed': False, 'retry_same_request': True},
        'await_target_restart': {'source_cleanup_allowed': False, 'voting_granted': False},
        'learner_ready': {'source_cleanup_allowed': False, 'voting_granted': False},
        'route_committed': {'source_storage_retained': True, 'source_cleanup_allowed': False},
        'source_draining': {'retry_same_request': True},
        'cleanup_fence_pending': {'retry_same_request': True, 'source_storage_retained': True},
        'cleanup_release_pending': {'retry_same_request': True, 'source_cleaned': True},
        'complete': {'source_relations_removed': True, 'consensus_history_retained': True,
                     'archival_parwal_retained': True},
    }
    if any(detail.get(k) is not v for k, v in expected_flags[step].items()):
        raise ScaleError(f'{args.action} 返回的阶段证据缺失或不一致；结果未知。{retry}')
    print(json.dumps({'stage': step, 'detail': detail}, ensure_ascii=False))
    if step == 'await_target_restart':
        print(f"目标节点 {detail.get('target_node')} 须在其维护窗口内使用 pg_ctl 正常停止、启动，"
              '然后重复 prepare-replica；当前尚未授予投票权或清理源副本。')
    elif step == 'complete':
        print('该迁移的源关系已清理，恢复历史保留；节点其他分片仍需逐个排空后才能缩容。')
        if detail.get('historical_completion') is True:
            print('这是原操作的持久完成记录；未访问已退出的源节点，也未重新检查目标当前健康状态。')
    elif step == 'target_recovery_pending':
        print(f"目标节点 {detail.get('target_node')} 正在恢复。请检查该节点恢复日志，待节点和 WAL 分流均就绪后，" + retry)
    elif step == 'cleanup_fence_pending':
        print('数据组清理栅栏尚未确认提交，源存储保留。' + retry)
    elif step == 'cleanup_release_pending':
        print('源副本已有持久清理回执，正在确认清理栅栏释放；请勿重新初始化或创建新操作。' + retry)
    elif step != finished:
        print('该阶段仍在进行。' + retry)
    elif step == 'learner_ready':
        print('非投票副本的准备和重启观察已确认；下一步：switch-replica --operation-key ' + detail['operation_key'])
    elif step == 'route_committed':
        print('成员与路由切换已确认，源存储仍保留；下一步：cleanup-replica --operation-key ' + detail['operation_key'])
    else:
        print('该迁移的源关系已清理，恢复历史保留；节点其他分片仍需逐个排空后才能缩容。')
    # 2 is a valid, incomplete stage, not successful completion. No automatic
    # node restart or source deletion follows a preparation/transition reply.
    return 0 if step in (finished, 'complete') else 2


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog='shardpgctl', description='ShardPG 节点初始化与扩缩容管理')
    parser.add_argument('--coordinator-host', type=host_name)
    parser.add_argument('--coordinator-port', type=port_number)
    parser.add_argument('--user', help='数据库管理用户；未指定时使用 libpq 环境变量')
    parser.add_argument('--database', default='postgres')
    parser.add_argument('--psql', help='兼容的 psql 客户端路径，默认优先使用随工具安装的客户端')
    parser.add_argument('--connect-timeout', type=int, default=5)
    parser.add_argument('--timeout', type=int, default=300,
                        help='单次 SQL 的超时秒数；add-node 调用及自动续做共用预算，初始预检和命名独立计时')
    sub = parser.add_subparsers(dest='action', required=True)
    install = sub.add_parser('install-node', help='在新机上安装匹配的 ShardPG 发布包和系统依赖')
    install.add_argument('--package', required=True, help='本地 shardpg-runtime .deb 发布包')
    install.add_argument('--sha256', required=True, help='发布方提供的包摘要')
    status = sub.add_parser('operation-status', help='只读查看原操作的阶段、请求 UUID 和最近错误；不发起重试')
    status.add_argument('--operation-key', required=True, help='原管理命令返回的完整操作键')
    for action in ('add-node', 'remove-node', 'check-node'):
        cmd = sub.add_parser(action)
        cmd.add_argument('--host', required=True, type=host_name)
        cmd.add_argument('--port', required=True, type=port_number)
        if action in ('add-node', 'remove-node'):
            cmd.add_argument('--check', action='store_true',
                             help='仅执行预检，不主动加入或移除节点；Raft 状态查询可能触发恢复')
        if action in ('add-node', 'check-node'):
            cmd.add_argument('--node-name', type=node_display_name,
                             help='节点显示名，例如 edge47；由控制组日志传播，区别于连接地址和 Raft 节点号')
    prep = sub.add_parser('prepare-node', help='在新节点本机初始化全新 PostgreSQL 数据目录')
    prep.add_argument('--host', required=True, type=host_name, help='其他节点访问新节点的地址')
    prep.add_argument('--port', required=True, type=port_number)
    prep.add_argument('--node-id', required=True, type=int)
    prep.add_argument('--node-name', type=node_display_name,
                      help='随后 add-node 使用的显示名；准备阶段不会提前修改控制组')
    prep.add_argument('--data-dir', required=True,
                      help='绝对路径；首次必须不存在，完全相同的已完成准备可只读核对后返回 already_prepared')
    prep.add_argument('--pg-bin', help='配套 PostgreSQL bin 目录，默认使用工具所在的安装目录')
    prep.add_argument('--password-file', required=True, help='initdb 读取的管理用户密码文件路径，不能直接传密码')
    prep.add_argument('--allow-cidr', action='append', default=[], help='可访问新节点的网段，可重复')
    prep.add_argument('--listen-address', default='*')
    prep.add_argument('--tso-host', required=True, type=host_name)
    prep.add_argument('--tso-port', required=True, type=port_number)
    prep.add_argument('--wal-keep-mb', type=int, help='新数据目录本地 PG WAL 最低保留量，默认采用协调数据库的 max_wal_size（MB）')
    prep.add_argument('--max-prepared-transactions', type=int, default=200)
    prep.add_argument('--max-worker-processes', type=int, default=64)
    prep.add_argument('--max-groups', type=int, default=192)
    move = sub.add_parser('move-replica', help='检查并迁移一个共置分片桶；需要协调节点上的安全成员变更接口')
    move.add_argument('--shard', required=True, help='shardpg.shards 中的物理分片名')
    move.add_argument('--from-host', type=host_name, help='源副本的完整连接主机名；与 --to-host 一起使用')
    move.add_argument('--from-port', required=True, type=port_number)
    move.add_argument('--to-host', type=host_name, help='目标副本的完整连接主机名；与 --from-host 一起使用')
    move.add_argument('--to-port', required=True, type=port_number)
    move.add_argument('--check', action='store_true', help='仅检查源、目标和共置分片；不开始迁移')
    prepare_replica = sub.add_parser('prepare-replica', help='准备并验证非投票业务副本，按原请求续做')
    prepare_replica.add_argument('--shard', required=True)
    for side in ('from', 'to'):
        prepare_replica.add_argument(f'--{side}-host', required=True, type=host_name)
        prepare_replica.add_argument(f'--{side}-port', required=True, type=port_number)
    for action, help_text in (('switch-replica', '执行原迁移的 JOINT/FINAL 成员及路由切换'),
                              ('cleanup-replica', '核验原迁移后退役并清理源物理副本')):
        stage = sub.add_parser(action, help=help_text)
        stage.add_argument('--operation-key', required=True, help='prepare-replica 返回的原操作键')
    args = parser.parse_args(argv)
    bindir = Path(__file__).absolute().parent
    if args.action == 'install-node':
        return subprocess.call([str(bindir / 'shardpgctl'), 'install-node',
                                '--package', args.package, '--sha256', args.sha256])
    if args.coordinator_host is None or args.coordinator_port is None:
        parser.error('此命令需要 --coordinator-host 和 --coordinator-port')
    if args.action == 'prepare-node' and args.pg_bin is None:
        if not (bindir / 'pg_raft_initdb').is_file():
            parser.error('请先执行 install-node，或用 --pg-bin 指定配套 PostgreSQL bin 目录')
        args.pg_bin = str(bindir)
    if args.psql is None:
        client = bindir / 'psql'
        args.psql = str(client) if client.is_file() else 'psql'
    if args.connect_timeout <= 0 or args.timeout <= 0:
        parser.error('超时必须为正数')
    try:
        db = Psql(args)
        if args.action == 'operation-status':
            # The server verifies coordinator role and superuser privileges.
            # Do not require every member, pending transaction or replica to
            # pass mutation preflight just to inspect an unfinished request.
            return operation_status_command(db, args)
        info, members = coordinator(db, args)
        if args.action in ('prepare-replica', 'switch-replica', 'cleanup-replica'):
            return staged_replica_command(db, args)
        if args.action == 'prepare-node':
            if args.database != 'postgres':
                raise ScaleError('节点初始化必须使用 postgres 数据库；当前供给和后台任务也依赖该数据库。')
            if args.wal_keep_mb is not None and not 0 <= args.wal_keep_mb <= 2147483647:
                raise ScaleError('wal-keep-mb 必须为合法的非负 MB 数。')
            if args.max_prepared_transactions < 1 or args.max_worker_processes < 1 or not 2 <= args.max_groups <= 4096:
                raise ScaleError('max_prepared_transactions、max_worker_processes 必须为正；max_groups 范围为 2～4096。')
            prepare_local(db, args, info, members)
            return 0
        if args.action == 'move-replica':
            if (args.from_host is None) != (args.to_host is None):
                raise ScaleError('迁移必须同时指定 --from-host 和 --to-host；只给一个主机无法精确定位源目标。')
            endpoint_mode = args.from_host is not None
            if endpoint_mode:
                if not info.get('move_endpoint_check_fn'):
                    raise ScaleError('协调者缺少 host+port 迁移预检接口；请安装 shardpg.move_replica_check(text,text,integer,text,integer)。')
                move_args = (f'{sql_literal(args.shard)}, {sql_literal(args.from_host)}, {args.from_port}, '
                             f'{sql_literal(args.to_host)}, {args.to_port}')
            else:
                if not info.get('move_check_fn'):
                    raise ScaleError('协调者缺少 shardpg.move_replica_check；请在各节点安装配套扩缩容 SQL。')
                move_args = f'{sql_literal(args.shard)}, {args.from_port}, {args.to_port}'
            rows = db.json(args.coordinator_host, args.coordinator_port,
                "SELECT coalesce(json_agg(row_to_json(x)), '[]'::json)::text FROM "
                f'shardpg.move_replica_check({move_args}) AS x')
            if (not isinstance(rows, list) or not rows or
                    any(not isinstance(row, dict) or not isinstance(row.get('check_name'), str) or
                        not row['check_name'] or not isinstance(row.get('ok'), bool) or
                        not isinstance(row.get('detail'), str) for row in rows) or
                    len({row['check_name'] for row in rows}) != len(rows)):
                raise ScaleError('迁移预检返回空、重复或无效的检查结果；未发起迁移。请核对服务端管理 SQL。')
            for row in rows:
                print(('通过' if row.get('ok') is True else '未通过') +
                      f" {row.get('check_name')}: {row.get('detail')}")
            failures = [row for row in rows if row.get('ok') is not True]
            if not failures:
                required = {'workers', 'target_citus', 'operation_journal',
                            'target_other_shards', 'target_group_capacity'}
                for member in members['nodes']:
                    if member.get('status') == 'active':
                        required.add(f"node_{member['id']}_transactions")
                shards = {match.group(1) for row in rows
                          if (match := re.fullmatch(r'shard_([0-9]+)_route', row['check_name']))}
                for sid in shards:
                    required.update(f'shard_{sid}_{check}' for check in
                                    ('route', 'raft', 'activation_compat', 'baseline_lock_budget', 'target_identity',
                                     'target_baseline', 'source_identity', 'membership'))
                if not shards or not required <= {row['check_name'] for row in rows}:
                    raise ScaleError('迁移预检缺少分片、事务或副本恢复检查项；未发起迁移。'
                                     '请升级匹配的服务端管理 SQL 后重试。')
            if args.check:
                return 0 if not failures else 1
            if failures:
                raise ScaleError('副本迁移预检未通过；未开始迁移。检查上述失败项后用相同参数重试。')
            if not info.get('move_endpoint_fn' if endpoint_mode else 'move_fn'):
                raise ScaleError('协调者缺少 shardpg.move_replica；未开始迁移。')
            print('迁移调用中；中断或超时后先检查操作日志、目标副本和 Raft 配置，再用相同参数续做。', flush=True)
            try:
                output = db.run(args.coordinator_host, args.coordinator_port,
                    f'SELECT * FROM shardpg.move_replica({move_args});')
            except ScaleError as exc:
                raise ScaleError('副本迁移调用失败或结果未知；源副本不可按本次请求直接清理。'
                                 '运行相同参数的 move-replica --check 重新观察现场。' + str(exc)) from None
            print(output)
            return 0
        if args.action in ('add-node', 'check-node'):
            if args.node_name and not info.get('set_name_fn'):
                raise ScaleError('协调者缺少 shardpg.set_node_name(text,integer,text)；请先在所有节点安装包含显示名的扩容 SQL。')
            target = probe(db, args.host, args.port, '目标节点')
            nid, already = check_add(info, target, members, args.host, args.port)
            try:
                check_existing(db, info, members, args.host, args.port, nid, already, verify_add_sql=True)
            except _QuorumNotObserved as exc:
                if args.action != 'add-node':
                    raise
                info, members, target, nid, already = recheck_add_preflight_quorum(
                    db, args, info, target, nid, already, exc)
            print(join_state(info, members, args.host, args.port, nid, already), flush=True)
            check_group0_change_supported(db, args.coordinator_host, args.coordinator_port, already=already)
            check_citus_links(db, members, args.host, args.port)
            try:
                password_status = db.json(args.coordinator_host, args.coordinator_port, POSTGRES_PASSWORD_PROBE)
            except ScaleError:
                print('注意：无法检查协调者 postgres 密码状态；请确认角色同步和新节点认证兼容。', file=sys.stderr)
            else:
                kind = password_status.get('password_kind') if isinstance(password_status, dict) else None
                if kind != 'scram':
                    description = {'none': '没有密码', 'md5': '使用 MD5 密码验证信息',
                                   'other': '密码验证格式未知'}.get(kind, '密码状态无法确定')
                    print(f'注意：协调者 postgres 角色{description}；Citus 同步角色后，依赖 SCRAM 的目标可能无法连接。'
                          '请核对 pg_hba、角色同步和服务进程凭据。', file=sys.stderr)
            print(f'基础连接和配置预检通过：目标 {args.host}:{args.port}，节点号 {nid}' + ('（协调者视图已登记，成员结果仍需核验）' if already else ''))
            print('已检查控制组存在唯一 Leader 且近期多数派有应答；该结果只是当前观测，不保证后续期间没有故障。')
            print('已检查当前 Citus 节点间双向连接；无法保证未来角色同步、凭据或网络变化后仍可连接。')
            print(f'版本号与 {len(ADD_SQL_CONTRACT)} 项关键 SQL 定义及安全属性检查通过；'
                  '已加载扩展的复制协议和钩子接口一致。其余 SQL、二进制文件及内核补丁仍需核对构建产物。')
            print('TSO 已配置，但以上检查不证明 TSO 可用，也不证明当前有足够空闲后台工作进程。')
            if args.action == 'check-node' or args.check:
                return 0
            name_sql = (f'SELECT * FROM shardpg.set_node_name({sql_literal(args.host)}, {args.port}, '
                        f'{sql_literal(args.node_name)});') if args.node_name else None
            print('正在请求服务端扩容。地址登记、非投票副本追平、联合配置和最终配置须由服务端逐步验证；'
                  '重复请求会核验并续做原持久意图；peers 只用于发现地址。', file=sys.stderr, flush=True)
            sql = f'SELECT * FROM shardpg.add_node({sql_literal(args.host)}, {args.port});'
            print('正在执行入簇；如失败，远程变更可能已提交，可检查实际状态后以相同参数续做。', flush=True)
            output = run_add_with_retry(db, args, sql, info, target, nid)
            print(output)
            if name_sql:
                try:
                    print(db.run(args.coordinator_host, args.coordinator_port, name_sql))
                except ScaleError as exc:
                    raise ScaleError('节点已加入，但设置显示名的结果未知或未完成；'
                                     '检查各节点 node_map.display_name 后用相同 add-node 参数续做。'
                                     + str(exc)) from None
            finish_managed_node_binding(db, args, info, target, nid)
            print('服务端已核验控制组配置、目标身份及 Citus 元数据；入簇不会自动迁移已有分片。')
            return 0
        # Fail closed unless a dedicated removal implementation is installed.
        if info.get('remove_completed_fn'):
            completed = db.json(args.coordinator_host, args.coordinator_port,
                'SELECT coalesce(partdist.node_removal_completed_endpoint('
                f'{sql_literal(args.host)}, {args.port})::text,\'null\');')
            if completed is not None:
                if (not isinstance(completed, dict) or completed.get('state') != 'complete'
                        or completed.get('completed_retry') is not True
                        or completed.get('target_probe_required') is not False
                        or completed.get('history_retained') is not True
                        or completed.get('retired_endpoint_sealed') is not True
                        or completed.get('hostname') != args.host or completed.get('port') != args.port
                        or not isinstance(completed.get('operation_key'), str)
                        or not completed['operation_key'].startswith('remove:')):
                    raise ScaleError('缩容完成观察缺少原请求、端点或退役证据；未执行任何删除，请核对服务端版本和原操作记录。')
                print(json.dumps(completed, ensure_ascii=False))
                print('原缩容已完成，持久身份与成员历史核对通过；未重新连接或操作已退出的节点。')
                return 0
        matching = [n for n in members['nodes'] if n['host'] == args.host and n['port'] == args.port]
        if len(matching) != 1:
            raise ScaleError('目标在 node_map 中不存在或不唯一；请先核对完整主机名、端口与节点号。')
        if str(matching[0]['id']) == str(info['coordinator_id']):
            raise ScaleError('不能移除协调者节点；该命令仅支持移除 Worker。')
        if not info['remove_check_fn']:
            raise ScaleError('服务端未安装 shardpg.remove_node_check(text, integer)，无法执行完整的缩容检查；未执行删除。')
        rows = db.json(args.coordinator_host, args.coordinator_port,
                       'SELECT coalesce(json_agg(row_to_json(x)),\'[]\'::json)::text FROM '
                       f'shardpg.remove_node_check({sql_literal(args.host)}, {args.port}) AS x')
        required = {'target', 'unique_endpoint', 'citus_registration',
                    'registered_shards', 'citus_placements',
                    'unfinished_scale_operations', 'target_local_replicas',
                    'target_physical_shard_tables', 'target_parwal_directories',
                    'target_data_hardstate', 'control_group_removal_supported'}
        for node in members['nodes']:
            required.add(f"node_{node['id']}_raft_groups")
            required.add(f"node_{node['id']}_transactions")
        if (not isinstance(rows, list) or not rows or
                any(not isinstance(row, dict) or not isinstance(row.get('check_name'), str) or
                    not row['check_name'] or not isinstance(row.get('ok'), bool) or
                    not isinstance(row.get('detail'), str) for row in rows) or
                len({row['check_name'] for row in rows}) != len(rows) or
                not required <= {row['check_name'] for row in rows}):
            raise ScaleError('缩容预检返回空、缺项、重复或无效的检查结果；未执行删除。请核对服务端管理 SQL 与二进制版本。')
        for row in rows:
            print(('通过' if row['ok'] else '未通过') + f" {row['check_name']}: {row['detail']}")
        failures = [row for row in rows if not row['ok']]
        if args.check:
            return 0 if not failures else 1
        if failures:
            raise ScaleError('缩容预检未通过；未执行删除。请先处理上述所有失败项。')
        if not info['remove_fn']:
            raise ScaleError('集群未安装 shardpg.remove_node(text, integer) 安全缩容接口。当前 Raft peers 仅支持追加；直接调用 citus_remove_node 会留下控制组成员，不可作为完整缩容。')
        print('正在调用集群安全缩容接口；若中断，请按服务端详情检查并续做。', flush=True)
        print(db.run(args.coordinator_host, args.coordinator_port,
                     f'SELECT * FROM shardpg.remove_node({sql_literal(args.host)}, {args.port});'))
        return 0
    except ScaleError as exc:
        print('错误：' + str(exc), file=sys.stderr)
        return 1


if __name__ == '__main__':
    sys.exit(main())
