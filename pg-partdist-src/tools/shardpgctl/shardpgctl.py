#!/usr/bin/env python3
"""Manage ShardPG membership through its coordinator; never operates on arbitrary PGDATA."""
from __future__ import annotations

import argparse
import hashlib
import ipaddress
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import uuid


class ScaleError(Exception):
    pass


def host_name(value: str) -> str:
    # pg_raft.peers uses ':' as its port delimiter and has no IPv6 escaping.
    if not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.-]*', value) or len(value) > 253:
        raise argparse.ArgumentTypeError('地址须为可连接的 IPv4 地址或主机名；当前 peers 格式不支持 IPv6')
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
    elif 'timed out' in low or 'timeout expired' in low:
        hint = '连接或操作超时：检查网络、节点健康、日志和 Raft 多数派。'
    elif 'no space left on device' in low or 'disk full' in low or 'max_groups' in low:
        hint = '容量不足：检查目标数据目录剩余空间、inode、pg_raft.max_groups 与后台工作进程容量；清理或扩容后按原参数续做。'
    elif 'log_unavailable' in low or 'durable log' in low or 'raft_log' in low:
        hint = 'Raft 日志恢复或持久化失败：保留 PG WAL、Raft 描述符和错误日志；不要清空硬状态或将该副本计入多数派。'
    elif 'hardstate' in low or 'seen marker' in low or 'node history' in low:
        hint = '节点或组身份历史不完整：保留现有 PGDATA 和日志，核对节点号及历史文件；不要按新组重新初始化。'
    elif 'pg_raft_cluster_uuid' in low or 'cluster uuid' in low:
        hint = '集群身份接口或身份文件不可用：安装一致的 pg_raft SQL/二进制，并核对节点的不可变集群 UUID；不要补造新身份覆盖旧目录。'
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

    def run(self, host: str, port: int, sql: str, *, timeout: int | None = None) -> str:
        env = dict(os.environ)
        env.update(PGHOST=host, PGPORT=str(port), PGDATABASE=self.args.database,
                   PGCONNECT_TIMEOUT=str(self.args.connect_timeout),
                   PGAPPNAME='shardpgctl')
        if self.args.user:
            env['PGUSER'] = self.args.user
        command = [self.args.psql, '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-c', sql]
        try:
            p = subprocess.run(command, env=env, text=True, stdout=subprocess.PIPE,
                               stderr=subprocess.PIPE, timeout=timeout or self.args.timeout,
                               check=False)
        except FileNotFoundError:
            raise ScaleError(f'找不到 psql：{self.args.psql}；请安装 PostgreSQL 客户端或使用 --psql 指定路径。') from None
        except subprocess.TimeoutExpired:
            raise ScaleError('操作超过等待时间；远程步骤可能已提交，请先检查节点状态，再用相同参数续做。') from None
        if p.returncode:
            raise ScaleError(explain_failure(p.stderr))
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
 'preload',current_setting('shared_preload_libraries'),
 'prepared',current_setting('max_prepared_transactions')::int,
 'workers',current_setting('max_worker_processes')::int,
 'max_groups',current_setting('pg_raft.max_groups')::int,
 'group_rows',(SELECT count(*) FROM partdist.raft_group),
 'native_pending',(SELECT count(*) FROM pg_catalog.pg_prepared_xacts),
 'vacu_pending',partdist.dtx_pending_count(),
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
 'remove_check_fn',to_regprocedure('shardpg.remove_node_check(text,integer)') IS NOT NULL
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
QUORUM_PROBE = """SELECT json_build_object(
 'quorum',partdist.pg_raft_group_quorum_alive(0),
 'leader',(SELECT state='leader' FROM partdist.pg_raft_group_status() WHERE group_id=0)
)::text"""
HOOK_PROBE = "SELECT json_build_object('ready',partdist.dtx_router_hooks_ready())::text"
CITUS_ROLE_PROBE = "SELECT json_build_object('coordinator',pg_catalog.citus_is_coordinator())::text"
SERVICE_PROBE = "SELECT partdist.pg_raft_service_connectivity()::text"
GROUP0_CAPABILITY_EXISTS = """SELECT json_build_object('present',
 to_regprocedure('partdist.pg_raft_group_membership_change_supported(bigint)') IS NOT NULL)::text"""
GROUP0_CAPABILITY = """SELECT json_build_object('supported',
 partdist.pg_raft_group_membership_change_supported(0::bigint))::text"""
TLS_CLASSIFICATION_PROBE = r"""SELECT json_build_object(
 'ssl_required',coalesce(current_setting('citus.node_conninfo',true),'') ~*
   '(^|[[:space:]])sslmode[[:space:]]*=[[:space:]]*''?(require|verify-ca|verify-full)(''|[[:space:]]|$)',
 'server_ssl',current_setting('ssl',true) = 'on')::text"""


def check_group0_change_supported(psql: Psql, host: str, port: int, *, already: bool = False) -> None:
    """An address-book entry alone cannot authorize a control-group voter."""
    if already:
        return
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


def assert_peer_node_map(peers: list[str], members: dict, entry: str, already: bool) -> None:
    """Do not omit a configured voter when updating the other nodes.

    The only permitted missing map row is this operation's not-yet-registered
    target at the very end of the peer list. Other divergences cannot safely
    be repaired by appending yet another node.
    """
    mapped = [f"{row['id']}@{row['host']}:{row['port']}" for row in members['nodes']]
    if len(mapped) != len(set(mapped)):
        raise ScaleError('node_map 包含重复成员，无法验证 peers。')
    missing = set(peers) - set(mapped)
    unexpected = set(mapped) - set(peers)
    allowed = {entry} if not already and peers[-1] == entry else set()
    if missing - allowed or unexpected:
        raise ScaleError('pg_raft.peers 与 node_map 成员不一致；无法确认所有控制组成员均参与变更。'
                         f' peers 中未登记：{sorted(missing - allowed)}；node_map 中多出：{sorted(unexpected)}。'
                         '请先检查并恢复当前成员配置。')


def join_state(coord: dict, members: dict, host: str, port: int, nid: int, already: bool) -> str:
    if already:
        return ('协调者视图已登记：目标已出现在 node_map、peers 和 Citus；'
                '尚需核验各 metadata 节点和未完成事务，以及目标身份映射和实际副本状态。')
    entry = f'{nid}@{host}:{port}'
    in_map = any(n['id'] == nid and n['host'] == host and n['port'] == port for n in members['nodes'])
    in_peers = entry in peer_entries(coord['peers'])
    if in_map or in_peers:
        return ('部分加入：目标尚未在 Citus 中完成登记；'
                f"node_map={'已登记' if in_map else '未登记'}，协调者 peers={'已追加' if in_peers else '未追加'}。"
                '这可能是上次中断留下的状态；请检查全部节点和日志。只有控制组成员变更能力可用且检查通过后才能评估续做。')
    return '待加入：目标尚未出现在协调者的 node_map 和 peers 中。'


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
    for row in members['nodes']:
        existing = (row['host'], row['port'])
        if existing == target:
            continue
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
    if info.get('hooks_ready_fn') is True:
        try:
            hooks = psql.json(host, port, HOOK_PROBE)
        except ScaleError as exc:
            raise ScaleError(f'{label} {host}:{port} 无法检查首分片事务钩子：{exc}') from None
        if not isinstance(hooks, dict) or hooks.get('ready') not in (True, False):
            raise ScaleError(f'{label} {host}:{port} 返回了无效的首分片事务钩子状态。')
        info['hooks_ready'] = hooks['ready']
    if info.get('identity_status_fn') is True and info['hooks_ready'] is True:
        try:
            info['node_identity'] = psql.json(host, port, NODE_IDENTITY_PROBE)
        except ScaleError as exc:
            raise ScaleError(f'{label} {host}:{port} 持久节点身份检查失败：{exc}；'
                             '检查本地 incarnation、共同证书和控制日志，不能重新生成历史解锁。') from None
    if info.get('service_probe_fn') is True and info.get('identity_status_fn') is True and info['hooks_ready'] is True:
        try:
            info['service_connectivity'] = psql.json(host, port, SERVICE_PROBE)
        except ScaleError as exc:
            raise ScaleError(f'{label} {host}:{port} 服务自连接检查失败：{exc}；'
                             '管理客户端连接成功不代表 PostgreSQL 服务具有相同认证配置。') from None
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
    if info['workers'] <= 0:
        raise ScaleError(f'{label} 的 max_worker_processes 未配置；需要为 Raft、回放与事务后台进程预留容量。')
    if not isinstance(info.get('max_groups'), int) or not 2 <= info['max_groups'] <= 4096:
        raise ScaleError(f'{label} 的 pg_raft.max_groups 无效；请核对 Raft 组槽位配置并重启。')
    if not isinstance(info.get('group_rows'), int) or info['group_rows'] < 0 or info['group_rows'] > info['max_groups']:
        raise ScaleError(f'{label} 的 Raft 组登记数与槽位容量不一致；请检查 partdist.raft_group 和 pg_raft.max_groups。')
    for key, kind in (('native_pending', 'PostgreSQL prepared'), ('vacu_pending', 'VACU')):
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
    if nid in {int(x) for x in coord['bootstrap_voters'].split(',')} and not any(
            row['id'] == nid for row in members['nodes']):
        raise ScaleError(f'节点号 {nid} 属于不可变初始投票成员集；不能把新的 PGDATA 当成原成员重新加入。')
    if nid == coord_id or str(target['coordinator_id']) != str(coord['coordinator_id']):
        raise ScaleError('目标节点号与协调者冲突，或 pg_raft.coordinator_node_id 不一致。')
    if not isinstance(coord['peers'], str) or not isinstance(target['peers'], str):
        raise ScaleError('无法读取 pg_raft.peers；请检查扩展是否预加载。')
    peers = peer_entries(coord['peers'])
    entry = f'{nid}@{host}:{port}'
    exact_end = bool(peers and peers[-1] == entry)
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
    if already:
        if peers.count(entry) != 1 or target['peers'] != coord['peers']:
            raise ScaleError('目标已登记，但其 peers 与协调者不一致或目标条目不唯一；请检查配置后再处理。')
        return nid, True
    if len(peers) >= 32 and not exact_end:
        raise ScaleError('pg_raft.peers 已达到 32 项上限（包括协调者）。')
    if not exact_end and any(x.split('@', 1)[0] == str(nid) or
                             x.split('@', 1)[1] == f'{host}:{port}' for x in peers):
        raise ScaleError(f'节点号 {nid} 或地址 {host}:{port} 已存在于 peers。')
    expected = coord['peers'] if exact_end else ','.join(peers + [entry])
    if target['peers'] != expected:
        raise ScaleError(f'目标 pg_raft.peers 不匹配：要求 {expected}；实际 {target["peers"]}。已有列表须保持原序并在末尾追加目标。')
    if target['group_rows'] >= target['max_groups']:
        raise ScaleError(f"目标 Raft 组槽位已满（{target['group_rows']}/{target['max_groups']}）；"
                         '迁入分片前须提高 pg_raft.max_groups 并重启，或选择有空余槽位的节点。')
    return nid, False


def check_existing(psql: Psql, coord: dict, members: dict, target_host: str, target_port: int, nid: int, already: bool,
                   *, allow_resume: bool = True) -> None:
    """Every configured member must be reachable; only the two resume states are allowed."""
    entry = f'{nid}@{target_host}:{target_port}'
    coord_peers = peer_entries(coord['peers'])
    assert_peer_node_map(coord_peers, members, entry, already)
    if already or not allow_resume:
        allowed = {coord['peers']}
    elif coord_peers[-1] == entry:
        allowed = {coord['peers'], ','.join(coord_peers[:-1])}
    else:
        allowed = {coord['peers'], coord['peers'] + ',' + entry}
    leaders = []
    recovery_notice_printed = False
    for row in members['nodes']:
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
        if node['peers'] not in allowed:
            if not allow_resume:
                raise ScaleError(f"已有节点 {row['host']}:{row['port']} 的 peers 与协调者不一致；"
                                 '初始化新数据目录前须先处理未完成的成员变更。')
            raise ScaleError(f"已有节点 {row['host']}:{row['port']} 的 peers 既非原列表也非续做目标列表；请先检查。")
        if node['coordinator_id'] != coord['coordinator_id']:
            raise ScaleError(f"已有节点 {row['host']}:{row['port']} 的协调者节点号不一致。")
        if not recovery_notice_printed:
            # GROUP_PROBE calls a materialized SRF which may restore *all*
            # groups before SQL applies WHERE group_id=0.  Emit this before
            # the first call, including when that call subsequently fails.
            print('注意：查询 Raft 状态可能触发各节点上所有已知组的恢复，创建或同步标记和硬状态、'
                  '调整恢复位置，或在发现损坏时隔离组并使其退主；请保留原有文件和服务日志。'
                  '该预检不会主动修改 pg_raft.peers 或发起成员变更。',
                  file=sys.stderr, flush=True)
            recovery_notice_printed = True
        try:
            groups = psql.json(row['host'], row['port'], GROUP_PROBE)
        except ScaleError as exc:
            raise ScaleError(f"无法检查节点 {row['host']}:{row['port']} 的控制组状态：{exc}") from None
        if len(groups) != 1:
            raise ScaleError(f"节点 {row['host']}:{row['port']} 的控制组状态缺失或不唯一，不能安全扩容。")
        if groups[0]['state'] == 'leader':
            leaders.append(row)
    if len(leaders) != 1:
        raise ScaleError(f'控制组当前检测到 {len(leaders)} 个 Leader；请等待选举稳定后再执行。')
    leader = leaders[0]
    try:
        quorum = psql.json(leader['host'], leader['port'], QUORUM_PROBE)
    except ScaleError as exc:
        raise ScaleError(f"无法核对控制组 Leader {leader['host']}:{leader['port']} 的多数派：{exc}") from None
    if quorum.get('leader') is not True or quorum.get('quorum') is not True:
        raise ScaleError('控制组 Leader 不稳定或近期没有观察到多数派应答；请检查节点健康后重试。')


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


def prepare_identity(args, cluster_uuid: str, bootstrap_voters: str,
                     cidrs: list[str], data: Path) -> dict:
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
    for filename in ('postgresql.conf', 'pg_hba.conf'):
        path = data / filename
        if path.is_symlink():
            raise ScaleError(f'{path} 是符号链接；无法验证本地配置。')
        try:
            identity[filename + '_sha256'] = hashlib.sha256(path.read_bytes()).hexdigest()
        except OSError:
            raise ScaleError(f'无法读取 {path}；保留目录并核对准备状态。') from None
    return identity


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
    expected = prepare_identity(args, cluster_uuid, bootstrap_voters, cidrs, data)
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
    expected_peers = ','.join(peers if entry in peers else peers + [entry])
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
        'peers': info.get('peers') == expected_peers,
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
    print(f'already_prepared: {data} 的节点 {args.node_id} ({args.host}:{args.port}) 已按相同参数准备并通过本地身份、扩展和配置核对；未修改 PGDATA。')


def prepare_local(psql: Psql, args, coord: dict, members: dict) -> None:
    """Run on target host as the future server OS user; never overwrite a path."""
    cluster_uuid = canonical_cluster_uuid(coord.get('cluster_uuid'), '协调者')
    bootstrap_voters = canonical_bootstrap_voters(coord.get('bootstrap_voters'), '协调者')
    if args.node_id < 1 or args.node_id > 65534:
        raise ScaleError('节点号必须在 1～65534 之间。')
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
            f'pg_raft.max_groups = {args.max_groups}', 'pg_raft.raft_enabled = on',
            f'pg_raft.node_id = {args.node_id}',
            f'pg_raft.coordinator_node_id = {int(coord["coordinator_id"])}',
            f'pg_raft.peers = {pg_quote(new_peers)}',
            'shardpg.first_shard_coordinator = on',
            f"pg_partdist.tso_conninfo = {pg_quote('host='+args.tso_host+' port='+str(args.tso_port)+' dbname=postgres user=postgres')}",
        ]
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
            json.dump(prepare_identity(args, cluster_uuid, bootstrap_voters, cidrs, data),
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
    print('节点实例已初始化并启动；请配置各节点访问该实例及 TSO 的认证。接下来从管理机运行 add-node --check，再执行 add-node。')
    if isinstance(args.node_name, str) and args.node_name:
        print(f'节点显示名 {args.node_name} 尚未写入控制组；执行 add-node 时须再次指定 --node-name {args.node_name}。')
    print('Citus 会同步角色定义；请确保 --password-file 与协调者 postgres 角色密码相容，且服务进程的 PGPASSFILE 可用。')
    print('注意：initdb 不会验证共享库补丁或协议 ABI；须先部署与现有节点一致的完整安装产物。')
    print(f'初始化前本机父目录可用 {free_bytes} 字节、{free_inodes} 个 inode；这不保证容纳后续迁入分片。')


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(prog='shardpgctl', description='ShardPG 节点初始化与扩缩容管理')
    parser.add_argument('--coordinator-host', required=True, type=host_name)
    parser.add_argument('--coordinator-port', required=True, type=port_number)
    parser.add_argument('--user', help='数据库管理用户；未指定时使用 libpq 环境变量')
    parser.add_argument('--database', default='postgres')
    parser.add_argument('--psql', default='psql', help='兼容的 psql 客户端路径')
    parser.add_argument('--connect-timeout', type=int, default=5)
    parser.add_argument('--timeout', type=int, default=300, help='一次 SQL 操作的超时时间，秒')
    sub = parser.add_subparsers(dest='action', required=True)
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
    prep.add_argument('--pg-bin', required=True, help='预先安装的兼容 PostgreSQL bin 目录')
    prep.add_argument('--password-file', required=True, help='initdb 读取的管理用户密码文件路径，不能直接传密码')
    prep.add_argument('--allow-cidr', action='append', default=[], help='可访问新节点的网段，可重复')
    prep.add_argument('--listen-address', default='*')
    prep.add_argument('--tso-host', required=True, type=host_name)
    prep.add_argument('--tso-port', required=True, type=port_number)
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
    args = parser.parse_args(argv)
    if args.connect_timeout <= 0 or args.timeout <= 0:
        parser.error('超时必须为正数')
    try:
        db = Psql(args)
        info, members = coordinator(db, args)
        if args.action == 'prepare-node':
            if args.database != 'postgres':
                raise ScaleError('节点初始化必须使用 postgres 数据库；当前供给和后台任务也依赖该数据库。')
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
                                    ('route', 'raft', 'baseline_lock_budget', 'target_identity',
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
            check_existing(db, info, members, args.host, args.port, nid, already)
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
            print('版本号与 SQL 对象检查通过；相同版本号不证明各节点二进制和内核补丁逐字节相同，仍需核对构建产物。')
            print('TSO 已配置，但以上检查不证明 TSO 可用，也不证明当前有足够空闲后台工作进程。')
            if already:
                raise ScaleError('目标已出现在 node_map、Citus 和 peers 中，但这些登记不是已提交的控制组成员配置或节点身份凭据。'
                                 '当前接口不能证明这次扩容已经安全完成；没有重新登记或修改目标。'
                                 '请保留节点数据，核对持久成员配置、目标身份和各节点状态，待具备可验证的续做接口后使用相同参数重试。')
            if args.action == 'check-node' or args.check:
                return 0
            name_sql = (f'SELECT shardpg.set_node_name({sql_literal(args.host)}, {args.port}, '
                        f'{sql_literal(args.node_name)});') if args.node_name else None
            print('正在请求服务端扩容。地址登记、非投票副本追平、联合配置和最终配置须由服务端逐步验证；'
                  '遗留的 peers 顺序追加路径在执行修改前会被拒绝。', file=sys.stderr, flush=True)
            sql = f'SELECT * FROM shardpg.add_node({sql_literal(args.host)}, {args.port});'
            print('正在执行入簇；如失败，远程变更可能已提交，可检查实际状态后以相同参数续做。', flush=True)
            output = db.run(args.coordinator_host, args.coordinator_port, sql)
            print(output)
            if name_sql:
                try:
                    print(db.run(args.coordinator_host, args.coordinator_port, name_sql))
                except ScaleError as exc:
                    raise ScaleError('节点已加入，但设置显示名的结果未知或未完成；'
                                     '检查各节点 node_map.display_name 后用相同 add-node 参数续做。'
                                     + str(exc)) from None
            print('请进一步核对节点、各节点 peers、控制组及 Citus 元数据；入簇不会自动迁移已有分片。')
            return 0
        # Fail closed unless a dedicated removal implementation is installed.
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
