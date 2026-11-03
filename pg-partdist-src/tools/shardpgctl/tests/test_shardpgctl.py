import copy
import contextlib
import importlib.util
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch


MODULE = Path(__file__).resolve().parents[1] / 'shardpgctl.py'
spec = importlib.util.spec_from_file_location('scalecli', MODULE)
cli = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cli)


def service_info(nid):
    return {'ok':True,'reason':'ok','stage':'service_self_identity',
            'node_id':int(nid),'port':5432,'uses_server_credentials':True}


def node(nid, peers):
    info = {
        'server_version_num': 160014, 'in_recovery': False, 'node_id': str(nid),
        'cluster_uuid': '12345678-1234-4234-8234-1234567890ab',
        'bootstrap_voters': '1,2',
        'peers': peers, 'coordinator_id': '1', 'raft_enabled': 'on',
        'first_shard': 'on', 'preload': 'citus, pg_partdist, pg_raft',
        'prepared': 200, 'workers': 64, 'tso_configured': True,
        'max_groups': 192, 'group_rows': 1, 'native_pending': 0, 'vacu_pending': 0,
        'extensions': {'citus': '13.1', 'pg_partdist': '1.0', 'pg_raft': '1.0'},
        'node_map': True, 'dist_node': True, 'local_group': True,
        'coordinate_fn': True, 'reindex_fn': True, 'hooks_ready_fn': True, 'hooks_ready': True, 'add_fn': True,
        'remove_fn': False, 'remove_check_fn': True,
    }
    identity = certificate_info(info)
    identity.update(system_identifier=str(1000+nid),
                    incarnation=f'00000000-0000-4000-8000-{nid:012d}',
                    state='active' if nid in (1,2) else 'not_admitted')
    info.update(identity_status_fn=True,node_identity=identity,service_probe_fn=True,service_connectivity=service_info(nid))
    return info


def certificate_info(coord):
    return {'cluster_uuid':coord['cluster_uuid'], 'node_id':int(coord['node_id']), 'state':'active',
            'genesis':[{'node_id':int(n), 'system_identifier':str(1000+int(n)),
                        'incarnation':f'00000000-0000-4000-8000-{int(n):012d}'}
                       for n in coord['bootstrap_voters'].split(',')]}


def identity_db(coord):
    return Mock(json=Mock(return_value=certificate_info(coord)))


class PreflightTests(unittest.TestCase):
    def setUp(self):
        self.old = '1@node1:5432,2@node2:5433'
        self.new = self.old + ',3@node3:5434'
        self.coord = node(1, self.old)
        self.target = node(3, self.new)
        self.members = {'local_group': 0, 'nodes': [
            {'id': 1, 'host': 'node1', 'port': 5432, 'status': 'active'},
            {'id': 2, 'host': 'node2', 'port': 5433, 'status': 'active'}],
            'citus': [{'host': 'node2', 'port': 5433, 'active': True, 'role': 'primary'}]}

    def test_service_credentials_are_separate_from_client_credentials(self):
        self.target['service_connectivity'].update(ok=False,reason='password_missing',stage='service_self_connect')
        with self.assertRaisesRegex(cli.ScaleError,'服务自连接阶段失败：password_missing.*实际启动服务.*PGPASSFILE'):
            cli.check_add(self.coord,self.target,self.members,'node3',5434)
        self.target['service_connectivity'].update(ok=True,reason='ok',stage='service_self_identity')
        self.assertEqual(cli.check_add(self.coord,self.target,self.members,'node3',5434),(3,False))

    def test_service_probe_missing_or_identity_mismatch_cannot_pass(self):
        self.target['service_probe_fn']=False
        with self.assertRaisesRegex(cli.ScaleError,'缺少服务自连接检查接口'):
            cli.basic_check(self.target,'目标节点')
        self.target['service_probe_fn']=True
        self.target['service_connectivity']['node_id']=2
        with self.assertRaisesRegex(cli.ScaleError,'无效身份'):
            cli.basic_check(self.target,'目标节点')

    def test_unrecognized_service_error_does_not_echo_credentials(self):
        self.target['service_connectivity'].update(ok=False,reason='password=DO_NOT_ECHO')
        with self.assertRaises(cli.ScaleError) as failure:
            cli.basic_check(self.target,'目标节点')
        self.assertNotIn('DO_NOT_ECHO',str(failure.exception))
        self.assertIn('connection_failed',str(failure.exception))

    def test_new_node_and_partial_retry(self):
        self.assertEqual(cli.check_add(self.coord, self.target, self.members, 'node3', 5434), (3, False))
        self.coord['peers'] = self.new
        self.assertEqual(cli.check_add(self.coord, self.target, self.members, 'node3', 5434), (3, False))

    def test_move_cli_parses_exact_host_port_endpoints_including_reused_port(self):
        info = node(1, self.old)
        info['move_endpoint_check_fn'] = True
        names = ['workers', 'target_citus', 'operation_journal',
                 'target_other_shards', 'target_group_capacity',
                 'node_1_transactions', 'node_2_transactions']
        names += [f'shard_10_{suffix}' for suffix in
                  ('route', 'raft', 'baseline_lock_budget', 'target_identity',
                   'target_baseline', 'source_identity', 'membership')]
        complete = [{'ok': True, 'check_name': name, 'detail': 'verified'} for name in names]
        args = ['--coordinator-host', 'node1', '--coordinator-port', '5432',
                'move-replica', '--shard', 'orders_10', '--from-host', 'source.example',
                '--from-port', '5433', '--to-host', 'target.example', '--to-port', '5433', '--check']
        with patch.object(cli, 'coordinator', return_value=(info, self.members)), \
             patch.object(cli.Psql, 'json', return_value=complete) as check, \
             patch.object(cli.Psql, 'run', side_effect=AssertionError('check must not migrate')), \
             contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(cli.main(args), 0)
        sql = check.call_args.args[2]
        self.assertIn("move_replica_check(E'orders_10', E'source.example', 5433, E'target.example', 5433)", sql)
        with patch.object(cli, 'coordinator', return_value=(info, self.members)), \
             patch.object(cli.Psql, 'json') as check, \
             contextlib.redirect_stderr(io.StringIO()) as errors:
            missing_to_host = args[:args.index('--to-host')] + args[args.index('--to-port'):]
            self.assertEqual(cli.main(missing_to_host), 1)
        check.assert_not_called()
        self.assertIn('同时指定 --from-host 和 --to-host', errors.getvalue())

    def test_move_precheck_never_passes_empty_or_incomplete_success(self):
        info = node(1, self.old)
        info['move_endpoint_check_fn'] = True
        args = ['--coordinator-host', 'node1', '--coordinator-port', '5432',
                'move-replica', '--shard', 'orders_10', '--from-host', 'source.example',
                '--from-port', '5433', '--to-host', 'target.example', '--to-port', '5434', '--check']
        for rows in ([], [{'ok': True, 'check_name': 'workers', 'detail': 'partial'}],
                     [{'ok': 'true', 'check_name': 'workers', 'detail': 'invalid'}]):
            with self.subTest(rows=rows), \
                 patch.object(cli, 'coordinator', return_value=(info, self.members)), \
                 patch.object(cli.Psql, 'json', return_value=rows), \
                 patch.object(cli.Psql, 'run', side_effect=AssertionError('must not migrate')), \
                 contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(cli.main(args), 1)

    def test_management_entry_requires_citus_coordinator_role(self):
        args = Mock(coordinator_host='node1', coordinator_port=5432)
        with patch.object(cli, 'probe', return_value=node(1, self.old)), \
             self.assertRaisesRegex(cli.ScaleError, '不是 Citus 协调者'):
            cli.coordinator(Mock(json=Mock(return_value={'coordinator': False})), args)
        missing = node(1, self.old)
        del missing['extensions']['citus']
        db = Mock()
        with patch.object(cli, 'probe', return_value=missing), \
             self.assertRaisesRegex(cli.ScaleError, '缺少数据库扩展.*citus'):
            cli.coordinator(db, args)
        db.json.assert_not_called()

    def test_management_entry_rejects_malformed_or_conflicting_metadata(self):
        args = Mock(coordinator_host='node1', coordinator_port=5432)
        cases = []
        empty = copy.deepcopy(self.members)
        empty['nodes'] = []
        cases.append(empty)
        duplicate = copy.deepcopy(self.members)
        duplicate['nodes'].append(copy.deepcopy(duplicate['nodes'][0]))
        cases.append(duplicate)
        missing_own = copy.deepcopy(self.members)
        missing_own['nodes'] = missing_own['nodes'][1:]
        cases.append(missing_own)
        invalid_citus = copy.deepcopy(self.members)
        invalid_citus['citus'][0]['port'] = '5433'
        cases.append(invalid_citus)
        for members in cases:
            db = Mock(json=Mock(side_effect=[{'coordinator': True}, members]))
            with self.subTest(members=members), patch.object(cli, 'probe', return_value=node(1, self.old)), \
                 self.assertRaises(cli.ScaleError):
                cli.coordinator(db, args)

    def test_existing_node_remains_idempotent_after_another_node_added(self):
        full = self.new + ',4@node4:5435'
        self.coord['peers'] = self.target['peers'] = full
        self.members['nodes'].append({'id': 3, 'host': 'node3', 'port': 5434, 'status': 'active'})
        self.members['citus'].append({'host': 'node3', 'port': 5434, 'active': True, 'role': 'primary'})
        self.assertEqual(cli.check_add(self.coord, self.target, self.members, 'node3', 5434), (3, True))
        self.target['peers'] = self.new
        with self.assertRaisesRegex(cli.ScaleError, '已登记.*peers'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)

    def test_version_and_protocol_mismatch_give_specific_error(self):
        self.target['extensions']['pg_raft'] = 'broken'
        with self.assertRaisesRegex(cli.ScaleError, 'pg_raft.*版本不一致'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)
        self.target = node(3, self.new)
        self.target['coordinate_fn'] = False
        with self.assertRaisesRegex(cli.ScaleError, '首分片事务 SQL'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)

    def test_pending_transactions_block_add_on_coordinator_or_target(self):
        self.coord['native_pending'] = 1
        with self.assertRaisesRegex(cli.ScaleError, '协调者 存在 1 个 PostgreSQL prepared 未决事务'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)
        self.coord['native_pending'] = 0
        self.target['vacu_pending'] = 2
        with self.assertRaisesRegex(cli.ScaleError, '目标节点 存在 2 个 VACU 未决事务'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)

    def test_target_requires_spare_raft_group_slot(self):
        self.target['group_rows'] = self.target['max_groups']
        with self.assertRaisesRegex(cli.ScaleError, 'Raft 组槽位已满'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)

    def test_cluster_uuid_mismatch_and_noncanonical_identity_are_rejected(self):
        self.target['cluster_uuid'] = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'
        self.target['node_identity']['cluster_uuid'] = self.target['cluster_uuid']
        with self.assertRaisesRegex(cli.ScaleError, '集群 UUID 与协调者不一致'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)
        self.target['cluster_uuid'] = self.coord['cluster_uuid'].upper()
        with self.assertRaisesRegex(cli.ScaleError, '不是规范格式'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)
        self.target['cluster_uuid'] = self.coord['cluster_uuid']
        self.target['node_identity']['cluster_uuid'] = self.target['cluster_uuid']
        self.target['bootstrap_voters'] = '1,2,4'
        self.target['node_identity']['genesis'] = certificate_info(self.target)['genesis']
        with self.assertRaisesRegex(cli.ScaleError, '初始投票成员清单与协调者不一致'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)
        for invalid in ('2,1', '1,1', '0,2', '1,65535', '{1,2}'):
            with self.subTest(invalid=invalid), self.assertRaises(cli.ScaleError):
                cli.canonical_bootstrap_voters(invalid, '目标节点')

    def test_node_identity_preflight_rejects_retired_and_foreign_certificate(self):
        self.target['node_identity']['state']='retired'
        with self.assertRaisesRegex(cli.ScaleError,'退役'):
            cli.check_add(self.coord,self.target,self.members,'node3',5434)
        self.target['node_identity']['state']='not_admitted'
        self.target['node_identity']['genesis'][0]['system_identifier']='9999'
        with self.assertRaisesRegex(cli.ScaleError,'共同初始证书不同'):
            cli.check_add(self.coord,self.target,self.members,'node3',5434)

    def test_missing_identity_sql_does_not_query_missing_function(self):
        target=node(3,self.new);target['identity_status_fn']=False
        db=Mock(json=Mock(side_effect=[target,{'ready':True}]))
        info=cli.probe(db,'node3',5434,'目标节点')
        self.assertEqual(db.json.call_count,2)
        with self.assertRaisesRegex(cli.ScaleError,'缺少 pg_raft_node_identity_status'):
            cli.basic_check(info,'目标节点')

    def test_missing_hook_probe_sql_stops_without_parsing_missing_function(self):
        old_install = node(3, self.new)
        old_install['hooks_ready_fn'] = False
        db = Mock()
        db.json.return_value = old_install
        info = cli.probe(db, 'node3', 5434, '目标节点')
        self.assertEqual(db.json.call_count, 1)
        with self.assertRaisesRegex(cli.ScaleError, '缺少 partdist.dtx_router_hooks_ready.*升级'):
            cli.basic_check(info, '目标节点')

    def test_unloaded_citus_hook_is_rejected(self):
        db = Mock()
        db.json.side_effect = [node(3, self.new), {'ready': False}]
        info = cli.probe(db, 'node3', 5434, '目标节点')
        self.assertEqual(db.json.call_args.args[2], cli.HOOK_PROBE)
        with self.assertRaisesRegex(cli.ScaleError, '钩子未就绪.*Citus 0004'):
            cli.basic_check(info, '目标节点')

    def test_group0_capability_missing_never_queries_missing_function(self):
        db = Mock()
        db.json.return_value = {'present': False}
        with self.assertRaisesRegex(cli.ScaleError, '缺少控制组成员变更能力检查接口.*本次未修改'):
            cli.check_group0_change_supported(db, 'node1', 5432)
        self.assertEqual(db.json.call_count, 1)
        self.assertIn('to_regprocedure', db.json.call_args.args[2])

    def test_group0_unsupported_or_failed_stops_without_assuming_rollback(self):
        db = Mock()
        db.json.side_effect = [{'present': True}, {'supported': False}]
        with self.assertRaisesRegex(cli.ScaleError, '不支持安全的控制组成员变更.*之前的扩容失败'):
            cli.check_group0_change_supported(db, 'node1', 5432)
        self.assertEqual(db.json.call_count, 2)
        db.json.side_effect = cli.ScaleError('permission denied')
        with self.assertRaisesRegex(cli.ScaleError, '无法检查控制组成员变更能力.*permission denied'):
            cli.check_group0_change_supported(db, 'node1', 5432)

    def test_registered_node_skips_group0_change_capability(self):
        db = Mock()
        cli.check_group0_change_supported(db, 'node1', 5432, already=True)
        db.json.assert_not_called()

    def test_cross_host_port_reuse_and_endpoint_collision(self):
        self.members['nodes'].append({'id': 4, 'host': 'elsewhere', 'port': 5434, 'status': 'active'})
        self.assertEqual(cli.check_add(self.coord, self.target, self.members, 'node3', 5434), (3, False))
        self.members['nodes'].pop()
        self.members['nodes'].append({'id': 4, 'host': 'node3', 'port': 5434, 'status': 'active'})
        with self.assertRaisesRegex(cli.ScaleError, 'node3:5434 已被节点号 4'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)
        self.members['nodes'].pop()
        self.target['peers'] = self.old
        with self.assertRaisesRegex(cli.ScaleError, '目标 pg_raft.peers 不匹配'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)

    def test_all_existing_nodes_must_be_healthy_and_agree(self):
        db = Mock()
        db.json.side_effect = [node(1, self.old), {'ready': True}, node(1, self.old)['node_identity'], service_info(1), [{'state': 'leader'}],
                               node(2, self.old), {'ready': True}, node(2, self.old)['node_identity'], service_info(2), [{'state': 'follower'}],
                               {'leader': True, 'quorum': True}]
        cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False)
        self.assertEqual(db.json.call_count, 11)
        bad = node(2, '1@node1:5432,2@node2:5433,9@wrong:9999')
        db.json.side_effect = [node(1, self.old), {'ready': True}, node(1, self.old)['node_identity'], service_info(1), [{'state': 'leader'}], bad, {'ready': True}, bad['node_identity'], service_info(bad['node_id'])]
        with self.assertRaisesRegex(cli.ScaleError, '已有节点 node2:5433 的 peers'):
            cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False)

    def test_group_status_recovery_notice_precedes_even_a_failed_probe(self):
        notice = io.StringIO()
        db = Mock()

        def probe_response(host, port, sql):
            if sql == cli.BASE_PROBE:
                return node(1, self.old)
            if sql == cli.HOOK_PROBE:
                return {'ready': True}
            if sql == cli.NODE_IDENTITY_PROBE:
                return node(1, self.old)['node_identity']
            if sql == cli.SERVICE_PROBE:
                return service_info(1)
            if sql == cli.GROUP_PROBE:
                self.assertIn('所有已知组的恢复', notice.getvalue())
                self.assertIn('隔离组并使其退主', notice.getvalue())
                self.assertIn('保留原有文件和服务日志', notice.getvalue())
                raise cli.ScaleError('fixture group probe error')
            self.fail(f'unexpected SQL for {host}:{port}')

        db.json.side_effect = probe_response
        with contextlib.redirect_stderr(notice):
            with self.assertRaisesRegex(cli.ScaleError, 'fixture group probe error'):
                cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False)
        self.assertIn('不会主动修改 pg_raft.peers', notice.getvalue())

    def test_partial_retry_accepts_only_old_and_new_peers(self):
        self.coord['peers'] = self.new
        db = Mock()
        db.json.side_effect = [node(1, self.new), {'ready': True}, node(1, self.new)['node_identity'], service_info(1), [{'state': 'leader'}],
                               node(2, self.old), {'ready': True}, node(2, self.old)['node_identity'], service_info(2), [{'state': 'follower'}],
                               {'leader': True, 'quorum': True}]
        cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False)

    def test_new_data_directory_cannot_start_while_another_node_has_new_peers(self):
        db = Mock()
        db.json.side_effect = [node(1, self.old), {'ready': True}, node(1, self.old)['node_identity'], service_info(1), [{'state': 'leader'}], node(2, self.new), {'ready': True}, node(2, self.new)['node_identity'], service_info(2)]
        with self.assertRaisesRegex(cli.ScaleError, '初始化新数据目录前须先处理未完成的成员变更'):
            cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False, allow_resume=False)

    def test_preflight_rejects_missing_leader_or_quorum(self):
        db = Mock()
        db.json.side_effect = [node(1, self.old), {'ready': True}, node(1, self.old)['node_identity'], service_info(1), [{'state': 'follower'}],
                               node(2, self.old), {'ready': True}, node(2, self.old)['node_identity'], service_info(2), [{'state': 'follower'}]]
        with self.assertRaisesRegex(cli.ScaleError, '检测到 0 个 Leader'):
            cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False)
        db.json.side_effect = [node(1, self.old), {'ready': True}, node(1, self.old)['node_identity'], service_info(1), [{'state': 'leader'}],
                               node(2, self.old), {'ready': True}, node(2, self.old)['node_identity'], service_info(2), [{'state': 'follower'}],
                               {'leader': True, 'quorum': False}]
        with self.assertRaisesRegex(cli.ScaleError, '没有观察到多数派'):
            cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False)

    def test_registered_target_can_be_control_group_leader(self):
        # An idempotent add can target a registered member that became leader.
        self.coord['peers'] = self.new
        self.target['peers'] = self.new
        self.members['nodes'].append({'id': 3, 'host': 'node3', 'port': 5434, 'status': 'active'})
        self.members['citus'].append({'host': 'node3', 'port': 5434, 'active': True, 'role': 'primary'})
        nid, already = cli.check_add(self.coord, self.target, self.members, 'node3', 5434)
        self.assertTrue(already)
        db = Mock()
        db.json.side_effect = [node(1, self.new), {'ready': True}, node(1, self.new)['node_identity'], service_info(1), [{'state': 'follower'}],
                               node(2, self.new), {'ready': True}, node(2, self.new)['node_identity'], service_info(2), [{'state': 'follower'}],
                               node(3, self.new), {'ready': True}, node(3, self.new)['node_identity'], service_info(3), [{'state': 'leader'}],
                               {'leader': True, 'quorum': True}]
        cli.check_existing(db, self.coord, self.members, 'node3', 5434, nid, already)
        self.assertEqual(db.json.call_args.args[:2], ('node3', 5434))

    def test_partially_registered_target_can_be_control_group_leader(self):
        # After a crash node_map may contain the target even before Citus does.
        self.coord['peers'] = self.new
        self.members['nodes'].append({'id': 3, 'host': 'node3', 'port': 5434, 'status': 'active'})
        nid, already = cli.check_add(self.coord, self.target, self.members, 'node3', 5434)
        self.assertFalse(already)
        db = Mock()
        db.json.side_effect = [node(1, self.new), {'ready': True}, node(1, self.new)['node_identity'], service_info(1), [{'state': 'follower'}],
                               node(2, self.old), {'ready': True}, node(2, self.old)['node_identity'], service_info(2), [{'state': 'follower'}],
                               node(3, self.new), {'ready': True}, node(3, self.new)['node_identity'], service_info(3), [{'state': 'leader'}],
                               {'leader': True, 'quorum': True}]
        cli.check_existing(db, self.coord, self.members, 'node3', 5434, nid, already)
        self.assertEqual(db.json.call_args.args[:2], ('node3', 5434))

    def test_host_and_sql_quoting(self):
        self.assertEqual(cli.sql_literal("a'b\\c"), "E'a''b\\\\c'")
        for bad in ('foo;select', '::1', 'host\nline', "a'b"):
            with self.assertRaises(Exception):
                cli.host_name(bad)
        self.assertEqual(cli.node_display_name('edge47'), 'edge47')
        for bad in ('47edge', 'with space', '', 'x' * 64):
            with self.assertRaises(Exception):
                cli.node_display_name(bad)

    def test_recovery_errors_have_actionable_stage_specific_hints(self):
        self.assertIn('Raft 日志恢复或持久化失败', cli.explain_failure('ERROR: log_unavailable'))
        self.assertIn('不要按新组重新初始化', cli.explain_failure('ERROR: hardstate missing'))
        self.assertIn('保留源副本', cli.explain_failure('ERROR: baseline replay failed'))
        self.assertIn('inode', cli.explain_failure('ERROR: no space left on device'))
        self.assertIn('相同参数续做', cli.explain_failure('ERROR: outcome is unknown'))

    def test_partial_registration_is_explicit_and_only_last_peer_may_be_missing(self):
        self.coord['peers'] = self.new
        self.members['nodes'].append({'id': 3, 'host': 'node3', 'port': 5434, 'status': 'active'})
        self.assertIn('部分加入', cli.join_state(self.coord, self.members, 'node3', 5434, 3, False))
        self.assertIn('尚未在 Citus 中完成登记', cli.join_state(self.coord, self.members, 'node3', 5434, 3, False))
        cli.assert_peer_node_map(cli.peer_entries(self.new), self.members, '3@node3:5434', False)
        # The target can be missing before group-0 has applied registration.
        self.members['nodes'].pop()
        cli.assert_peer_node_map(cli.peer_entries(self.new), self.members, '3@node3:5434', False)
        self.members['nodes'].pop()
        with self.assertRaisesRegex(cli.ScaleError, 'peers 与 node_map 成员不一致'):
            cli.assert_peer_node_map(cli.peer_entries(self.new), self.members, '3@node3:5434', False)

    def test_peer_node_map_mismatch_blocks_existing_member_before_rpc(self):
        self.members['nodes'].pop()
        db = Mock()
        with self.assertRaisesRegex(cli.ScaleError, 'node_map 成员不一致'):
            cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False)
        db.json.assert_not_called()

    def test_peer_duplicates_and_extra_map_member_fail_closed(self):
        self.assertEqual(cli.peer_entries('1@node1:5432,9@other:5432'),
                         ['1@node1:5432', '9@other:5432'])
        with self.assertRaisesRegex(cli.ScaleError, '节点号或主机端口组合重复'):
            cli.peer_entries('1@node1:5432,9@node1:5432')
        self.members['nodes'].append({'id': 9, 'host': 'other', 'port': 9999, 'status': 'active'})
        with self.assertRaisesRegex(cli.ScaleError, 'node_map 成员不一致'):
            cli.assert_peer_node_map(cli.peer_entries(self.old), self.members, '3@node3:5434', False)

    def test_inactive_citus_target_is_not_reported_as_joined(self):
        self.coord['peers'] = self.new
        self.members['nodes'].append({'id': 3, 'host': 'node3', 'port': 5434, 'status': 'active'})
        self.members['citus'].append({'host': 'node3', 'port': 5434, 'active': False, 'role': 'primary'})
        with self.assertRaisesRegex(cli.ScaleError, '不是活跃 primary'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)

    def test_citus_links_check_both_directions_and_explain_ssl_without_credentials(self):
        db = Mock()
        db.json.side_effect = [{'ok': True}, {'ok': False, 'kind': 'ssl'}]
        with self.assertRaisesRegex(cli.ScaleError, 'node3:5434 → node1:5432.*SSL 不兼容') as raised:
            cli.check_citus_links(db, self.members, 'node3', 5434)
        self.assertNotIn('password=', str(raised.exception))
        calls = db.json.call_args_list
        self.assertEqual(calls[0].args[:2], ('node1', 5432))
        self.assertEqual(calls[1].args[:2], ('node3', 5434))
        self.assertIn('master_run_on_worker', calls[0].args[2])
        self.assertIn("ARRAY[E'node3']", calls[0].args[2])

    def test_citus_link_auth_failure_explains_service_credentials(self):
        db = Mock()
        db.json.return_value = {'ok': False, 'kind': 'auth'}
        with self.assertRaisesRegex(cli.ScaleError, '认证失败.*服务进程的 PGPASSFILE'):
            cli.check_citus_links(db, self.members, 'node3', 5434)

    def test_generic_citus_connection_error_reports_observable_ssl_mismatch(self):
        # Citus 13 actually returns just "failed to connect to host:port";
        # the source's PostgreSQL log carries the libpq-specific reason.
        db = Mock()
        db.json.side_effect = [
            {'ok': True}, {'ok': False, 'kind': 'unknown'},
            {'ssl_required': True, 'server_ssl': True},
            {'ssl_required': False, 'server_ssl': False},
        ]
        with self.assertRaisesRegex(cli.ScaleError, 'SSL 不兼容.*要求 SSL.*ssl=off') as raised:
            cli.check_citus_links(db, self.members, 'node3', 5434)
        self.assertIn('单节点连接参数可能覆盖', str(raised.exception))
        self.assertNotIn('password=', str(raised.exception))
        self.assertEqual(db.json.call_count, 4)
        self.assertEqual(db.json.call_args.args[2], cli.TLS_CLASSIFICATION_PROBE)

    def test_generic_citus_error_does_not_claim_unobserved_cause(self):
        db = Mock()
        db.json.side_effect = [{'ok': False, 'kind': 'unknown'},
                               {'ssl_required': False}, {'server_ssl': False}]
        with self.assertRaisesRegex(cli.ScaleError, '未提供具体原因.*日志中的认证、SSL 与网络详情'):
            cli.check_citus_links(db, self.members, 'node3', 5434)


class NoOverwriteTests(unittest.TestCase):
    def test_prepare_rejects_insufficient_local_space_before_initdb(self):
        with tempfile.TemporaryDirectory() as directory:
            data = Path(directory) / 'new-node'
            args = Mock(node_id=47, port=5467, host='node47',
                        allow_cidr=['10.0.0.0/24'], data_dir=str(data))
            space = Mock(f_bavail=1, f_frsize=4096, f_favail=100)
            with patch.object(cli.os, 'statvfs', return_value=space), \
                 patch.object(cli, 'run_local') as run:
                with self.assertRaisesRegex(cli.ScaleError, '数据目录容量不足.*256 MiB'):
                    cli.prepare_local(None, args, node(1, '1@node1:5432,2@node2:5433'), {'nodes': []})
                run.assert_not_called()
            self.assertFalse(data.exists())

    def test_new_pgdata_cannot_reuse_genesis_voter_id(self):
        with tempfile.TemporaryDirectory() as directory:
            data = Path(directory) / 'node2'
            args = Mock(node_id=2, port=5434, host='node2', data_dir=str(data))
            with self.assertRaisesRegex(cli.ScaleError, '初始投票成员集'):
                cli.prepare_local(None, args, node(1, '1@node1:5432,2@node2:5433'), {'nodes': []})
            self.assertFalse(data.exists())

    def test_existing_data_dir_is_never_initialized(self):
        with tempfile.TemporaryDirectory() as directory:
            existing = Path(directory) / 'data'
            existing.mkdir()
            marker = existing / 'PG_VERSION'
            marker.write_text('16')
            args = Mock(node_id=3, port=5434, host='node3', allow_cidr=['10.0.0.0/24'],
                        data_dir=str(existing))
            coord = node(1, '1@node1:5432,2@node2:5433')
            members = {'nodes': []}
            with patch.object(cli, 'run_local') as run:
                with self.assertRaisesRegex(cli.ScaleError, '已存在'):
                    cli.prepare_local(identity_db(coord), args, coord, members)
                run.assert_not_called()
            self.assertEqual(marker.read_text(), '16')

    def test_empty_existing_data_dir_is_also_refused(self):
        with tempfile.TemporaryDirectory() as directory:
            args = Mock(node_id=3, port=5434, host='node3', allow_cidr=['10.0.0.0/24'],
                        data_dir=directory)
            with patch.object(cli, 'run_local') as run:
                with self.assertRaisesRegex(cli.ScaleError, '已存在'):
                    cli.prepare_local(identity_db(node(1, '1@node1:5432')), args, node(1, '1@node1:5432'), {'nodes': []})
                run.assert_not_called()

    def test_psql_password_is_not_placed_on_command_line(self):
        args = Mock(database='postgres', connect_timeout=3, timeout=10,
                    psql='/pg/bin/psql', user='postgres')
        psql = cli.Psql(args)
        process = Mock(returncode=0, stdout='ok', stderr='')
        with patch.dict(os.environ, {'PGPASSWORD': 'test-secret'}), \
             patch.object(cli.subprocess, 'run', return_value=process) as run:
            self.assertEqual(psql.run('node1', 5432, 'SELECT 1'), 'ok')
            command = run.call_args.args[0]
            self.assertNotIn('test-secret', repr(command))
            self.assertEqual(run.call_args.kwargs['env']['PGPASSWORD'], 'test-secret')

    def test_node_certificate_rejects_invalid_or_reused_identity(self):
        coord = node(1, '1@node1:5432,2@node2:5433')
        info = certificate_info(coord)
        self.assertIn('1:1001:', cli.certificate_members(info, coord))
        for mutate in (
            lambda d: d.update(state='not_admitted'),
            lambda d: d.update(cluster_uuid='aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'),
            lambda d: d['genesis'][1].update(system_identifier='1001'),
            lambda d: d['genesis'][1].update(incarnation=d['genesis'][0]['incarnation']),
            lambda d: d['genesis'][1].update(node_id=1),
        ):
            bad=json.loads(json.dumps(info));mutate(bad)
            with self.assertRaises(cli.ScaleError):cli.certificate_members(bad,coord)

    def test_missing_node_certificate_is_explicit_preflight_failure(self):
        args=Mock(coordinator_host='node1',coordinator_port=5432)
        db=Mock();db.json.side_effect=cli.ScaleError('function does not exist')
        with self.assertRaisesRegex(cli.ScaleError, '不会新建 PGDATA'):
            cli.load_node_certificate(db,args,node(1,'1@node1:5432,2@node2:5433'))

    def test_prepare_writes_explicit_network_and_never_exposes_password_in_argv(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / 'brand-new'
            binary = root / 'bin'
            binary.mkdir()
            for name in ('initdb', 'pg_ctl', 'psql', 'pg_controldata', 'pg_raft_init_history', 'pg_raft_initdb', 'pg_raft_node_genesis'):
                f = binary / name
                f.write_text('#!/bin/sh\nexit 0\n')
                f.chmod(0o755)
            password_file = root / 'pw'
            password_file.write_text('private-secret\n')
            args = Mock(node_id=3, port=5434, host='node3', allow_cidr=['10.0.0.0/24'],
                        data_dir=str(data), password_file=str(password_file), pg_bin=str(binary),
                        timeout=10, listen_address='*', max_prepared_transactions=100,
                        max_worker_processes=64, max_groups=192, tso_host='node1', tso_port=5432,
                        database='postgres', connect_timeout=2)
            coord = node(1, '1@node1:5432,2@node2:5433')
            members = {'nodes': [{'id': 1, 'host': 'node1', 'port': 5432, 'status': 'active'}]}
            calls = []
            def fake_run(command, timeout, env=None):
                calls.append((command, env))
                if command[0].endswith('/pg_raft_initdb'):
                    data.mkdir()
                    (data / 'postgresql.conf').write_text('')
                    (data / 'pg_hba.conf').write_text('')
                if command[0].endswith('/pg_controldata'):
                    return 'Database system identifier: 1003\n'
            with patch.object(cli, 'run_local', side_effect=fake_run), \
                 patch.object(cli, 'check_prepare_password'), patch.object(cli, 'check_existing'), \
                 patch.object(cli, 'check_group0_change_supported',
                              side_effect=AssertionError('prepare must not require voting membership')) as gate:
                cli.prepare_local(identity_db(coord), args, coord, members)
            gate.assert_not_called()
            config = (data / 'postgresql.conf').read_text()
            self.assertIn("pg_raft.peers = '1@node1:5432,2@node2:5433,3@node3:5434'", config)
            self.assertIn('host all all 10.0.0.0/24 scram-sha-256', (data / 'pg_hba.conf').read_text())
            self.assertNotIn('private-secret', config)
            self.assertTrue(calls)
            programs = [Path(command[0]).name for command, _ in calls]
            self.assertLess(programs.index('pg_raft_initdb'), programs.index('pg_ctl'))
            init_args = calls[0][0]
            self.assertIn('--cluster-uuid', init_args)
            self.assertIn(coord['cluster_uuid'], init_args)
            self.assertIn('--bootstrap-voters', init_args)
            self.assertIn(coord['bootstrap_voters'], init_args)
            self.assertTrue(all('private-secret' not in repr(command) for command, _ in calls))
            self.assertTrue(any(env and env.get('PGPASSWORD') == 'private-secret' for _, env in calls))

    def test_prepare_exact_repeat_verifies_live_pgdata_without_modifying_it(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / 'node47'
            data.mkdir()
            (data / 'postgresql.conf').write_text('port = 5467\n')
            (data / 'pg_hba.conf').write_text('host all all 10.0.0.0/24 scram-sha-256\n')
            binary = root / 'bin'
            binary.mkdir()
            for name in ('initdb', 'pg_ctl', 'psql', 'pg_controldata', 'pg_raft_init_history', 'pg_raft_initdb', 'pg_raft_node_genesis'):
                f = binary / name
                f.write_text('#!/bin/sh\nexit 0\n')
                f.chmod(0o755)
            secret = root / 'password'
            secret.write_text('fixture-secret\n')
            args = Mock(node_id=47, node_name='edge47', port=5467, host='node47',
                        allow_cidr=['10.0.0.0/24'], data_dir=str(data),
                        password_file=str(secret), pg_bin=str(binary), timeout=5,
                        listen_address='*', max_prepared_transactions=100,
                        max_worker_processes=64, max_groups=192, tso_host='node1',
                        tso_port=5432, database='postgres', connect_timeout=2)
            coord = node(1, '1@node1:5432,2@node2:5433')
            members = {'nodes': [{'id': 1, 'host': 'node1', 'port': 5432, 'status': 'active'},
                                 {'id': 2, 'host': 'node2', 'port': 5433, 'status': 'active'}]}
            marker = data / cli.PREPARE_MARKER
            marker.write_text(json.dumps(cli.prepare_identity(args, coord['cluster_uuid'],
                                                               coord['bootstrap_voters'], args.allow_cidr, data)))
            info = node(47, coord['peers'] + ',47@node47:5467')
            info.update(data_directory=str(data), listen_addresses='*', port=5467,
                        tso_conninfo='host=node1 port=5432 dbname=postgres user=postgres',
                        prepared=100)
            local_name = [None]
            before = {p.name: p.read_bytes() for p in data.iterdir()}
            def fake_run(command, timeout, env=None):
                assert Path(command[0]).name == 'psql'
                sql = command[-1]
                if sql == cli.BASE_PROBE:
                    return json.dumps(info)
                if sql == cli.MEMBERS_PROBE:
                    return json.dumps({'nodes': [{'id': 47, 'host': 'node47',
                                                  'port': 5467, 'status': 'active',
                                                  'name': local_name[0]}]})
                if sql == cli.HOOK_PROBE:
                    return json.dumps({'ready': True})
                if sql == cli.NODE_IDENTITY_PROBE:
                    identity = certificate_info(coord)
                    identity.update(node_id=47, state='not_admitted')
                    return json.dumps(identity)
                raise AssertionError(f'unexpected SQL: {sql}')
            with patch.object(cli, 'run_local', side_effect=fake_run) as run, \
                 patch.object(cli, 'check_prepare_password', side_effect=AssertionError('no bootstrap')), \
                 patch.object(cli, 'check_existing', side_effect=AssertionError('no config change')), \
                 contextlib.redirect_stdout(io.StringIO()) as output:
                cli.prepare_local(identity_db(coord), args, coord, members)
            self.assertIn('already_prepared', output.getvalue())
            self.assertEqual(run.call_count, 4)
            self.assertEqual({p.name: p.read_bytes() for p in data.iterdir()}, before)
            coord['peers'] = info['peers']
            members['nodes'].append({'id': 47, 'host': 'node47', 'port': 5467, 'status': 'active'})
            local_name[0] = 'edge47'
            with patch.object(cli, 'run_local', side_effect=fake_run), \
                 contextlib.redirect_stdout(io.StringIO()) as output:
                cli.prepare_local(identity_db(coord), args, coord, members)
            self.assertIn('already_prepared', output.getvalue())
            self.assertEqual({p.name: p.read_bytes() for p in data.iterdir()}, before)
            args.node_name = 'different'
            with patch.object(cli, 'run_local') as run, self.assertRaisesRegex(cli.ScaleError, 'node_name'):
                cli.prepare_local(identity_db(coord), args, coord, members)
            run.assert_not_called()
            args.node_name = 'edge47'
            info['cluster_uuid'] = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'
            with patch.object(cli, 'run_local', side_effect=fake_run), \
                 self.assertRaisesRegex(cli.ScaleError, 'cluster_uuid'):
                cli.prepare_local(identity_db(coord), args, coord, members)
            self.assertEqual({p.name: p.read_bytes() for p in data.iterdir()}, before)
            info['cluster_uuid'] = coord['cluster_uuid']
            (data / 'postgresql.conf').write_text('port = 9999\n')
            with patch.object(cli, 'run_local') as run, \
                 self.assertRaisesRegex(cli.ScaleError, 'postgresql.conf_sha256'):
                cli.prepare_local(identity_db(coord), args, coord, members)
            run.assert_not_called()
            self.assertEqual((data / 'postgresql.conf').read_text(), 'port = 9999\n')

    def test_prepare_existing_unmarked_data_is_preserved(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            data = root / 'old'
            data.mkdir()
            sentinel = data / 'important'
            sentinel.write_text('keep me')
            binary = root / 'bin'
            binary.mkdir()
            for name in ('initdb', 'pg_ctl', 'psql', 'pg_controldata', 'pg_raft_init_history', 'pg_raft_initdb', 'pg_raft_node_genesis'):
                f = binary / name
                f.write_text('#!/bin/sh\nexit 0\n')
                f.chmod(0o755)
            secret = root / 'password'
            secret.write_text('fixture-secret\n')
            args = Mock(node_id=47, node_name='edge47', port=5467, host='node47',
                        allow_cidr=['10.0.0.0/24'], data_dir=str(data),
                        password_file=str(secret), pg_bin=str(binary), timeout=5,
                        listen_address='*', max_prepared_transactions=100,
                        max_worker_processes=64, max_groups=192, tso_host='node1',
                        tso_port=5432, database='postgres', connect_timeout=2)
            with patch.object(cli, 'run_local') as run, \
                 self.assertRaisesRegex(cli.ScaleError, '缺少可信的完成标记'):
                cli.prepare_local(None, args, node(1, '1@node1:5432,2@node2:5433'), {'nodes': []})
            run.assert_not_called()
            self.assertEqual(sentinel.read_text(), 'keep me')

    def test_passwordless_coordinator_rejected_before_data_dir_creation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / 'bin'
            binary.mkdir()
            for name in ('initdb', 'pg_ctl', 'psql', 'pg_controldata', 'pg_raft_init_history', 'pg_raft_initdb', 'pg_raft_node_genesis'):
                f = binary / name
                f.write_text('#!/bin/sh\nexit 0\n')
                f.chmod(0o755)
            secret = root / 'password'
            secret.write_text('fixture-password\n')
            data = root / 'new-data'
            args = Mock(node_id=3, port=5434, host='node3', allow_cidr=['10.0.0.0/24'],
                        data_dir=str(data), password_file=str(secret), pg_bin=str(binary),
                        coordinator_host='node1', coordinator_port=5432)
            db = Mock()
            db.json.side_effect = lambda host, port, sql: (
                certificate_info(node(1, '1@node1:5432')) if sql == cli.NODE_IDENTITY_PROBE
                else db.json.return_value)
            with patch.object(cli, 'run_local') as run, patch.object(cli, 'check_group0_change_supported'):
                for kind, message in [('none', '没有数据库密码'), ('md5', '只有 MD5'),
                                      ('other', '不是可识别的 SCRAM')]:
                    db.json.return_value = {'password_kind': kind}
                    with self.subTest(kind=kind), self.assertRaisesRegex(cli.ScaleError, message):
                        cli.prepare_local(db, args, node(1, '1@node1:5432'), {'nodes': []})
                run.assert_not_called()
            self.assertFalse(data.exists())

    def test_history_initialization_failure_retains_directory_without_starting(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / 'bin'
            binary.mkdir()
            for name in ('initdb', 'pg_ctl', 'psql', 'pg_controldata', 'pg_raft_init_history', 'pg_raft_initdb', 'pg_raft_node_genesis'):
                program = binary / name
                program.write_text('#!/bin/sh\nexit 99\n')
                program.chmod(0o700)
            secret = root / 'password'
            secret.write_text('fixture-password\n')
            data = root / 'new-data'
            args = Mock(node_id=47, port=5467, host='node47', allow_cidr=['10.0.0.0/24'],
                        data_dir=str(data), password_file=str(secret), pg_bin=str(binary), timeout=5,
                        coordinator_host='node1', coordinator_port=5432)
            calls = []

            def run(command, timeout, env=None):
                name = Path(command[0]).name
                calls.append(name)
                if name == 'pg_raft_initdb':
                    data.mkdir()
                    raise cli.ScaleError('injected history fsync error')

            with patch.object(cli, 'run_local', side_effect=run), \
                 patch.object(cli, 'check_group0_change_supported'), \
                 patch.object(cli, 'check_prepare_password'), patch.object(cli, 'check_existing'):
                with self.assertRaisesRegex(cli.ScaleError, '节点身份与组历史初始化') as failed:
                    cli.prepare_local(identity_db(node(1, '1@node1:5432')), args, node(1, '1@node1:5432'), {'nodes': []})
            self.assertIn('尚未发起实例启动', str(failed.exception))
            self.assertIn('injected history fsync error', str(failed.exception))
            self.assertEqual(calls, ['pg_raft_initdb'])
            self.assertTrue(data.is_dir())

    def test_prepare_checks_auth_without_membership_capability(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            binary = root / 'bin'
            binary.mkdir()
            for name in ('initdb', 'pg_ctl', 'psql', 'pg_controldata', 'pg_raft_init_history', 'pg_raft_initdb', 'pg_raft_node_genesis'):
                f = binary / name
                f.write_text('#!/bin/sh\nexit 0\n')
                f.chmod(0o755)
            secret = root / 'password'
            secret.write_text('fixture-password\n')
            data = root / 'new-data'
            args = Mock(node_id=3, port=5434, host='node3', allow_cidr=['10.0.0.0/24'],
                        data_dir=str(data), password_file=str(secret), pg_bin=str(binary),
                        coordinator_host='node1', coordinator_port=5432)
            db = Mock()
            db.json.side_effect = lambda host, port, sql: (
                certificate_info(node(1, '1@node1:5432')) if sql == cli.NODE_IDENTITY_PROBE
                else db.json.return_value)
            db.json.return_value = {'password_kind': 'none'}
            with patch.object(cli, 'run_local') as run, \
                 patch.object(cli, 'check_group0_change_supported',
                              side_effect=AssertionError('nonvoting preparation must not ask')) as gate:
                with self.assertRaisesRegex(cli.ScaleError, '没有数据库密码'):
                    cli.prepare_local(db, args, node(1, '1@node1:5432'), {'nodes': []})
                run.assert_not_called()
                gate.assert_not_called()
            self.assertFalse(data.exists())


class CommandTests(unittest.TestCase):
    def setUp(self):
        self.base = ['--coordinator-host', 'node1', '--coordinator-port', '5432']
        self.members = {'local_group': 0, 'nodes': [{'id': 2, 'host': 'node2', 'port': 5433, 'status': 'active'}], 'citus': []}
        self.info = node(1, '1@node1:5432,2@node2:5433')
        self.info['remove_fn'] = True

    def test_check_help_does_not_promise_strict_read_only(self):
        for action in ('add-node', 'remove-node'):
            output = io.StringIO()
            with self.subTest(action=action), contextlib.redirect_stdout(output):
                with self.assertRaises(SystemExit) as exited:
                    cli.main(self.base + [action, '--help'])
            self.assertEqual(exited.exception.code, 0)
            self.assertIn('可能触发恢复', output.getvalue())
            self.assertNotIn('只读预检', output.getvalue())

    def test_add_check_does_not_invoke_registration(self):
        fake = Mock()
        with patch.object(cli, 'Psql', return_value=fake), \
             patch.object(cli, 'coordinator', return_value=(self.info, self.members)), \
             patch.object(cli, 'probe', return_value=node(3, 'unused')), \
             patch.object(cli, 'check_add', return_value=(3, False)), \
             patch.object(cli, 'check_existing'), patch.object(cli, 'check_citus_links'), \
             patch.object(cli, 'check_group0_change_supported'), \
             contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(cli.main(self.base + ['add-node', '--host', 'node3', '--port', '5434', '--check']), 0)
        fake.run.assert_not_called()

    def test_partial_add_is_reported_as_incomplete_without_registration(self):
        peers = '1@node1:5432,2@node2:5433,3@node3:5434'
        self.info['peers'] = peers
        self.members['nodes'].append({'id': 3, 'host': 'node3', 'port': 5434, 'status': 'active'})
        fake = Mock()
        fake.json.return_value = {'password_kind': 'scram'}
        output = io.StringIO()
        with patch.object(cli, 'Psql', return_value=fake), \
             patch.object(cli, 'coordinator', return_value=(self.info, self.members)), \
             patch.object(cli, 'probe', return_value=node(3, peers)), \
             patch.object(cli, 'check_existing'), patch.object(cli, 'check_citus_links'), \
             patch.object(cli, 'check_group0_change_supported'), \
             contextlib.redirect_stdout(output):
            self.assertEqual(cli.main(self.base + ['add-node', '--host', 'node3', '--port', '5434', '--check']), 0)
        self.assertIn('部分加入', output.getvalue())
        self.assertIn('尚未在 Citus 中完成登记', output.getvalue())
        self.assertIn('控制组成员变更能力可用且检查通过后才能评估续做', output.getvalue())
        fake.run.assert_not_called()

    def test_add_and_check_do_not_invoke_registration_when_group0_unsupported(self):
        for action in ([], ['--check']):
            fake = Mock()
            fake.json.side_effect = [{'present': True}, {'supported': False}]
            error = io.StringIO()
            with self.subTest(action=action), patch.object(cli, 'Psql', return_value=fake), \
                 patch.object(cli, 'coordinator', return_value=(self.info, self.members)), \
                 patch.object(cli, 'probe', return_value=node(3, 'unused')), \
                 patch.object(cli, 'check_add', return_value=(3, False)), \
                 patch.object(cli, 'check_existing'), patch.object(cli, 'check_citus_links') as links, \
                 contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(error):
                self.assertEqual(cli.main(self.base + ['add-node', '--host', 'node3', '--port', '5434'] + action), 1)
                self.assertIn('不支持安全的控制组成员变更', error.getvalue())
                self.assertIn('本次未修改 pg_raft.peers', error.getvalue())
                fake.run.assert_not_called()
                links.assert_not_called()

    def test_registered_add_does_not_claim_unproved_membership(self):
        fake = Mock()
        fake.json.return_value = {'password_kind': 'scram'}
        fake.run.return_value = 'done|identity checked|0'
        output = io.StringIO()
        warning = io.StringIO()
        with patch.object(cli, 'Psql', return_value=fake), \
             patch.object(cli, 'coordinator', return_value=(self.info, self.members)), \
             patch.object(cli, 'probe', return_value=node(3, 'unused')), \
             patch.object(cli, 'check_add', return_value=(3, True)), \
             patch.object(cli, 'check_existing'), patch.object(cli, 'check_citus_links'), \
             contextlib.redirect_stdout(output), contextlib.redirect_stderr(warning):
            self.assertEqual(cli.main(self.base + ['add-node', '--host', 'node3', '--port', '5434']), 1)
        self.assertIn('成员结果仍需核验', output.getvalue())
        self.assertIn('不是已提交的控制组成员配置', warning.getvalue())
        fake.run.assert_not_called()
        self.assertEqual(fake.json.call_count, 1)  # verifier kind only; no group-0 capability query

    def test_registered_add_check_does_not_rebuild_identity(self):
        fake = Mock()
        fake.json.return_value = {'password_kind': 'scram'}
        output = io.StringIO()
        with patch.object(cli, 'Psql', return_value=fake), \
             patch.object(cli, 'coordinator', return_value=(self.info, self.members)), \
             patch.object(cli, 'probe', return_value=node(3, 'unused')), \
             patch.object(cli, 'check_add', return_value=(3, True)), \
             patch.object(cli, 'check_existing'), patch.object(cli, 'check_citus_links'), \
             contextlib.redirect_stdout(output):
            self.assertEqual(cli.main(self.base + ['add-node', '--host', 'node3', '--port', '5434', '--check']), 1)
        self.assertIn('协调者视图已登记', output.getvalue())
        self.assertIn('尚需核验各 metadata 节点和未完成事务', output.getvalue())
        self.assertNotIn('已完成：', output.getvalue())
        fake.run.assert_not_called()

    def test_remove_cannot_bypass_failed_control_group_check(self):
        fake = Mock()
        fake.json.return_value = [{'check_name': 'node_2_raft_groups', 'ok': True, 'detail': 'empty'},
                                  {'check_name': 'control_group_removal_supported', 'ok': False, 'detail': 'unsupported'}]
        with patch.object(cli, 'Psql', return_value=fake), \
             patch.object(cli, 'coordinator', return_value=(self.info, self.members)), \
             contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(cli.main(self.base + ['remove-node', '--host', 'node2', '--port', '5433']), 1)
        fake.run.assert_not_called()

    def test_remove_requires_precheck_even_for_mutation(self):
        self.info['remove_check_fn'] = False
        fake = Mock()
        errors = io.StringIO()
        with patch.object(cli, 'Psql', return_value=fake), \
             patch.object(cli, 'coordinator', return_value=(self.info, self.members)), \
             contextlib.redirect_stderr(errors):
            self.assertEqual(cli.main(self.base + ['remove-node', '--host', 'node2', '--port', '5433']), 1)
        self.assertIn('无法执行完整的缩容检查', errors.getvalue())
        fake.run.assert_not_called()

    def test_remove_rejects_empty_or_incomplete_precheck(self):
        for rows in ([], [{'check_name': 'node_2_raft_groups', 'ok': True, 'detail': 'empty'}],
                     [{'check_name': 'control_group_removal_supported', 'ok': True, 'detail': 'yes'},
                      {'check_name': 'control_group_removal_supported', 'ok': True, 'detail': 'yes'}]):
            with self.subTest(rows=rows):
                fake = Mock()
                fake.json.return_value = rows
                with patch.object(cli, 'Psql', return_value=fake), \
                     patch.object(cli, 'coordinator', return_value=(self.info, self.members)), \
                     contextlib.redirect_stderr(io.StringIO()):
                    self.assertEqual(cli.main(self.base + ['remove-node', '--host', 'node2', '--port', '5433']), 1)
                fake.run.assert_not_called()

    def test_add_mutation_explains_required_membership_protocol(self):
        fake = Mock()
        fake.run.return_value = 'done|ok|1'
        warning = io.StringIO()
        with patch.object(cli, 'Psql', return_value=fake), \
             patch.object(cli, 'coordinator', return_value=(self.info, self.members)), \
             patch.object(cli, 'probe', return_value=node(3, 'unused')), \
             patch.object(cli, 'check_add', return_value=(3, False)), \
             patch.object(cli, 'check_existing'), patch.object(cli, 'check_citus_links'), \
             patch.object(cli, 'check_group0_change_supported'), \
             contextlib.redirect_stdout(io.StringIO()), \
             contextlib.redirect_stderr(warning):
            self.assertEqual(cli.main(self.base + ['add-node', '--host', 'node3', '--port', '5434']), 0)
        self.assertIn('非投票副本追平、联合配置和最终配置', warning.getvalue())
        self.assertIn('遗留的 peers 顺序追加路径在执行修改前会被拒绝', warning.getvalue())
        self.assertIn('shardpg.add_node', fake.run.call_args.args[2])
        self.assertNotIn('first_shard_coordinator=off', fake.run.call_args.args[2])

    def test_add_rejects_legacy_transaction_option(self):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as raised:
                cli.main(self.base + ['add-node', '--host', 'node3', '--port', '5434', '--bootstrap-legacy'])
        self.assertEqual(raised.exception.code, 2)


if __name__ == '__main__':
    unittest.main()
