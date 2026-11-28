import copy
import contextlib
from argparse import Namespace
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
        'protocol_timeouts': {'pg_raft.election_timeout_ms': 1500, 'pg_raft.heartbeat_ms': 400,
                              'shardpg.prepare_timeout_ms': 30000, 'shardpg.coordinate_timeout_ms': 180000},
        'max_wal_mb': 1024, 'prepared': 200, 'workers': 64, 'raft_apply_workers': 1, 'raft_election_workers': 1, 'tso_configured': True,
        'max_groups': 192, 'group_rows': 1, 'native_pending': 0, 'vacu_pending': 0, 'coordinator_pending': 0,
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


def control_fixture(count=2, leader=1, quorum=True):
    seeds = '1@node1:5432,2@node2:5433'
    nodes = {i: node(i, seeds) for i in range(1, count+1)}
    for n in nodes.values(): n['node_identity']['state'] = 'active'
    state = dict(group_id=0, cluster_uuid=nodes[1]['cluster_uuid'], generation=1,
                 config_index=40, config_term=4, phase='stable', committed_voters=list(nodes),
                 committed_new_voters=[], effective_old_voters=list(nodes), effective_new_voters=[],
                 learners=[], effective_learners=[])
    identities = [dict(n['node_identity'], hostname=f'node{i}', port=5431+i) for i,n in nodes.items()]
    identities = [{k:v for k,v in n.items() if k != 'genesis'} for n in identities]
    statuses = {i: dict(state, local_node=i, local_voter=True, current_term=4,
                        role='leader' if i==leader else 'follower') for i in nodes}
    def respond(host, port, query):
        i = int(host[4:])
        if query == cli.CONTROL_IDENTITIES_PROBE: return dict(membership=state, identities=identities, retired_ids=[])
        if query == cli.CONTROL_MEMBERSHIP_PROBE: return statuses[i]
        if query == cli.BASE_PROBE: return nodes[i]
        if query == cli.HOOK_PROBE: return {'ready': True}
        if query == cli.NODE_IDENTITY_PROBE: return nodes[i]['node_identity']
        if query == cli.SERVICE_PROBE: return service_info(i)
        if query == cli.NODE_RUNTIME_PROBE.format(service='partdist.pg_raft_service_connectivity()'):
            return dict(ready=True, node_identity=nodes[i]['node_identity'], service_connectivity=service_info(i))
        if query == cli.QUORUM_PROBE: return dict(leader=i==leader, quorum=quorum, membership=statuses[i])
        if query == cli.ADD_ADDRESS_INVENTORY_PROBE:
            return {'identities': [dict(identity, last_index=40, last_term=4, ledger_commit_index=40)
                                   for identity in identities],
                    'projection': [{'node_id': identity['node_id'], 'hostname': identity['hostname'],
                                    'port': identity['port'], 'status': 'active'} for identity in identities]}
        if query == cli.ADD_BINARY_PROTOCOL_PROBE:
            return copy.deepcopy(cli.ADD_BINARY_PROTOCOL_REQUIRED)
        raise AssertionError(query)
    return Mock(json=Mock(side_effect=respond)), state, identities, nodes, statuses


def sql_contract():
    acl = [{'grantor': 'postgres', 'grantee': 'postgres', 'privilege': 'EXECUTE', 'grantable': False}]
    entry = {'definition_sha256': 'a' * 64, 'owner': 'postgres', 'acl': acl,
             'security_definer': False, 'volatility': 'v', 'parallel': 'u', 'configuration': None}
    return {'manifest_version': cli.ADD_SQL_CONTRACT_VERSION,
            'functions': {signature: copy.deepcopy(entry) for signature in cli.ADD_SQL_CONTRACT}}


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

    def test_apply_worker_capacity_and_live_process(self):
        for workers, running in ((2, 1), (64, 0), (64, 2), (64, None)):
            with self.subTest(workers=workers, running=running):
                info = dict(self.target, workers=workers, raft_apply_workers=running)
                with self.assertRaises(cli.ScaleError):
                    cli.basic_check(info, '目标节点')
        for workers, elections in ((3, 1), (64, 0), (64, 2)):
            with self.assertRaises(cli.ScaleError):
                cli.basic_check(dict(self.target, workers=workers, raft_election_workers=elections), '目标节点')
        cli.basic_check(dict(self.target, workers=64, raft_apply_workers=1), '目标节点')

    def test_add_sql_contract_checks_actual_members_and_target(self):
        db, _, _, _, _ = control_fixture()
        original = db.json.side_effect
        observed = []
        def response(host, port, query):
            if query == cli.ADD_SQL_CONTRACT_PROBE:
                observed.append((host, port))
                return sql_contract()
            return original(host, port, query)
        db.json.side_effect = response
        cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False,
                           verify_add_sql=True)
        self.assertEqual(observed, [('node1', 5432), ('node2', 5433), ('node3', 5434)])

    def test_add_sql_contract_allows_verified_nonvoting_coordinator(self):
        nodes = [{'id': 1, 'host': 'node1', 'port': 5432},
                 {'id': 2, 'host': 'node2', 'port': 5433},
                 {'id': 4, 'host': 'node4', 'port': 5435}]
        db = Mock(json=Mock(side_effect=lambda _h, _p, q:
            copy.deepcopy(cli.ADD_BINARY_PROTOCOL_REQUIRED) if q == cli.ADD_BINARY_PROTOCOL_PROBE else sql_contract()))
        cli._check_add_sql_contract(db, self.coord, nodes, {2: {}, 4: {}}, 'node3', 5434)
        self.assertEqual([call.args[:2] for call in db.json.call_args_list if call.args[2] == cli.ADD_SQL_CONTRACT_PROBE],
                         [('node1', 5432), ('node2', 5433), ('node4', 5435), ('node3', 5434)])

    def test_add_binary_protocol_checks_loaded_hooks_and_exact_abi(self):
        for component, field, bad in (('raft', 'follower_ingress', 0),
                                      ('partdist', 'capture_hook_installed', False),
                                      ('partdist', 'prepare_capture_version', 1),
                                      ('partdist', 'storage_try_hook_installed', False),
                                      ('partdist', 'storage_held_hook_installed', False),
                                      ('partdist', 'api_version', True),
                                      ('first_shard', 'router_hooks_ready', False),
                                      ('worker_create', 'citus_version', 0),
                                      ('worker_create', 'scram_plus_probe_present', False),
                                      ('worker_create', 'scram_plus_probe_version', 0),
                                      ('worker_create', 'provider_version', 1),
                                      ('worker_create', 'provider_callbacks_complete', False),
                                      ('worker_create', 'branch_set_verifier_present', False),
                                      ('worker_create', 'citus_task_provider_present', False),
                                      ('worker_create', 'citus_database_state_provider_present', False)):
            db, _, _, _, _ = control_fixture()
            original = db.json.side_effect
            def response(host, port, query):
                if query == cli.ADD_SQL_CONTRACT_PROBE:
                    return sql_contract()
                if query == cli.ADD_BINARY_PROTOCOL_PROBE:
                    value = copy.deepcopy(cli.ADD_BINARY_PROTOCOL_REQUIRED)
                    if host == 'node3':
                        value[component][field] = bad
                    return value
                return original(host, port, query)
            db.json.side_effect = response
            with self.subTest(field=field), self.assertRaises(cli.ScaleError) as err:
                cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False,
                                   verify_add_sql=True)
            self.assertIn('node3', str(err.exception))
            self.assertIn(field, str(err.exception))

    def test_add_binary_protocol_reports_missing_symbol(self):
        db = Mock(json=Mock(side_effect=cli.ScaleError('undefined symbol: protocol')))
        with self.assertRaisesRegex(cli.ScaleError, '目标.*无法读取加载中扩展的复制协议.*shared_preload'):
            cli._add_binary_protocol(db, 'node3', 5434, '目标节点')

    def test_control_admission_reports_unready_data_without_granting_capabilities(self):
        report = copy.deepcopy(cli.ADD_BINARY_PROTOCOL_REQUIRED)
        report['first_shard']['router_hooks_ready'] = False
        for key, value in report['worker_create'].items():
            report['worker_create'][key] = False if type(value) is bool else 0
        db = Mock(json=Mock(return_value=copy.deepcopy(report)))
        observed = cli._add_binary_protocol(db, 'node3', 5434, '目标节点',
                                            require_business_ready=False)
        self.assertEqual(observed, report)
        self.assertFalse(observed['first_shard']['router_hooks_ready'])
        with self.assertRaises(cli.ScaleError):
            cli._add_binary_protocol(db, 'node3', 5434, '目标节点')

    def test_control_admission_still_rejects_unknown_or_malformed_data_abi(self):
        for component, field, value in [('first_shard', 'router_hooks_ready', 0),
                                         ('worker_create', 'provider_version', 1),
                                         ('worker_create', 'provider_version', 3),
                                         ('worker_create', 'scram_plus_probe_present', None),
                                         ('raft', 'follower_ingress', 0)]:
            report = copy.deepcopy(cli.ADD_BINARY_PROTOCOL_REQUIRED)
            report[component][field] = value
            db = Mock(json=Mock(return_value=report))
            with self.subTest(component=component, field=field, value=value), self.assertRaises(cli.ScaleError):
                cli._add_binary_protocol(db, 'node3', 5434, '目标节点', require_business_ready=False)

    def test_add_sql_contract_full_preflight_with_nonvoting_coordinator(self):
        db, state, identities, _, statuses = control_fixture(leader=2)
        state['committed_voters'] = [2]
        state['effective_old_voters'] = [2]
        statuses[2]['committed_voters'] = [2]
        statuses[2]['effective_old_voters'] = [2]
        identities[:] = [identity for identity in identities if identity['node_id'] == 2]
        original = db.json.side_effect
        observed = []
        def response(host, port, query):
            if query == cli.ADD_SQL_CONTRACT_PROBE:
                observed.append((host, port))
                return sql_contract()
            return original(host, port, query)
        db.json.side_effect = response
        cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False,
                           verify_add_sql=True)
        self.assertEqual(observed, [('node1', 5432), ('node2', 5433), ('node3', 5434)])

    def test_add_sql_contract_detects_proven_mismatches_on_voter_and_target(self):
        signatures = ('partdist.prepared_branch_decision(oid,bigint,bigint)',
                      'partdist.drop_local_replicas(integer,bigint[],text[])')
        for host, signature in zip(('node2', 'node3'), signatures):
            db, _, _, _, _ = control_fixture()
            original = db.json.side_effect
            def response(address, port, query):
                if query == cli.ADD_SQL_CONTRACT_PROBE:
                    data = sql_contract()
                    if address == host:
                        data['functions'][signature]['definition_sha256'] = 'b' * 64
                    return data
                return original(address, port, query)
            db.json.side_effect = response
            with self.subTest(host=host, signature=signature), \
                 self.assertRaises(cli.ScaleError) as error:
                cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False,
                                   verify_add_sql=True)
            self.assertIn(host, str(error.exception))
            self.assertIn(signature, str(error.exception))
            self.assertIn('definition_sha256', str(error.exception))

    def test_add_sql_contract_rejects_missing_or_changed_safety_attributes(self):
        signature = 'partdist.dtx_coordinate(bigint)'
        cases = ((None, '缺少必要 SQL 函数'),
                 ({'owner': 'another'}, 'owner'),
                 ({'security_definer': True}, 'security_definer'),
                 ({'configuration': ['search_path=public']}, 'configuration'),
                 ({'acl': [{'grantor': 'postgres', 'grantee': 'PUBLIC',
                            'privilege': 'EXECUTE', 'grantable': False}]}, 'acl'))
        for change, hint in cases:
            db, _, _, _, _ = control_fixture()
            original = db.json.side_effect
            def response(host, port, query):
                if query == cli.ADD_SQL_CONTRACT_PROBE:
                    data = sql_contract()
                    if host == 'node3':
                        if change is None:
                            data['functions'][signature] = None
                        else:
                            data['functions'][signature].update(change)
                    return data
                return original(host, port, query)
            db.json.side_effect = response
            with self.subTest(change=change), self.assertRaises(cli.ScaleError) as error:
                cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False,
                                   verify_add_sql=True)
            self.assertIn(signature, str(error.exception))
            self.assertIn(hint, str(error.exception))

    def test_add_sql_contract_rejects_malformed_response_and_prepare_omits_it(self):
        for malformed in ({}, {'manifest_version': 2, 'functions': {}},
                          {'manifest_version': True, 'functions': {}},
                          {'manifest_version': 1, 'functions': {'unrelated()': None}}):
            with self.subTest(value=malformed), self.assertRaisesRegex(cli.ScaleError, '清单版本或签名无效'):
                cli._add_sql_contract(Mock(json=Mock(return_value=malformed)), 'node3', 5434, '目标节点')
        db, _, _, _, _ = control_fixture()
        cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False, allow_resume=False)
        self.assertFalse(any(call.args[2] == cli.ADD_SQL_CONTRACT_PROBE for call in db.json.call_args_list))
        self.assertFalse(any(call.args[2] == cli.ADD_ADDRESS_INVENTORY_PROBE for call in db.json.call_args_list))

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

    def test_high_node_id_is_rejected_before_join(self):
        cli.require_supported_vacu_node(32767, '目标')
        self.target['node_id'] = '32768'
        with self.assertRaisesRegex(cli.ScaleError, '32768.*VACU.*GXID'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)

    def test_move_cli_parses_exact_host_port_endpoints_including_reused_port(self):
        info = node(1, self.old)
        info['move_endpoint_check_fn'] = True
        names = ['workers', 'target_citus', 'operation_journal',
                 'target_other_shards', 'target_group_capacity',
                 'node_1_transactions', 'node_2_transactions']
        names += [f'shard_10_{suffix}' for suffix in
                  ('route', 'raft', 'activation_compat', 'baseline_lock_budget', 'target_identity',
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
        missing = [row for row in complete if row['check_name'] != 'shard_10_activation_compat']
        with patch.object(cli, 'coordinator', return_value=(info, self.members)), \
             patch.object(cli.Psql, 'json', return_value=missing), \
             patch.object(cli.Psql, 'run', side_effect=AssertionError('must not migrate')), \
             contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()) as errors:
            self.assertEqual(cli.main(args), 1)
        self.assertIn('迁移预检缺少', errors.getvalue())
        incompatible = [dict(row, ok=False, detail='legacy activation authorization missing')
                        if row['check_name'] == 'shard_10_activation_compat' else row for row in complete]
        with patch.object(cli, 'coordinator', return_value=(info, self.members)), \
             patch.object(cli.Psql, 'json', return_value=incompatible), \
             patch.object(cli.Psql, 'run', side_effect=AssertionError('must not migrate')), \
             contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(cli.main(args), 1)
        self.assertIn('legacy activation authorization missing', output.getvalue())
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
        self.assertEqual(cli.check_add(self.coord, self.target, self.members, 'node3', 5434),(3,True))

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

    def test_coordinator_registration_blocks_add_even_without_prepared_or_pending(self):
        self.target['coordinator_pending'] = 1
        with self.assertRaisesRegex(cli.ScaleError, '目标节点 存在 1 个 VACU 协调登记 未决事务'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)
        self.target['coordinator_pending'] = 0
        self.coord['coordinator_pending'] = 1
        with self.assertRaisesRegex(cli.ScaleError, '协调者 存在 1 个 VACU 协调登记 未决事务'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)

    def test_target_requires_spare_raft_group_slot(self):
        self.target['group_rows'] = self.target['max_groups']
        with self.assertRaisesRegex(cli.ScaleError, 'Raft 组槽位已满'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)

    def test_completed_add_retry_does_not_reserve_another_slot(self):
        self.target['group_rows'] = self.target['max_groups']
        self.members['nodes'].append(dict(id=3,host='node3',port=5434,status='active'))
        self.members['citus'].append(dict(host='node3',port=5434,active=True,role='primary'))
        self.assertEqual(cli.check_add(self.coord,self.target,self.members,'node3',5434),(3,True))
        # Actual over-capacity or an unrelated unsafe condition still fails.
        self.target['group_rows'] += 1
        with self.assertRaisesRegex(cli.ScaleError, '实际占用及预留组数'):
            cli.check_add(self.coord,self.target,self.members,'node3',5434)
        self.target['group_rows'] = self.target['max_groups']
        self.target['native_pending'] = 1
        with self.assertRaisesRegex(cli.ScaleError, '未决事务'):
            cli.check_add(self.coord,self.target,self.members,'node3',5434)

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
        self.assertEqual(db.json.call_count, 2)
        self.assertIn('CASE WHEN ready THEN partdist.pg_raft_node_identity_status()', db.json.call_args.args[2])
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

    def test_registered_node_still_requires_safe_protocol(self):
        db = Mock(json=Mock(side_effect=[{'present': True}, {'supported': False}]))
        with self.assertRaisesRegex(cli.ScaleError, '不支持安全'):
            cli.check_group0_change_supported(db, 'node1', 5432, already=True)
        self.assertEqual(db.json.call_count, 2)

    def test_cross_host_port_reuse_and_endpoint_collision(self):
        self.members['nodes'].append({'id': 4, 'host': 'elsewhere', 'port': 5434, 'status': 'active'})
        self.assertEqual(cli.check_add(self.coord, self.target, self.members, 'node3', 5434), (3, False))
        self.members['nodes'].pop()
        self.members['nodes'].append({'id': 4, 'host': 'node3', 'port': 5434, 'status': 'active'})
        with self.assertRaisesRegex(cli.ScaleError, 'node3:5434 已被节点号 4'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)
        self.members['nodes'].pop()
        self.target['peers'] = self.old
        self.assertEqual(cli.check_add(self.coord,self.target,self.members,'node3',5434),(3,False))
        self.target['peers']='1@imposter:5432'
        with self.assertRaisesRegex(cli.ScaleError,'发现地址.*同号地址冲突'):
            cli.check_add(self.coord,self.target,self.members,'node3',5434)

    def test_all_existing_nodes_must_be_healthy_and_agree(self):
        db, state, identities, nodes, statuses = control_fixture()
        cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False)
        nodes[2]['peers'] = '1@node1:5432,2@imposter:5433'
        with self.assertRaisesRegex(cli.ScaleError, '发现地址.*持久地址登记冲突'):
            cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False)
        nodes[2]['peers'] = self.old
        nodes[2]['node_identity']['incarnation'] = '00000000-0000-4000-8000-000000000099'
        with self.assertRaisesRegex(cli.ScaleError, '持久身份与控制组登记不同'):
            cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False)

    def test_retired_id_rejected_even_after_removal_from_voters(self):
        db, state, identities, _, _ = control_fixture()
        db.json.side_effect = None
        db.json.return_value = dict(membership=state, identities=identities, retired_ids=[81])
        with self.assertRaisesRegex(cli.ScaleError, '81.*已退役'):
            cli.check_existing(db, self.coord, self.members, 'edge81', 19481, 81, False)

    def test_group_status_recovery_notice_precedes_even_a_failed_probe(self):
        notice = io.StringIO()
        def response(host, port, query):
            self.assertEqual(query, cli.CONTROL_IDENTITIES_PROBE)
            self.assertIn('恢复或隔离损坏组', notice.getvalue())
            raise cli.ScaleError('fixture group probe error')
        with contextlib.redirect_stderr(notice), self.assertRaisesRegex(cli.ScaleError, 'fixture group probe error'):
            cli.check_existing(Mock(json=Mock(side_effect=response)), self.coord, self.members, 'node3', 5434, 3, False)
        self.assertIn('不会主动修改 pg_raft.peers', notice.getvalue())

    def test_discovery_order_and_subset_do_not_define_voters(self):
        db, state, identities, nodes, statuses = control_fixture()
        nodes[2]['peers'] = '2@node2:5433,1@node1:5432,9@discovery:5999'
        cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False)
        self.assertEqual(self.members['control_membership']['committed_voters'], [1,2])

    def test_new_data_directory_waits_for_joint_transition(self):
        db, state, identities, nodes, statuses = control_fixture()
        state.update(phase='joint', effective_new_voters=[2])
        with self.assertRaisesRegex(cli.ScaleError, '初始化新数据目录前须先处理未完成的成员变更'):
            cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False, allow_resume=False)

    def test_preflight_rejects_missing_leader_or_quorum(self):
        for leader,quorum,why in [(0,True,'检测到 0 个 Leader'),(1,False,'没有观察到多数派')]:
            db,*_ = control_fixture(leader=leader,quorum=quorum)
            with self.assertRaisesRegex(cli.ScaleError, why):
                cli.check_existing(db,self.coord,self.members,'node3',5434,3,False)

    def test_quorum_failure_identifies_phase_and_target_without_mutation(self):
        db,*_ = control_fixture(leader=1,quorum=False)
        with self.assertRaises(cli.ScaleError) as error:
            cli.check_existing(db,self.coord,self.members,'node3',5434,3,False)
        text=str(error.exception)
        self.assertIn('control_quorum',text)
        self.assertIn('node1:5432',text)
        self.assertIn('quorum=False',text)
        self.assertIn('未发起新的成员变更',text)
        self.assertIn('持久应答恢复后按原参数重试',text)

    def test_only_well_formed_leader_true_quorum_false_is_retryable(self):
        for observation, retryable in (({'leader': True, 'quorum': False}, True),
                                       ({'leader': False, 'quorum': False}, False),
                                       ({'leader': False, 'quorum': True}, False),
                                       ({'leader': True, 'quorum': None}, False)):
            db, *_ = control_fixture()
            real_response = db.json.side_effect
            db.json.side_effect = lambda h, p, q: observation if q == cli.QUORUM_PROBE else real_response(h, p, q)
            with self.subTest(observation=observation):
                with self.assertRaises(cli.ScaleError) as raised:
                    cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False)
                self.assertEqual(isinstance(raised.exception, cli._QuorumNotObserved), retryable)
    def test_malformed_quorum_reply_is_rejected_as_protocol_error(self):
        db,*_ = control_fixture(leader=1)
        original=db.json.side_effect
        for invalid in ([],None,{'leader':True,'quorum':'true'},{'quorum':True}):
            def reply(host,port,query):
                return invalid if query==cli.QUORUM_PROBE else original(host,port,query)
            db.json.side_effect=reply
            with self.subTest(invalid=invalid),self.assertRaisesRegex(cli.ScaleError,'control_quorum.*无效'):
                cli.check_existing(db,self.coord,self.members,'node3',5434,3,False)

    def test_registered_target_can_be_control_group_leader(self):
        self.members['nodes'].append(dict(id=3,host='node3',port=5434,status='active'))
        self.members['citus'].append(dict(host='node3',port=5434,active=True,role='primary'))
        nid, already = cli.check_add(self.coord,self.target,self.members,'node3',5434)
        self.assertTrue(already)
        db,*_ = control_fixture(count=3,leader=3)
        cli.check_existing(db,self.coord,self.members,'node3',5434,nid,already)
        self.assertEqual(db.json.call_args.args[:2],('node3',5434))

    def test_committed_join_missing_from_node_map_is_still_checked(self):
        db,*_ = control_fixture(count=3,leader=3)
        cli.check_existing(db,self.coord,self.members,'node3',5434,3,False)
        self.assertEqual(db.json.call_args.args[:2],('node3',5434))
        self.assertEqual([x['id'] for x in self.members['control_nodes']],[1,2,3])
        self.assertEqual([x['id'] for x in self.members['nodes']],[1,2])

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

    def test_promotion_wal_capacity_error_reports_target_and_retry(self):
        for raw in ('promotion WAL capacity: needs 10 segments of 16777216 bytes',
                    'insufficient free space on target PG WAL volume'):
            message = cli.explain_failure(raw)
            self.assertIn('目标 pg_wal 所在卷', message)
            self.assertIn('原操作键', message)
            self.assertIn(raw, message)

    def test_original_replica_recovery_hint_preserves_the_actual_stage(self):
        detail = ('voting replica 80 is not physically ready: original replica requires '
                  'a verified replay baseline after demotion. Recovery: preserve RLI, hardstate and all logs.')
        message = cli.explain_failure(detail)
        self.assertIn('同一恢复 UUID', message)
        self.assertIn('pg_raft_group_prepare_original_baseline', message)
        self.assertNotIn('节点或组身份历史不完整', message)
        self.assertIn(detail, message)

    def test_cleanup_apply_lag_keeps_the_original_phase_and_progress(self):
        detail = ('replica cleanup stopped at source_retirement_verification: '
                  'replica has not applied the exact leader term/configuration/prefix. '
                  'expected_commit=803 local_commit=803 local_applied=802 learner=false')
        msg = cli.explain_failure(detail)
        self.assertIn('核验保留副本', msg)
        self.assertIn('cleanup-replica', msg)
        self.assertNotIn('成员切换未确认', msg)
        self.assertIn(detail, msg)

    def test_storage_publication_keeps_the_original_learner_invitation(self):
        detail = ('ERROR: replica preparation storage is pending or its outcome is unknown\n'
                  'DETAIL: {"node":105,"group_id":102010,"invitation":"0ce61d4c-b788-4d42-8c53-d692c608032b",'
                  '"message":"learner intent persistence outcome is uncertain: Resource temporarily unavailable"}')
        msg = cli.explain_failure(detail)
        self.assertIn('准备目标存储', msg)
        self.assertIn('prepare-replica', msg)
        self.assertNotIn('成员切换未确认', msg)
        self.assertIn(detail, msg)

    def test_admission_reply_loss_is_reported_before_voter_promotion(self):
        detail = ('ERROR: replica preparation admit is pending or its outcome is unknown\n'
                  'DETAIL: {"node":105,"group_id":102010,'
                  '"message":"learner activation outcome is unknown: Resource temporarily unavailable"}')
        msg = cli.explain_failure(detail)
        self.assertIn('接纳目标非投票副本', msg)
        self.assertIn('prepare-replica', msg)
        self.assertNotIn('成员切换未确认', msg)
        self.assertIn(detail, msg)

    def test_node_admission_wait_errors_identify_the_actual_stage(self):
        cases = (
            ('node admission paused at passive control-prefix catch-up', '尚未获得投票权'),
            ('node admission paused at stable membership catch-up', '本次调用尚未开始 Citus'),
            ('node admission target identity changed during stable membership catch-up', '目标身份发生变化'),
        )
        for message, expected in cases:
            with self.subTest(message=message):
                detail = 'ERROR: ' + message + '\nDETAIL: operation=add:original'
                result = cli.explain_failure(detail)
                self.assertIn(expected, result)
                self.assertIn(detail, result)
                self.assertIn('原', result)

    def test_activation_prefix_error_reports_current_term_ack_without_guessing_cause(self):
        detail = ('ERROR: 55000: node admission phase activate is pending or its outcome is unknown\n'
                  'DETAIL: operation=add:original reason=target has not durably acknowledged '
                  'the fixed control prefix in the current leader term\n'
                  'HINT: check learner progress')
        result = cli.explain_failure(detail)
        self.assertIn('当前任期固定控制日志前缀的持久确认', result)
        self.assertIn('目标提交和应用位置追平本身不足以证明', result)
        self.assertIn('不能单独判定磁盘故障或节点离线', result)
        self.assertIn('原节点、操作键和请求 UUID', result)
        self.assertIn(detail, result)

    def test_partial_registration_reports_voting_role_separately(self):
        self.members['control_membership'] = dict(committed_voters=[1,2,3],learners=[],phase='stable')
        text=cli.join_state(self.coord,self.members,'node3',5434,3,False)
        self.assertIn('尚未完成 Citus 登记',text)
        self.assertIn('投票成员',text)
        self.assertIn('登记状态不等于扩容完成',text)

    def test_missing_or_conflicting_authoritative_identity_is_rejected(self):
        db,state,identities,*_ = control_fixture()
        identities.pop()
        with self.assertRaisesRegex(cli.ScaleError,'成员与持久身份清单不对应'):
            cli.check_existing(db,self.coord,self.members,'node3',5434,3,False)
        db,*_ = control_fixture()
        self.members['nodes'][1]['host']='imposter'
        with self.assertRaisesRegex(cli.ScaleError,'node_map.*地址与持久成员身份冲突'):
            cli.check_existing(db,self.coord,self.members,'node3',5434,3,False)

    def test_duplicate_discovery_and_missing_authority_fail_closed(self):
        self.assertEqual(cli.peer_entries('1@node1:5432,9@other:5432'),['1@node1:5432','9@other:5432'])
        with self.assertRaisesRegex(cli.ScaleError,'节点号或主机端口组合重复'):
            cli.peer_entries('1@node1:5432,9@node1:5432')
        with self.assertRaisesRegex(cli.ScaleError,'配置或身份清单缺失'):
            cli.check_existing(Mock(json=Mock(return_value={})),self.coord,self.members,'node3',5434,3,False)

    def test_inactive_citus_target_is_not_reported_as_joined(self):
        self.coord['peers'] = self.new
        self.members['nodes'].append({'id': 3, 'host': 'node3', 'port': 5434, 'status': 'active'})
        self.members['citus'].append({'host': 'node3', 'port': 5434, 'active': False, 'role': 'primary'})
        with self.assertRaisesRegex(cli.ScaleError, '不是活跃 primary'):
            cli.check_add(self.coord, self.target, self.members, 'node3', 5434)

    def test_citus_links_check_both_directions_and_explain_ssl_without_credentials(self):
        self.members['control_nodes'] = self.members['nodes'][:1]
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
        self.members['control_nodes'] = self.members['nodes'][:1]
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
        self.members['control_nodes'] = self.members['nodes'][:1]
        db = Mock()
        db.json.side_effect = [{'ok': False, 'kind': 'unknown'},
                               {'ssl_required': False}, {'server_ssl': False}]
        with self.assertRaisesRegex(cli.ScaleError, '未提供具体原因.*日志中的认证、SSL 与网络详情'):
            cli.check_citus_links(db, self.members, 'node3', 5434)

    def test_barrier_and_final_link_checks_require_the_original_control_epoch(self):
        for field, value in [('current_term', 5), ('generation', 2), ('config_index', 41),
                             ('committed_voters', [1, 2, 3]), ('local_node', 2), ('local_voter', False)]:
            db, _, _, _, states = control_fixture()
            respond = db.json.side_effect
            changed = dict(states[1], **{field: value})
            with self.subTest(field=field):
                db.json.side_effect = lambda h, p, q: (
                    dict(leader=True, quorum=True, membership=changed) if q == cli.QUORUM_PROBE
                    else respond(h, p, q))
                with self.assertRaisesRegex(cli.ScaleError, '控制组任期、身份或配置'):
                    cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False)
                db.json.side_effect = respond
                cli.check_existing(db, self.coord, self.members, 'node3', 5434, 3, False)
                db.json.side_effect = lambda h, p, q: changed if q == cli.CONTROL_MEMBERSHIP_PROBE else {'ok': True}
                with self.assertRaisesRegex(cli.ScaleError, '控制组任期、身份或配置'):
                    cli.check_citus_links(db, self.members, 'node3', 5434)

    def test_prepared_service_checks_its_endpoint_and_server_credentials(self):
        args = Namespace(node_id=3, port=5434, timeout=5)
        failures = (dict(port=5433), dict(node_id=7), dict(uses_server_credentials=False),
                    dict(ok=False, reason='password_missing'))
        for fields in failures:
            reply = {**service_info(3), 'port': 5434, **fields}
            with self.subTest(fields=fields), patch.object(cli, 'run_local', return_value=json.dumps(reply)), \
                 self.assertRaisesRegex(cli.ScaleError, '保留现有 PGDATA 和准备标记'):
                cli.verify_prepared_service(args, Path('/pg/bin'), {})


class AddressInventoryTests(unittest.TestCase):
    def setUp(self):
        self.captured = json.loads((Path(__file__).parent / 'fixtures' / 'address_inventory_r528.json').read_text())['nodes']
        self.cluster = self.captured['1']['identities'][0]['cluster_uuid']

    def inspect(self, sample):
        def respond(_host, _port, query):
            if query == cli.ADD_ADDRESS_INVENTORY_PROBE:
                return copy.deepcopy(sample)
            raise AssertionError(query)
        db = Mock(json=Mock(side_effect=respond))
        return cli._local_address_inventory(db, 'node.example', 5432, '目标节点', self.cluster), db

    def test_actual_r528_retired_conflict_and_staging_projection(self):
        self.assertEqual(self.inspect(self.captured['1'])[0], [])
        for node in ('64', '65'):
            with self.subTest(node=node):
                issues, _ = self.inspect(self.captured[node])
                self.assertEqual(len(issues), 1)
                self.assertIn('节点 51', issues[0])
                self.assertIn("node_map='node51':5432 status=active", issues[0])
                self.assertIn("已提交身份='127.0.0.1':18751 state=retired", issues[0])
                self.assertIn('地址不一致', issues[0])
                self.assertIn('退休状态投影尚未收敛（当前 active，地址不一致会阻止后台自动标记为 down）', issues[0])
                self.assertNotIn('节点 65', issues[0])

    def test_staging_can_have_no_address_or_old_same_id_projection(self):
        for hostname, port in (('', 0), ('new.example', 9999)):
            sample = copy.deepcopy(self.captured['1'])
            stage = next(i for i in sample['identities'] if i['node_id'] == 65)
            stage.update(hostname=hostname, port=port)
            sample['projection'].append({'node_id': 65, 'hostname': 'old.example',
                                         'port': 8888, 'status': 'down'})
            with self.subTest(hostname=hostname, port=port):
                self.assertEqual(self.inspect(sample)[0], [])

    def test_initial_active_without_address_and_retired_down_are_accepted(self):
        sample = copy.deepcopy(self.captured['64'])
        genesis = next(i for i in sample['identities'] if i['node_id'] == 1)
        genesis.update(hostname='', port=0, last_index=0, last_term=0)
        retired = next(row for row in sample['projection'] if row['node_id'] == 51)
        retired.update(hostname='127.0.0.1', port=18751, status='down')
        self.assertEqual(self.inspect(sample)[0], [])
        sample['projection'].remove(retired)
        self.assertEqual(self.inspect(sample)[0], [])

    def test_active_endpoint_mismatch_and_retired_syncing_are_reported(self):
        sample = copy.deepcopy(self.captured['1'])
        sample['projection'][0]['port'] = 12345
        issues, _ = self.inspect(sample)
        self.assertEqual(len(issues), 1)
        self.assertIn('节点 1', issues[0]); self.assertIn('地址不一致', issues[0])
        sample = copy.deepcopy(self.captured['64'])
        next(row for row in sample['projection'] if row['node_id'] == 51).update(
            hostname='127.0.0.1', port=18751, status='syncing')
        issues, _ = self.inspect(sample)
        self.assertEqual(len(issues), 1)
        self.assertIn('退休状态投影尚未收敛（当前 syncing，后台可能自动标记为 down）', issues[0])
        self.assertNotIn('地址不一致', issues[0])
        sample = copy.deepcopy(self.captured['64'])
        next(i for i in sample['identities'] if i['node_id'] == 51).update(hostname='', port=0)
        issues, _ = self.inspect(sample)
        self.assertEqual(len(issues), 1)
        self.assertIn('身份尚无已提交地址，当前后台恢复会跳过该身份', issues[0])
        self.assertNotIn('后台可能自动标记为 down', issues[0])

    def test_retired_unaddressed_down_row_cannot_share_active_endpoint(self):
        # Reachable ledger: 51 was staged and retired before its address was
        # bound. Its old down projection may still occupy node 1's endpoint;
        # the server reconciler will reject that cross-ID projection.
        sample = copy.deepcopy(self.captured['64'])
        old = next(i for i in sample['identities'] if i['node_id'] == 51)
        row = next(row for row in sample['projection'] if row['node_id'] == 51)
        old.update(hostname='', port=0)
        row.update(hostname='127.0.0.1', port=18732, status='down')
        issues, db = self.inspect(sample)
        self.assertEqual(len(issues), 1)
        self.assertIn('节点 1', issues[0]); self.assertIn('节点 51', issues[0])
        self.assertIn('后台地址投影恢复会拒绝', issues[0])
        self.assertEqual(len(db.json.call_args_list), 1)

    def test_staging_address_alias_is_a_potential_post_activation_obstruction(self):
        sample = copy.deepcopy(self.captured['64'])
        next(i for i in sample['identities'] if i['node_id'] == 51).update(hostname='', port=0)
        next(row for row in sample['projection'] if row['node_id'] == 51).update(
            hostname='127.0.0.1', port=18765, status='down')
        issues, db = self.inspect(sample)
        self.assertEqual(len(issues), 1)
        self.assertIn('节点 65', issues[0]); self.assertIn('节点 51', issues[0])
        self.assertIn('该身份仍为 staging', issues[0])
        self.assertIn('激活后的后台地址投影恢复可能拒绝', issues[0])
        self.assertEqual(len(db.json.call_args_list), 1)

    def test_malformed_projected_hostname_does_not_leak_sensitive_input(self):
        for hostname in ('postgresql://user:NEVER_REVEAL@db', 'host=db password=NEVER_REVEAL',
                         'bad\nNEVER_REVEAL', 'a' * 128):
            sample = copy.deepcopy(self.captured['1'])
            sample['projection'][0]['hostname'] = hostname
            with self.subTest(kind=hostname[:4]), self.assertRaises(cli.ScaleError) as error:
                self.inspect(sample)
            self.assertIn('节点号 1', str(error.exception))
            self.assertNotIn('NEVER_REVEAL', str(error.exception))
            self.assertNotIn(hostname, str(error.exception))

    def test_active_endpoint_occupied_by_other_live_node_is_reported(self):
        sample = copy.deepcopy(self.captured['1'])
        sample['projection'].append({'node_id': 77, 'hostname': '127.0.0.1',
                                     'port': 18732, 'status': 'active'})
        issues, _ = self.inspect(sample)
        self.assertEqual(len(issues), 1)
        self.assertIn('节点 1', issues[0]); self.assertIn('节点 77', issues[0])

    def test_invalid_inventories_fail_closed_and_preserve_database_error(self):
        for sample in (None, {}, {'identities': [], 'projection': []},
                       {'identities': [None], 'projection': []}):
            with self.subTest(sample=sample), self.assertRaises(cli.ScaleError):
                self.inspect(sample)
        sample = copy.deepcopy(self.captured['1'])
        sample['identities'][0]['port'] = 0
        with self.assertRaisesRegex(cli.ScaleError, '地址信息不完整'):
            self.inspect(sample)
        sample = copy.deepcopy(self.captured['1'])
        sample['identities'].append(copy.deepcopy(sample['identities'][0]))
        with self.assertRaisesRegex(cli.ScaleError, '无效、重复或不属于当前集群'):
            self.inspect(sample)
        sample = copy.deepcopy(self.captured['1'])
        next(i for i in sample['identities'] if i['node_id'] == 65).update(hostname='127.0.0.1', port=18732)
        with self.assertRaisesRegex(cli.ScaleError, '已提交身份账本包含重复端点'):
            self.inspect(sample)
        db = Mock(json=Mock(side_effect=cli.ScaleError('ERROR: 58030: durable identity I/O failed')))
        with self.assertRaisesRegex(cli.ScaleError, '58030.*durable identity I/O failed'):
            cli._local_address_inventory(db, 'node.example', 5432, '目标节点', self.cluster)

    def test_all_actual_voters_and_target_conflicts_are_aggregated(self):
        nodes = [{'id': nid, 'host': '127.0.0.1', 'port': port} for nid, port in
                 ((1,18732), (2,18733), (3,18734), (47,18747), (64,18764))]
        identities = {n['id']: {} for n in nodes}
        def respond(_host, port, query):
            self.assertEqual(query, cli.ADD_ADDRESS_INVENTORY_PROBE)
            return copy.deepcopy(self.captured['64' if port == 18764 else '65' if port == 18765 else '1'])
        db = Mock(json=Mock(side_effect=respond))
        with self.assertRaises(cli.ScaleError) as error:
            cli._check_add_address_inventory(db, {'node_id': '1', 'cluster_uuid': self.cluster},
                                             nodes, identities, '127.0.0.1', 18765)
        msg = str(error.exception)
        self.assertIn('控制组节点 64 (127.0.0.1:18764)', msg)
        self.assertIn('目标节点 (127.0.0.1:18765)', msg)
        self.assertEqual(msg.count('节点 51 的本地投影'), 2)
        self.assertIn('不能判断此前请求结果', msg)
        self.assertIn('身份查询可能触发恢复和文件同步', msg)
        self.assertEqual(len(db.json.call_args_list), 6)


class NoOverwriteTests(unittest.TestCase):
    def test_prepare_high_node_id_does_not_initialize(self):
        with tempfile.TemporaryDirectory() as directory:
            data = Path(directory) / 'high-node'
            args = Mock(node_id=32768, port=5467, host='high', data_dir=str(data))
            with patch.object(cli, 'run_local') as run:
                with self.assertRaisesRegex(cli.ScaleError, '32768.*VACU.*GXID'):
                    cli.prepare_local(None, args, node(1, '1@node1:5432'), {'nodes': []})
                run.assert_not_called()
            self.assertFalse(data.exists())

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

    def test_psql_preserves_diagnostics_for_safe_retry_classification(self):
        args = Mock(database='postgres', connect_timeout=3, timeout=10,
                    psql='/pg/bin/psql', user='postgres')
        psql = cli.Psql(args)
        raw = 'ERROR:  55000: node admission paused at learner catch-up\nDETAIL:  operation=add:original\n'
        process = Mock(returncode=1, stdout='', stderr=raw)
        with patch.object(cli.subprocess, 'run', return_value=process) as run:
            with self.assertRaises(cli.ScaleError) as caught:
                psql.run('node1', 5432, 'SELECT 1', timeout=4.5, verbose=True)
        self.assertEqual(caught.exception.database_error, raw)
        self.assertEqual(caught.exception.database_stdout, '')
        self.assertEqual(caught.exception.database_returncode, 1)
        self.assertIn('VERBOSITY=verbose', run.call_args.args[0])
        self.assertEqual(run.call_args.kwargs['timeout'], 4.5)

    def test_connection_timeout_is_distinct_from_nested_operation_timeout(self):
        initial = 'psql: error: connection to server at "node1", port 5432 failed: timeout expired'
        self.assertIn('本次 SQL 尚未发送', cli.explain_failure(initial))
        self.assertIn('--connect-timeout', cli.explain_failure(initial))
        nested = 'ERROR: DTX control request failed\nDETAIL: connection to server at "node1" failed: timeout expired'
        self.assertNotIn('SQL 尚未发送', cli.explain_failure(nested))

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

    def test_preparation_timeout_profile_rejects_missing_malformed_and_conflicting_values(self):
        info = node(1, '1@node1:5432')
        profile = cli.preparation_timeouts(info, 'coordinator')
        self.assertEqual(profile, info['protocol_timeouts'])
        self.assertIsNot(profile, info['protocol_timeouts'])
        for invalid in (None, {}, {**profile, 'unknown': 1},
                        {**profile, 'shardpg.prepare_timeout_ms': '2min'},
                        {**profile, 'pg_raft.heartbeat_ms': True},
                        {**profile, 'pg_raft.election_timeout_ms': 199},
                        {**profile, 'pg_raft.heartbeat_ms': 1500}):
            with self.subTest(profile=invalid), self.assertRaises(cli.ScaleError):
                cli.preparation_timeouts({'protocol_timeouts': invalid}, 'coordinator')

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
            coord['protocol_timeouts'].update({'pg_raft.election_timeout_ms': 30000,
                                               'shardpg.prepare_timeout_ms': 120000})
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
                if command[-1] == cli.SERVICE_PROBE:
                    return json.dumps(dict(service_info(args.node_id), port=args.port))
            with patch.object(cli, 'run_local', side_effect=fake_run), \
                 patch.object(cli, 'check_prepare_password'), patch.object(cli, 'check_existing'), \
                 patch.object(cli, 'check_group0_change_supported',
                              side_effect=AssertionError('prepare must not require voting membership')) as gate:
                cli.prepare_local(identity_db(coord), args, coord, members)
            gate.assert_not_called()
            config = (data / 'postgresql.conf').read_text()
            self.assertIn("max_wal_size = '1024MB'\n", config)
            self.assertIn("wal_keep_size = '1024MB'\n", config)
            for name, value in coord['protocol_timeouts'].items():
                self.assertIn(f'{name} = {value}\n', config)
            self.assertEqual(json.loads((data / cli.PREPARE_MARKER).read_text())['protocol_timeouts'],
                             coord['protocol_timeouts'])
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
                if sql == cli.SERVICE_PROBE:
                    return json.dumps(dict(service_info(args.node_id), port=args.port))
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
            self.assertEqual(run.call_count, 5)
            self.assertEqual({p.name: p.read_bytes() for p in data.iterdir()}, before)
            coord['peers'] = info['peers']
            members['nodes'].append({'id': 47, 'host': 'node47', 'port': 5467, 'status': 'active'})
            local_name[0] = 'edge47'
            with patch.object(cli, 'run_local', side_effect=fake_run), \
                 contextlib.redirect_stdout(io.StringIO()) as output:
                cli.prepare_local(identity_db(coord), args, coord, members)
            self.assertIn('already_prepared', output.getvalue())
            self.assertEqual({p.name: p.read_bytes() for p in data.iterdir()}, before)
            # New markers record the inherited numeric profile. A later
            # ALTER SYSTEM override is detected even if the hashed files
            # and node identity still match; retry never rewrites PGDATA.
            marker.write_text(json.dumps(cli.prepare_identity(args, coord['cluster_uuid'],
                coord['bootstrap_voters'], args.allow_cidr, data, coord['protocol_timeouts'])))
            profile_before = {p.name: p.read_bytes() for p in data.iterdir()}
            with patch.object(cli, 'run_local', side_effect=fake_run):
                cli.prepare_local(identity_db(coord), args, coord, members)
            info['protocol_timeouts']['shardpg.prepare_timeout_ms'] = 120000
            with patch.object(cli, 'run_local', side_effect=fake_run), \
                 self.assertRaisesRegex(cli.ScaleError, 'protocol_timeouts'):
                cli.prepare_local(identity_db(coord), args, coord, members)
            self.assertEqual({p.name: p.read_bytes() for p in data.iterdir()}, profile_before)
            info['protocol_timeouts']['shardpg.prepare_timeout_ms'] = 30000
            marker.write_bytes(before[cli.PREPARE_MARKER])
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


class AddRetryTests(unittest.TestCase):
    def setUp(self):
        self.args = Mock(coordinator_host='node1', coordinator_port=5432,
                         host='node3', port=5434, timeout=300)
        self.coord = node(1, '1@node1:5432,2@node2:5433')
        self.target = node(3, '1@node1:5432,2@node2:5433,3@node3:5434')
        identity = self.target['node_identity']
        self.key = f"add:{identity['cluster_uuid']}:3:{identity['incarnation']}"
        self.sql = "SELECT * FROM shardpg.add_node('node3',5434);"

    def error(self, phase, *, code='55000', key=None):
        key = self.key if key is None else key
        raw = f'ERROR:  {code}: {phase}\nDETAIL:  operation={key} target_commit=12\nHINT:  retry original\n'
        return cli.ScaleError('server pause', database_error=raw,
                              database_stdout='', database_returncode=1)

    def test_only_exact_top_level_pause_and_original_key_are_recognized(self):
        for phase in cli._ADD_PENDING_MESSAGES:
            with self.subTest(phase=phase):
                self.assertEqual(cli._confirmed_add_pause(self.error(phase).database_error, self.key, '', 1), phase)
        phase = 'node admission paused at passive control-prefix catch-up'
        cases = (
            self.error(phase, code='57014').database_error,
            self.error(phase, key=self.key+'x').database_error,
            f'ERROR:  55000: other error\nDETAIL:  operation={self.key}\nHINT: {phase}\n',
            f'ERROR:  55000: {phase}\nDETAIL:  missing key\n',
            self.error(phase).database_error+'psql: error: connection to server was lost\n',
            self.error(phase).database_error+'FATAL: connection lost\n',
            self.error(phase).database_error+'server closed the connection unexpectedly\n',
            self.error(phase).database_error+'    connection to server was lost\n',
            self.error(phase).database_error+'an unexpected unlabelled message\n',
            self.error(phase).database_error+'DETAIL:  another detail\n',
            self.error(phase).database_error.replace('target_commit=12', 'operation=add:other'),
            self.error(phase).database_error.replace('target_commit=12', ';operation=add:other'),
            self.error(phase).database_error.replace('target_commit=12', ',operation=add:other'),
            self.error(phase).database_error.replace('retry original', 'server closed the connection unexpectedly'),
            None,
        )
        for raw in cases:
            with self.subTest(raw=raw):
                self.assertIsNone(cli._confirmed_add_pause(raw, self.key, '', 1))
        valid = self.error(phase).database_error
        for stdout, code in (('partial result\n', 1), ('\n', 1), ('  \n', 1),
                             (None, 1), ('', 2), ('', -9), ('', None)):
            with self.subTest(stdout=stdout, code=code):
                self.assertIsNone(cli._confirmed_add_pause(valid, self.key, stdout, code))

    def test_confirmed_pause_rechecks_identity_and_reuses_exact_sql(self):
        for phase in cli._ADD_PENDING_MESSAGES:
            with self.subTest(phase=phase):
                db = Mock(); db.run.side_effect = [self.error(phase), 'complete']
                with patch.object(cli, 'coordinator', return_value=(self.coord, {'nodes': [], 'citus': []})), \
                     patch.object(cli, 'probe', return_value=self.target), \
                     patch.object(cli, 'check_add', return_value=(3, False)), \
                     patch.object(cli, 'check_existing') as existing, \
                     patch.object(cli, 'check_group0_change_supported') as capability, \
                     patch.object(cli, 'check_citus_links') as links, \
                     patch.object(cli.time, 'sleep'), contextlib.redirect_stderr(io.StringIO()):
                    self.assertEqual(cli.run_add_with_retry(db, self.args, self.sql,
                                                           self.coord, self.target, 3), 'complete')
                self.assertEqual(db.run.call_count, 2)
                self.assertTrue(all(call.args[:3] == ('node1', 5432, self.sql)
                                    for call in db.run.call_args_list))
                self.assertTrue(all(call.kwargs['verbose'] for call in db.run.call_args_list))
                existing.assert_called_once(); capability.assert_called_once(); links.assert_called_once()
                self.assertTrue(existing.call_args.kwargs['verify_add_sql'])

    def test_unknown_reply_or_changed_identity_never_reissues_add(self):
        phase = 'node admission paused at learner catch-up'
        for error in (cli.ScaleError('client timed out'), self.error(phase, key=self.key+'x')):
            with self.subTest(error=str(error)):
                db = Mock(); db.run.side_effect = error
                with contextlib.redirect_stderr(io.StringIO()) as output:
                    with self.assertRaises(cli.ScaleError):
                        cli.run_add_with_retry(db, self.args, self.sql, self.coord, self.target, 3)
                self.assertEqual(db.run.call_count, 1)
                self.assertIn(self.key, output.getvalue())
                self.assertIn('不能证明远程未执行', output.getvalue())
        changed = copy.deepcopy(self.target)
        changed['node_identity']['incarnation'] = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'
        db = Mock(); db.run.side_effect = self.error(phase)
        with patch.object(cli, 'coordinator', return_value=(self.coord, {'nodes': [], 'citus': []})), \
             patch.object(cli, 'probe', return_value=changed), contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaisesRegex(cli.ScaleError, '身份与原请求不一致'):
                cli.run_add_with_retry(db, self.args, self.sql, self.coord, self.target, 3)
        self.assertEqual(db.run.call_count, 1)

    def test_budget_expiry_does_not_reissue_after_pause(self):
        phase = 'node admission paused at stable membership catch-up'
        db = Mock(); db.run.side_effect = self.error(phase)
        with patch.object(cli.time, 'monotonic', side_effect=[0, 1, 299]), \
             patch.object(cli, 'coordinator', return_value=(self.coord, {'nodes': [], 'citus': []})), \
             patch.object(cli, 'probe', return_value=self.target), \
             patch.object(cli, 'check_add', return_value=(3, False)), \
             patch.object(cli, 'check_existing'), patch.object(cli, 'check_group0_change_supported'), \
             patch.object(cli, 'check_citus_links'), contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaisesRegex(cli.ScaleError, '预算不足'):
                cli.run_add_with_retry(db, self.args, self.sql, self.coord, self.target, 3)
        self.assertEqual(db.run.call_count, 1)

    def test_quorum_recheck_restarts_all_identity_checks_and_reuses_request(self):
        phase = 'node admission paused at passive control-prefix catch-up'
        db = Mock(); db.run.side_effect = [self.error(phase), 'complete']
        with patch.object(cli, 'coordinator', return_value=(self.coord, {'nodes': [], 'citus': []})) as coord, \
             patch.object(cli, 'probe', return_value=self.target) as probe, \
             patch.object(cli, 'check_add', return_value=(3, False)) as check_add, \
             patch.object(cli, 'check_existing', side_effect=[cli._QuorumNotObserved('no quorum'), None]) as existing, \
             patch.object(cli, 'check_group0_change_supported') as capability, \
             patch.object(cli, 'check_citus_links') as links, \
             patch.object(cli.time, 'sleep') as sleep, contextlib.redirect_stderr(io.StringIO()) as output:
            self.assertEqual(cli.run_add_with_retry(db, self.args, self.sql, self.coord, self.target, 3), 'complete')
        self.assertEqual((coord.call_count, probe.call_count, check_add.call_count, existing.call_count), (2, 2, 2, 2))
        self.assertTrue(all(call.kwargs['verify_add_sql'] for call in existing.call_args_list))
        capability.assert_called_once(); links.assert_called_once()
        self.assertEqual(sleep.call_count, 2)  # quorum wait, then normal pre-send delay
        self.assertEqual(db.run.call_count, 2)
        self.assertTrue(all(call.args[:3] == ('node1', 5432, self.sql) for call in db.run.call_args_list))
        self.assertIn(self.key, output.getvalue())
        self.assertIn('未发出续做', output.getvalue())

    def test_persistent_no_quorum_exhausts_bound_without_another_add(self):
        phase = 'node admission paused at learner catch-up'
        db = Mock(); db.run.side_effect = self.error(phase)
        with patch.object(cli, '_ADD_QUORUM_RECHECK_LIMIT', 2), \
             patch.object(cli, 'coordinator', return_value=(self.coord, {'nodes': [], 'citus': []})) as coord, \
             patch.object(cli, 'probe', return_value=self.target), \
             patch.object(cli, 'check_add', return_value=(3, False)), \
             patch.object(cli, 'check_existing', side_effect=cli._QuorumNotObserved('not observed')) as existing, \
             patch.object(cli, 'check_group0_change_supported') as capability, \
             patch.object(cli, 'check_citus_links') as links, \
             patch.object(cli.time, 'sleep') as sleep, contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaisesRegex(cli.ScaleError, '重验次数已耗尽.*not observed') as raised:
                cli.run_add_with_retry(db, self.args, self.sql, self.coord, self.target, 3)
        self.assertIn(self.key, str(raised.exception))
        self.assertIn('原暂停详情', str(raised.exception))
        self.assertEqual((coord.call_count, existing.call_count, sleep.call_count), (3, 3, 2))
        capability.assert_not_called(); links.assert_not_called()
        self.assertEqual(db.run.call_count, 1)

    def test_quorum_recheck_honors_deadline_without_another_add(self):
        phase = 'node admission paused at learner catch-up'
        db = Mock(); db.run.side_effect = self.error(phase)
        self.args.timeout = 3
        with patch.object(cli.time, 'monotonic', side_effect=[0, 1, 2]), \
             patch.object(cli, 'coordinator', return_value=(self.coord, {'nodes': [], 'citus': []})), \
             patch.object(cli, 'probe', return_value=self.target), \
             patch.object(cli, 'check_add', return_value=(3, False)), \
             patch.object(cli, 'check_existing', side_effect=cli._QuorumNotObserved('not observed')), \
             patch.object(cli.time, 'sleep') as sleep, contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaisesRegex(cli.ScaleError, '预算不足以重验多数派'):
                cli.run_add_with_retry(db, self.args, self.sql, self.coord, self.target, 3)
        sleep.assert_not_called()
        self.assertEqual(db.run.call_count, 1)

    def test_quorum_recheck_stops_on_changed_identity_or_other_error(self):
        phase = 'node admission paused at learner catch-up'
        changed = copy.deepcopy(self.target)
        changed['node_identity']['incarnation'] = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'
        for followup in ('identity', 'other'):
            db = Mock(); db.run.side_effect = self.error(phase)
            target = [self.target, changed] if followup == 'identity' else [self.target, self.target]
            existing = [cli._QuorumNotObserved('no quorum'), cli.ScaleError('connection lost')]
            with self.subTest(followup=followup), \
                 patch.object(cli, 'coordinator', return_value=(self.coord, {'nodes': [], 'citus': []})), \
                 patch.object(cli, 'probe', side_effect=target), \
                 patch.object(cli, 'check_add', return_value=(3, False)), \
                 patch.object(cli, 'check_existing', side_effect=existing) as check, \
                 patch.object(cli.time, 'sleep'), contextlib.redirect_stderr(io.StringIO()):
                with self.assertRaises(cli.ScaleError):
                    cli.run_add_with_retry(db, self.args, self.sql, self.coord, self.target, 3)
            self.assertEqual(db.run.call_count, 1)
            self.assertEqual(check.call_count, 1 if followup == 'identity' else 2)


class CommandTests(unittest.TestCase):
    def setUp(self):
        self.base = ['--coordinator-host', 'node1', '--coordinator-port', '5432']
        self.members = {'local_group': 0, 'nodes': [{'id': 2, 'host': 'node2', 'port': 5433, 'status': 'active'}], 'citus': []}
        self.info = node(1, '1@node1:5432,2@node2:5433')
        self.info['remove_fn'] = True

    def test_install_dispatches_locally_without_a_coordinator_or_psql(self):
        args = ['install-node', '--package', 'matching release.deb', '--sha256', 'a' * 64]
        with patch.object(cli, 'Psql', side_effect=AssertionError), \
             patch.object(cli.subprocess, 'call', return_value=1) as installer:
            self.assertEqual(cli.main(args), 1)
        installer.assert_called_once_with([str(MODULE.with_name('shardpgctl')), *args])
        with contextlib.redirect_stderr(io.StringIO()), self.assertRaises(SystemExit):
            cli.main(['check-node', '--host', 'node3', '--port', '5434'])

    def test_packaged_prepare_finds_its_own_tools(self):
        with tempfile.TemporaryDirectory() as tmp:
            bindir = Path(tmp)
            for name in ('pg_raft_initdb', 'psql'):
                (bindir / name).touch()
            with patch.object(cli, '__file__', str(bindir / 'shardpgctl.py')), \
                 patch.object(cli, 'coordinator', return_value=(self.info, self.members)), \
                 patch.object(cli, 'prepare_local') as prepare:
                args = self.base + ['prepare-node', '--host', 'node3', '--port', '5434',
                                    '--node-id', '3', '--data-dir', '/srv/node3', '--password-file', '/secret',
                                    '--tso-host', 'node1', '--tso-port', '5432']
                self.assertEqual(cli.main(args), 0)
                flags = prepare.call_args.args[1]
                self.assertEqual((flags.pg_bin, flags.psql), (tmp, str(bindir / 'psql')))

    def test_managed_binding_resumes_existing_and_rejects_a_different_database(self):
        target = node(3, 'unused')
        ident = target['node_identity']
        source = {'node_id': 1, 'cluster': self.info['cluster_uuid'],
                  'database': '8270d49b-335f-4ca2-9e71-d5123920a4df'}
        proof = {**source, 'node_id': 3, 'node_incarnation': ident['incarnation'],
                 'system_identifier': str(ident['system_identifier']), 'control_index': 18,
                 'request': '447435d6-d643-4e65-8a7a-4bf0f16ef735'}
        args = Mock(coordinator_host='node1', coordinator_port=5432, host='node3', port=5434)
        db = Mock()
        db.json.side_effect = [source, proof, proof]
        with contextlib.redirect_stdout(io.StringIO()):
            cli.finish_managed_node_binding(db, args, self.info, target, 3)
        self.assertIn(proof['request'], db.json.call_args.args[2])
        self.assertNotIn('pg_raft_control_bind_database', str(db.json.call_args_list))
        db.reset_mock()
        db.json.side_effect = [source, {**proof, 'database': self.info['cluster_uuid']}]
        with self.assertRaisesRegex(cli.ScaleError, '不同的业务数据库绑定'):
            cli.finish_managed_node_binding(db, args, self.info, target, 3)
        self.assertEqual(db.json.call_count, 2)

    def test_new_database_binding_retries_the_same_request_after_unknown_reply(self):
        target = node(3, 'unused')
        incarnation = target['node_identity']['incarnation']
        database = '8270d49b-335f-4ca2-9e71-d5123920a4df'
        request = str(cli.uuid.uuid5(cli.uuid.UUID(incarnation), 'initial-db-bind:' + database))
        cluster = self.info['cluster_uuid']
        source = {'node_id': 1, 'database': database, 'cluster': cluster}
        leader = {'hostname': 'node2', 'port': 5433, 'cluster_uuid': cluster, 'state': 'active'}
        args = Mock(coordinator_host='node1', coordinator_port=5432, host='node3', port=5434)
        db = Mock()
        responses = [source, None, {'state': 'unavailable'}, leader]
        db.json.side_effect = responses + [{'state': 'outcome_unknown'}]
        with self.assertRaisesRegex(cli.ScaleError, request):
            cli.finish_managed_node_binding(db, args, self.info, target, 3)
        first = db.json.call_args
        result = {'state': 'control_committed', 'node_id': 3, 'request': request, 'database_uuid': database}
        proof = {'node_id': 3, 'node_incarnation': incarnation, 'database': database, 'cluster': cluster,
                 'request': request, 'control_index': 19, 'system_identifier': str(target['node_identity']['system_identifier'])}
        db.json.side_effect = responses + [result, proof]
        with contextlib.redirect_stdout(io.StringIO()):
            cli.finish_managed_node_binding(db, args, self.info, target, 3)
        self.assertEqual(db.json.call_args_list[-2], first)
        self.assertEqual(first.args[:2], ('node2', 5433))
        self.assertEqual(db.json.call_args.args[:2], ('node3', 5434))

    def test_add_and_check_refuse_different_sql_before_any_add(self):
        for action in ('add-node', 'check-node'):
            db, _, _, nodes, _ = control_fixture()
            original = db.json.side_effect
            def response(host, port, query):
                if query == cli.ADD_SQL_CONTRACT_PROBE:
                    data = sql_contract()
                    if host == 'node3':
                        data['functions']['partdist.prepared_branch_decision(oid,bigint,bigint)']['definition_sha256'] = 'b' * 64
                    return data
                return original(host, port, query)
            db.json.side_effect = response
            members = {'local_group': 0, 'nodes': [
                {'id': 1, 'host': 'node1', 'port': 5432, 'status': 'active'},
                {'id': 2, 'host': 'node2', 'port': 5433, 'status': 'active'}], 'citus': []}
            def fake_probe(_db, host, _port, _label):
                return nodes[int(host[4:])] if host != 'node3' else node(3, '1@node1:5432,2@node2:5433')
            err = io.StringIO()
            with self.subTest(action=action), patch.object(cli, 'Psql', return_value=db), \
                 patch.object(cli, 'coordinator', return_value=(nodes[1], members)), \
                 patch.object(cli, 'probe', side_effect=fake_probe), \
                 patch.object(cli, 'check_add', return_value=(3, False)), \
                 contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(err):
                self.assertEqual(cli.main(self.base + [action, '--host', 'node3', '--port', '5434']), 1)
            self.assertIn('prepared_branch_decision', err.getvalue())
            db.run.assert_not_called()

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

    def test_add_check_rechecks_complete_preflight_after_no_quorum(self):
        fake = Mock(); fake.json.return_value = {'password_kind': 'scram'}
        target = node(3, 'unused')
        with patch.object(cli, 'Psql', return_value=fake), \
             patch.object(cli, 'coordinator', return_value=(self.info, self.members)) as coord, \
             patch.object(cli, 'probe', return_value=target) as probe, \
             patch.object(cli, 'check_add', return_value=(3, False)) as check_add, \
             patch.object(cli, 'check_existing', side_effect=[cli._QuorumNotObserved('no quorum'), None]) as existing, \
             patch.object(cli, 'check_group0_change_supported') as gate, \
             patch.object(cli, 'check_citus_links') as links, \
             patch.object(cli.time, 'sleep') as sleep, \
             contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(cli.main(self.base + ['add-node', '--host', 'node3', '--port', '5434', '--check']), 0)
        self.assertEqual((coord.call_count, probe.call_count, check_add.call_count, existing.call_count), (2, 2, 2, 2))
        self.assertIsInstance(coord.call_args_list[1].args[0], cli._DeadlinePsql)
        self.assertIsInstance(probe.call_args_list[1].args[0], cli._DeadlinePsql)
        self.assertIsInstance(existing.call_args_list[1].args[0], cli._DeadlinePsql)
        gate.assert_called_once(); links.assert_called_once(); sleep.assert_called_once()
        fake.run.assert_not_called()

    @patch.object(cli, 'finish_managed_node_binding')
    def test_add_sends_once_only_after_fresh_quorum_preflight(self, binding):
        fake = Mock(); fake.json.return_value = {'password_kind': 'scram'}; fake.run.return_value = 'complete'
        checks = iter((cli._QuorumNotObserved('no quorum'), None))
        def check(*_args, **_kwargs):
            fake.run.assert_not_called()
            value = next(checks)
            if value is not None:
                raise value
        with patch.object(cli, 'Psql', return_value=fake), \
             patch.object(cli, 'coordinator', return_value=(self.info, self.members)) as coord, \
             patch.object(cli, 'probe', return_value=node(3, 'unused')) as probe, \
             patch.object(cli, 'check_add', return_value=(3, False)), \
             patch.object(cli, 'check_existing', side_effect=check), \
             patch.object(cli, 'check_group0_change_supported'), patch.object(cli, 'check_citus_links'), \
             patch.object(cli.time, 'sleep'), contextlib.redirect_stdout(io.StringIO()), \
             contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(cli.main(self.base + ['add-node', '--host', 'node3', '--port', '5434']), 0)
        self.assertEqual((coord.call_count, probe.call_count), (2, 2))
        fake.run.assert_called_once()
        self.assertIn('shardpg.add_node', fake.run.call_args.args[2])
        binding.assert_called_once()

    def test_initial_quorum_recheck_exhaustion_sends_no_add(self):
        fake = Mock(); error = io.StringIO()
        with patch.object(cli, '_ADD_PREFLIGHT_QUORUM_RECHECK_LIMIT', 2), \
             patch.object(cli, 'Psql', return_value=fake), \
             patch.object(cli, 'coordinator', return_value=(self.info, self.members)) as coord, \
             patch.object(cli, 'probe', return_value=node(3, 'unused')), \
             patch.object(cli, 'check_add', return_value=(3, False)), \
             patch.object(cli, 'check_existing', side_effect=cli._QuorumNotObserved('observed false')) as existing, \
             patch.object(cli, 'check_group0_change_supported') as gate, \
             patch.object(cli.time, 'sleep') as sleep, contextlib.redirect_stderr(error):
            self.assertEqual(cli.main(self.base + ['add-node', '--host', 'node3', '--port', '5434']), 1)
        self.assertEqual((coord.call_count, existing.call_count, sleep.call_count), (3, 3, 2))
        self.assertIn('尚未发出 add SQL', error.getvalue())
        self.assertIn('此前的原扩容请求可能已经部分完成', error.getvalue())
        self.assertIn('observed false', error.getvalue())
        fake.run.assert_not_called(); gate.assert_not_called()

    def test_initial_quorum_recheck_deadline_sends_no_add(self):
        fake = Mock(); error = io.StringIO()
        with patch.object(cli, 'Psql', return_value=fake), \
             patch.object(cli, 'coordinator', return_value=(self.info, self.members)) as coord, \
             patch.object(cli, 'probe', return_value=node(3, 'unused')), \
             patch.object(cli, 'check_add', return_value=(3, False)), \
             patch.object(cli, 'check_existing', side_effect=cli._QuorumNotObserved('no quorum')), \
             patch.object(cli.time, 'monotonic', side_effect=[0, 1]), \
             patch.object(cli.time, 'sleep') as sleep, contextlib.redirect_stderr(error):
            self.assertEqual(cli.main(self.base + ['--timeout', '3', 'add-node', '--host', 'node3', '--port', '5434']), 1)
        self.assertIn('重验等待预算不足', error.getvalue())
        coord.assert_called_once(); sleep.assert_not_called(); fake.run.assert_not_called()

    def test_initial_quorum_recheck_rejects_identity_state_and_other_errors(self):
        target = node(3, 'unused')
        changed = copy.deepcopy(target)
        changed['node_identity']['incarnation'] = 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa'
        for kind in ('identity', 'registered', 'other', 'network'):
            fake = Mock(); error = io.StringIO()
            probes = [target, changed if kind == 'identity' else target]
            adds = [(3, False), (3, True) if kind == 'registered' else (3, False)]
            checks = [cli._QuorumNotObserved('no quorum'), cli.ScaleError('invalid or disconnected')]
            coordinator_effect = [(self.info, self.members), cli.ScaleError('connection lost')] if kind == 'network' else None
            with self.subTest(kind=kind), patch.object(cli, 'Psql', return_value=fake), \
                 patch.object(cli, 'coordinator', return_value=(self.info, self.members), side_effect=coordinator_effect) as coord, \
                 patch.object(cli, 'probe', side_effect=probes), \
                 patch.object(cli, 'check_add', side_effect=adds), \
                 patch.object(cli, 'check_existing', side_effect=checks), \
                 patch.object(cli, 'check_group0_change_supported') as gate, \
                 patch.object(cli.time, 'sleep'), contextlib.redirect_stderr(error):
                self.assertEqual(cli.main(self.base + ['add-node', '--host', 'node3', '--port', '5434']), 1)
            self.assertEqual(coord.call_count, 2)
            fake.run.assert_not_called(); gate.assert_not_called()
            self.assertIn('尚未发出 add SQL', error.getvalue())

    def test_initial_other_failure_and_check_node_are_not_retried(self):
        for action, failure in (('add-node', cli.ScaleError('connection lost')),
                                ('check-node', cli._QuorumNotObserved('no quorum'))):
            fake = Mock()
            with self.subTest(action=action), patch.object(cli, 'Psql', return_value=fake), \
                 patch.object(cli, 'coordinator', return_value=(self.info, self.members)) as coord, \
                 patch.object(cli, 'probe', return_value=node(3, 'unused')), \
                 patch.object(cli, 'check_add', return_value=(3, False)), \
                 patch.object(cli, 'check_existing', side_effect=failure), \
                 patch.object(cli.time, 'sleep') as sleep, contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(cli.main(self.base + [action, '--host', 'node3', '--port', '5434']), 1)
            coord.assert_called_once(); sleep.assert_not_called(); fake.run.assert_not_called()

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
        self.assertIn('尚未完成 Citus 登记', output.getvalue())
        self.assertIn('尚未完成 Citus 登记', output.getvalue())
        self.assertIn('add-node 将按持久请求核验并续做，check 不发起变更', output.getvalue())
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

    @patch.object(cli, 'finish_managed_node_binding')
    def test_registered_add_resumes_and_check_remains_observational(self, binding):
        for check in (False, True):
            fake=Mock();fake.json.return_value={'password_kind':'scram'};fake.run.return_value='complete|joined|0'
            output=io.StringIO()
            with patch.object(cli,'Psql',return_value=fake), \
                 patch.object(cli,'coordinator',return_value=(self.info,self.members)), \
                 patch.object(cli,'probe',return_value=node(3,'unused')), \
                 patch.object(cli,'check_add',return_value=(3,True)), \
                 patch.object(cli,'check_existing'),patch.object(cli,'check_citus_links'), \
                 patch.object(cli,'check_group0_change_supported') as gate, \
                 contextlib.redirect_stdout(output),contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(cli.main(self.base+['add-node','--host','node3','--port','5434']+(['--check'] if check else [])),0)
            gate.assert_called_once()
            self.assertIn('登记状态不等于扩容完成',output.getvalue())
            if check:fake.run.assert_not_called()
            else:self.assertIn('shardpg.add_node',fake.run.call_args.args[2])
        binding.assert_called_once()

    def test_remove_cannot_bypass_failed_control_group_check(self):
        fake = Mock()
        fake.json.return_value = [{'check_name': 'node_2_raft_groups', 'ok': True, 'detail': 'empty'},
                                  {'check_name': 'control_group_removal_supported', 'ok': False, 'detail': 'unsupported'}]
        with patch.object(cli, 'Psql', return_value=fake), \
             patch.object(cli, 'coordinator', return_value=(self.info, self.members)), \
             contextlib.redirect_stdout(io.StringIO()), contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(cli.main(self.base + ['remove-node', '--host', 'node2', '--port', '5433']), 1)
        fake.run.assert_not_called()

    def test_remove_completed_endpoint_observation_needs_no_live_target(self):
        self.info['remove_completed_fn']=True
        fake=Mock();fake.json.return_value=dict(state='complete',completed_retry=True,
            target_probe_required=False,history_retained=True,retired_endpoint_sealed=True,
            hostname='gone49',port=5499,operation_key='remove:cluster:49:incarnation')
        with patch.object(cli,'Psql',return_value=fake), \
             patch.object(cli,'coordinator',return_value=(self.info,self.members)), \
             contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(cli.main(self.base+['remove-node','--host','gone49','--port','5499']),0)
        fake.run.assert_not_called()
        self.assertIn('node_removal_completed_endpoint',fake.json.call_args.args[2])
        self.assertIn('未重新连接',output.getvalue())

    def test_remove_incomplete_or_wrong_endpoint_completion_is_not_success(self):
        self.info['remove_completed_fn']=True
        for result in ({'state':'complete'},dict(state='complete',completed_retry=True,
                target_probe_required=False,history_retained=True,retired_endpoint_sealed=True,
                hostname='wrong49',port=5499,operation_key='remove:cluster:49:incarnation')):
            fake=Mock();fake.json.return_value=result
            with patch.object(cli,'Psql',return_value=fake), \
                 patch.object(cli,'coordinator',return_value=(self.info,self.members)), \
                 contextlib.redirect_stderr(io.StringIO()):
                self.assertEqual(cli.main(self.base+['remove-node','--host','gone49','--port','5499']),1)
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

    @patch.object(cli, 'finish_managed_node_binding')
    def test_add_mutation_explains_required_membership_protocol(self, binding):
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
        self.assertIn('peers 只用于发现地址', warning.getvalue())
        self.assertIn('shardpg.add_node', fake.run.call_args.args[2])
        self.assertNotIn('first_shard_coordinator=off', fake.run.call_args.args[2])
        binding.assert_called_once()

    def test_add_rejects_legacy_transaction_option(self):
        with contextlib.redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as raised:
                cli.main(self.base + ['add-node', '--host', 'node3', '--port', '5434', '--bootstrap-legacy'])
        self.assertEqual(raised.exception.code, 2)


class OperationStatusCliTests(unittest.TestCase):
    key = 'move:4:0:51:47'

    def reply(self):
        return dict(version=1, state='recorded', operation_key=self.key,
            scope='coordinator_management_journal', current_consensus_checked=False,
            source_cleanup_authorized=False, changes=[], recent_events=[], restart_observations=[],
            operation=dict(operation_key=self.key, operation_kind='move_replica',
                confirmed_stage='learner_ready', attempted_stage='membership_committed', outcome='unknown'))

    def invoke(self, reply, key=None):
        db = Mock(json=Mock(return_value=reply))
        args = type('Args', (), dict(coordinator_host='master', coordinator_port=5432,
                                    operation_key=key or self.key))()
        with contextlib.redirect_stdout(io.StringIO()) as output:
            result = cli.operation_status_command(db, args)
        return result, output.getvalue(), db

    def test_unknown_stage_is_observed_without_retry_or_cleanup(self):
        code, output, db = self.invoke(self.reply())
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(output.splitlines()[0])['operation']['outcome'], 'unknown')
        self.assertIn('返回码 0 只表示查询成功', output)
        db.json.assert_called_once_with('master', 5432,
            "SELECT partdist.scale_operation_status(E'move:4:0:51:47');")
        db.run.assert_not_called()

    def test_absence_is_not_proof_of_nonexecution(self):
        reply = self.reply()
        reply.update(state='not_observed', operation=None)
        code, output, _ = self.invoke(reply)
        self.assertEqual(code, 2)
        self.assertIn('不表示远程操作从未执行', output)

    def test_rejects_changed_identity_or_authorization_claims(self):
        for key, bad in (('operation_key', 'move:4:0:51:57'), ('version', True),
                         ('source_cleanup_authorized', True), ('current_consensus_checked', True),
                         ('changes', None), ('scope', 'current_raft_proof')):
            reply = self.reply()
            reply[key] = bad
            with self.subTest(key=key), self.assertRaises(cli.ScaleError):
                self.invoke(reply)

    def test_absence_with_rows_is_rejected(self):
        reply = self.reply()
        reply['state'] = 'not_observed'
        with self.assertRaises(cli.ScaleError):
            self.invoke(reply)

    def test_command_does_not_depend_on_mutation_health_preflight(self):
        args = ['--coordinator-host', 'master', '--coordinator-port', '5432',
                'operation-status', '--operation-key', self.key]
        with patch.object(cli, 'Psql') as factory, patch.object(cli, 'coordinator') as check:
            factory.return_value.json.return_value = self.reply()
            with contextlib.redirect_stdout(io.StringIO()):
                self.assertEqual(cli.main(args), 0)
            check.assert_not_called()
            factory.return_value.json.assert_called_once()


class StagedReplicaCliTests(unittest.TestCase):
    def args(self, action):
        from types import SimpleNamespace
        return SimpleNamespace(action=action, coordinator_host='node1', coordinator_port=5432,
            shard="public.a'quoted_102013", from_host='edge49', from_port=5432,
            to_host='edge51', to_port=5432, operation_key='move:4:0:49:51')

    def test_pending_is_not_completion_and_preserves_single_statement(self):
        db=Mock(run=Mock(return_value='await_target_restart|'+json.dumps(dict(
            operation_key='move:4:0:49:51', target_node=51,
            voting_granted=False, source_cleanup_allowed=False))))
        with contextlib.redirect_stdout(io.StringIO()) as output:
            self.assertEqual(cli.staged_replica_command(db,self.args('prepare-replica')),2)
        self.assertIn('pg_ctl',output.getvalue())
        db.run.assert_called_once()
        sql=db.run.call_args.args[2]
        self.assertTrue(sql.startswith('SELECT * FROM shardpg.prepare_replica_move('))
        self.assertIn("a''quoted",sql)
        self.assertNotIn('first_shard_coordinator',sql)

    def test_recovering_target_retries_original_stage_without_another_restart(self):
        detail = dict(operation_key='move:4:0:49:51', target_node=51,
                      source_cleanup_allowed=False, retry_same_request=True)
        for action in ('prepare-replica', 'switch-replica'):
            with self.subTest(action=action):
                db = Mock(run=Mock(return_value='target_recovery_pending|' + json.dumps(detail)))
                with contextlib.redirect_stdout(io.StringIO()) as output:
                    self.assertEqual(cli.staged_replica_command(db, self.args(action)), 2)
                db.run.assert_called_once()
                self.assertIn('目标节点 51 正在恢复', output.getvalue())
                self.assertNotIn('pg_ctl', output.getvalue())
                db.run.return_value = 'target_recovery_pending|' + json.dumps(
                    dict(detail, source_cleanup_allowed=True))
                with self.assertRaises(cli.ScaleError):
                    cli.staged_replica_command(db, self.args(action))

    def test_source_retained_after_switch_and_no_automatic_cleanup(self):
        db=Mock(run=Mock(return_value='route_committed|'+json.dumps(dict(
            operation_key='move:4:0:49:51',source_storage_retained=True,source_cleanup_allowed=False))))
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(cli.staged_replica_command(db,self.args('switch-replica')),0)
        db.run.assert_called_once()
        self.assertNotIn('cleanup_replica_move',db.run.call_args.args[2])

    def test_missing_cleanup_evidence_is_unknown(self):
        db=Mock(run=Mock(return_value='complete|'+json.dumps(dict(operation_key='move:4:0:49:51'))))
        with self.assertRaisesRegex(cli.ScaleError,'证据缺失'):
            cli.staged_replica_command(db,self.args('cleanup-replica'))

    def test_cleanup_fence_progress_retains_original_request_and_is_not_complete(self):
        for stage,flag,message in (
                ('cleanup_fence_pending','source_storage_retained','源存储保留'),
                ('cleanup_release_pending','source_cleaned','已有持久清理回执')):
            evidence={'operation_key':'move:4:0:49:51','retry_same_request':True,flag:True}
            db=Mock(run=Mock(return_value=stage+'|'+json.dumps(evidence)))
            with self.subTest(stage=stage),contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(cli.staged_replica_command(db,self.args('cleanup-replica')),2)
                self.assertIn(message,output.getvalue())
                self.assertIn('move:4:0:49:51',output.getvalue())
                db.run.assert_called_once()
            evidence[flag]=False
            db=Mock(run=Mock(return_value=stage+'|'+json.dumps(evidence)))
            with self.subTest(stage=stage,invalid=True),self.assertRaisesRegex(cli.ScaleError,'证据缺失'):
                cli.staged_replica_command(db,self.args('cleanup-replica'))

    def test_completed_history_finishes_any_original_stage_without_extra_request(self):
        for action in ('prepare-replica','switch-replica','cleanup-replica'):
            db=Mock(run=Mock(return_value='complete|'+json.dumps(dict(
                operation_key='move:4:0:49:51',source_relations_removed=True,
                consensus_history_retained=True,archival_parwal_retained=True,
                historical_completion=True,source_probe_required=False,
                current_target_health_checked=False))))
            with self.subTest(action=action), contextlib.redirect_stdout(io.StringIO()) as output:
                self.assertEqual(cli.staged_replica_command(db,self.args(action)),0)
                self.assertIn('未重新检查目标当前健康状态',output.getvalue())
                self.assertNotIn('该阶段仍在进行',output.getvalue())
                db.run.assert_called_once()

    def test_changed_operation_reply_cannot_finish(self):
        db=Mock(run=Mock(return_value='complete|'+json.dumps(dict(
            operation_key='move:4:0:49:57',source_relations_removed=True,
            consensus_history_retained=True,archival_parwal_retained=True))))
        with self.assertRaisesRegex(cli.ScaleError,'操作键'):
            cli.staged_replica_command(db,self.args('cleanup-replica'))

    def test_unknown_response_retries_original_stage_only(self):
        db=Mock(run=Mock(side_effect=cli.ScaleError('connection lost')))
        with self.assertRaisesRegex(cli.ScaleError,'move:4:0:49:51'):
            cli.staged_replica_command(db,self.args('switch-replica'))
        db.run.assert_called_once()

    def test_activation_preflight_identifies_failure_before_new_transition(self):
        db=Mock(run=Mock(side_effect=cli.ScaleError(
            'replica activation preflight: shard 1001 table lacks an active original onboarding record')))
        with self.assertRaisesRegex(cli.ScaleError,'表激活兼容性预检.*新的副本成员切换之前') as failure:
            cli.staged_replica_command(db,self.args('switch-replica'))
        self.assertIn('此前请求可能已有进度',str(failure.exception))
        self.assertIn('lacks an active original onboarding record',str(failure.exception))
        db.run.assert_called_once()


if __name__ == '__main__':
    unittest.main()
