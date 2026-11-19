"""Normal CLI cycle on business data from a live or durably recovered VACU commit.

Runs inside the existing isolated, subreaper-owned schema fixture. It uses
production management requests and never edits placements, votes or cursors.
The second move targets an instance already holding the first business shard.
"""
import json
import os
import re
from pathlib import Path
import subprocess
import time

import psycopg2


def run_cycle(*, query, business_read, run, save, result, ports, data,
              connections, started, prefix, fixture, root, passfile,
              expected_rows, expected_new_audit_marker, recovered_run=None, resume_dir=None):
    if recovered_run is None:
        assert result.get('native_driver_original_prepare_choice_and_final_verified')
        assert result.get('native_driver_delivery_drained')
    else:
        assert recovered_run['passed'] and recovered_run['fixture']==result['fixture']
        resume=recovered_run['unknown_native_request_inspection']['resume']
        assert resume['original_vote_set_verified'] and resume['terminal']['verdict']==1
        assert resume['local_original_xid_committed'] and resume['business_rows_verified']
        result['scale_input_recovered_gxid']=recovered_run['unknown_native_request_inspection']['gxid']
    assert set(ports)=={1,2,3,79,80}
    # The migration itself still requires a verified target restart for each
    # move. Restart recovery of the original business cluster is an independent
    # observation and is reported even when this cycle follows a live commit.
    evidence={'passed':False,'cli':[],'moves':[],
              'source_cluster_native_restart_verified':
                  result.get('native_driver_restart_recovery_verified',False)}
    result['normal_scale_cycle']=evidence;save()
    binary=Path('/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py')

    def cli(arguments, label, allowed=(0,)):
        command=['runuser','-u','postgres','--','python3',str(binary),
            '--coordinator-host','127.0.0.1','--coordinator-port',str(ports[1]),
            '--user','postgres','--psql',str(prefix/'bin/psql'),*arguments]
        item={'command':command,'label':label};evidence['cli'].append(item);save()
        began=time.monotonic()
        stdout=root/(label+'.stdout')
        stderr=root/(label+'.stderr')
        with stdout.open('x') as out, stderr.open('x') as err:
            try:
                completed=subprocess.run(command,stdout=out,stderr=err,timeout=330,
                    env=dict(os.environ,PGPASSFILE=str(passfile)))
                item['returncode']=completed.returncode
            except subprocess.TimeoutExpired:
                item['outcome']='unknown'
                raise
            finally:
                item['seconds']=time.monotonic()-began
                save()
        assert completed.returncode in allowed,(label,stderr.read_text()[-4000:])
        return [json.loads(line) for line in stdout.read_text().splitlines()
                if line.startswith('{')]

    def connect(node):
        connection=psycopg2.connect(host='127.0.0.1',port=ports[node],user='postgres',
            dbname='postgres',passfile=str(passfile),connect_timeout=5,
            options='-c statement_timeout=180000 -c citus.override_table_visibility=off')
        connection.autocommit=True;connections[node]=connection

    def dataset():
        rows=business_read('SELECT c_w_id,c_d_id,c_id,c_balance,c_data FROM customer ORDER BY c_w_id,c_d_id,c_id')
        assert rows==expected_rows
        assert business_read('SELECT count(*) FROM public.schema_ddl_audit WHERE marker=999')==[(1,)]
        assert business_read('SELECT count(*) FROM public.schema_ddl_audit WHERE marker=1000')==[(0,)]
        if expected_new_audit_marker:
            assert business_read('SELECT count(*) FROM public.schema_ddl_audit WHERE marker=1001')==[(1,)]
        return rows

    def await_idle():
        deadline=time.monotonic()+120
        while True:
            pending={node:query(node,'SELECT gid,transaction::text FROM pg_prepared_xacts ORDER BY gid')
                     for node in ports}
            evidence.setdefault('before_management_delivery',[]).append(pending);save()
            if not any(pending.values()):break
            assert time.monotonic()<deadline,('Pending PREPARE before scale operation',pending)
            time.sleep(1)

    # The copied bootstrap catalogs can predate the installed runtime. Install
    # the same management definitions as CREATE EXTENSION on the idle fixture.
    await_idle()
    sql_root=Path('/source/pg-partdist-src/sql')
    modules=('replica_move_prepare.sql','replica_move_switch.sql','replica_cleanup_fence.sql',
             'replica_move_cleanup.sql','node_retirement.sql','node_removal.sql')
    for node in ports:
        query(node,'BEGIN')
        query(node,'SET LOCAL citus.enable_ddl_propagation=off')
        for module in modules:
            query(node,(sql_root/module).read_text())
        query(node,'COMMIT')

    # Arbitrary ID/name/port. Only a new directory beneath this disposable
    # fixture may be initialized; the fixture's finally block also owns it.
    target=81
    original_key=None
    if resume_dir:
        prior=json.loads((resume_dir/'result.json').read_text())
        assert prior['fixture']==result['fixture'] and not any(prior['cleanup'].values())
        keys=set()
        for f in resume_dir.glob('add-edge*.stderr'):
            keys.update(re.findall(r'add:[0-9a-f-]{36}:[1-9][0-9]*:[0-9a-f-]{36}',f.read_text()))
        assert len(keys)==1,keys
        original_key=keys.pop()
        target=int(original_key.split(':')[2])
    while True:
        registered=query(1,'SELECT partdist.pg_raft_registered_node_identity(%s)',(target,))[0][0]
        evidence.setdefault('candidate_history',{})[target]=registered;save()
        if original_key or registered is None:break
        assert registered['state']=='retired',('Existing admission requires same-identity continuation',registered)
        target+=1
        assert target<=95
    node=target;ports[node]=19400+node;data[node]=fixture/f'node{node}'
    name=f'edge{node}'
    assert data[node].exists()==bool(original_key)
    started.add(node)
    preparation=['prepare-node','--host','127.0.0.1','--port',str(ports[node]),
        '--node-id',str(node),'--node-name',name,'--data-dir',str(data[node]),
        '--pg-bin',str(prefix/'bin'),'--password-file',str(passfile.parent/'password'),
        '--allow-cidr','127.0.0.1/32','--listen-address','127.0.0.1',
        '--tso-host','127.0.0.1','--tso-port',str(ports[1])]
    if original_key:
        marker=json.loads((data[node]/'.shardpgctl_prepare.json').read_text())
        assert (marker['node_id'],marker['port'],marker['node_name'],marker['cluster_uuid'])==(
            node,ports[node],name,original_key.split(':')[1])
        run([prefix/'bin/pg_ctl','-D',data[node],'-l',root/f'{name}-restart.log','-w','start'],f'restart-{name}')
    else:
        deadline=time.monotonic()+90
        for attempt in range(1,16):
            label=f'prepare-{name}-{attempt}'
            cli(preparation,label,allowed=(0,1))
            if evidence['cli'][-1]['returncode']==0:break
            error=(root/(label+'.stderr')).read_text()
            assert '阶段 control_quorum' in error and not data[node].exists() and time.monotonic()<deadline,error
            time.sleep(2)
        else:
            raise AssertionError('No control quorum was observed before node preparation')

        cli(preparation,f'prepare-{name}-repeat')
    connect(node)
    identity=query(node,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    key=f"add:{identity['cluster_uuid']}:{node}:{identity['incarnation']}"
    assert not original_key or key==original_key
    evidence['add_operation_key']=key;save()
    if original_key:cli(['operation-status','--operation-key',key],'initial-add-status',allowed=(0,2))
    await_idle()
    observed=query(node,"SELECT name,setting,boot_val FROM pg_settings WHERE name IN ('pg_raft.election_timeout_ms','pg_raft.heartbeat_ms','shardpg.prepare_timeout_ms','shardpg.coordinate_timeout_ms') ORDER BY name")
    assert len(observed)==4 and all(value==boot for _,value,boot in observed)
    evidence['new_node_default_timeouts']=observed;save()
    add=['add-node','--host','127.0.0.1','--port',str(ports[node]),'--node-name',name]
    cli(add+['--check'],f'check-{name}')
    deadline=time.monotonic()+240
    for attempt in range(1,9):
        label=f'add-{name}-{attempt}'
        cli(add,label,allowed=(0,1,2))
        if evidence['cli'][-1]['returncode']==0:break
        cli(['operation-status','--operation-key',key],f'add-status-{attempt}',allowed=(0,2))
        error=(root/(label+'.stderr')).read_text()
        assert any(t in error for t in ('control catchup needs the current leader majority','阶段 control_quorum',
                                         'control group quorum','outcome is unknown')),error
        assert time.monotonic()<deadline,error
        time.sleep(3)
    else:
        raise AssertionError('Original join remains unconfirmed')
    cli(add,f'add-{name}-repeat')
    evidence['new_node_joined']=True;save()

    evidence['business_before']=dataset();save()
    await_idle()
    # Controlled production format installation: exact current configuration
    # and postmaster identity, no business traffic, independently verified RDL.
    evidence['cleanup_format_receipts']=[]
    for node in (1,2,3,79,80):
        members=query(node,'SELECT partdist.pg_raft_membership_status(group_id) FROM partdist.pg_raft_group_status() WHERE group_id>0 ORDER BY group_id')
        startup=query(node,'SELECT pg_postmaster_start_time()')[0][0]
        for (member,) in members:
            assert member['phase']=='stable' and member['local_voter'] and not member['learners']
            fixed=(member['group_id'],member['generation'],member['config_index'],member['config_term'],startup,True)
            receipt=query(node,'SELECT partdist.pg_raft_group_cleanup_fence_capability(%s,%s,%s,%s,%s,%s)',fixed)[0][0]
            assert receipt['capabilities'] & 9 == 9
            evidence['cleanup_format_receipts'].append({'node':node,'receipt':receipt});save()

    for group,source in ((102010,2),(102013,80)):
        move={'group':group,'source':source,'target':target}
        evidence['moves'].append(move);save()
        existing=query(target,'SELECT to_jsonb(s) FROM partdist.shard_identity s ORDER BY global_shard_id')
        move['target_existing_shards']=existing
        if group==102013:
            assert any(row[0]['global_shard_id']==102010 for row in existing)
        args=['prepare-replica','--shard',str(group),'--from-host','127.0.0.1',
              '--from-port',str(ports[source]),'--to-host','127.0.0.1','--to-port',str(ports[target])]

        def prepare(wanted):
            deadline=time.monotonic()+300;attempt=0
            while True:
                attempt+=1
                replies=cli(args,f'prepare-{group}-{wanted}-{attempt}',allowed=(0,2))
                assert replies and replies[0]['stage'] in ('baseline_pending','await_target_restart','learner_ready')
                reply=replies[0];move.setdefault('preparation',[]).append(reply);save()
                key=reply['detail'].get('operation_key')
                if key:
                    if 'operation_key' in move:assert move['operation_key']==key
                    move['operation_key']=key
                if reply['stage']==wanted:return reply
                assert time.monotonic()<deadline,(group,wanted,reply)
                time.sleep(1)

        prepare('await_target_restart')
        prepare('await_target_restart')
        member=query(target,'SELECT partdist.pg_raft_membership_status(%s)',(group,))[0][0]
        assert not member['local_voter'] and target in member['learners']
        move['learner_before_restart']=member;save()
        connections.pop(target).close()
        run([prefix/'bin/pg_ctl','-D',data[target],'-w','-t','25','-m','fast','stop'],f'move-{group}-target-stop')
        run([prefix/'bin/pg_ctl','-D',data[target],'-w','-t','30','-l',root/f'move-{group}-target-restart.log','start'],f'move-{group}-target-start')
        connect(target)
        prepare('learner_ready');prepare('learner_ready')
        move['recovered_target']=query(target,'SELECT partdist.replica_physical_status(%s)',(group,))[0][0]
        assert move['recovered_target']['physical_ready']
        assert not move['recovered_target']['recovery_proof']['local_voter']
        after=query(target,'SELECT to_jsonb(s) FROM partdist.shard_identity s ORDER BY global_shard_id')
        assert all(row in after for row in existing),'Previously held target shard identity changed'
        key=move['operation_key']
        for action,wanted in (('switch-replica','route_committed'),('cleanup-replica','complete')):
            deadline=time.monotonic()+300;attempt=0
            while True:
                attempt+=1
                replies=cli([action,'--operation-key',key],f'{action}-{group}-{attempt}',allowed=(0,2))
                assert replies
                move.setdefault(action,[]).append(replies[0]);save()
                if replies[0]['stage']==wanted:break
                assert time.monotonic()<deadline,(action,replies)
                time.sleep(1)
            cli([action,'--operation-key',key],f'{action}-{group}-repeat')
        assert query(source,'SELECT count(*) FROM partdist.shard_identity WHERE global_shard_id=%s',(group,))==[(0,)]
        move['business_after']=dataset();move['complete']=True;save()

    evidence['drained_source']=query(80,'SELECT partdist.node_retirement_storage_status()')[0][0]
    assert evidence['drained_source']['idle'] and not evidence['drained_source']['blockers']
    remove=['remove-node','--host','127.0.0.1','--port',str(ports[80])]
    cli(remove+['--check'],'remove-edge80-check')
    cli(remove,'remove-edge80');cli(remove,'remove-edge80-repeat')
    retirement=query(1,'SELECT partdist.node_removal_completed_endpoint(%s,%s)',
                     ('127.0.0.1',ports[80]))[0][0]
    assert retirement['state']=='complete' and retirement['retired_endpoint_sealed']
    evidence['retirement_receipt']=retirement;save()
    evidence['survivors']={}
    for node in (1,2,3,79,target):
        member=query(node,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
        assert member['phase']=='stable' and member['committed_voters']==[1,2,3,79,target]
        identity=query(node,'SELECT partdist.pg_raft_registered_node_identity(80)')[0][0]
        assert identity['state']=='retired'
        assert query(node,'SELECT count(*) FROM partdist.node_map WHERE node_id=80')==[(0,)]
        assert query(node,'SELECT count(*) FROM pg_dist_node WHERE nodename=%s AND nodeport=%s',('127.0.0.1',ports[80]))==[(0,)]
        assert query(node,'SELECT count(*) FROM pg_prepared_xacts')==[(0,)]
        evidence['survivors'][node]=member;save()
    evidence['business_after_shrink']=dataset()
    deadline=time.monotonic()+120
    while True:
        pending={node:query(node,'SELECT gid,transaction::text FROM pg_prepared_xacts ORDER BY gid')
                 for node in (1,2,3,79,target)}
        evidence.setdefault('final_delivery',[]).append(pending);save()
        if not any(pending.values()):break
        assert time.monotonic()<deadline,('Prepared delivery after shrink remains pending',pending)
        time.sleep(1)
    for node in (1,2,3,79,target):
        assert query(node,'SELECT count(*) FROM partdist.partition_map WHERE primary_node=80 OR 80=ANY(secondary_nodes)')==[(0,)]
        groups=query(node,'SELECT partdist.pg_raft_membership_status(group_id) FROM partdist.pg_raft_group_status() WHERE group_id>0 ORDER BY group_id')
        assert all(member['phase']=='stable' and 80 not in member['committed_voters'] and
                   80 not in member['committed_new_voters'] and not member['learners'] for (member,) in groups)
    evidence['passed']=True
    if recovered_run is None:
        result['business_native_driver_and_migration_accepted']=True
    else:
        result['scale_on_recovered_business_data_verified']=True
    result['full_business_acceptance']=evidence['source_cluster_native_restart_verified'];save()
