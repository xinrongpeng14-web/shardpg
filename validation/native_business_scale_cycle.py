"""Normal CLI cycle after positive native VACU business acceptance only.

Runs inside the existing isolated, subreaper-owned schema fixture. It uses
production management requests and never edits placements, votes or cursors.
The second move targets an instance already holding the first business shard.
"""
import json
import os
from pathlib import Path
import subprocess
import time

import psycopg2


def run_cycle(*, query, business_read, run, save, result, ports, data,
              connections, started, prefix, fixture, root, passfile,
              expected_rows, expected_new_audit_marker):
    assert result.get('native_driver_original_prepare_choice_and_final_verified')
    assert result.get('native_driver_delivery_drained')
    assert set(ports)=={1,2,3,79,80}
    # The migration itself still requires a verified target restart for each
    # move. Restart recovery of the original business cluster is an independent
    # observation and is reported even when this cycle follows a live commit.
    evidence={'passed':False,'cli':[],'moves':[],
              'source_cluster_native_restart_verified':
                  result['native_driver_restart_recovery_verified']}
    result['normal_scale_cycle']=evidence;save()
    binary=Path('/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py')

    def cli(arguments, label, allowed=(0,)):
        command=['runuser','-u','postgres','--','python3',str(binary),
            '--coordinator-host','127.0.0.1','--coordinator-port',str(ports[1]),
            '--user','postgres','--psql',str(prefix/'bin/psql'),*arguments]
        item={'command':command,'label':label};evidence['cli'].append(item);save()
        began=time.monotonic()
        completed=subprocess.run(command,capture_output=True,text=True,timeout=330,
            env=dict(os.environ,PGPASSFILE=str(passfile)))
        item.update(returncode=completed.returncode,seconds=time.monotonic()-began)
        (root/(label+'.stdout')).write_text(completed.stdout)
        (root/(label+'.stderr')).write_text(completed.stderr);save()
        assert completed.returncode in allowed,(label,completed.stderr[-4000:])
        return [json.loads(line) for line in completed.stdout.splitlines()
                if line.startswith('{')]

    def connect(node):
        connection=psycopg2.connect(host='127.0.0.1',port=ports[node],user='postgres',
            dbname='postgres',passfile=str(passfile),connect_timeout=5,
            options='-c statement_timeout=180000 -c citus.override_table_visibility=off')
        connection.autocommit=True;connections[node]=connection

    def upgrade(node):
        # Install the actual fixed management modules before exercising their
        # public CLI. Business/transaction SQL and native history stay intact.
        modules=['replica_schema.sql','node_metadata_sync.sql','replica_route.sql',
            'learner_storage.sql','learner_baseline.sql','replica_recovery.sql',
            'replica_move_prepare.sql','replica_cleanup_fence.sql',
            'replica_move_switch.sql','replica_move_cleanup.sql','scale_operation_status.sql']
        query(node,'BEGIN');query(node,'SET LOCAL citus.enable_ddl_propagation=off')
        for module in modules:
            query(node,Path('/source/pg-partdist-src/sql',module).read_text())
        query(node,'COMMIT')

    def dataset():
        rows=business_read('SELECT c_w_id,c_d_id,c_id,c_balance,c_data FROM customer ORDER BY c_w_id,c_d_id,c_id')
        assert rows==expected_rows
        assert business_read('SELECT count(*) FROM public.schema_ddl_audit WHERE marker=999')==[(1,)]
        assert business_read('SELECT count(*) FROM public.schema_ddl_audit WHERE marker=1000')==[(0,)]
        if expected_new_audit_marker:
            assert business_read('SELECT count(*) FROM public.schema_ddl_audit WHERE marker=1001')==[(1,)]
        return rows

    evidence['business_before']=dataset();save()
    deadline=time.monotonic()+120
    while True:
        pending={node:query(node,'SELECT gid,transaction::text FROM pg_prepared_xacts ORDER BY gid')
                 for node in ports}
        evidence.setdefault('before_management_delivery',[]).append(pending);save()
        if not any(pending.values()):break
        assert time.monotonic()<deadline,('Business reads retained PREPARE before management DDL',pending)
        time.sleep(1)
    for node in ports:upgrade(node)
    # Controlled production format installation: exact current configuration
    # and postmaster identity, no business traffic, independently verified RDL.
    evidence['cleanup_format_receipts']=[]
    for node in ports:
        members=query(node,'SELECT partdist.pg_raft_membership_status(group_id) FROM partdist.pg_raft_group_status() WHERE group_id>0 ORDER BY group_id')
        startup=query(node,'SELECT pg_postmaster_start_time()')[0][0]
        for (member,) in members:
            assert member['phase']=='stable' and member['local_voter'] and not member['learners']
            fixed=(member['group_id'],member['generation'],member['config_index'],member['config_term'],startup,True)
            receipt=query(node,'SELECT partdist.pg_raft_group_cleanup_fence_capability(%s,%s,%s,%s,%s,%s)',fixed)[0][0]
            assert receipt['capabilities'] & 9 == 9
            evidence['cleanup_format_receipts'].append({'node':node,'receipt':receipt});save()

    # Arbitrary ID/name/port. Only a new directory beneath this disposable
    # fixture may be initialized; the fixture's finally block also owns it.
    node=81;ports[node]=19481;data[node]=fixture/'node81'
    assert not data[node].exists()
    started.add(node)
    preparation=['prepare-node','--host','127.0.0.1','--port',str(ports[node]),
        '--node-id',str(node),'--node-name','edge81','--data-dir',str(data[node]),
        '--pg-bin',str(prefix/'bin'),'--password-file',str(passfile.parent/'password'),
        '--allow-cidr','127.0.0.1/32','--listen-address','127.0.0.1',
        '--tso-host','127.0.0.1','--tso-port',str(ports[1])]
    cli(preparation,'prepare-edge81')
    cli(preparation,'prepare-edge81-repeat')
    connect(node);upgrade(node)
    observed=query(node,"SELECT name,setting,boot_val FROM pg_settings WHERE name IN ('pg_raft.election_timeout_ms','pg_raft.heartbeat_ms','shardpg.prepare_timeout_ms','shardpg.coordinate_timeout_ms') ORDER BY name")
    assert len(observed)==4 and all(value==boot for _,value,boot in observed)
    evidence['new_node_default_timeouts']=observed;save()
    add=['add-node','--host','127.0.0.1','--port',str(ports[node]),'--node-name','edge81']
    cli(add+['--check'],'check-edge81')
    cli(add,'add-edge81');cli(add,'add-edge81-repeat')
    evidence['new_node_joined']=True;save()

    for group,source in ((102010,2),(102013,80)):
        move={'group':group,'source':source,'target':81}
        evidence['moves'].append(move);save()
        existing=query(81,'SELECT to_jsonb(s) FROM partdist.shard_identity s ORDER BY global_shard_id')
        move['target_existing_shards']=existing
        if group==102013:
            assert any(row[0]['global_shard_id']==102010 for row in existing)
        args=['prepare-replica','--shard',str(group),'--from-host','127.0.0.1',
              '--from-port',str(ports[source]),'--to-host','127.0.0.1','--to-port',str(ports[81])]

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
        member=query(81,'SELECT partdist.pg_raft_membership_status(%s)',(group,))[0][0]
        assert not member['local_voter'] and 81 in member['learners']
        move['learner_before_restart']=member;save()
        connections.pop(81).close()
        run([prefix/'bin/pg_ctl','-D',data[81],'-w','-t','25','-m','fast','stop'],f'move-{group}-target-stop')
        run([prefix/'bin/pg_ctl','-D',data[81],'-w','-t','30','-l',root/f'move-{group}-target-restart.log','start'],f'move-{group}-target-start')
        connect(81)
        prepare('learner_ready');prepare('learner_ready')
        move['recovered_target']=query(81,'SELECT partdist.replica_physical_status(%s)',(group,))[0][0]
        assert move['recovered_target']['physical_ready']
        assert not move['recovered_target']['recovery_proof']['local_voter']
        after=query(81,'SELECT to_jsonb(s) FROM partdist.shard_identity s ORDER BY global_shard_id')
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
    evidence['survivors']={}
    for node in (1,2,3,79,81):
        member=query(node,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
        assert member['phase']=='stable' and member['committed_voters']==[1,2,3,79,81]
        assert query(node,'SELECT count(*) FROM pg_dist_node WHERE nodename=%s AND nodeport=%s',('127.0.0.1',ports[80]))==[(0,)]
        assert query(node,'SELECT count(*) FROM pg_prepared_xacts')==[(0,)]
        evidence['survivors'][node]=member;save()
    evidence['business_after_shrink']=dataset()
    deadline=time.monotonic()+120
    while True:
        pending={node:query(node,'SELECT gid,transaction::text FROM pg_prepared_xacts ORDER BY gid')
                 for node in (1,2,3,79,81)}
        evidence.setdefault('final_delivery',[]).append(pending);save()
        if not any(pending.values()):break
        assert time.monotonic()<deadline,('Prepared delivery after shrink remains pending',pending)
        time.sleep(1)
    for node in (1,2,3,79,81):
        assert query(node,'SELECT count(*) FROM partdist.partition_map WHERE primary_node=80 OR 80=ANY(secondary_nodes)')==[(0,)]
        groups=query(node,'SELECT partdist.pg_raft_membership_status(group_id) FROM partdist.pg_raft_group_status() WHERE group_id>0 ORDER BY group_id')
        assert all(member['phase']=='stable' and 80 not in member['committed_voters'] and
                   80 not in member['committed_new_voters'] and not member['learners'] for (member,) in groups)
    evidence['passed']=True
    result['business_native_driver_and_migration_accepted']=True
    result['full_business_acceptance']=evidence['source_cluster_native_restart_verified'];save()
