"""Finish only the original node51 removal, then stop at the user's request.

No new node, replica, business write, restart, or fault scenario is started.
Retain earlier migration evidence and retry the original public CLI endpoint.
"""
import json
import os
import pathlib
import socket
import subprocess
import time

import psycopg2

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior = json.loads((root/'evidence/finish-migrations-resume-r395/result.json').read_text())
assert prior['error'] == 'KeyboardInterrupt()'
assert 'post_move_business' not in prior
assert all(prior['groups'][str(g)]['cleanup']['stage'] == 'complete' for g in (102012,102013))
assert all(not files for files in prior['physical_files_after_normal_restart'].values())
assert prior['drained_storage']['idle'] and not prior['drained_storage']['blockers']
out = root/'evidence/finish-remove-only-r405'
out.mkdir(exist_ok=False)
r = {'scope': __doc__, 'commands': [], 'calls': [],
     'prior_migration_evidence': str(root/'evidence/finish-migrations-resume-r395/result.json'),
     'scope_reduced_by_user': True}
ports = {1:18732,2:18733,3:18734,47:18747,51:18751}
conns = {}


def save():
    p = out/'result.tmp'
    p.write_text(json.dumps(r, indent=2, default=str))
    p.replace(out/'result.json')


def sql(node, statement, args=()):
    x = {'node':node, 'sql':statement, 'args':args, 'at':time.time()}
    r['calls'].append(x)
    save()
    try:
        c = conns.get(node)
        if c is None or c.closed:
            c = psycopg2.connect(host='127.0.0.1', port=ports[node], user='postgres',
                dbname='postgres', passfile=str(root/'pgpass'), connect_timeout=20,
                options='-c statement_timeout=180000 -c lock_timeout=2000',
                application_name='r405-finish-current-removal-only')
            c.autocommit = True
            conns[node] = c
        with c.cursor() as q:
            q.execute(statement,args) if args else q.execute(statement)
            x['rows'] = q.fetchall() if q.description else None
            return x['rows']
    except psycopg2.Error as error:
        x['error'] = {'code':error.pgcode, 'message':error.diag.message_primary,
                      'detail':error.diag.message_detail, 'hint':error.diag.message_hint}
        c = conns.pop(node,None)
        if c:
            c.close()
        raise
    finally:
        x['seconds'] = time.time()-x['at']
        save()


def ready(node,statement,args=()):
    deadline = time.monotonic()+600
    while True:
        try:
            return sql(node,statement,args)
        except psycopg2.Error as error:
            if error.pgcode not in (None,'55000','55P03','57014','08006'):
                raise
            assert time.monotonic()<deadline, 'removal observation unavailable; preserve original history'
            time.sleep(5)


try:
    save()
    r['original_changes'] = ready(1,
        "SELECT o.operation_key,c.group_id,c.change_action,c.change_id FROM partdist.scale_operation o "
        "JOIN partdist.scale_operation_change c USING(operation_key) "
        "WHERE o.operation_kind='remove_node' AND o.target_node=51 ORDER BY c.group_id,c.change_action")
    assert r['original_changes']
    cli = ['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
        '--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres',
        '--psql','/work/pg-install/bin/psql','--timeout','600','--connect-timeout','30',
        'remove-node','--host','127.0.0.1','--port','18751']
    deadline = time.monotonic()+2400
    while True:
        label = 'remove-original-'+str(len(r['commands']))
        x = {'label':label,'command':cli,'at':time.time()}
        r['commands'].append(x)
        save()
        with (out/(label+'.log')).open('x') as stream:
            process = subprocess.run(cli,stdout=stream,stderr=subprocess.STDOUT,
                env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),timeout=660)
        x['code'] = process.returncode
        x['seconds'] = time.time()-x['at']
        save()
        if process.returncode == 0:
            break
        assert process.returncode in (1,2) and time.monotonic()<deadline, 'original removal still incomplete'
        time.sleep(5)
    r['completed'] = ready(1,"SELECT partdist.node_removal_completed_endpoint('127.0.0.1',18751)")[0][0]
    assert r['completed']['state'] == 'complete'
    assert ready(1,
        "SELECT o.operation_key,c.group_id,c.change_action,c.change_id FROM partdist.scale_operation o "
        "JOIN partdist.scale_operation_change c USING(operation_key) "
        "WHERE o.operation_kind='remove_node' AND o.target_node=51 ORDER BY c.group_id,c.change_action") == r['original_changes']
    r['survivors'] = {}
    for node in (1,2,3,47):
        m = ready(node,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
        assert m['phase'] == 'stable' and m['committed_voters'] == [1,2,3,47] and m['learners'] == []
        ident = ready(node,'SELECT partdist.pg_raft_registered_node_identity(51)')[0][0]
        assert ident['state'] == 'retired'
        counts = ready(node,
            "SELECT (SELECT count(*) FROM partdist.node_map WHERE node_id=51),"
            "(SELECT count(*) FROM pg_dist_node WHERE nodename='127.0.0.1' AND nodeport=18751),"
            "(SELECT count(*) FROM partdist.partition_map WHERE primary_node=51 OR 51=ANY(secondary_nodes)),"
            "(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),"
            "(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")[0]
        assert counts == (0,0,0,0,0,0,'on')
        r['survivors'][node] = {'control':m,'source_identity':ident,'counts':counts}
        save()
    r['source_seal'] = ready(51,'SELECT partdist.pg_raft_node_retirement_status()')[0][0]
    assert r['source_seal']['state'] == 'retired'
    assert not (root/'node63').exists()
    r['passed'] = True
    r['stopped_after_removal'] = True
except BaseException as error:
    r['error'] = repr(error)
    raise
finally:
    save()
    for c in conns.values():
        c.close()
    for node in ports:
        p = root/f'node{node}/server.log'
        with p.open('rb') as stream:
            stream.seek(max(0,p.stat().st_size-180000))
            (out/f'node{node}.log').write_bytes(stream.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
