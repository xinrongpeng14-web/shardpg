"""Admit real populated data replicas on fresh node63 after normal closure.

Use only product preparation, restart observation and immutable JOINT/FINAL
requests. Keep source47 in both configurations for later one-follower faults.
No cleanup, route mutation, business write or fault injection occurs here.
"""
import hashlib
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
out = root/'evidence/prepare-fault-replicas-r398'
out.mkdir(exist_ok=False)
r = {'scope': __doc__, 'calls': [], 'commands': [], 'groups': {}}
ports = {1: 18732, 2: 18733, 3: 18734, 47: 18747, 63: 18763}
stopped = False


def save():
    p = out/'result.tmp'
    p.write_text(json.dumps(r, indent=2, default=str))
    p.replace(out/'result.json')


def sql(n, statement, args=()):
    x = {'node': n, 'sql': statement, 'args': args, 'at': time.time()}
    r['calls'].append(x)
    save()
    c = None
    try:
        c = psycopg2.connect(host='127.0.0.1', port=ports[n], user='postgres',
            dbname='postgres', passfile=str(root/'pgpass'), connect_timeout=20,
            options='-c statement_timeout=600000 -c lock_timeout=2000 -c citus.override_table_visibility=false',
            application_name='r398-real-data-admission')
        c.autocommit = True
        with c.cursor() as q:
            q.execute(statement, args) if args else q.execute(statement)
            x['rows'] = q.fetchall() if q.description else None
            return x['rows']
    except psycopg2.Error as e:
        x['error'] = {'code': e.pgcode, 'message': e.diag.message_primary,
                      'detail': e.diag.message_detail, 'hint': e.diag.message_hint}
        raise
    finally:
        if c:
            c.close()
        x['seconds'] = time.time()-x['at']
        save()


def ready(n, statement, args=(), seconds=1200):
    end = time.monotonic()+seconds
    while True:
        try:
            return sql(n, statement, args)
        except psycopg2.Error as e:
            if e.pgcode not in (None, '55000', '55P03', '57014', '08006'):
                raise
            assert time.monotonic() < end, 'original request remains pending: '+str(e)
            time.sleep(5)


def run(command, label, timeout=660, codes=(0,)):
    x = {'command': command, 'label': label, 'at': time.time()}
    r['commands'].append(x)
    save()
    p = subprocess.run(command, env=dict(os.environ, PGPASSFILE=str(root/'pgpass')),
                       capture_output=True, text=True, timeout=timeout)
    (out/(label+'.log')).write_text(p.stdout+p.stderr)
    x['code'] = p.returncode
    x['seconds'] = time.time()-x['at']
    save()
    assert p.returncode in codes, (label, p.returncode)
    return p


def restart_target(label):
    global stopped
    base = ['runuser', '-u', 'postgres', '--', 'env', 'PGPASSFILE='+str(root/'pgpass'),
            '/work/pg-install/bin/pg_ctl', '-D', str(root/'node63'), '-w', '-t', '60']
    stopped = True
    run(base+['-m', 'fast', 'stop'], label+'-stop', 90)
    run(base+['-l', str(root/'node63/server.log'), 'start'], label+'-start', 90)
    stopped = False


def prepare(g, label):
    end = time.monotonic()+2400
    count = 0
    while True:
        count += 1
        command = ['python3', '/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
            '--coordinator-host', '127.0.0.1', '--coordinator-port', '18732',
            '--user', 'postgres', '--psql', '/work/pg-install/bin/psql',
            '--timeout', '600', '--connect-timeout', '20', 'prepare-replica',
            '--shard', str(g), '--from-host', '127.0.0.1', '--from-port', '18747',
            '--to-host', '127.0.0.1', '--to-port', '18763']
        p = run(command, f'{g}-{label}-{count}', codes=(0, 1, 2))
        if p.returncode in (0, 2):
            obj = json.loads(p.stdout.splitlines()[0])
            if obj['stage'] in ('await_target_restart', 'learner_ready'):
                return obj
            assert obj['stage'] == 'baseline_pending', obj
        assert time.monotonic() < end, 'same migration request remains pending; retain all replicas'
        time.sleep(5)


def leader(g):
    value = ready(1, 'SELECT partdist.group_leader_now(%s,ARRAY[3,47,63])', (g,))[0][0]
    assert value in (3, 47), 'fenced target63 unexpectedly became leader before business activation'
    return value


def rows(g):
    return ready(leader(g), f'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_{g} ORDER BY id')


try:
    save()
    end = time.monotonic()+24000
    while True:
        p = root/'evidence/phase2-admission-r396/result.json'
        if p.exists():
            previous = json.loads(p.read_text())
            assert not previous.get('error'), previous.get('error')
            if previous.get('passed'):
                break
        assert time.monotonic() < end, 'fresh control admission incomplete; no data admission started'
        time.sleep(10)
    assert json.loads((root/'evidence/finish-migrations-resume-r395/result.json').read_text())['passed']
    r['before_business'] = {g: rows(g) for g in (102012, 102013)}
    assert all(r['before_business'].values())
    for n in ports:
        assert sql(n, "SELECT current_setting('shardpg.first_shard_coordinator')") == [('on',)]
    for g in (102012, 102013):
        item = r['groups'][g] = {}
        item['target_identities_before'] = sql(63, 'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
        if g == 102013:
            assert any(x[0]['global_shard_id'] == 102012 for x in item['target_identities_before'])
        item['first_prepare'] = prepare(g, 'prepare')
        assert item['first_prepare']['stage'] == 'await_target_restart'
        key = item['first_prepare']['detail']['operation_key']
        assert key == f'move:4:{-2147483648 if g == 102012 else 0}:47:63'
        item['intent'] = sql(1, 'SELECT to_jsonb(i) FROM partdist.replica_move_intent i WHERE operation_key=%s AND group_id=%s', (key, g))[0][0]
        receipt = root/f'node63/pg_raft_learner_baseline.{g}'
        item['receipt_sha256'] = hashlib.sha256(receipt.read_bytes()).hexdigest()
        m = ready(63, 'SELECT partdist.pg_raft_membership_status(%s)', (g,))[0][0]
        assert not m['local_voter'] and m['learners'] == [63] and m['committed_voters'] == [3, 47]
        restart_target(str(g)+'-learner')
        item['after_restart'] = prepare(g, 'resumed')
        assert item['after_restart']['stage'] == 'learner_ready'
        item['repeat_prepare'] = prepare(g, 'same-request')
        assert item['repeat_prepare']['stage'] == 'learner_ready'
        assert hashlib.sha256(receipt.read_bytes()).hexdigest() == item['receipt_sha256']
        assert sql(1, 'SELECT to_jsonb(i) FROM partdist.replica_move_intent i WHERE operation_key=%s AND group_id=%s', (key, g))[0][0] == item['intent']
        item['target_identities_after'] = sql(63, 'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
        assert all(x in item['target_identities_after'] for x in item['target_identities_before'])
        item['joint'] = ready(1, "SELECT partdist.replica_move_member_request(%s,%s,'promote')", (key, g))[0][0]
        item['final'] = ready(1, "SELECT partdist.replica_move_member_request(%s,%s,'promote_final')", (key, g))[0][0]
        assert item['final']['state'] == 'final_committed'
        changes = sql(1, 'SELECT group_id,change_action,change_id FROM partdist.scale_operation_change WHERE operation_key=%s ORDER BY group_id,change_action', (key,))
        item['final_repeat'] = ready(1, "SELECT partdist.replica_move_member_request(%s,%s,'promote_final')", (key, g))[0][0]
        assert item['final_repeat']['request_id'] == item['final']['request_id']
        assert sql(1, 'SELECT group_id,change_action,change_id FROM partdist.scale_operation_change WHERE operation_key=%s ORDER BY group_id,change_action', (key,)) == changes
        item['voting_proof'] = ready(leader(g), 'SELECT partdist.pg_raft_group_verify_replicas(%s)', (g,))[0][0]
        assert item['voting_proof']['committed_voters'] == [3, 47, 63]
        for other in (102012, 102013):
            assert rows(other) == r['before_business'][other]
        save()
    r['memberships_before_restart'] = {g: sql(63, 'SELECT partdist.pg_raft_membership_status(%s)', (g,))[0][0] for g in (0, 102012, 102013)}
    r['identity_before_restart'] = sql(63, 'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    from read_durable_prefix_r391 import prefix as read_prefix
    r['prefixes_before_restart'] = {g: read_prefix(root/'node63', g, 63, r['identity_before_restart']['cluster_uuid']) for g in (0,102012,102013)}
    save()
    restart_target('two-populated-data-groups')
    fields = ('generation', 'phase', 'config_index', 'config_term', 'committed_voters',
              'learners', 'configuration_snapshot_index', 'configuration_snapshot_term')
    r['memberships_after_restart'] = {}
    assert ready(63, 'SELECT partdist.pg_raft_node_identity_status()')[0][0] == r['identity_before_restart']
    for g, before in r['memberships_before_restart'].items():
        after = ready(63, 'SELECT partdist.pg_raft_membership_status(%s)', (g,))[0][0]
        assert all(before[k] == after[k] for k in fields)
        assert after['current_term'] >= before['current_term']
        r['memberships_after_restart'][g] = after
    r['prefixes_after_restart'] = {}
    for g, before in r['prefixes_before_restart'].items():
        after = read_prefix(root/'node63', g, 63, r['identity_before_restart']['cluster_uuid'])
        assert after['header_sha256'] == before['header_sha256'] and after['commit'] >= before['commit']
        assert all(after['entries'].get(k) == v for k,v in before['entries'].items())
        r['prefixes_after_restart'][g] = after
    for g in (102012, 102013):
        assert ready(leader(g), 'SELECT partdist.pg_raft_group_verify_replicas(%s)', (g,))[0][0]['committed_voters'] == [3, 47, 63]
        assert rows(g) == r['before_business'][g]
    r['passed'] = True
except BaseException as e:
    r['error'] = repr(e)
    raise
finally:
    if stopped:
        try:
            run(['runuser', '-u', 'postgres', '--', 'env', 'PGPASSFILE='+str(root/'pgpass'),
                 '/work/pg-install/bin/pg_ctl', '-D', str(root/'node63'), '-w', '-t', '60',
                 '-l', str(root/'node63/server.log'), 'start'], 'restore-node63', 90)
        except BaseException as e:
            r['restore_error'] = repr(e)
    save()
print(json.dumps({'passed': r.get('passed', False), 'evidence': str(out)}))
