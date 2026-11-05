"""Real nonempty replicas and three-voter configurations for fault acceptance.

Use the product prepare operation, its immutable promotion UUID and JOINT/FINAL.
After admission, transfer the original source leader and retry across a normal
target restart without changing baseline origin. Preserve target's first shard
while copying its second. Source cleanup/removal is deliberately a later step
of these same migration operations, after business/failure verification.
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
assert json.loads((root/'evidence/admit-fault-target-r168-resume/result.json').read_text())['passed']
business = json.loads((root/'evidence/business-vacu-r161-resume/result.json').read_text())
assert business['passed']
assert json.loads((root/'evidence/outcome-read-lock-r162/result.json').read_text())['passed']
assert json.loads((root/'evidence/park-retired-r165/result.json').read_text())['passed']
assert json.loads((root/'evidence/outcome-read-lock-r166/result.json').read_text())['passed']
assert json.loads((root/'evidence/inquiry-latency-r166/result.json').read_text())['passed']
out = root/'evidence/prepare-fault-replicas-r149'
out.mkdir(exist_ok=False)
r = {'scope': __doc__, 'calls': [], 'commands': [], 'groups': {}}
ports = {1: 18732, 2: 18733, 3: 18734, 47: 18747, 51: 18751, 49: 18749, 57: 18757}
stopped = False

def save():
    p = out/'result.tmp'
    p.write_text(json.dumps(r, indent=2, default=str))
    p.replace(out/'result.json')

def sql(n, s, args=()):
    x = {'node': n, 'sql': s, 'args': args, 'at': time.time()}
    r['calls'].append(x)
    save()
    c = None
    try:
        c = psycopg2.connect(host='127.0.0.1', port=ports[n], user='postgres',
            dbname='postgres', passfile=str(root/'pgpass'), connect_timeout=20,
            options='-c statement_timeout=600000 -c lock_timeout=2000',
            application_name='r149-real-replica-preparation')
        c.autocommit = True
        with c.cursor() as q:
            q.execute(s, args) if args else q.execute(s)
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

def ready(n, s, args=(), seconds=1200):
    end = time.monotonic()+seconds
    while True:
        try:
            return sql(n, s, args)
        except psycopg2.Error as e:
            if e.pgcode not in ('55000', '55P03', '57014', '08006'):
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
            '/work/pg-install/bin/pg_ctl', '-D', str(root/'node47'), '-w', '-t', '60']
    stopped = True
    run(base+['-m', 'fast', 'stop'], label+'-stop', 90)
    run(base+['-l', str(root/'node47/server.log'), 'start'], label+'-start', 90)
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
            '--shard', str(g), '--from-host', '127.0.0.1', '--from-port', '18751',
            '--to-host', '127.0.0.1', '--to-port', '18747']
        p = run(command, f'{g}-{label}-{count}', codes=(0, 1, 2))
        if p.returncode in (0, 2):
            obj = json.loads(p.stdout.splitlines()[0])
            if obj['stage'] in ('await_target_restart', 'learner_ready'):
                return obj
            assert obj['stage'] == 'baseline_pending', obj
        assert time.monotonic() < end, 'same migration request remains pending; retain both replicas'
        time.sleep(5)

def leader(g):
    value = ready(1, 'SELECT partdist.group_leader_now(%s,ARRAY[3,47,51])', (g,))[0][0]
    assert value in (3, 51), 'the fenced target must not drive business before activation'
    return value

def row(g):
    n = leader(g)
    result = ready(n, f'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_{g} WHERE id=%s',
                   (business['chosen'][str(g)],))
    assert result == [(business['chosen'][str(g)], 256, business['payload_checksums'][str(g)])]
    return result

try:
    source = pathlib.Path('/source/pg-partdist-src/sql/replica_move_prepare.sql').read_text()
    r['installed_sql_sha256'] = hashlib.sha256(source.encode()).hexdigest()
    save()
    installed=json.loads((root/'evidence/upgrade-recovery-r150/result.json').read_text())
    assert installed['passed']
    assert installed['source_hashes']['pg-partdist-src/sql/replica_move_prepare.sql']==r['installed_sql_sha256']
    assert {x[0] for x in installed['sql_installed']}==set(ports)
    for g in (102012, 102013):
        item = r['groups'][g] = {}
        item['source_business_before'] = row(g)
        item['target_identities_before'] = sql(47, 'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
        item['first_prepare'] = prepare(g, 'prepare')
        assert item['first_prepare']['stage'] == 'await_target_restart'
        key = item['first_prepare']['detail']['operation_key']
        expected_key = f'move:4:{-2147483648 if g == 102012 else 0}:51:47'
        assert key == expected_key
        item['intent'] = sql(1, 'SELECT to_jsonb(i) FROM partdist.replica_move_intent i WHERE operation_key=%s AND group_id=%s', (key, g))[0][0]
        origin = item['intent']['source_leader']
        assert origin in (3, 51)
        receipt = root/f'node47/pg_raft_learner_baseline.{g}'
        item['receipt_sha256'] = hashlib.sha256(receipt.read_bytes()).hexdigest()
        m = sql(47, 'SELECT partdist.pg_raft_membership_status(%s)', (g,))[0][0]
        assert not m['local_voter'] and m['learners'] == [47] and m['committed_voters'] == [3, 51]
        other = 3 if origin == 51 else 51
        item['transfer_proof'] = ready(origin, 'SELECT partdist.pg_raft_group_verify_replicas(%s)', (g,))[0][0]
        item['transfer'] = ready(origin, 'SELECT partdist.pg_raft_group_transfer_leader(%s,%s,90000)', (g, other))[0][0]
        end = time.monotonic()+600
        while True:
            m = sql(other, 'SELECT partdist.pg_raft_membership_status(%s)', (g,))[0][0]
            if m['role'] == 'leader' and m['last_applied'] == m['journal_commit_index'] == m['last_log_index']:
                break
            assert time.monotonic() < end, 'actual leadership did not transfer'
            time.sleep(3)
        item['retry_different_leader'] = prepare(g, 'new-leader')
        assert item['retry_different_leader']['stage'] == 'await_target_restart'
        restart_target(str(g)+'-learner')
        item['after_restart'] = prepare(g, 'resumed')
        assert item['after_restart']['stage'] == 'learner_ready'
        assert hashlib.sha256(receipt.read_bytes()).hexdigest() == item['receipt_sha256']
        assert sql(1, 'SELECT to_jsonb(i) FROM partdist.replica_move_intent i WHERE operation_key=%s AND group_id=%s', (key, g))[0][0] == item['intent']
        item['target_identities_after'] = sql(47, 'SELECT to_jsonb(i) FROM partdist.shard_identity i ORDER BY global_shard_id')
        assert all(x in item['target_identities_after'] for x in item['target_identities_before'])
        item['joint'] = ready(1, "SELECT partdist.replica_move_member_request(%s,%s,'promote')", (key, g))[0][0]
        item['final'] = ready(1, "SELECT partdist.replica_move_member_request(%s,%s,'promote_final')", (key, g))[0][0]
        assert item['final']['state'] == 'final_committed'
        item['voting_proof'] = ready(leader(g), 'SELECT partdist.pg_raft_group_verify_replicas(%s)', (g,))[0][0]
        assert item['voting_proof']['committed_voters'] == [3, 47, 51]
        item['source_business_after'] = row(g)
        if g == 102013:
            assert row(102012) == r['groups'][102012]['source_business_before']
        save()
    # Configuration checkpoint and complete receipt/prefix recovery on the
    # same two-shard target, using its real installed memberships.
    r['target_memberships_before_restart'] = {g: sql(47, 'SELECT partdist.pg_raft_membership_status(%s)', (g,))[0][0] for g in (0, 102012, 102013)}
    restart_target('two-voter-groups')
    fields = ('generation', 'phase', 'config_index', 'config_term', 'committed_voters',
              'learners', 'configuration_snapshot_index', 'configuration_snapshot_term')
    r['target_memberships_after_restart'] = {}
    for g, before in r['target_memberships_before_restart'].items():
        after = ready(47, 'SELECT partdist.pg_raft_membership_status(%s)', (g,))[0][0]
        assert all(before[k] == after[k] for k in fields)
        assert after['current_term'] >= before['current_term']
        r['target_memberships_after_restart'][g] = after
    for g in (102012, 102013):
        assert ready(leader(g), 'SELECT partdist.pg_raft_group_verify_replicas(%s)', (g,))[0][0]['committed_voters'] == [3, 47, 51]
        assert row(g) == r['groups'][g]['source_business_before']
    r['passed'] = True
    save()
except BaseException as e:
    r['error'] = repr(e)
    save()
    raise
finally:
    if stopped:
        try:
            run(['runuser', '-u', 'postgres', '--', 'env', 'PGPASSFILE='+str(root/'pgpass'),
                 '/work/pg-install/bin/pg_ctl', '-D', str(root/'node47'), '-w', '-t', '60',
                 '-l', str(root/'node47/server.log'), 'start'], 'restore-node47', 90)
        except BaseException as e:
            r['restore_error'] = repr(e)
            save()
    for n in (1, 3, 47, 51):
        p = root/f'node{n}/server.log'
        with p.open('rb') as f:
            f.seek(max(0, p.stat().st_size-200000))
            (out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed': r.get('passed', False), 'evidence': str(out)}))
