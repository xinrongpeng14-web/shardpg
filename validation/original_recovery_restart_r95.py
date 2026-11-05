"""Normal stop/start after actual original baseline replay, then all-voter proof and product route retries. Not business migration or power-loss verification."""
import hashlib
import json
import pathlib
import socket
import subprocess
import time

import psycopg2

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior = json.loads((root/'evidence/original-replica-recovery-r95/result.json').read_text())
assert prior['passed']
out = root/'evidence/original-recovery-restart-r95'
out.mkdir(exist_ok=False)
ports = {1:18732, 2:18733, 3:18734, 47:18747, 49:18749, 51:18751, 57:18757}
result = {'scope':__doc__, 'request':prior['request'], 'calls':[], 'steps':[]}
stopped = set()

def save():
    (out/'result.json').write_text(json.dumps(result, indent=2, default=str))

def sql(node, statement, args=()):
    call = {'node':node, 'sql':statement, 'args':args, 'at':time.time()}
    result['calls'].append(call)
    save()
    conn = None
    try:
        conn = psycopg2.connect(host='127.0.0.1', port=ports[node], user='postgres', dbname='postgres',
            passfile=str(root/('node47.pgpass' if node == 47 else 'pgpass')), connect_timeout=10,
            options='-c statement_timeout=300000 -c lock_timeout=2000', application_name='r95-recovery-restart')
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(statement, args) if args else cur.execute(statement)
            call['result'] = cur.fetchall() if cur.description else None
            return call['result']
    except psycopg2.Error as exc:
        call['error'] = {'code':exc.pgcode, 'message':exc.diag.message_primary,
                         'detail':exc.diag.message_detail, 'hint':exc.diag.message_hint}
        raise
    finally:
        if conn:
            conn.close()
        call['seconds'] = time.time()-call['at']
        save()

def ctl(node, action):
    command = ['runuser','-u','postgres','--','env',
        'PGPASSFILE='+str(root/('node47.pgpass' if node == 47 else 'pgpass')),
        '/work/pg-install/bin/pg_ctl','-D',str(root/f'node{node}'),'-w','-t','60']
    command += ['-m','fast','stop'] if action == 'stop' else ['-l',str(root/f'node{node}/server.log'),'start']
    run = subprocess.run(command, capture_output=True, text=True, timeout=75)
    label = f'{len(result["steps"])}-{action}-{node}'
    (out/(label+'.log')).write_text(run.stdout+run.stderr)
    result['steps'].append({'command':command, 'code':run.returncode})
    save()
    assert run.returncode == 0, label
    if action == 'stop':
        stopped.add(node)
    else:
        stopped.discard(node)

def retry(node, statement, args=()):
    deadline = time.monotonic()+600
    while True:
        try:
            return sql(node, statement, args)
        except psycopg2.Error as exc:
            if exc.pgcode not in ('55000','55P03','57014','08006','08001'):
                raise
        assert time.monotonic() < deadline, 'stage did not converge: '+statement
        time.sleep(3)

def prove(group):
    deadline = time.monotonic()+600
    while True:
        states = {n:sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(group,))[0][0] for n in (3,49)}
        leaders = [n for n,s in states.items() if s['role'] == 'leader']
        assert all(s['committed_voters']==[3,49] and not s['learners'] and
                   s['config_index']==(198 if group==102012 else 106) for s in states.values())
        if len(leaders)==1:
            try:
                proof = sql(leaders[0],'SELECT partdist.pg_raft_group_verify_replicas(%s)',(group,))[0][0]
                assert proof['state']=='voting_replicas_verified'
                return proof
            except psycopg2.Error as exc:
                if exc.pgcode not in ('55000','55P03','57014'):
                    raise
        assert time.monotonic()<deadline, 'post-restart replica proof unavailable'
        time.sleep(3)

try:
    result['prepared_before'] = {n:sql(n,'SELECT gid FROM pg_prepared_xacts') for n in ports}
    assert all(not rows for rows in result['prepared_before'].values())
    result['rli_before'] = sql(3,'SELECT partdist.pg_raft_local_incarnation_status(102013)')
    result['baseline_before'] = sql(3,'SELECT partdist.shard_baseline_status(26233::oid)')[0][0]
    assert result['baseline_before']['state']=='complete' and result['baseline_before']['baseline_durable'] is True
    for n in ports:
        ctl(n,'stop')
    # Record exact historical files while no fixture writer exists. They are
    # evidence, never copied back into PGDATA to "repair" the test.
    result['stopped_journal_hashes'] = {
        f'{n}:{g}':hashlib.sha256((root/f'node{n}/pg_raft_durable_log.{g}').read_bytes()).hexdigest()
        for n in (3,49) for g in (102012,102013)}
    save()
    for n in (1,2,49,3,47,51,57):
        ctl(n,'start')
    result['proofs'] = {g:prove(g) for g in (102012,102013)}
    result['restore_retry'] = retry(3,'SELECT partdist.restore_original_replica(102013,%s::uuid,90000)',(prior['request'],))[0][0]
    assert result['restore_retry']['baseline_plan']==prior['restored']['baseline_plan']
    result['rli_after'] = sql(3,'SELECT partdist.pg_raft_local_incarnation_status(102013)')
    assert result['rli_after']==result['rli_before']
    result['routes'] = {g:retry(1,'SELECT * FROM shardpg.sync_replica_route(%s)',(g,)) for g in (102012,102013)}
    result['route_retries'] = {g:retry(1,'SELECT * FROM shardpg.sync_replica_route(%s)',(g,)) for g in (102012,102013)}
    result['vacu_prepared'] = {n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports}
    assert all(v==('on',0) for v in result['vacu_prepared'].values())
    result['passed'] = True
    save()
    print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as exc:
    result['error'] = repr(exc)
    save()
    for n in ports:
        (out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-180000:])
    raise
finally:
    for n in list(stopped):
        ctl(n,'start')
