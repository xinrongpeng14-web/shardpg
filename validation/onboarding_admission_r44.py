"""Install onboarding admission code and resume existing operations without changing their identity."""
import json, pathlib, socket, time
import psycopg2

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out = root / 'evidence' / 'onboarding-admission-r44'
out.mkdir(exist_ok=False)
ports = {1:18732, 2:18733, 3:18734, 47:18747, 49:18749, 51:18751, 57:18757}
operations = ['d41029e3-7c55-471e-9e2c-fdc6e418ec9d', 'a3787aeb-01c9-43d6-9702-afa1ff39639a']
r = {'scope': __doc__, 'calls': [], 'installed': []}

def save():
    (out / 'result.json').write_text(json.dumps(r, indent=2, default=str))

def connect(n, autocommit=True):
    c = psycopg2.connect(host='127.0.0.1', port=ports[n], user='postgres', dbname='postgres',
        passfile=str(root / ('node47.pgpass' if n == 47 else 'pgpass')), connect_timeout=15,
        options='-c statement_timeout=60000 -c lock_timeout=2000', application_name='r44-onboarding-admission')
    c.autocommit = autocommit
    return c

def sql(n, query, args=(), autocommit=True):
    c = connect(n, autocommit)
    item = {'node': n, 'query': query, 'args': args}
    start = time.monotonic()
    try:
        with c.cursor() as q:
            q.execute(query, args)
            item['result'] = q.fetchall() if q.description else None
            return item['result']
    except psycopg2.Error as e:
        item['error'] = {'code': e.pgcode, 'message': e.diag.message_primary,
                         'detail': e.diag.message_detail, 'hint': e.diag.message_hint}
        raise
    finally:
        c.close()
        item['seconds'] = time.monotonic() - start
        r['calls'].append(item)
        save()

identity_query = '''SELECT shard_id,operation_id::text,allocation_request::text,
    placement_node,placement_host,placement_port,control_index
    FROM partdist.shardpg_onboarding_shard ORDER BY shard_id'''

try:
    assert sql(2, 'SELECT count(*) FROM pg_prepared_xacts', autocommit=False) == [(0,)]
    r['identities_before'] = sql(1, identity_query, autocommit=False)
    code = pathlib.Path('/source/pg-partdist-src/sql/onboarding_prepare.sql').read_text()
    (out / 'installed-onboarding.sql').write_text(code)
    for n in ports:
        c = connect(n)
        try:
            with c.cursor() as q:
                # Fixed extension/schema installation only. Neither operation
                # resumes nor business transactions use this exception.
                q.execute('SET shardpg.first_shard_coordinator=off')
                q.execute('SET citus.enable_ddl_propagation=off')
                q.execute(code)
                q.execute('RESET shardpg.first_shard_coordinator')
                q.execute("SELECT current_setting('shardpg.first_shard_coordinator')")
                assert q.fetchone() == ('on',)
            r['installed'].append(n)
            save()
        finally:
            c.close()
    for operation in operations:
        deadline = time.monotonic() + 240
        while True:
            value = sql(1, 'SELECT partdist.shardpg_onboarding_resume(%s::uuid)', (operation,))[0][0]
            if value['state'] == 'awaiting_membership':
                break
            assert time.monotonic() < deadline, value
            time.sleep(2)
        again = sql(1, 'SELECT partdist.shardpg_onboarding_resume(%s::uuid)', (operation,))[0][0]
        assert again['state'] == 'awaiting_membership' and again['operation_id'] == operation
    r['identities_after'] = sql(1, identity_query, autocommit=False)
    assert r['identities_after'] == r['identities_before']
    r['stages'] = sql(1, 'SELECT shard_id,stage,outcome FROM partdist.shardpg_onboarding_shard ORDER BY shard_id', autocommit=False)
    assert len(r['stages']) == 4 and all(row[1:] == ('placement_admitted', 'confirmed') for row in r['stages'])
    r['vacu'] = {n: sql(n, "SELECT current_setting('shardpg.first_shard_coordinator')", autocommit=False)[0][0] for n in ports}
    assert set(r['vacu'].values()) == {'on'}
    r['passed'] = True
    save()
    print(json.dumps({'passed': True, 'stages': r['stages'], 'evidence': str(out)}))
except BaseException as e:
    r['error'] = repr(e)
    save()
    for n in ports:
        (out / f'failure-node{n}.log').write_bytes((root / f'node{n}' / 'server.log').read_bytes()[-100000:])
    raise
