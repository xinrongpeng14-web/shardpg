"""Recover the exact retained duplicate command from r64 without rewriting committed RDL history; verify the ordinary restart path with durable ParWAL proposal deduplication."""
import hashlib, json, pathlib, socket, subprocess, time
import psycopg2

root = pathlib.Path('/work/scale-e2e-v8'); pg = '/work/pg-install/bin'
assert socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root / 'evidence/onboarding-admission-r44/result.json').read_text())['passed']
out = root / 'evidence/upgrade-data-membership-r66'; out.mkdir(exist_ok=False)
ports = {1:18732, 2:18733, 3:18734, 47:18747, 49:18749, 51:18751, 57:18757}
admitted = [1, 2, 3, 49, 51, 57]
groups = {2:[102010,102012], 3:[102011,102013]}
source = pathlib.Path('/work/pg-raft-src-r66-parwal-dedup')
r = {'scope': __doc__, 'steps': []}
prior = json.loads((root / 'evidence/upgrade-decision-replay-r58/result.json').read_text())
assert prior['passed']
assert json.loads((root/'evidence/learner-storage-r54-r3/result.json').read_text())['passed']
r['previous_r58_passed'] = prior.get('passed', False)
r['previous_r58_error'] = str(prior.get('error', ''))[:1000]

def save():
    (out / 'result.json').write_text(json.dumps(r, indent=2, default=str))

def sql(n, query, args=(), autocommit=True):
    c = psycopg2.connect(host='127.0.0.1', port=ports[n], user='postgres', dbname='postgres',
        passfile=str(root / ('node47.pgpass' if n == 47 else 'pgpass')), connect_timeout=15,
        options='-c statement_timeout=45000 -c lock_timeout=2000', application_name='r66-upgrade-verifier')
    c.autocommit = autocommit
    try:
        with c.cursor() as q:
            q.execute(query, args)
            return q.fetchall() if q.description else None
    finally:
        c.close()

def run(args, label, postgres=False):
    start = time.monotonic()
    p = subprocess.run((['runuser','-u','postgres','--'] if postgres else []) + args,
                       capture_output=True, text=True, timeout=180)
    (out / (label + '.log')).write_text(p.stdout + p.stderr)
    r['steps'].append({'label':label,'code':p.returncode,'seconds':time.monotonic()-start}); save()
    assert p.returncode == 0, label
    return p.stdout

def ctl(n, action):
    run(['env','PGPASSFILE='+str(root / ('node47.pgpass' if n == 47 else 'pgpass')),
         pg+'/pg_ctl','-D',str(root / f'node{n}'),'-w','-t','60'] +
        (['-m','fast','stop'] if action == 'stop' else ['-l',str(root / f'node{n}/server.log'),'start']),
        action+'-'+str(n), True)

try:
    admission = json.loads((root/'evidence/data-learner-admission-r61-r2/result.json').read_text()); assert admission['passed']
    assert json.loads((root/'evidence/data-learner-readiness-r63/result.json').read_text())['passed']
    race = json.loads((root/'evidence/transition-cancel-r61/result.json').read_text()); assert race['passed']
    failure = json.loads((root/'evidence/upgrade-learner-admission-r60/result.json').read_text()); assert 'did not converge' in failure['error']
    r['r64_failure'] = json.loads((root/'evidence/upgrade-data-membership-r64/result.json').read_text()); assert 'did not converge' in r['r64_failure']['error']
    r['race_test'] = race; r['preserved_restart_failure'] = failure
    already_stopped = all(not (root/f'node{n}/postmaster.pid').exists() for n in ports)
    assert already_stopped
    stopped=json.loads((root/'evidence/quiesce-r66/result.json').read_text());assert stopped['passed']
    r['prepared_before']=stopped['prepared']; assert all(not v for v in r['prepared_before'].values())
    r['before']=failure['memberships'];r['stop_evidence']=stopped
    r['source_hashes'] = {}
    for name in ['src/raft_consensus.c','src/raft_learner_stage.c','include/raft_learner_stage.h','sql/data_learner_stage.sql','src/raft_data_prefix.c','include/raft_data_prefix.h','src/raft_durable_log.c','src/raft_node_identity_rdl.c','src/raft_control_membership.c','include/raft_control_membership.h',
                 'sql/pg_raft--1.0.sql','sql/data_group_admission.sql','sql/data_prefix.sql','sql/data_learner_import.sql','sql/data_learner_baseline.sql','sql/data_learner_admission.sql','sql/data_learner_readiness.sql','sql/data_membership.sql']:
        data = (pathlib.Path('/source/pg-raft-src') / name).read_bytes()
        assert data == (source / name).read_bytes(), name
        r['source_hashes'][name] = hashlib.sha256(data).hexdigest()
    save()
    if not already_stopped:
        for n in ports:
            ctl(n,'stop')
    r['offline_control'] = {n:json.loads(run(['/work/inspect-control-config-r40',str(root / f'node{n}'),'153'],
                                            'offline-control-'+str(n))) for n in admitted}
    assert all(v['phase'] == 1 and v['config_index'] == 153 for v in r['offline_control'].values())
    run(['make','-C',str(source),'install','PG_CONFIG='+pg+'/pg_config'],'install-r66')
    for n in ports:
        ctl(n,'start')
    code = pathlib.Path('/source/pg-raft-src/sql/data_group_admission.sql').read_text()
    for n in ports:
        sql(n,"BEGIN; SET LOCAL citus.enable_ddl_propagation=off; "+pathlib.Path('/source/pg-partdist-src/sql/decision_projection_replay.sql').read_text()+" COMMIT;")
        # Extension function definitions only; settings local to the fixed SQL.
        sql(n,code)
        sql(n,pathlib.Path('/source/pg-raft-src/sql/data_prefix.sql').read_text())
        sql(n,pathlib.Path('/source/pg-raft-src/sql/data_learner_stage.sql').read_text())
        sql(n,pathlib.Path('/source/pg-raft-src/sql/data_learner_import.sql').read_text())
        sql(n,pathlib.Path('/source/pg-raft-src/sql/data_learner_baseline.sql').read_text())
        sql(n,pathlib.Path('/source/pg-raft-src/sql/data_learner_admission.sql').read_text())
        sql(n,pathlib.Path('/source/pg-raft-src/sql/data_learner_readiness.sql').read_text())
        sql(n,pathlib.Path('/source/pg-raft-src/sql/data_membership.sql').read_text())
        sql(n,"BEGIN; SET LOCAL citus.enable_ddl_propagation=off; "+pathlib.Path('/source/pg-partdist-src/sql/learner_baseline.sql').read_text()+" COMMIT;")
    deadline = time.monotonic() + 300
    stable_since = None
    while True:
        try:
            m = {str(n)+':'+str(g):sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0]
                 for n in admitted for g in [0]+groups.get(n,[])}
            control = [m[str(n)+':0'] for n in admitted]
            good = all(x and x['role'] in ('leader','follower') and
                       x['journal_commit_index'] == x['last_applied'] == x['last_log_index'] for x in m.values())
            good = good and sum(x['role'] == 'leader' for x in control) == 1
            good = good and len({x['journal_commit_index'] for x in control}) == 1
            good = good and all(x['committed_voters'] == [1,2,3] for x in control)
            good = good and all(m[f'{n}:{g}']['committed_voters'] == [n] and
                               m[f'{n}:{g}']['role'] == 'leader' for n,gs in groups.items() for g in gs)
            r['memberships'] = m; r.pop('transient_error',None)
        except psycopg2.Error as e:
            good = False; r['transient_error'] = {'code':e.pgcode,'message':e.diag.message_primary}
        save()
        if good:
            if stable_since is None:
                stable_since = time.monotonic()
            if time.monotonic() - stable_since >= 20:
                break
        else:
            stable_since = None
        assert time.monotonic() < deadline, 'cluster did not converge before deadline; see memberships in result.json'
        time.sleep(3)
    old = json.loads((root / 'evidence/control-membership-r36/result.json').read_text())
    request = old['requests']['promote']
    legacy = sql(1,'SELECT partdist.pg_raft_control_membership_request_status(%s::uuid)',(request,))[0][0]
    generic = sql(1,'SELECT partdist.pg_raft_group_membership_request_status(0,%s::uuid)',(request,))[0][0]
    assert legacy == generic and generic['state'] == 'final_committed'
    r['control_request'] = generic
    r['data_requests'] = {}
    for n,gs in groups.items():
        for g in gs:
            value = sql(n,'SELECT partdist.pg_raft_group_membership_request_status(%s,%s::uuid)',(g,request))[0][0]
            assert value['group_id'] == g and value['generation'] == g+1 and value['state'] == 'not_observed_locally'
            r['data_requests'][str(g)] = value
    r['vacu_prepared'] = {n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)",autocommit=False)[0] for n in ports}
    assert all(v == ('on',0) for v in r['vacu_prepared'].values())
    r['learner']=sql(3,'SELECT partdist.pg_raft_membership_status(102012)')[0][0]
    assert r['learner']['committed_voters']==[2] and r['learner']['learners']==[3] and not r['learner']['local_voter']
    assert hashlib.sha256((root/'node3/pg_raft_learner_baseline.102012').read_bytes()).hexdigest()==admission['receipt_hash']
    r['passed'] = True; save()
    print(json.dumps({'passed':True,'groups':groups,'evidence':str(out)}))
except BaseException as e:
    r['error'] = repr(e); save()
    for n in ports:
        (out / f'failure-node{n}.log').write_bytes((root / f'node{n}/server.log').read_bytes()[-100000:])
    raise
