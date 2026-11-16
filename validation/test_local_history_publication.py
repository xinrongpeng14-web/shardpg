"""Actual allocation/RLI publication on a Citus-created empty shard.

Business VACU settings are retained. No SQL metadata, RLI, peers, votes or
progress are forged. An unavailable native Citus creation path is a recorded
setup/product blocker, never a reason to manufacture the placement.
"""
import ctypes
import hashlib
import json
import os
from pathlib import Path
import re
import socket
import subprocess
import time
import uuid

import psycopg2

ROOT = Path('/work/scale-e2e-v8/normal-current-afa936b')
RUNTIME = ROOT / 'runtime'
NAME = os.environ.get('SHARDPG_HISTORY_RUN', 'local-history-r1')
assert re.fullmatch(r'local-history-r[0-9]+', NAME)
OUT = ROOT / 'evidence' / NAME
DATA = {n: ROOT / f'cluster/control-bootstrap-r2/node{n}' for n in (1, 2, 3)}
DATA.update({n: ROOT / f'admission/node{n}' for n in (79, 80)})
PORTS = {1: 19371, 2: 19372, 3: 19373, 79: 19379, 80: 19380}
assert socket.gethostname() == '118ac2a4668c' and os.geteuid() == 999
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not OUT.exists()
assert ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0
OUT.mkdir()
WORK = ROOT / 'managed-database-onboarding'
REQUESTS = json.loads((WORK / 'requests.json').read_text())['requests']
REQUESTS['80'] = json.loads((WORK / 'node80-request.json').read_text())['request']
intent = WORK / 'local-history-request.json'
if not intent.exists():
    with intent.open('x') as file:
        json.dump({'request': str(uuid.uuid4()), 'missing': str(uuid.uuid4())}, file)
INTENT = json.loads(intent.read_text())
ENV = dict(os.environ, PGPASSFILE=str(ROOT / 'admission/pgpass'))
RESULT = {'passed': False, 'commands': [], 'queries': [], 'checks': {}, 'cleanup': [], 'phase': 'startup'}
ATTEMPTED = set()


def save():
    temporary = OUT / 'result.tmp'
    temporary.write_text(json.dumps(RESULT, indent=2, default=str))
    temporary.replace(OUT / 'result.json')


def ctl(node, action, label):
    ATTEMPTED.add(node)
    args = [str(RUNTIME / 'bin/pg_ctl'), '-D', str(DATA[node]), '-w', '-t', '30']
    args += ['-l', str(OUT / f'{label}-server.log'), 'start'] if action == 'start' else ['-m', 'fast', 'stop']
    item = {'label': label, 'args': args}
    RESULT['commands'].append(item); save()
    with (OUT / f'{label}.log').open('x') as log:
        child = subprocess.run(args, stdout=log, stderr=subprocess.STDOUT, env=ENV, timeout=40)
    item['code'] = child.returncode; save()
    assert child.returncode == 0, label


def query(node, sql, args=None):
    item = {'node': node, 'sql': sql, 'args': args}
    RESULT['queries'].append(item); save()
    conn = psycopg2.connect(host='127.0.0.1', port=PORTS[node], user='postgres', dbname='postgres',
        passfile=str(ROOT / 'admission/pgpass'), connect_timeout=5,
        options='-c statement_timeout=60000 -c citus.shard_count=1', application_name='test-local-history-publication')
    conn.autocommit = True
    try:
        with conn.cursor() as cur:
            cur.execute(sql, args)
            item['rows'] = cur.fetchall() if cur.description else None
            return item['rows']
    except psycopg2.Error as error:
        item['error'] = {'sqlstate': error.pgcode, 'message': error.diag.message_primary,
                         'detail': error.diag.message_detail, 'hint': error.diag.message_hint}
        raise
    finally:
        conn.close(); save()


def elected(label):
    end = time.monotonic() + 60
    while True:
        states = {n: query(n, 'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in DATA}
        leaders = [n for n, state in states.items() if state and state['role'] == 'leader']
        if len(leaders) == 1 and all(state and state['phase'] == 'stable' and
                state['committed_voters'] == [1, 2, 3, 79, 80] for state in states.values()):
            leader = leaders[0]
            if query(leader, 'SELECT partdist.pg_raft_group_read_barrier(0,%s)', (states[leader]['current_term'],))[0][0] > 0:
                RESULT['checks'][label] = states; save(); return leader
        assert time.monotonic() < end, states
        time.sleep(.2)


try:
    RESULT['source_sha256'] = {f: hashlib.sha256((Path('/source') / f).read_bytes()).hexdigest()
        for f in ['pg-raft-src/src/raft_consensus.c', 'pg-raft-src/src/raft_local_incarnation.c',
                  'pg-raft-src/sql/local_history.sql', 'validation/test_local_history_publication.py']}
    for node in DATA:
        ctl(node, 'start', f'initial-{node}')
        query(node, 'SET citus.enable_ddl_propagation=off; ' + Path('/source/pg-raft-src/sql/local_history.sql').read_text())
        proof = query(node, 'SELECT partdist.pg_raft_database_binding(%s::uuid)', (REQUESTS[str(node)],))[0][0]
        RESULT['checks'][f'initial_binding_{node}'] = proof
    leader = elected('initial_fresh_majority')
    RESULT['phase'] = 'negative_requests'
    before = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in DATA[80].glob('pg_raft_local_incarnation.*')}
    for sql, args in [
        ('SELECT partdist.pg_raft_local_history_probe(%s::uuid)', (INTENT['missing'],)),
        ('SELECT partdist.pg_raft_group_stage_allocated(99887766,%s::uuid)', (INTENT['missing'],)),
    ]:
        try:
            query(80, sql, args)
            raise AssertionError('unallocated/absent history was accepted')
        except psycopg2.Error as error:
            assert error.pgcode == '55000', error
    after = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in DATA[80].glob('pg_raft_local_incarnation.*')}
    assert before == after
    RESULT['checks']['missing_requests_no_history_mutation'] = True
    RESULT['phase'] = 'native_citus_empty_shard'
    query(1, 'CREATE TABLE IF NOT EXISTS public.shardpg_history_empty(k bigint PRIMARY KEY, v text)')
    distributed = query(1, "SELECT EXISTS(SELECT 1 FROM pg_dist_partition WHERE logicalrelid='public.shardpg_history_empty'::regclass)")[0][0]
    if not distributed:
        query(1, "SELECT create_distributed_table('public.shardpg_history_empty','k',colocate_with=>'none')")
    rows = query(1, "SELECT s.shardid,m.node_id FROM pg_dist_shard s JOIN pg_dist_placement p USING(shardid) "
        "JOIN pg_dist_node n ON n.groupid=p.groupid JOIN partdist.node_map m ON m.hostname=n.nodename AND m.port=n.nodeport "
        "WHERE s.logicalrelid='public.shardpg_history_empty'::regclass AND p.shardstate=1 AND n.noderole='primary'")
    assert len(rows) == 1, rows
    gid, target = rows[0]
    assert target in DATA and target != 1
    RESULT['checks']['actual_placement'] = {'group': gid, 'node': target}; save()
    RESULT['phase'] = 'committed_allocation'
    leader = elected('before_allocation')
    allocation = query(leader, 'SELECT partdist.pg_raft_request_group_allocation(%s,%s,%s::uuid)', (gid, target, INTENT['request']))[0][0]
    assert allocation['state'] == 'control_committed', allocation
    end = time.monotonic() + 45
    while True:
        status = query(target, 'SELECT partdist.pg_raft_group_allocation_status(%s,%s,%s::uuid)', (gid, target, INTENT['request']))[0][0]
        if status['state'] == 'committed_projected': break
        assert time.monotonic() < end, status
        query(leader, 'SELECT partdist.pg_raft_control_catchup(%s)', (target,))
        time.sleep(.2)
    RESULT['phase'] = 'anchored_staging'
    staged = query(target, 'SELECT partdist.pg_raft_group_stage_allocated(%s,%s::uuid)', (gid, INTENT['request']))[0][0]
    assert staged['state'] == 'staged_nonvoting' and staged['control_anchored'] and not staged['voting_granted'] and not staged['data_ready']
    assert query(target, 'SELECT partdist.pg_raft_group_stage_allocated(%s,%s::uuid)', (gid, INTENT['request']))[0][0] == staged
    anchor = query(leader, 'SELECT partdist.pg_raft_control_anchor_local_history(%s,%s::uuid)', (target, INTENT['request']))[0][0]
    assert anchor['state'] == 'control_committed'
    RESULT['checks']['stage'] = staged; RESULT['checks']['anchor'] = anchor
    for node in reversed(DATA): ctl(node, 'stop', f'before-restart-{node}')
    for node in DATA: ctl(node, 'start', f'restart-{node}')
    leader = elected('after_restart')
    assert query(target, 'SELECT partdist.pg_raft_group_stage_allocated(%s,%s::uuid)', (gid, INTENT['request']))[0][0] == staged
    assert query(leader, 'SELECT partdist.pg_raft_control_anchor_local_history(%s,%s::uuid)', (target, INTENT['request']))[0][0] == anchor
    assert query(target, 'SELECT partdist.pg_raft_database_binding(%s::uuid)', (REQUESTS[str(target)],))[0][0] == RESULT['checks'][f'initial_binding_{target}']
    assert query(1, 'SELECT count(*) FROM public.shardpg_history_empty') == [(0,)]
    assert not (DATA[target] / f'pg_raft_hardstate.{gid}').exists()
    RESULT['checks']['no_data_vote_or_storage_created_by_staging'] = True
    RESULT['passed'] = True
except BaseException as error:
    RESULT['error'] = repr(error)
    # Observe the genuine failed DDL outcome; never repair it by deleting
    # metadata, resolving transactions manually, or switching VACU off.
    RESULT['post_failure'] = {}
    for node in ATTEMPTED:
        try:
            RESULT['post_failure'][str(node)] = query(node,
                "SELECT jsonb_build_object('prepared',(SELECT count(*) FROM pg_prepared_xacts),"
                "'pending',partdist.dtx_pending_count(),'coordinator_pending',(SELECT count(*) FROM partdist.dtx_coord_tx),"
                "'first_shard_coordinator',current_setting('shardpg.first_shard_coordinator'))")[0][0]
        except BaseException as observation_error:
            RESULT['post_failure'][str(node)] = {'observation_error': repr(observation_error)}
    raise
finally:
    for node in sorted(ATTEMPTED, reverse=True):
        if not (DATA[node] / 'postmaster.pid').exists(): continue
        try:
            ctl(node, 'stop', f'cleanup-{node}')
        except BaseException as error:
            RESULT['cleanup'].append({'node': node, 'error': repr(error)})
            process = subprocess.run([str(RUNTIME / 'bin/pg_ctl'), '-D', str(DATA[node]), '-m', 'immediate', '-w', '-t', '15', 'stop'], stdout=subprocess.PIPE, stderr=subprocess.STDOUT, timeout=20)
            (OUT / f'cleanup-immediate-{node}.log').write_bytes(process.stdout)
    end = time.monotonic() + 5
    while time.monotonic() < end:
        try: pid, status = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError: break
        if not pid: time.sleep(.05)
    RESULT['all_postmasters_stopped'] = all(not (p / 'postmaster.pid').exists() for p in DATA.values()); save()
print(json.dumps({'passed': RESULT['passed'], 'phase': RESULT['phase'], 'evidence': str(OUT)}))
