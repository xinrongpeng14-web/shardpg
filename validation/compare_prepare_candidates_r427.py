"""Compare the real committed-reader outputs and inspect one original branch.

Only the marked disposable fixture is accepted. SQL connections use read-only
transactions, but this is NOT a physically read-only operation: the normal
production readers can restore in-memory/group state, and prepared_branch_decision
calls verify-and-sync, which can sync files and can repair a missing ParWAL tail.
Prechecks refuse a missing locator or either selected physical record; they do
not remove concurrent-change windows or prove that no physical write occurs.
No SQL installation, business DML, manual decision, or control change is issued.
Differences and all SQL errors are retained, not converted into a passing result.
"""
import collections
import hashlib
import json
import pathlib
import socket
import subprocess
import time
import traceback

import psycopg2

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out = root/'evidence/compare-prepare-candidates-r427'
out.mkdir(exist_ok=False)
ports = {1:18732, 2:18733, 3:18734, 47:18747, 51:18751}
result = {
    'scope': __doc__, 'calls': [], 'groups': {},
    'limitations': [
        'No power-loss, fault-injection, general workload or availability guarantee.',
        'Returned rows are comparisons, not independent evidence of transaction authority.',
        'The ordinary production readers may sync or repair physical state despite SQL READ ONLY.',
        'Prechecks inspect the selected physical records and existing outcome locator, not concurrent changes.',
        'Timing measurements are observations, not a latency guarantee.',
    ],
}
connections = {}


def save():
    temporary = out/'result.tmp'
    temporary.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    temporary.replace(out/'result.json')


def query(node, statement, args=(), *, expected_sqlstate=None):
    step = {'node': node, 'sql': statement, 'args': args, 'at': time.time()}
    result['calls'].append(step)
    save()
    started = time.monotonic()
    try:
        connection = connections.get(node)
        if connection is None or connection.closed:
            connection = psycopg2.connect(
                host='127.0.0.1', port=ports[node], user='postgres', dbname='postgres',
                passfile=str(root/'pgpass'), connect_timeout=20,
                options='-c default_transaction_read_only=on -c statement_timeout=120000 -c lock_timeout=2000',
                application_name='r427-compare-prepare-candidates')
            connection.autocommit = True
            connections[node] = connection
        with connection.cursor() as cursor:
            cursor.execute(statement, args) if args else cursor.execute(statement)
            rows = cursor.fetchall() if cursor.description else None
        if expected_sqlstate is not None:
            raise AssertionError('expected SQLSTATE '+expected_sqlstate+' but query succeeded')
        step['rows'] = rows
        return rows
    except psycopg2.Error as error:
        step['error'] = {'code': error.pgcode, 'message': error.diag.message_primary,
                         'detail': error.diag.message_detail, 'hint': error.diag.message_hint,
                         'context': error.diag.context}
        if expected_sqlstate is None or error.pgcode != expected_sqlstate:
            raise
        return None
    finally:
        step['seconds'] = time.monotonic()-started
        save()


def canonical(row):
    return json.dumps(row, sort_keys=True, ensure_ascii=False, separators=(',', ':'))


def record_order(row):
    return (row[0], row[1], row[2], row[3], canonical(row[4]))


def digest(rows):
    return hashlib.sha256(('\n'.join(canonical(row) for row in rows)+'\n').encode()).hexdigest()


try:
    save()
    # Check SQL registration AND call the C implementation on every running
    # node. Invalid gid must be rejected by the loaded implementation; a
    # missing/old library symbol fails differently and stops the test.
    result['symbol_preflight'] = {}
    running = []
    for node in ports:
        status = subprocess.run(['runuser', '-u', 'postgres', '--', '/work/pg-install/bin/pg_ctl',
                                 '-D', str(root/f'node{node}'), 'status'],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL, timeout=20)
        if status.returncode == 0:
            running.append(node)
        else:
            result.setdefault('stopped_nodes', []).append(node)
    assert set((1,2,3,47)).issubset(running), 'required fixture nodes are not running'
    result['running_fixture_nodes'] = running
    for node in running:
        assert query(node, "SELECT current_setting('transaction_read_only'), current_setting('shardpg.first_shard_coordinator')") == [('on', 'on')]
        endpoint = query(node, "SELECT current_setting('pg_raft.node_id')::integer,current_setting('data_directory')")
        assert endpoint == [(node, str(root/f'node{node}'))], 'port points to another data directory or node identity'
        proc = query(node, "SELECT p.prosrc,p.probin FROM pg_proc p JOIN pg_namespace n ON n.oid=p.pronamespace WHERE n.nspname='partdist' AND p.oid=to_regprocedure('partdist.pg_raft_group_committed_prepare_candidates(bigint,bigint,bigint)')")
        assert len(proc) == 1 and proc[0][0] == 'pg_raft_group_committed_prepare_candidates'
        query(node, 'SELECT count(*) FROM partdist.pg_raft_group_committed_prepare_candidates(0,0,0)', expected_sqlstate='22023')
        result['symbol_preflight'][node] = {'prosrc':proc[0][0], 'probin':proc[0][1], 'loaded_call_rejected_invalid_group':True}
        save()
    definition = query(47, "SELECT pg_get_functiondef(to_regprocedure('partdist.prepared_branch_decision(oid,bigint,bigint)'))")[0][0]
    assert 'pg_raft_group_committed_prepare_candidates' in definition
    result['prepared_branch_uses_candidate_function'] = True
    predicate = '(flags=8 AND info=1) OR (flags=2 AND (info & 112)=16)'
    datasets = {}
    for group in (102012, 102013):
        boundary = query(47, 'SELECT partdist.pg_raft_group_committed_plsn(%s)', (group,))[0][0]
        assert boundary and boundary > 0
        item = result['groups'][group] = {'committed_physical_boundary':boundary}
        save()
        old = query(47, 'SELECT plsn,info,flags,record_hex,descriptor FROM partdist.pg_raft_group_committed_records(%s,0,%s) WHERE '+predicate+' ORDER BY plsn,info,flags,record_hex,descriptor::text', (group,boundary))
        new = query(47, 'SELECT plsn,info,flags,record_hex,descriptor FROM partdist.pg_raft_group_committed_prepare_candidates(%s,0,%s) WHERE '+predicate+' ORDER BY plsn,info,flags,record_hex,descriptor::text', (group,boundary))
        # The canonical JSON rendering includes full descriptor and hex; sort
        # in Python again so duplicate tuples are compared as a multiset.
        old = sorted(old, key=record_order)
        new = sorted(new, key=record_order)
        item.update({'old_rows':old, 'new_rows':new, 'old_count':len(old), 'new_count':len(new),
                     'old_sha256':digest(old), 'new_sha256':digest(new),
                     'same_multiset':collections.Counter(map(canonical,old)) == collections.Counter(map(canonical,new)),
                     'same_ordered_rows':old == new})
        save()
        assert item['same_multiset'] and item['same_ordered_rows'], 'committed reader outputs differ for group '+str(group)
        datasets[group] = new
    # The known original branch belongs to node47 local OID 27054. Require its
    # current identity and positive existing locator before invoking the
    # production function, whose missing-locator path can reindex outcomes.
    identity = query(47, 'SELECT global_shard_id::bigint FROM partdist.shard_identity WHERE local_oid=27054::oid')
    assert len(identity) == 1 and identity[0][0] in datasets
    group = identity[0][0]
    locator = query(47, 'SELECT verdict,commit_ts,decided_plsn FROM partdist.dtx_outcome WHERE coord_gsid=102012 AND dtxid=155652')
    assert len(locator) == 1 and locator[0][0:2] == (1,4400024) and locator[0][2] > 0
    markers = query(47, 'SELECT plsn,descriptor,record_hex FROM partdist.pg_raft_group_committed_prepare_candidates(%s,0,%s) WHERE flags=2 AND (info & 112)=16 AND partdist.marker_branch_matches(decode(record_hex,\'hex\'),81920,4400023,0) ORDER BY plsn', (group,result['groups'][group]['committed_physical_boundary']))
    assert markers
    marker_keys = {canonical(row) for row in markers}
    assert len(marker_keys) == 1, 'ambiguous matching branch marker; no production lookup attempted'
    marker_plsn, marker_descriptor, marker_hex = markers[0]
    writer = int(marker_descriptor['gxid'])
    assert writer > 0
    prepares = [row for row in datasets[group] if row[1] == 1 and row[2] == 8 and
                int(row[4].get('gxid', 0)) == writer and row[0] < marker_plsn]
    assert prepares
    last_plsn = max(row[0] for row in prepares)
    latest = [row for row in prepares if row[0] == last_plsn]
    assert len({canonical(row) for row in latest}) == 1, 'conflicting PREPARE aliases; no production lookup attempted'
    prepare = latest[0]
    for plsn, info, flags, record_hex, descriptor in (
        prepare, (marker_plsn, int(marker_descriptor['info']), int(marker_descriptor['flags']), marker_hex, marker_descriptor)):
        physical = query(47, 'SELECT orig_lsn=%s::pg_lsn,rmid,info,flags,gxid,data FROM partdist.partwal_read_record(%s::oid,%s)',
                         (descriptor['orig_lsn'],27054,plsn))
        assert len(physical) == 1 and physical[0][0] is True and physical[0][5] is not None
        orig_matches,rmid,pinfo,pflags,gxid,data = physical[0]
        assert (orig_matches,rmid,pinfo,pflags,gxid,bytes(data).hex()) == (
            True, int(descriptor['rmid']), info, flags, writer, record_hex.lower())
    result['branch_preflight'] = {'local_oid':27054, 'group':group, 'sxid':81920, 'start_ts':4400023,
                                  'physical_writer':writer, 'prepare_plsn':last_plsn,
                                  'marker_plsn':marker_plsn, 'outcome_locator':locator}
    save()
    result['branch_observations'] = []
    for attempt in range(3):
        branch = query(47, 'SELECT * FROM partdist.prepared_branch_decision(27054::oid,81920,4400023)')
        elapsed = result['calls'][-1]['seconds']
        assert len(branch) == 1 and branch[0][0] == 155652 and branch[0][1] == 102012 and branch[0][2] == writer and branch[0][3:] == (1,4400024)
        decision = query(47, 'SELECT * FROM partdist.dtx_peek(102012,155652)')
        assert decision == [(1,4400024)]
        result['branch_observations'].append({'attempt':attempt+1, 'branch':branch, 'branch_seconds':elapsed,
                                               'decision':decision, 'decision_seconds':result['calls'][-1]['seconds']})
        save()
    result['passed'] = True
except BaseException as error:
    result['error'] = repr(error)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    save()
    for connection in connections.values():
        connection.close()
print(json.dumps({'passed':result.get('passed',False),'evidence':str(out)}))
