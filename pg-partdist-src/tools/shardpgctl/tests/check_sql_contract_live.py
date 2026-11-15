"""Read-only SQL-contract check for the explicitly marked disposable fixture.

This is a manually invoked integration check, not part of unittest discovery.
It performs no membership or business operation.  Real catalog snapshots are
compared across six fixture nodes; r461's recorded pre-alignment function
definitions are used only as captured-input regression cases, not installed.
Agreement does not establish the ABI of already loaded libraries.
"""
import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import socket
import time
import traceback

import psycopg2

ROOT = Path('/work/scale-e2e-v8')
OUT = ROOT / 'evidence/sql-contract-catalog-r526'
SOURCE = Path('/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py')
OLD = Path('/source/validation/evidence_legacy_newnode_r462/diff-newnode-sql-r461')
NODES = ((1, 18732), (2, 18733), (3, 18734), (47, 18747), (64, 18764), (65, 18765))
assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not OUT.exists()
spec = importlib.util.spec_from_file_location('shardpgctl_live', SOURCE)
cli = importlib.util.module_from_spec(spec)
spec.loader.exec_module(cli)
OUT.mkdir()
result = {'scope': __doc__, 'started': time.time(), 'nodes': {}, 'regression': {},
          'cli_sha256': hashlib.sha256(SOURCE.read_bytes()).hexdigest(),
          'probe_sha256': hashlib.sha256(cli.ADD_SQL_CONTRACT_PROBE.encode()).hexdigest()}


def save():
    tmp = OUT / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False))
    tmp.replace(OUT / 'result.json')


class Catalog:
    def __init__(self, snapshots):
        self.snapshots = snapshots
        self.queries = []

    def json(self, host, port, query):
        assert host == '127.0.0.1' and query == cli.ADD_SQL_CONTRACT_PROBE
        self.queries.append(port)
        return copy.deepcopy(self.snapshots[port])


try:
    save()
    snapshots = {}
    for nid, port in NODES:
        db = psycopg2.connect(host='127.0.0.1', port=port, user='postgres', dbname='postgres',
            passfile=str(ROOT / 'pgpass'), connect_timeout=20, options='-c statement_timeout=30000')
        db.set_session(readonly=True, autocommit=True)
        try:
            with db.cursor() as q:
                q.execute("SELECT current_setting('pg_raft.node_id')::int,current_setting('data_directory')")
                assert q.fetchone() == (nid, str(ROOT / f'node{nid}'))
                q.execute(cli.ADD_SQL_CONTRACT_PROBE)
                snapshots[port] = json.loads(q.fetchone()[0])
        finally:
            db.close()
        result['nodes'][str(nid)] = snapshots[port]
        save()
    voters = [{'id': nid, 'host': '127.0.0.1', 'port': port} for nid, port in NODES[:-1]]
    identities = {nid: {} for nid, _ in NODES[:-1]}
    catalog = Catalog(snapshots)
    cli._check_add_sql_contract(catalog, {'node_id': '1'}, voters, identities, '127.0.0.1', 18765)
    assert catalog.queries == [18732, 18733, 18734, 18747, 18764, 18765]
    result['all_actual_catalogs_equal'] = True
    for name, sig in (('prepared_branch_decision', 'partdist.prepared_branch_decision(oid,bigint,bigint)'),
                      ('drop_local_replicas', 'partdist.drop_local_replicas(integer,bigint[],text[])')):
        voter_sha = hashlib.sha256((OLD / f'{name}-voter.sql').read_bytes()).hexdigest()
        older_target_sha = hashlib.sha256((OLD / f'{name}-node64.sql').read_bytes()).hexdigest()
        assert voter_sha != older_target_sha
        assert snapshots[18732]['functions'][sig]['definition_sha256'] == voter_sha
        captured = copy.deepcopy(snapshots)
        captured[18765]['functions'][sig]['definition_sha256'] = older_target_sha
        try:
            cli._check_add_sql_contract(Catalog(captured), {'node_id': '1'}, voters, identities,
                                        '127.0.0.1', 18765)
        except cli.ScaleError as exc:
            assert sig in str(exc) and 'definition_sha256' in str(exc)
        else:
            raise AssertionError(f'r461 historical mismatch was not detected for {sig}')
        result['regression'][sig] = {'reference_sha256': voter_sha,
                                     'historical_target_sha256': older_target_sha,
                                     'detected_using_captured_input': True}
        save()
    result['passed'] = True
except BaseException as exc:
    result['error_type'] = type(exc).__name__
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result.get('passed', False), 'evidence': str(OUT)}))
