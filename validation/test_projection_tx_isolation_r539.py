"""Test production address-projection subtransaction in a private PostgreSQL.

Creates one new PGDATA and a private Unix socket inside the authorized fixture.
It never connects to, installs into, stops, or edits an existing PostgreSQL
node.  A small temporary C extension embeds the exact production helper and
SPI wrappers; the real PostgreSQL backend executes its internal subtransaction.
This is a transaction-isolation component test, not an admission, Raft,
durability, or power-loss test.  Evidence and the test directory are retained.
"""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import time
import traceback

import psycopg2

ROOT = Path('/work/scale-e2e-v8')
WORK = ROOT / 'projection-tx-isolation-r539'
OUT = ROOT / 'evidence/projection-tx-isolation-r539'
PG = Path('/work/pg-install-r506-legacy/bin')
SOURCE = Path('/source/pg-raft-src/src/raft_consensus.c')
INCLUDE = Path('/source/pg-raft-src/include')

assert os.geteuid() != 0 and socket.gethostname() == '118ac2a4668c'
assert Path('/.dockerenv').exists()
assert (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert ROOT.resolve() == ROOT and not WORK.exists() and not OUT.exists()
assert os.stat(ROOT).st_dev == os.stat('/work').st_dev == os.stat('/').st_dev
OUT.mkdir(exist_ok=False)
WORK.mkdir(exist_ok=False)
SOCKET_DIR = WORK / 'socket'
SOCKET_DIR.mkdir()
DATA = WORK / 'data'
result = {'scope': __doc__, 'started': time.time(), 'steps': [], 'checks': {},
          'server_started': False, 'server_stopped': False}


def save():
    tmp = OUT / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, OUT / 'result.json')


def run(label, command, timeout=300):
    result['steps'].append({'label': label, 'command': command, 'started': time.time()})
    save()
    proc = subprocess.run(command, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          timeout=timeout, check=False, env=dict(os.environ, LC_ALL='C'))
    (OUT / (label + '.log')).write_text(proc.stdout)
    result['steps'][-1].update({'returncode': proc.returncode, 'finished': time.time()})
    save()
    if proc.returncode:
        raise RuntimeError(label + ' failed; see retained log')


def sha(data):
    return hashlib.sha256(data).hexdigest()


def verify_owned_postmaster():
    lines = (DATA / 'postmaster.pid').read_text().splitlines()
    assert len(lines) >= 4 and lines[1] == str(DATA) and lines[3] == '18939'
    pid = int(lines[0])
    assert pid > 1
    cmdline = Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0')
    assert str(DATA).encode() in cmdline
    return pid


started = False
try:
    save()
    source = SOURCE.read_text()
    spi_start = source.index('static bool\nraft_persist_spi_begin(')
    spi_end = source.index('/* partdist.raft_log', spi_start)
    helper_start = source.index('static bool\naddress_inventory_conflict(')
    helper_end = source.index('/*\n * ★ P7-N115', helper_start)
    spi = source[spi_start:spi_end]
    helper = source[helper_start:helper_end]
    assert helper.count('static bool\naddress_inventory_conflict(') == 1
    assert helper.count('static void\njournal_projection_reconcile_addresses(') == 1
    result['source_sha256'] = sha(source.encode())
    result['production_spi_sha256'] = sha(spi.encode())
    result['production_helper_sha256'] = sha(helper.encode())
    c = '''#include "pg_raft.h"
#include "access/xact.h"
#include "fmgr.h"
#include "utils/builtins.h"
#include "utils/elog.h"
#include "utils/memutils.h"
#include "utils/resowner.h"
#include "utils/snapmgr.h"
#include "utils/timestamp.h"
PG_MODULE_MAGIC;
''' + spi + '\n' + helper + '''
PG_FUNCTION_INFO_V1(test_projection_tx_isolation);
Datum test_projection_tx_isolation(PG_FUNCTION_ARGS)
{
    bool owned;
    if (!raft_persist_spi_begin(&owned))
        elog(ERROR, "test SPI unavailable");
    if (SPI_execute("INSERT INTO partdist.raft_log(group_id, log_index) VALUES (0, 42) ON CONFLICT DO NOTHING", false, 0) != SPI_OK_INSERT)
        elog(ERROR, "test projection insert failed");
    raft_persist_spi_end(owned);
    journal_projection_reconcile_addresses();
    PG_RETURN_BOOL(true);
}
'''
    c_path = WORK / 'projection_helper.c'
    so_path = WORK / 'projection_helper.so'
    c_path.write_text(c)
    run('compile', ['gcc', '-shared', '-fPIC', '-O0', '-g0', '-I' + str(INCLUDE),
                    '-I/work/pg-install-r506-legacy/include',
                    '-I/work/pg-install-r506-legacy/include/postgresql/server',
                    '-I/work/pg-install-r506-legacy/include/postgresql/internal',
                    str(c_path), '-o', str(so_path)])
    result['test_extension_sha256'] = sha(so_path.read_bytes())
    run('initdb', [str(PG / 'initdb'), '-D', str(DATA), '--auth-local=trust',
                   '--auth-host=reject', '--no-locale', '--encoding=UTF8'])
    assert DATA.is_dir() and not DATA.is_symlink() and DATA.resolve().is_relative_to(WORK)
    # No TCP listener: this independent instance only binds its own new socket.
    run('start', [str(PG / 'pg_ctl'), '-D', str(DATA), '-l', str(OUT / 'postgres.log'),
                  '-o', f"-c listen_addresses='' -c unix_socket_directories={SOCKET_DIR} -c port=18939",
                  '-w', 'start'], timeout=120)
    started = True
    result['server_started'] = True
    result['postmaster_pid'] = verify_owned_postmaster()
    save()
    db = psycopg2.connect(host=str(SOCKET_DIR), port=18939, user='postgres', dbname='postgres', connect_timeout=10)
    db.autocommit = True
    try:
        with db.cursor() as q:
            q.execute('CREATE SCHEMA partdist')
            q.execute('CREATE TABLE partdist.raft_log(group_id bigint, log_index bigint, PRIMARY KEY(group_id, log_index))')
            q.execute('CREATE TABLE partdist.child_changes(value text)')
            q.execute('CREATE TABLE partdist.node_map(node_id int PRIMARY KEY, hostname text, status text)')
            q.execute("INSERT INTO partdist.node_map VALUES (51, 'node51', 'active')")
            q.execute('CREATE TABLE partdist.mode(value text NOT NULL)')
            q.execute("INSERT INTO partdist.mode VALUES ('ok')")
            q.execute("""CREATE FUNCTION partdist.reconcile_node_address_inventory() RETURNS integer
                LANGUAGE plpgsql AS $f$
                DECLARE mode text; BEGIN
                  SELECT value INTO STRICT mode FROM partdist.mode;
                  INSERT INTO partdist.child_changes VALUES (mode);
                  IF mode='node-conflict' THEN
                    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='node 51 address projection conflicts with its committed identity', DETAIL='original detail sentinel';
                  ELSIF mode='endpoint-conflict' THEN
                    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='committed endpoint is projected under a different node number', DETAIL='original detail sentinel';
                  ELSIF mode='other-55000' THEN
                    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='control identity history unavailable', DETAIL='original detail sentinel';
                  ELSIF mode='wrong-code' THEN
                    RAISE EXCEPTION USING ERRCODE='22023', MESSAGE='node 51 address projection conflicts with its committed identity', DETAIL='original detail sentinel';
                  ELSIF mode='invalid-node' THEN
                    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='node 65535 address projection conflicts with its committed identity', DETAIL='original detail sentinel';
                  ELSIF mode='suffix-injection' THEN
                    RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='node 51 address projection conflicts with its committed identity extra', DETAIL='original detail sentinel';
                  ELSIF mode='cancel' THEN
                    RAISE EXCEPTION USING ERRCODE='57014', MESSAGE='cancelled for test', DETAIL='original detail sentinel';
                  END IF;
                  RETURN 1;
                END $f$""")
            q.execute('CREATE FUNCTION partdist.test_projection_tx_isolation() RETURNS boolean AS %s, %s LANGUAGE C',
                      (str(so_path), 'test_projection_tx_isolation'))

            def set_mode(mode):
                q.execute('TRUNCATE partdist.raft_log, partdist.child_changes')
                q.execute('UPDATE partdist.mode SET value=%s', (mode,))

            def counts():
                q.execute('SELECT (SELECT count(*) FROM partdist.raft_log),'
                          '(SELECT count(*) FROM partdist.child_changes),'
                          '(SELECT hostname FROM partdist.node_map WHERE node_id=51),'
                          '(SELECT status FROM partdist.node_map WHERE node_id=51)')
                return q.fetchone()

            for mode in ('node-conflict', 'endpoint-conflict'):
                set_mode(mode)
                q.execute('SELECT partdist.test_projection_tx_isolation()')
                assert q.fetchone() == (True,)
                assert counts() == (1, 0, 'node51', 'active'), (mode, counts())
                # Exact conflict is isolated each time, and no wrong mapping is
                # changed; management's direct call still receives the error.
                q.execute('SELECT partdist.test_projection_tx_isolation()')
                assert counts() == (1, 0, 'node51', 'active')
                try:
                    q.execute('SELECT partdist.reconcile_node_address_inventory()')
                    raise AssertionError('direct inventory unexpectedly succeeded')
                except psycopg2.Error as e:
                    assert e.pgcode == '55000'
                result['checks'][mode] = 'outer projection committed; child changes rolled back; direct call still fails'
                save()

            set_mode('ok')
            q.execute('SELECT partdist.test_projection_tx_isolation()')
            assert counts() == (1, 1, 'node51', 'active')
            result['checks']['success'] = 'both changes committed'
            save()
            for mode, code, message in (
                    ('other-55000', '55000', 'control identity history unavailable'),
                    ('wrong-code', '22023', 'node 51 address projection conflicts with its committed identity'),
                    ('invalid-node', '55000', 'node 65535 address projection conflicts with its committed identity'),
                    ('suffix-injection', '55000', 'node 51 address projection conflicts with its committed identity extra'),
                    ('cancel', '57014', 'cancelled for test')):
                set_mode(mode)
                try:
                    q.execute('SELECT partdist.test_projection_tx_isolation()')
                    raise AssertionError(mode + ' unexpectedly succeeded')
                except psycopg2.Error as e:
                    assert e.pgcode == code, (mode, e.pgcode)
                    assert e.diag.message_primary == message, (mode, e.diag.message_primary)
                    assert e.diag.message_detail == 'original detail sentinel', (mode, e.diag.message_detail)
                    assert 'PL/pgSQL function partdist.reconcile_node_address_inventory()' in e.diag.context, (mode, e.diag.context)
                assert counts() == (0, 0, 'node51', 'active'), (mode, counts())
                result['checks'][mode] = 'original error propagated; outer and child changes rolled back'
                save()
            set_mode('node-conflict')
            q.execute('BEGIN')
            q.execute('SELECT partdist.test_projection_tx_isolation()')
            q.execute('ROLLBACK')
            assert counts() == (0, 0, 'node51', 'active')
            result['checks']['outer-rollback'] = 'successful child isolation did not commit the caller transaction'
            result['passed'] = True
    finally:
        db.close()
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    # pg_ctl itself may time out after the server has started. In that case
    # stop only a live process whose PID file, command line and exclusive new
    # PGDATA all match this fixture; never infer ownership from a port alone.
    if started or (DATA / 'postmaster.pid').exists():
        try:
            owned_pid = verify_owned_postmaster()
            assert 'postmaster_pid' not in result or owned_pid == result['postmaster_pid']
            result['postmaster_pid'] = owned_pid
            run('stop', [str(PG / 'pg_ctl'), '-D', str(DATA), '-m', 'fast', '-w', 'stop'], timeout=120)
            result['server_stopped'] = True
        except BaseException as exc:
            result['stop_error'] = repr(exc)
            result['passed'] = False
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result.get('passed', False), 'evidence': str(OUT)}))
