"""Exercise production status history and SPI validation with a real private RDL.

The PostgreSQL wrapper supplies a fake journal guard over a disposable RDL;
it does not exercise the real Raft apply dispatcher, multi-node consensus,
snapshot recovery, transport, or existing SQL address projections.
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
WORK = ROOT / 'status-history-spi-r547'
OUT = ROOT / 'evidence/status-history-spi-r547'
PG = Path('/work/pg-install-r506-legacy/bin')
SRC = Path('/source/pg-raft-src')
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert ROOT.resolve() == ROOT and not WORK.exists() and not OUT.exists()
assert os.stat(ROOT).st_dev == os.stat('/work').st_dev == os.stat('/').st_dev
OUT.mkdir(exist_ok=False)
WORK.mkdir(exist_ok=False)
SOCKET = WORK / 'socket'
SOCKET.mkdir()
JOURNALS = WORK / 'journals'
JOURNALS.mkdir()
DATA = WORK / 'data'
result = {'scope': __doc__, 'started': time.time(), 'steps': [], 'checks': {},
          'server_started': False, 'server_stopped': False, 'passed': False}

def save():
    tmp = OUT / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, OUT / 'result.json')

def run(label, command, timeout=300):
    step = {'label': label, 'command': command, 'started': time.time()}
    result['steps'].append(step)
    save()
    proc = subprocess.run(command, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
                          timeout=timeout, check=False, env=dict(os.environ, LC_ALL='C'))
    (OUT / (label + '.log')).write_text(proc.stdout)
    step.update({'returncode': proc.returncode, 'finished': time.time()})
    save()
    if proc.returncode:
        raise RuntimeError(label + ' failed; inspect retained log')

def owned_postmaster():
    lines = (DATA / 'postmaster.pid').read_text().splitlines()
    assert len(lines) >= 4 and lines[1] == str(DATA) and lines[3] == '18947'
    pid = int(lines[0])
    assert pid > 1 and str(DATA).encode() in Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0')
    return pid

started = False
try:
    save()
    source = (SRC / 'src/raft_consensus.c').read_text()
    spi_start = source.index('static bool\nraft_persist_spi_begin(')
    spi_end = source.index('/* partdist.raft_log', spi_start)
    helper_start = source.index('static bool\ncontrol_status_payload_node(')
    helper_end = source.index('static bool\napply_one_entry(', helper_start)
    spi, helpers = source[spi_start:spi_end], source[helper_start:helper_end]
    result['source_sha256'] = hashlib.sha256(source.encode()).hexdigest()
    result['helpers_sha256'] = hashlib.sha256(helpers.encode()).hexdigest()

    fixture_source = (SRC / 'test/test_node_status_history.py').read_text()
    fixture_start = fixture_source.index("program = r'''\n") + len("program = r'''\n")
    fixture_end = fixture_source.index("\n'''", fixture_start)
    fixture = fixture_source[fixture_start:fixture_end]
    cutoff = fixture.index(' assert(!rdl_snapshot(log,4,1,')
    fixture = fixture[:cutoff] + ' rdl_close(log);free(before);free(out);return 0;\n}\n'
    fixture_path = WORK / 'fixture.c'
    fixture_path.write_text(fixture)
    libs = [SRC / ('src/' + name) for name in ('raft_node_identity.c', 'raft_node_identity_rdl.c',
             'raft_durable_log.c', 'raft_membership.c', 'raft_membership_replay.c',
             'raft_control_membership.c')]
    include = '-I' + str(SRC / 'include')
    run('compile_fixture', ['gcc', '-std=c11', '-O0', include, str(fixture_path),
                            *map(str, libs), '-o', str(WORK / 'fixture')])
    run('create_real_rdl', [str(WORK / 'fixture'), str(JOURNALS)])
    assert (JOURNALS / 'main').is_file()

    code = '''#include "pg_raft.h"
#include "raft_node_identity_rdl.h"
#include "access/xact.h"
#include "fmgr.h"
#include "utils/builtins.h"
#include "utils/snapmgr.h"
#include "catalog/pg_type.h"
#include <errno.h>
PG_MODULE_MAGIC;
#define RAFT_CONTROL_GROUP 0
typedef struct RaftGroupCtx { int64 group_id; } RaftGroupCtx;
typedef struct RaftLogEntry { int64 index,term; const char *payload; } RaftLogEntry;
typedef struct RaftJournalGuard { RaftDurableLog *journal; } RaftJournalGuard;
static bool control_rli_ready = true, control_genesis_loaded = true, control_genesis_failed = false;
static RniGenesis control_node_genesis;
static bool raft_journal_open(RaftGroupCtx *ctx, RaftJournalGuard *guard)
{
    RdlIdentity id = {0};
    (void) ctx;
    id.cluster_uuid[0] = 9; id.generation = 1;
    guard->journal = rdl_open("''' + str(JOURNALS / 'main') + '''", &id, 0);
    return guard->journal != NULL;
}
static void raft_journal_close(RaftJournalGuard *guard) { rdl_close(guard->journal); }
''' + spi + '\n' + helpers + '''
PG_FUNCTION_INFO_V1(test_status_history);
Datum test_status_history(PG_FUNCTION_ARGS)
{
    RaftGroupCtx ctx = {0};
    RaftLogEntry entry;
    bool retired = false, ok;
    memset(&control_node_genesis, 0, sizeof(control_node_genesis));
    control_node_genesis.cluster_uuid[0] = 9;
    control_node_genesis.count = 3;
    for (int i=0; i<3; i++) {
        control_node_genesis.voters[i].node_id = i+1;
        control_node_genesis.voters[i].system_identifier = 1001+i;
        control_node_genesis.voters[i].incarnation[0] = i+1;
    }
    entry.index = PG_GETARG_INT64(0); entry.term = PG_GETARG_INT64(1);
    entry.payload = text_to_cstring(PG_GETARG_TEXT_PP(2));
    ok = control_status_was_retired(&ctx, &entry, &retired);
    PG_RETURN_INT32(ok ? (retired ? 1 : 0) : -1);
}
'''
    c_path, so_path = WORK / 'validator.c', WORK / 'validator.so'
    c_path.write_text(code)
    run('compile_validator', ['gcc', '-shared', '-fPIC', '-O0', include,
        '-I/work/pg-install-r506-legacy/include', '-I/work/pg-install-r506-legacy/include/postgresql/server',
        '-I/work/pg-install-r506-legacy/include/postgresql/internal', str(c_path),
        *map(str, libs), '-o', str(so_path)], timeout=600)
    run('initdb', [str(PG / 'initdb'), '-D', str(DATA), '--auth-local=trust',
                   '--auth-host=reject', '--no-locale', '--encoding=UTF8'])
    assert DATA.is_dir() and not DATA.is_symlink() and DATA.resolve().is_relative_to(WORK)
    run('start', [str(PG / 'pg_ctl'), '-D', str(DATA), '-l', str(OUT / 'postgres.log'),
                  '-o', f"-c listen_addresses='' -c unix_socket_directories={SOCKET} -c port=18947",
                  '-w', 'start'], timeout=120)
    started = True
    result['server_started'] = True
    result['postmaster_pid'] = owned_postmaster()
    save()
    db = psycopg2.connect(host=str(SOCKET), port=18947, user='postgres', dbname='postgres', connect_timeout=10)
    db.autocommit = True
    try:
        with db.cursor() as q:
            q.execute('CREATE FUNCTION public.test_status_history(bigint,bigint,text) RETURNS integer AS %s, %s LANGUAGE C',
                      (str(so_path), 'test_status_history'))
            active = '{"node_id":1,"status":"active"}'
            down = '{"node_id":1,"status":"down"}'
            cases = [(1, 1, active, 0), (2, 1, down, 0), (6, 1, active, 1),
                     (10, 1, active, 0), (6, 2, active, -1), (6, 1, down, -1),
                     (5, 1, active, -1), (11, 1, active, -1), (0, 1, active, -1)]
            for index, term, payload, expected in cases:
                q.execute('SELECT public.test_status_history(%s,%s,%s)', (index, term, payload))
                assert q.fetchone() == (expected,), (index, term, payload, expected)
            result['checks'] = {'cases': len(cases), 'retired_skipped': 1,
                                'active_before_and_after_reuse_preserved': 3,
                                'mismatched_or_absent_descriptor_rejected': 5}
            result['passed'] = True
    finally:
        db.close()
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    if started:
        try:
            result['postmaster_pid_before_stop'] = owned_postmaster()
            run('stop', [str(PG / 'pg_ctl'), '-D', str(DATA), '-m', 'fast', '-w', 'stop'], timeout=120)
            result['server_stopped'] = True
        except BaseException as exc:
            result['stop_error'] = repr(exc)
            result['passed'] = False
    result['finished'] = time.time()
    save()

print(json.dumps({'passed': result.get('passed', False), 'evidence': str(OUT)}))
