"""Run the production native-WAL reader against real, retained PostgreSQL WAL.

The test consumer verifies raw records and counts one real heap's block
references. It does not write ParWAL, grant recovery authority, or claim a
business migration/fault-safety acceptance. A consumer error tests propagation,
not a real storage I/O error. Only this new disposable PGDATA is touched.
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

import psycopg2

FIXTURE = Path('/work/scale-e2e-v8')
NAME = os.environ.get('SHARDPG_NATIVE_SCAN_RUN', 'native-wal-scan-20261116')
assert re.fullmatch(r'native-wal-scan-20261116(?:-r[0-9]+)?', NAME)
ROOT = FIXTURE / NAME
RUNTIME = FIXTURE / 'normal-current-afa936b/runtime'
SOURCE = Path('/source/pg-partdist-src')
assert socket.gethostname() == '118ac2a4668c' and os.geteuid() != 0
assert (FIXTURE / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not ROOT.exists() and ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0
ROOT.mkdir()
DATA = ROOT / 'data'
SOCKET = ROOT / 'socket'
SOCKET.mkdir()
RESULT = {'passed': False, 'scope': __doc__, 'commands': [], 'errors': {},
          'full_migration_passed': False}
START_ATTEMPTED = False
CONNECTION = None


def save():
    tmp = ROOT / 'result.tmp'
    tmp.write_text(json.dumps(RESULT, indent=2, default=str))
    tmp.replace(ROOT / 'result.json')


def run(label, args, timeout=90):
    item = {'label': label, 'command': args, 'started': time.time()}
    RESULT['commands'].append(item)
    save()
    with (ROOT / (label + '.log')).open('x') as stream:
        proc = subprocess.run(args, stdout=stream, stderr=subprocess.STDOUT, timeout=timeout)
    item['code'] = proc.returncode
    item['seconds'] = time.time() - item['started']
    save()
    assert proc.returncode == 0, label
    return (ROOT / (label + '.log')).read_text()


def lsn(value):
    high, low = value.split('/')
    return int(high, 16) << 32 | int(low, 16)


def format_lsn(value):
    return f'{value >> 32:X}/{value & 0xffffffff:X}'


def wal_fds(pid):
    found = []
    for item in Path(f'/proc/{pid}/fd').iterdir():
        try:
            target = os.readlink(item)
        except FileNotFoundError:
            continue
        if str(DATA / 'pg_wal') in target:
            found.append(target)
    return sorted(found)


try:
    text = (SOURCE / 'src/wal/partwal_sync.c').read_text()
    RESULT['production_source_sha256'] = hashlib.sha256(text.encode()).hexdigest()
    callback_section = text.index('/* WAL reader callbacks (used by ScanWALRangeForPartition)')
    callbacks = text[text.index('static void PartWALOpenSegment(', callback_section):
                     text.index('/* WAL range scan (for crash recovery only)')]
    # Drop the incomplete section-comment separator at the end of the slice.
    callbacks = callbacks[:callbacks.rfind('/* ================================================================== */')]
    raw = text[text.index('static char *\nAssembleRawWALRecord('):
               text.index('/*\n * ReadRawWALRecordAt')]
    scanner = text[text.index('XLogRecPtr\nPartWALScanNativeRange('):
                   text.index('typedef struct PartWALRecoveryScan')]
    program = r'''
#include "postgres.h"
#include <errno.h>
#include <fcntl.h>
#include <unistd.h>
#include "fmgr.h"
#include "miscadmin.h"
#include "access/table.h"
#include "access/xlog.h"
#include "access/xlog_internal.h"
#include "access/xlogreader.h"
#include "access/xlogrecord.h"
#include "port/pg_crc32c.h"
#include "utils/builtins.h"
#include "utils/jsonb.h"
#include "utils/memutils.h"
#include "utils/pg_lsn.h"
#include "utils/rel.h"
#include "partwal_sync.h"
PG_MODULE_MAGIC;
'''
    program += callbacks + raw + scanner + r'''
typedef struct TestConsumer {
    RelFileLocator locator;
    uint64 scanned, selected;
    XLogRecPtr first, last;
    int fail_after;
} TestConsumer;
static void consume_native(XLogReaderState *reader, void *arg) {
    TestConsumer *c = arg;
    int block;
    bool match = false;
    char *raw;
    ++c->scanned;
    for (block=0; block<=XLogRecMaxBlockId(reader); ++block) {
        RelFileLocator loc; ForkNumber fork; BlockNumber number;
        if (XLogRecGetBlockTagExtended(reader, block, &loc, &fork, &number, NULL) &&
            loc.spcOid==c->locator.spcOid && loc.dbOid==c->locator.dbOid &&
            loc.relNumber==c->locator.relNumber) match=true;
    }
    if (!match) return;
    raw=AssembleRawWALRecord(reader,reader->ReadRecPtr,XLogRecGetTotalLen(reader));
    if (!raw) ereport(ERROR,(errmsg("test consumer could not verify raw record")));
    pfree(raw);
    ++c->selected;
    if (!c->first) c->first=reader->ReadRecPtr;
    c->last=reader->EndRecPtr;
    if (c->fail_after && c->selected >= (uint64)c->fail_after)
        ereport(ERROR,(errcode(ERRCODE_IO_ERROR),errmsg("test consumer rejected record")));
}
PG_FUNCTION_INFO_V1(test_native_range);
Datum test_native_range(PG_FUNCTION_ARGS) {
    TestConsumer c={0}; XLogRecPtr end; Relation rel; char *json;
    if (!superuser()) ereport(ERROR,(errmsg("test requires superuser")));
    rel=table_open(PG_GETARG_OID(2),AccessShareLock);c.locator=rel->rd_locator;
    table_close(rel,NoLock);c.fail_after=PG_GETARG_INT32(3);
    end=PartWALScanNativeRange(PG_GETARG_LSN(0),PG_GETARG_LSN(1),consume_native,&c);
    json=psprintf("{\"scanned\":" UINT64_FORMAT ",\"selected\":" UINT64_FORMAT
        ",\"end\":\"%X/%X\",\"first_selected\":\"%X/%X\",\"last_selected\":\"%X/%X\"}",
        c.scanned,c.selected,LSN_FORMAT_ARGS(end),LSN_FORMAT_ARGS(c.first),LSN_FORMAT_ARGS(c.last));
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in,CStringGetDatum(json)));
}
'''
    module = ROOT / 'native_range.c'
    module.write_text(program)
    include = subprocess.check_output([str(RUNTIME / 'bin/pg_config'), '--includedir-server'], text=True).strip()
    client = subprocess.check_output([str(RUNTIME / 'bin/pg_config'), '--includedir'], text=True).strip()
    run('compile', ['cc', '-shared', '-fPIC', '-O2', '-Werror=implicit-function-declaration',
        '-I' + include, '-I' + client, '-I' + str(SOURCE / 'include'),
        str(module), '-o', str(ROOT / 'native_range.so')])
    run('initdb', [str(RUNTIME / 'bin/initdb'), '-D', str(DATA), '-U', 'postgres',
                  '--no-locale', '--encoding=UTF8', '--auth=trust'])
    with (DATA / 'postgresql.conf').open('a') as config:
        config.write(f"\nlisten_addresses=''\nport=19416\nunix_socket_directories='{SOCKET}'\n"
                     "shared_buffers='32MB'\nwal_keep_size='128MB'\nmax_wal_size='512MB'\n"
                     "checkpoint_timeout='1h'\nautovacuum=off\nfsync=on\nfull_page_writes=on\n")
    START_ATTEMPTED = True
    run('start', [str(RUNTIME / 'bin/pg_ctl'), '-D', str(DATA), '-l', str(ROOT / 'server.log'),
                  '-w', '-t', '30', 'start'], 40)
    CONNECTION = psycopg2.connect(host=str(SOCKET), port=19416, user='postgres', dbname='postgres',
                                  options='-c statement_timeout=120000')
    CONNECTION.autocommit = True
    with CONNECTION.cursor() as q:
        q.execute('CREATE FUNCTION public.test_native_range(pg_lsn,pg_lsn,regclass,integer) '
                  'RETURNS jsonb LANGUAGE C STRICT AS %s,%s',
                  (str(ROOT / 'native_range.so'), 'test_native_range'))
        q.execute('CREATE TABLE public.native_range_heap(k integer,payload text)')
        q.execute('SELECT pg_current_wal_flush_lsn(),pg_backend_pid()')
        start, pid = q.fetchone()
        q.execute("INSERT INTO public.native_range_heap SELECT g,repeat(md5(g::text),45) FROM generate_series(1,30000) g")
        q.execute('SELECT pg_current_wal_flush_lsn()')
        end = q.fetchone()[0]
        assert lsn(end) - lsn(start) > 32 * 1024 * 1024
        RESULT['range'] = {'start': start, 'end': end, 'bytes': lsn(end) - lsn(start)}
        q.execute("SELECT COALESCE(NULLIF(c.reltablespace,0),d.dattablespace),d.oid,c.relfilenode "
                  "FROM pg_class c JOIN pg_database d ON d.datname=current_database() WHERE c.oid='public.native_range_heap'::regclass")
        rel = '/'.join(str(x) for x in q.fetchone())
        dump = run('waldump', [str(RUNTIME / 'bin/pg_waldump'), '--path=' + str(DATA / 'pg_wal'),
                    '--start=' + start, '--end=' + end, '--relation=' + rel])
        expected = sum(line.startswith('rmgr:') for line in dump.splitlines())
        assert expected > 0
        fd_before = wal_fds(pid)

        def scan(fail_after=0, end_override=None):
            q.execute("SELECT public.test_native_range(%s::pg_lsn,%s::pg_lsn,'public.native_range_heap'::regclass,%s)",
                      (start, end_override or end, fail_after))
            return q.fetchone()[0]

        actual = scan()
        assert actual['selected'] == expected and lsn(actual['end']) == lsn(end)
        assert lsn(actual['first_selected']) < lsn(end) - 16 * 1024 * 1024
        assert wal_fds(pid) == fd_before
        RESULT['normal'] = {'reader': actual, 'independent_waldump_records': expected}
        try:
            scan(1)
            raise AssertionError('consumer error was swallowed')
        except psycopg2.Error as error:
            assert error.pgcode == '58030'
            RESULT['errors']['consumer'] = {'state': error.pgcode, 'message': error.diag.message_primary}
        assert wal_fds(pid) == fd_before
        assert scan() == actual
        q.execute('CHECKPOINT')
        q.execute('SELECT redo_lsn FROM pg_control_checkpoint()')
        assert lsn(q.fetchone()[0]) >= lsn(end)
        q.execute('SELECT pg_walfile_name(%s::pg_lsn)', (start,))
        segment = DATA / 'pg_wal' / q.fetchone()[0]
        retained = ROOT / 'retained-original-segment'
        original_digest = hashlib.sha256(segment.read_bytes()).hexdigest()
        os.rename(segment, retained)
        try:
            try:
                scan()
                raise AssertionError('missing native WAL prefix was accepted')
            except psycopg2.Error as error:
                assert error.pgcode == 'XX001'
                RESULT['errors']['missing_prefix'] = {'state': error.pgcode, 'message': error.diag.message_primary,
                                                       'detail': error.diag.message_detail}
        finally:
            os.rename(retained, segment)
        assert hashlib.sha256(segment.read_bytes()).hexdigest() == original_digest
        assert scan() == actual
        assert wal_fds(pid) == fd_before
        try:
            scan(end_override=format_lsn(lsn(end) - 8))
            raise AssertionError('partial record endpoint was accepted')
        except psycopg2.Error as error:
            assert error.pgcode == '22023'
            RESULT['errors']['partial_end'] = {'state': error.pgcode, 'message': error.diag.message_primary}
        q.execute('SELECT pg_current_wal_flush_lsn()')
        future = format_lsn(lsn(q.fetchone()[0]) + 1024 * 1024 * 1024)
        try:
            scan(end_override=future)
            raise AssertionError('undurable requested end was accepted')
        except psycopg2.Error as error:
            assert error.pgcode == '55000'
            RESULT['errors']['undurable_end'] = {'state': error.pgcode, 'message': error.diag.message_primary}
        q.execute('SELECT count(*),sum(length(payload)) FROM public.native_range_heap')
        assert q.fetchone() == (30000, 43200000)
        assert wal_fds(pid) == fd_before
    RESULT['passed'] = True
except BaseException as error:
    RESULT['error'] = repr(error)
    raise
finally:
    if CONNECTION is not None:
        CONNECTION.close()
    if START_ATTEMPTED and (DATA / 'postmaster.pid').exists():
        try:
            run('stop', [str(RUNTIME / 'bin/pg_ctl'), '-D', str(DATA), '-m', 'fast', '-w', '-t', '30', 'stop'], 40)
        except BaseException as error:
            RESULT['cleanup_error'] = repr(error)
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            pid, status = os.waitpid(-1, os.WNOHANG)
        except ChildProcessError:
            break
        if not pid:
            time.sleep(.05)
    RESULT['postmaster_stopped'] = not (DATA / 'postmaster.pid').exists()
    save()
print(json.dumps({'passed': RESULT['passed'], 'evidence': str(ROOT)}))
