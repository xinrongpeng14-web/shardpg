#!/usr/bin/env python3
"""Exercise the replay offset guard on actual PostgreSQL heap WAL in a private PGDATA."""
import argparse
import json
import os
from pathlib import Path
import subprocess
import tempfile

import psycopg2

PROBE = r'''
#include "postgres.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "access/xlog.h"
#include "access/xlogutils.h"
#include "access/xlog_internal.h"
#include "access/rmgr.h"
#include "storage/bufmgr.h"
#include "storage/smgr.h"
#include "utils/builtins.h"
#include "utils/pg_lsn.h"
PG_MODULE_MAGIC;
%s

PG_FUNCTION_INFO_V1(probe_heap_blocks);
Datum
probe_heap_blocks(PG_FUNCTION_ARGS)
{
    XLogRecPtr first = PG_GETARG_LSN(0), end = PG_GETARG_LSN(1);
    Oid filenode = PG_GETARG_OID(2);
    XLogReaderState *reader;
    StringInfoData result;
    char *message = NULL;

    initStringInfo(&result);
    reader = XLogReaderAllocate(wal_segment_size, NULL,
        XL_ROUTINE(.page_read = read_local_xlog_page,
                   .segment_open = wal_segment_open,
                   .segment_close = wal_segment_close), NULL);
    if (!reader || XLogFindNextRecord(reader, first) == InvalidXLogRecPtr)
        elog(ERROR, "cannot locate start of test WAL");
    do {
        XLogRecord *rec = XLogReadRecord(reader, &message);
        if (!rec)
            elog(ERROR, "cannot read test WAL: %%s", message ? message : "no record");
        if (rec->xl_rmid == RM_HEAP_ID && XLogRecHasBlockRef(reader, 0)) {
            const DecodedBkpBlock *block = &reader->record->blocks[0];
            OffsetNumber maxoff = 0;
            XLogRecPtr pagelsn = InvalidXLogRecPtr;
            if (block->rlocator.relNumber == filenode && block->forknum == MAIN_FORKNUM) {
                bool checked = shard_replay_page_maxoff(block, &maxoff, &pagelsn);
                appendStringInfo(&result, "%%d %%d %%d %%d %%u\n",
                    block->has_image, block->apply_image,
                    (block->flags & BKPBLOCK_WILL_INIT) != 0, checked, maxoff);
            }
        }
    } while (reader->EndRecPtr < end);
    XLogReaderFree(reader);
    PG_RETURN_TEXT_P(cstring_to_text(result.data));
}
'''


def run_test(pg_config):
    def config(flag):
        return subprocess.check_output([pg_config, flag], text=True).strip()

    bindir = Path(config('--bindir'))
    replay = (Path(__file__).resolve().parents[1] / 'src/replay/shard_replay.c').read_text()
    start = replay.index('static bool\nshard_replay_page_maxoff(')
    guard = replay[start:replay.index('\n}', start) + 2]
    with tempfile.TemporaryDirectory(prefix='shardpg-wal-image-') as directory:
        root = Path(directory)
        source = root / 'probe.c'
        library = root / 'probe.so'
        source.write_text(PROBE % guard)
        subprocess.run(['cc', '-shared', '-fPIC', '-Wall', '-Werror', '-I' + config('--includedir-server'),
                        str(source), '-o', str(library)], check=True)
        pgdata = root / 'data'
        subprocess.run([bindir / 'initdb', '--no-locale', '-A', 'trust', '-D', pgdata],
                       check=True, stdout=subprocess.DEVNULL)
        # A private Unix socket directory is sufficient, including on a host running other clusters.
        command = [bindir / 'pg_ctl', '-D', pgdata, '-w', '-t', '30']
        try:
            subprocess.run(command + ['-l', root / 'server.log', '-o',
                           f"-k {root} -p 5432 -c listen_addresses='' -c shared_preload_libraries='' "
                           "-c wal_consistency_checking=heap -c full_page_writes=on", 'start'], check=True)
            db = psycopg2.connect(host=str(root), port=5432, dbname='postgres', connect_timeout=3)
            try:
                db.autocommit = True
                with db.cursor() as cur:
                    cur.execute("CREATE FUNCTION pg_temp.heap_blocks(pg_lsn,pg_lsn,oid) RETURNS text "
                                "AS %s,'probe_heap_blocks' LANGUAGE C STRICT", (str(library),))
                    cur.execute("CREATE TABLE image_geometry (id int, n int)")
                    cur.execute("INSERT INTO image_geometry VALUES (1,0)")
                    cur.execute("CHECKPOINT")
                    observations = {}
                    for label in ('applicable_image', 'consistency_only', 'without_image', 'init_page'):
                        if label == 'without_image':
                            cur.execute("SET wal_consistency_checking TO ''")
                        if label == 'init_page':
                            cur.execute('TRUNCATE image_geometry')
                        cur.execute('SELECT pg_current_wal_insert_lsn()')
                        begin, = cur.fetchone()
                        cur.execute('INSERT INTO image_geometry VALUES (1,0)' if label == 'init_page'
                                    else 'UPDATE image_geometry SET n=n+1 WHERE id=1')
                        cur.execute('SELECT pg_current_wal_insert_lsn()')
                        end, = cur.fetchone()
                        cur.execute("SELECT pg_temp.heap_blocks(%s,%s,pg_relation_filenode('image_geometry'))",
                                    (begin, end))
                        blocks = [list(map(int, row.split())) for row in cur.fetchone()[0].splitlines()]
                        assert len(blocks) == 1, (label, blocks)
                        observations[label] = blocks[0]
                    print(json.dumps(observations), flush=True)
                    assert observations['applicable_image'] == [1, 1, 0, 0, 0]
                    assert observations['consistency_only'][:4] == [1, 0, 0, 1]
                    assert observations['without_image'][:4] == [0, 0, 0, 1]
                    assert min(observations[k][4] for k in ('consistency_only', 'without_image')) > 0
                    assert observations['init_page'] == [0, 0, 1, 1, 0]
            finally:
                db.close()
        finally:
            if (pgdata / 'postmaster.pid').exists():
                subprocess.run(command + ['-m', 'fast', 'stop'], check=True)


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pg-config', default='pg_config')
    if os.geteuid() == 0:
        parser.error('initdb requires an unprivileged user')
    run_test(parser.parse_args().pg_config)
