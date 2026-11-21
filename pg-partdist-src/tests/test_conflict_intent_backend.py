#!/usr/bin/env python3
"""Read native PartWAL conflict records across a restart of a private PostgreSQL cluster."""
import argparse
from contextlib import closing
import json
import os
from pathlib import Path
import struct
import subprocess
import tempfile

import psycopg2


SHARD = 42034


def intent(old, replacement, corrupt=False):
    # Native v1 control-file layout through resolution. The product computes
    # CRC32C over every byte preceding the checksum.
    payload = struct.pack('=4I6QI', 0x50435449, 1, SHARD, 1, 102013, 2, 1,
                          old, replacement, 0, 0)
    crc = 0xffffffff
    for byte in payload:
        crc ^= byte
        for _ in range(8):
            crc = (crc >> 1) ^ (0x82f63b78 if crc & 1 else 0)
    return payload + struct.pack('=I', crc ^ 0xffffffff ^ int(corrupt))


def test(pg_config, library):
    bindir = Path(subprocess.check_output([pg_config, '--bindir'], text=True).strip())
    lib = str(library.resolve(strict=True))
    with tempfile.TemporaryDirectory(prefix='shardpg-conflict-') as td:
        root = Path(td)
        data = root / 'data'
        subprocess.run([bindir/'initdb', '--no-locale', '-A', 'trust', '-D', data],
                       stdout=subprocess.DEVNULL, check=True)
        ctl = [bindir/'pg_ctl', '-D', data, '-w', '-t', '30']
        def start():
            options = (f"-k {root} -c listen_addresses='' -c max_prepared_transactions=32 "
                       f"-c shared_preload_libraries=citus,{lib}")
            subprocess.run(ctl + ['-l', root/'postmaster.log', '-o', options, 'start'], check=True)
        def stop():
            subprocess.run(ctl + ['-m', 'fast', 'stop'], check=True)
        def query(statement, args=()):
            with closing(psycopg2.connect(host=str(root), port=5432, dbname='postgres', connect_timeout=3)) as db:
                db.autocommit = True
                with db.cursor() as cur:
                    cur.execute(statement, args)
                    return cur.fetchone()[0] if cur.description else None
        directory = data/'pg_parwal'/str(SHARD)
        directory.mkdir(parents=True)
        file = directory/'conflict_truncate.intent'
        def write(record):
            with file.open('wb') as f:
                f.write(record)
                f.flush()
                os.fsync(f.fileno())
            fd = os.open(directory, os.O_DIRECTORY | os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        def status():
            return query('SELECT intent_status(%s::oid)', (SHARD,))
        try:
            start()
            query("CREATE FUNCTION intent_status(oid) RETURNS jsonb AS %s, "
                  "'pg_partdist_partwal_conflict_durable_intent' LANGUAGE C STRICT", (lib,))
            query("CREATE FUNCTION stage(oid,bigint,bigint,bigint,bigint,bigint) RETURNS jsonb AS %s, "
                  "'pg_partdist_partwal_stage_conflict_truncate' LANGUAGE C STRICT", (lib,))
            assert status() == {'phase': 'none'}
            write(intent(9, 7))
            first = status()
            assert (first['phase'], first['old_term'], first['replacement_term'], first['conflict_index']) == ('pending', 9, 7, 2)
            stop()
            start()
            assert status() == first
            try:
                query('SELECT stage(%s::oid,102013,2,1,9,7)', (SHARD,))
            except psycopg2.Error as exc:
                assert exc.pgcode == '42501' and 'exact Raft authorization' in str(exc), str(exc)
            else:
                raise AssertionError('direct SQL conflict mutation was accepted')
            assert file.read_bytes() == intent(9, 7)
            for label, record in [('same', intent(9, 9)), ('zero', intent(9, 0)),
                                  ('bad_crc', intent(9, 7, corrupt=True))]:
                write(record)
                try:
                    status()
                except psycopg2.Error as exc:
                    assert exc.pgcode == 'XX001', (label, str(exc))
                else:
                    raise AssertionError(label)
            write(intent(7, 9))
            assert status()['replacement_term'] == 9
            print(json.dumps({'lower_entry_term_before_and_after_restart': first,
                              'direct_mutation_denied': '42501', 'invalid_files_rejected': 'XX001',
                              'existing_higher_term_format': True}), flush=True)
        except BaseException:
            if (root/'postmaster.log').is_file():
                print((root/'postmaster.log').read_text()[-2500:])
            raise
        finally:
            if (data/'postmaster.pid').exists():
                stop()


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--pg-config', required=True)
    parser.add_argument('--library', required=True, type=Path)
    args = parser.parse_args()
    test(args.pg_config, args.library)
