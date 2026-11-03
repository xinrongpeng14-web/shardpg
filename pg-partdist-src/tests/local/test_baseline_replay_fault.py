#!/usr/bin/env python3
"""Real ParWAL FULL/END replay fault test inside one marked disposable fixture.

Uses two ordinary local test relations, so no data-group Raft membership is
claimed.  The test checks the physical replay subprotocol only.
"""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import re
import socket
import stat
import subprocess
import time
import uuid


def checked_paths(args) -> tuple[Path, Path, Path, Path]:
    if os.environ.get('SHARDPG_TEST_ISOLATED') != '1' or not Path('/.dockerenv').is_file():
        raise RuntimeError('requires the explicitly marked disposable Docker test environment')
    expected_host = os.environ.get('SHARDPG_TEST_CONTAINER_HOSTNAME')
    if not expected_host or socket.gethostname() != expected_host or os.geteuid() == 0:
        raise RuntimeError('requires the selected container and its non-root PostgreSQL OS user')
    for candidate in (args.fixture_root, args.source_pgdata, args.target_pgdata,
                      args.evidence, args.pg_bin):
        if not candidate.is_absolute() or '..' in candidate.parts:
            raise RuntimeError('all paths must be absolute and may not contain parent traversal')
        for component in (candidate, *candidate.parents):
            if component.is_symlink():
                raise RuntimeError(f'path contains a symlink: {component}')
    root = args.fixture_root.absolute()
    source = args.source_pgdata.absolute()
    target = args.target_pgdata.absolute()
    evidence = args.evidence.absolute()
    if root.parent != Path('/work') or not re.fullmatch(r'scale-e2e-v[0-9]+', root.name):
        raise RuntimeError('fixture root must be one direct /work/scale-e2e-vN directory')
    marker = root / 'DISPOSABLE-SCALE-FIXTURE'
    if marker.is_symlink() or marker.read_bytes() != b'SHARDPG DISPOSABLE SCALE TEST ONLY\n':
        raise RuntimeError('disposable fixture marker is missing or has unexpected content')
    if (source == target or source.parent != root or target.parent != root or
            not source.is_dir() or not target.is_dir()):
        raise RuntimeError('source and target PGDATA must be distinct direct node directories')
    if source.stat().st_uid != os.geteuid() or target.stat().st_uid != os.geteuid():
        raise RuntimeError('test user must own both disposable node data directories')
    if evidence.parent != root / 'evidence' or not evidence.parent.is_dir() or evidence.exists():
        raise RuntimeError('evidence must be a new file under the fixture evidence directory')
    if Path(str(evidence) + '.server.log').exists():
        raise RuntimeError('restart log already exists; keep the first run evidence')
    return root, source, target, evidence


def run(command: list[str], *, env: dict | None = None, timeout: int = 120) -> str:
    result = subprocess.run(command, text=True, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, env=env, timeout=timeout, check=False)
    if result.returncode:
        raise RuntimeError(f'{command[0]} failed: {result.stderr.strip() or result.stdout.strip()}')
    return result.stdout.strip()


def quoted(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def array(values: list[int], cast: str) -> str:
    return 'ARRAY[' + ','.join(str(int(value)) for value in values) + ']::' + cast + '[]'


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument('--fixture-root', type=Path, required=True)
    parser.add_argument('--source-pgdata', type=Path, required=True)
    parser.add_argument('--target-pgdata', type=Path, required=True)
    parser.add_argument('--pg-bin', type=Path, required=True)
    parser.add_argument('--source-port', type=int, required=True)
    parser.add_argument('--target-port', type=int, required=True)
    parser.add_argument('--evidence', type=Path, required=True)
    parser.add_argument('--simulate-capture-loss', action='store_true',
                        help='requires a disposable SHARDPG_FAULT_TESTING build')
    parser.add_argument('--test-writer-lock', action='store_true',
                        help='requires a disposable SHARDPG_FAULT_TESTING build')
    parser.add_argument('--test-replay-inflight', action='store_true',
                        help='verify the durable replay attempt fence across an immediate process stop')
    args = parser.parse_args()
    _, source_pgdata, target_pgdata, evidence_path = checked_paths(args)
    if args.source_port == args.target_port or not all(1 <= p <= 65535 for p in
                                                       (args.source_port, args.target_port)):
        raise RuntimeError('source and target ports must be distinct and valid')
    psql = str(args.pg_bin / 'psql')
    pgctl = str(args.pg_bin / 'pg_ctl')
    label = uuid.uuid4().hex[:12]
    table = 'public.__baseline_replay_' + label
    other = 'public.__baseline_other_' + label
    events: list[dict] = []
    evidence = {'source_pgdata': str(source_pgdata), 'target_pgdata': str(target_pgdata),
                'source_port': args.source_port, 'target_port': args.target_port,
                'table': table, 'events': events, 'passed': False}

    def sql(port: int, statement: str, timeout: int = 120,
            pg_options: str | None = None) -> str:
        env = dict(os.environ, PGHOST='127.0.0.1', PGPORT=str(port),
                   PGUSER='postgres', PGDATABASE='postgres')
        if pg_options is not None:
            env['PGOPTIONS'] = pg_options
        return run([psql, '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-c', statement],
                   env=env, timeout=timeout)

    if (Path(sql(args.source_port, 'SHOW data_directory')).absolute() != source_pgdata or
            Path(sql(args.target_port, 'SHOW data_directory')).absolute() != target_pgdata):
        raise RuntimeError('connected source or target does not match its marked PGDATA')

    try:
        for port in (args.source_port, args.target_port):
            sql(port, f'SET citus.enable_ddl_propagation=off; '
                      f'CREATE TABLE {table}(id bigint PRIMARY KEY, payload text)')
        sql(args.target_port, f'SET citus.enable_ddl_propagation=off; '
                              f'CREATE TABLE {other}(id bigint PRIMARY KEY)')
        sql(args.target_port, f'INSERT INTO {table} VALUES (999, {quoted("target sentinel")})')
        sql(args.target_port, f'INSERT INTO {other} VALUES (7)')
        sql(args.source_port, f'INSERT INTO {table} SELECT g, repeat({quoted("source")}, 50) '
                              'FROM generate_series(1, 160) g')
        source_oid = int(sql(args.source_port, f"SELECT {quoted(table)}::regclass::oid"))
        target_oid = int(sql(args.target_port, f"SELECT {quoted(table)}::regclass::oid"))
        before_rejected = int(sql(args.source_port,
            f'SELECT partdist.get_partition_flush_lsn({source_oid}::oid)'))
        for label, prefix in (('rollback', 'BEGIN; '),
                              ('prepare', 'BEGIN; ')):
            suffix = ('ROLLBACK' if label == 'rollback' else
                      f"PREPARE TRANSACTION 'shardpg_baseline_{label}_{label}'")
            try:
                sql(args.source_port, prefix +
                    f'SELECT partdist.shard_baseline_emit({quoted(table)}::regclass); ' + suffix)
            except RuntimeError as exc:
                if 'physical baseline must run as an independent statement' not in str(exc):
                    raise AssertionError(f'{label} baseline block failed for an unexpected reason: {exc}') from exc
                events.append({'step': f'{label}_block_rejected', 'error': str(exc)[:600]})
            else:
                raise AssertionError(f'{label} block emitted a baseline')
        after_rejected = int(sql(args.source_port,
            f'SELECT partdist.get_partition_flush_lsn({source_oid}::oid)'))
        if after_rejected != before_rejected or sql(args.source_port,
                "SELECT count(*) FROM pg_catalog.pg_prepared_xacts "
                "WHERE gid LIKE 'shardpg_baseline_%'") != '0':
            raise AssertionError('rejected rollback/PREPARE path changed ParWAL or left a prepared transaction')
        if args.test_writer_lock:
            source_env = dict(os.environ, PGHOST='127.0.0.1',
                              PGPORT=str(args.source_port), PGUSER='postgres',
                              PGDATABASE='postgres',
                              PGOPTIONS='-c shardpg.test_baseline_pause_before_end_ms=5000')
            first = subprocess.Popen(
                [psql, '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-c',
                 f'SELECT partdist.shard_baseline_emit({quoted(table)}::regclass)'],
                text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                env=source_env)
            blocked_clients: list[tuple[str, subprocess.Popen]] = []
            try:
                for _ in range(100):
                    held = sql(args.source_port,
                        'SELECT count(*) FROM pg_catalog.pg_locks '
                        f"WHERE locktype='relation' AND relation={source_oid}::oid "
                        "AND mode='AccessExclusiveLock' AND granted")
                    if held != '0':
                        break
                    if first.poll() is not None:
                        raise AssertionError('baseline finished before its AccessExclusiveLock could be observed')
                    time.sleep(0.05)
                else:
                    raise AssertionError('baseline never acquired a source AccessExclusiveLock')
                for kind, statement in (
                    ('writer', f"INSERT INTO {table} VALUES (1000000, 'lock test')"),
                    ('row_lock', f'SELECT id FROM {table} WHERE id=1 FOR UPDATE'),
                    ('reader', f'SELECT count(*) FROM {table}')):
                    tag = 'shardpg_' + kind + '_' + label
                    process = subprocess.Popen(
                        [psql, '-X', '-qAt', '-v', 'ON_ERROR_STOP=1', '-c',
                         statement + f' /* {tag} */'],
                        text=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
                        env=source_env)
                    blocked_clients.append((kind, process))
                    for _ in range(50):
                        blocked = sql(args.source_port,
                            'SELECT count(*) FROM pg_catalog.pg_stat_activity '
                            f"WHERE query LIKE '%/* {tag} */%' "
                            "AND wait_event_type='Lock'")
                        if blocked != '0':
                            break
                        if process.poll() is not None:
                            raise AssertionError(f'{kind} completed before baseline END')
                        time.sleep(0.05)
                    else:
                        raise AssertionError(f'{kind} did not wait on the baseline AccessExclusiveLock')
                first_out, first_err = first.communicate(timeout=20)
                if first.returncode:
                    raise AssertionError(f'baseline failed during writer-lock test: {first_err}')
                first_base = int(first_out.strip())
                for kind, process in blocked_clients:
                    client_out, client_err = process.communicate(timeout=20)
                    if process.returncode:
                        raise AssertionError(f'{kind} failed after baseline END: {client_err or client_out}')
                first_flush = int(sql(args.source_port,
                    f'SELECT partdist.get_partition_flush_lsn({source_oid}::oid)'))
                first_stream = json.loads(sql(args.source_port,
                    'SELECT coalesce(json_agg(json_build_object('
                    "'plsn',g,'rmid',r.rmid,'info',r.info,'flags',r.flags) ORDER BY g),"
                    "'[]'::json)::text FROM generate_series("
                    f'{first_base},{first_flush}) AS seq(g) '
                    f'LEFT JOIN LATERAL partdist.partwal_read_record({source_oid}::oid,g) r ON true'))
                first_ends = [item['plsn'] for item in first_stream
                              if item['flags'] is not None and
                              item['flags'] & 4 and item['info'] == 7]
                if (len(first_ends) != 1 or not any(
                        item['plsn'] > first_ends[0] and item['flags'] is not None
                        and item['flags'] & 1 for item in first_stream)):
                    raise AssertionError(f'writer DATA did not follow baseline END: {first_stream}')
                if sql(args.source_port,
                       f'SELECT count(*) FROM {table} WHERE id=1000000') != '1':
                    raise AssertionError('concurrent writer row was lost')
                events.append({'step': 'readers_writers_waited_until_end',
                               'blocked': [kind for kind, _ in blocked_clients],
                               'base': first_base,
                               'end': first_ends[0], 'flush': first_flush,
                               'stream': first_stream})
            finally:
                for process in ([item[1] for item in blocked_clients] + [first]):
                    if process is not None and process.poll() is None:
                        process.terminate()
                        try:
                            process.communicate(timeout=5)
                        except subprocess.TimeoutExpired:
                            process.kill()
                            process.communicate(timeout=5)
        before_size = int(sql(args.target_port, f'SELECT pg_relation_size({quoted(table)}::regclass)'))
        source_size = int(sql(args.source_port, f'SELECT pg_relation_size({quoted(table)}::regclass)'))
        if source_size <= before_size:
            raise AssertionError('source heap is not larger than the target sentinel; replay size proof would be weak')
        before_other = int(sql(args.target_port, f'SELECT count(*) FROM {other}'))
        if args.simulate_capture_loss:
            before_loss = int(sql(args.source_port,
                f'SELECT partdist.get_partition_flush_lsn({source_oid}::oid)'))
            try:
                sql(args.source_port,
                    f'SELECT partdist.shard_baseline_emit({quoted(table)}::regclass)',
                    timeout=180,
                    pg_options='-c shardpg.test_baseline_capture_loss=on')
            except RuntimeError as exc:
                if 'baseline cannot emit END after a ParWAL capture loss' not in str(exc):
                    raise AssertionError(f'fault build did not reject the simulated capture loss: {exc}') from exc
                failure = str(exc)[:600]
            else:
                raise AssertionError('simulated capture loss unexpectedly emitted a complete baseline')
            after_loss = int(sql(args.source_port,
                f'SELECT partdist.get_partition_flush_lsn({source_oid}::oid)'))
            if after_loss <= before_loss:
                raise AssertionError('simulated loss attempt did not write a partial physical stream')
            partial = json.loads(sql(args.source_port,
                'SELECT coalesce(json_agg(json_build_object('
                "'plsn',g,'rmid',r.rmid,'info',r.info,'flags',r.flags) ORDER BY g),"
                "'[]'::json)::text FROM generate_series("
                f'{before_loss + 1},{after_loss}) AS seq(g) '
                f'LEFT JOIN LATERAL partdist.partwal_read_record({source_oid}::oid,g) r ON true'))
            if (not partial or partial[0]['info'] != 1 or
                    any(item['rmid'] is None or
                        (item['flags'] & 4 and item['info'] == 7) for item in partial)):
                raise AssertionError(f'failed capture emitted END or an incomplete ParWAL record: {partial}')
            events.append({'step': 'simulated_capture_loss_rejected',
                           'before': before_loss, 'after': after_loss,
                           'partial_stream': partial, 'error': failure})
        base = int(sql(args.source_port,
                       f'SELECT partdist.shard_baseline_emit({quoted(table)}::regclass)', timeout=180))
        if args.simulate_capture_loss:
            divergence = sql(args.source_port,
                f'SELECT partdist.shard_divergence({source_oid}::oid)')
            if not divergence or 'physical baseline capture lost' not in divergence:
                raise AssertionError('successful re-emit incorrectly cleared the source divergence marker')
            try:
                sql(args.source_port,
                    f'SELECT partdist.shard_clear_divergence({source_oid}::oid)')
            except RuntimeError as exc:
                if 'cannot be cleared without target recovery proof' not in str(exc):
                    raise AssertionError(f'old clear API failed for an unexpected reason: {exc}') from exc
            else:
                raise AssertionError('old no-proof clear API removed the source divergence marker')
            events.append({'step': 'emit_kept_source_divergence',
                           'reason': divergence})
        flush = int(sql(args.source_port,
                        f'SELECT partdist.get_partition_flush_lsn({source_oid}::oid)'))
        if base <= 0 or flush <= base:
            raise AssertionError(f'no FULL/FPI/END stream: base={base}, flush={flush}')
        if args.simulate_capture_loss and base <= after_loss:
            raise AssertionError('retry did not start a new physical baseline after the partial stream')
        stream = json.loads(sql(args.source_port,
            'SELECT coalesce(json_agg(json_build_object('
            "'plsn',g,'rmid',r.rmid,'info',r.info,'flags',r.flags) ORDER BY g),"
            "'[]'::json)::text FROM generate_series("
            f'{base},{flush}) AS seq(g) '
            f'LEFT JOIN LATERAL partdist.partwal_read_record({source_oid}::oid,g) r ON true'))
        if len(stream) != flush - base + 1 or any(
                item['rmid'] is None or item['info'] is None or item['flags'] is None
                for item in stream):
            raise AssertionError(f'baseline ParWAL stream has missing records: {stream}')
        ends = [item['plsn'] for item in stream
                if item['flags'] & 4 and item['info'] == 7]
        # FPI is a DATA record (flag 0x01), not an unflagged record.  The
        # first live ordering run exposed this fixture assumption after the
        # product correctly emitted FULL, FPI, END at indexes 1, 2..5, 6.
        pages = [item['plsn'] for item in stream
                 if item['rmid'] == 0 and item['flags'] & 1]
        if len(ends) != 1 or not pages or max(pages) >= ends[0]:
            raise AssertionError(f'END is missing or overtook baseline FPI pages: {stream}')
        end_plsn = ends[0]
        fileset = json.loads(sql(args.source_port,
            'SELECT json_build_object('
            "'roles',array_agg(role ORDER BY role,ord),"
            "'ords',array_agg(ord ORDER BY role,ord),"
            "'spcs',array_agg(spc ORDER BY role,ord),"
            "'dbs',array_agg(db ORDER BY role,ord),"
            "'rels',array_agg(relnum ORDER BY role,ord))::text "
            f'FROM partdist.shard_fileset({quoted(table)}::regclass)'))
        sql(args.target_port,
            f'SELECT partdist.replay_set_locmap({quoted(table)}::regclass,'
            f'{array(fileset["roles"], "integer")},{array(fileset["ords"], "integer")},'
            f'{array(fileset["spcs"], "oid")},{array(fileset["dbs"], "oid")},'
            f'{array(fileset["rels"], "oid")},{base}::bigint)')
        marker_dir = target_pgdata / 'pg_parwal' / str(target_oid)
        mode = stat.S_IMODE(marker_dir.stat().st_mode)
        try:
            marker_dir.chmod(0o500)
            try:
                sql(args.target_port, f'SELECT partdist.replay_enable({quoted(table)}::regclass)')
            except RuntimeError as exc:
                events.append({'step': 'enable_marker_write_injected_failure',
                               'error': str(exc)[:600]})
            else:
                raise AssertionError('replay_enable returned success without a writable durable marker')
        finally:
            marker_dir.chmod(mode)
        if sql(args.target_port,
               f'SELECT armed FROM partdist.replay_status() WHERE shard={target_oid}::oid') != 'f':
            raise AssertionError('replay_enable armed its slot despite marker write failure')
        sql(args.target_port, f'SELECT partdist.replay_enable({quoted(table)}::regclass)')
        if (not (marker_dir / 'replay_enabled').is_file() or
                sql(args.target_port,
                    f'SELECT armed FROM partdist.replay_status() WHERE shard={target_oid}::oid') != 't'):
            raise AssertionError('replay_enable did not leave a durable marker and armed slot')
        events.append({'step': 'baseline_emitted', 'base': base, 'end': end_plsn,
                       'flush': flush, 'stream': stream,
                       'source_oid': source_oid, 'target_oid': target_oid,
                       'source_bytes': source_size, 'target_before_bytes': before_size})

        def copy_record(index: int) -> None:
            row = json.loads(sql(args.source_port,
                'SET bytea_output=hex; '
                f'SELECT row_to_json(r)::text FROM partdist.partwal_read_record({source_oid}::oid,{index}) r'))
            if not isinstance(row, dict) or row.get('orig_lsn') is None:
                raise AssertionError(f'missing ParWAL record {index}')
            data = row.get('data') or '\\x'
            if not isinstance(data, str) or not data.startswith('\\x'):
                raise AssertionError(f'non-hex ParWAL data at {index}')
            actual = int(sql(args.target_port,
                f'SELECT partdist.partwal_follower_append({target_oid}::oid,{index},'
                f'{quoted(row["orig_lsn"])}::pg_lsn,{int(row["rmid"])},'
                f'{int(row["info"])},{int(row["flags"])},{int(row["gxid"])},'
                f"decode({quoted(data[2:])},'hex'))"))
            if actual != index:
                raise AssertionError(f'target returned {actual} for ParWAL record {index}')
            copied = json.loads(sql(args.target_port, 'SET bytea_output=hex; '
                f'SELECT row_to_json(r)::text FROM partdist.partwal_read_record({target_oid}::oid,{index}) r'))
            if copied != row:
                raise AssertionError(f'target ParWAL bytes/headers differ at record {index}')

        for index in range(1, base + 1):
            copy_record(index)
        try:
            marker_dir.chmod(0o500)
            try:
                sql(args.target_port,
                    f'SELECT partdist.replay_catchup({quoted(table)}::regclass,{base},5000)', timeout=15)
            except (RuntimeError, subprocess.TimeoutExpired) as exc:
                events.append({'step': 'open_write_injected_failure', 'error': str(exc)[:600]})
            else:
                raise AssertionError('replay unexpectedly succeeded while marker directory was unwritable')
        finally:
            marker_dir.chmod(mode)
        after_failed_size = int(sql(args.target_port, f'SELECT pg_relation_size({quoted(table)}::regclass)'))
        if after_failed_size != before_size:
            raise AssertionError('target relation changed before OPEN marker could be written')
        events.append({'step': 'before_truncate_verified', 'bytes': after_failed_size})

        sql(args.target_port,
            f'SELECT partdist.replay_catchup({quoted(table)}::regclass,{base},60000)', timeout=75)
        open_status = json.loads(sql(args.target_port,
            f'SELECT partdist.shard_baseline_status({target_oid}::oid)::text'))
        if (open_status.get('state') != 'open' or
                sql(args.target_port,
                    f'SELECT partdist.shard_baseline_pending({target_oid}::oid)') != 't'):
            raise AssertionError(f'FULL did not leave a pending durable OPEN marker: {open_status}')
        events.append({'step': 'full_replayed', 'status': open_status})
        inflight = marker_dir / 'replay_inflight'
        if args.test_replay_inflight:
            try:
                sql(args.target_port,
                    f'SELECT partdist.replay_catchup({quoted(table)}::regclass,{base + 1},1000)',
                    timeout=8)
            except RuntimeError as exc:
                if '追平超时' not in str(exc):
                    raise AssertionError(f'future-bound catchup failed unexpectedly: {exc}') from exc
                events.append({'step': 'future_bound_catchup_timed_out',
                               'error': str(exc)[:600]})
            else:
                raise AssertionError('future-bound catchup succeeded without ParWAL bytes')
            for _ in range(100):
                if inflight.is_file():
                    break
                time.sleep(0.05)
            else:
                raise AssertionError('real replay worker did not write durable in-flight marker')
            try:
                sql(args.target_port,
                    'SELECT partdist.partwal_stage_conflict_truncate('
                    f'{target_oid}::oid,902999,{base + 1},{base},1,2)')
            except RuntimeError as exc:
                if 'unresolved durable replay attempt' not in str(exc):
                    raise AssertionError(f'stage refused for the wrong reason: {exc}') from exc
                events.append({'step': 'stage_blocked_by_live_replay_attempt',
                               'error': str(exc)[:600]})
            else:
                raise AssertionError('stage mutated a partition with active replay attempt')
            if json.loads(sql(args.target_port,
                f'SELECT partdist.partwal_conflict_truncate_status({target_oid}::oid)'))['phase'] != 'none':
                raise AssertionError('replay attempt fence wrote a conflict intent')
        run([pgctl, '-D', str(target_pgdata), '-m',
             'immediate' if args.test_replay_inflight else 'fast', '-w', 'stop'])
        run([pgctl, '-D', str(target_pgdata), '-l', str(evidence_path) + '.server.log', '-w', 'start'])
        after_restart = json.loads(sql(args.target_port,
            f'SELECT partdist.shard_baseline_status({target_oid}::oid)::text'))
        if (after_restart.get('state') != 'open' or
                sql(args.target_port,
                    f'SELECT armed FROM partdist.replay_status() WHERE shard={target_oid}::oid') != 't'):
            raise AssertionError(f'OPEN or replay-enabled marker lost after normal target restart: {after_restart}')
        events.append({'step': 'open_after_restart', 'status': after_restart})
        if args.test_replay_inflight:
            if not inflight.is_file():
                raise AssertionError('in-flight replay marker vanished after process crash')
            try:
                sql(args.target_port,
                    'SELECT partdist.partwal_stage_conflict_truncate('
                    f'{target_oid}::oid,902999,{base + 1},{base},1,2)')
            except RuntimeError as exc:
                if 'unresolved durable replay attempt' not in str(exc):
                    raise AssertionError(f'post-crash stage refused for the wrong reason: {exc}') from exc
                events.append({'step': 'stage_blocked_after_process_crash',
                               'error': str(exc)[:600]})
            else:
                raise AssertionError('post-crash stage ignored replay attempt marker')

        for index in range(base + 1, end_plsn):
            copy_record(index)
        if end_plsn > base + 1:
            sql(args.target_port,
                f'SELECT partdist.replay_catchup({quoted(table)}::regclass,{end_plsn - 1},60000)',
                timeout=75)
            before_end = json.loads(sql(args.target_port,
                f'SELECT partdist.shard_baseline_status({target_oid}::oid)::text'))
            if (before_end.get('state') != 'open' or
                    sql(args.target_port,
                        f'SELECT partdist.shard_baseline_pending({target_oid}::oid)') != 't'):
                raise AssertionError(f'baseline completed before its END record: {before_end}')
            events.append({'step': 'before_end_pending', 'status': before_end,
                           'applied': end_plsn - 1})
        for index in range(end_plsn, flush + 1):
            copy_record(index)
        sql(args.target_port,
            f'SELECT partdist.replay_catchup({quoted(table)}::regclass,{flush},60000)', timeout=75)
        if args.test_replay_inflight and inflight.exists():
            raise AssertionError('successful durable replay did not clear attempt marker')
        complete = json.loads(sql(args.target_port,
            f'SELECT partdist.shard_baseline_status({target_oid}::oid)::text'))
        if complete.get('state') != 'complete' or complete.get('baseline_durable') is not True:
            raise AssertionError(f'END/checkpoint did not complete baseline: {complete}')
        target_size = int(sql(args.target_port, f'SELECT pg_relation_size({quoted(table)}::regclass)'))
        if target_size != source_size:
            raise AssertionError(f'physical heap size differs after replay: source={source_size}, target={target_size}')
        events.append({'step': 'end_checkpoint_complete', 'status': complete,
                       'target_bytes': target_size, 'copied_records': flush})
        run([pgctl, '-D', str(target_pgdata), '-m', 'fast', '-w', 'stop'])
        run([pgctl, '-D', str(target_pgdata), '-l', str(evidence_path) + '.server.log', '-w', 'start'])
        durable_after_restart = json.loads(sql(args.target_port,
            f'SELECT partdist.shard_baseline_status({target_oid}::oid)::text'))
        after_other = int(sql(args.target_port, f'SELECT count(*) FROM {other}'))
        if durable_after_restart.get('baseline_durable') is not True or after_other != before_other:
            raise AssertionError('completed baseline or unrelated target table did not survive restart')
        sql(args.source_port, 'CHECKPOINT')
        sql(args.target_port, 'CHECKPOINT')

        def member_hashes(port: int) -> list[dict]:
            return json.loads(sql(port,
                'SELECT coalesce(json_agg(json_build_object('
                "'role',role,'ord',ord,'bytes',pg_relation_size(relnum),"
                "'md5',md5(pg_read_binary_file(pg_relation_filepath(relnum::regclass)))) "
                "ORDER BY role,ord),'[]'::json)::text "
                f'FROM partdist.shard_fileset({quoted(table)}::regclass)'))

        source_members = member_hashes(args.source_port)
        target_members = member_hashes(args.target_port)
        if not source_members or source_members != target_members:
            raise AssertionError(f'physical fileset members differ after durable replay: '
                                 f'source={source_members}, target={target_members}')
        events.append({'step': 'complete_after_restart', 'status': durable_after_restart,
                       'unrelated_rows_before': before_other,
                       'unrelated_rows_after': after_other,
                       'source_members': source_members,
                       'target_members': target_members})
        sql(args.target_port, f'SELECT partdist.replay_disable({quoted(table)}::regclass)')
        if (marker_dir / 'replay_enabled').exists():
            raise AssertionError('replay_disable left the durable armed marker')
        run([pgctl, '-D', str(target_pgdata), '-m', 'fast', '-w', 'stop'])
        run([pgctl, '-D', str(target_pgdata), '-l', str(evidence_path) + '.server.log', '-w', 'start'])
        if sql(args.target_port,
               f'SELECT armed FROM partdist.replay_status() WHERE shard={target_oid}::oid') != 'f':
            raise AssertionError('replay_disable was not durable across normal restart')
        events.append({'step': 'disable_after_restart', 'armed': False})
        evidence['passed'] = True
    except Exception as exc:
        evidence['error'] = str(exc)
        raise
    finally:
        evidence_path.write_text(json.dumps(evidence, ensure_ascii=False, indent=2) + '\n')
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
