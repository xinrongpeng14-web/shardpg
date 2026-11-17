"""Real native PG 2PC image tests, only in the designated disposable container.

Builds the complete production pg_partdist library against the private patched
kernel. Loads its observation API dynamically, with only Citus preloaded.
These tests do not enable VACU driver prepare or claim business/quorum safety.
"""
import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path
import re
import shutil
import signal
import socket
import subprocess
import time
import traceback

parser = argparse.ArgumentParser()
parser.add_argument('--run', required=True)
parser.add_argument('--reuse-build')
parser.add_argument('--citus-build')
parser.add_argument('--driver-seal', action='store_true')
parser.add_argument('--branch-seal',action='store_true')
parser.add_argument('--prepared-scope', action='store_true')
parser.add_argument('--prepared-finish',action='store_true')
parser.add_argument('--finish-policy',action='store_true')
parser.add_argument('--scope-only',action='store_true')
parser.add_argument('--kernel-build',default='driver-kernel-r2')
args = parser.parse_args()
assert re.fullmatch(r'native-prepared-r[0-9]+', args.run)
assert args.reuse_build is None or re.fullmatch(r'native-prepared-r[0-9]+', args.reuse_build)
assert args.citus_build is None or re.fullmatch(r'driver-citus-r[0-9]+', args.citus_build)
assert re.fullmatch(r'driver-kernel-r[0-9]+',args.kernel_build)
assert not args.scope_only or (args.prepared_scope and not args.driver_seal)
assert socket.gethostname() == '118ac2a4668c'
base = Path('/work/scale-e2e-v8/normal-current-afa936b')
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0
kernel = base/args.kernel_build
assert json.loads((kernel/'status.json').read_text())['stage'] == 'complete'
prefix = kernel/'install'
root = base/args.run
assert not root.exists()


def pg_pids():
    found = []
    for p in Path('/proc').glob('[0-9]*/comm'):
        try:
            if p.read_text().strip() == 'postgres': found.append(int(p.parent.name))
        except FileNotFoundError: pass
    return found


assert not pg_pids(), pg_pids()
root.mkdir()
data = root/'data'
events = []
result = {'passed': False, 'scope': 'Original native prepared image observation only; not VACU driver integration, data replication, migration or power-loss acceptance.'}
started = False


def run(argv, name, check=True, timeout=180, user=False, input=None):
    if user: argv = ['runuser', '-u', 'postgres', '--'] + list(map(str, argv))
    else: argv = list(map(str, argv))
    r = subprocess.run(argv, input=input, capture_output=True, text=True, timeout=timeout)
    (root/(name+'.stdout')).write_text(r.stdout)
    (root/(name+'.stderr')).write_text(r.stderr)
    events.append({'name': name, 'argv': argv, 'returncode': r.returncode})
    (root/'commands.json').write_text(json.dumps(events, indent=2))
    if check: assert r.returncode == 0, (name, r.returncode, r.stderr[-4000:])
    return r


psql = [prefix/'bin/psql', '-X', '-h', '127.0.0.1', '-p', '19421', '-U', 'postgres',
        '-d', 'postgres', '-v', 'ON_ERROR_STOP=1', '-At']
serial = 0


def sql(statement, name=None, check=True, database=None, input_mode=False):
    global serial
    serial += 1
    argv = list(psql)
    if database: argv[argv.index('-d')+1] = database
    if input_mode: argv = [x for x in argv if x != 'ON_ERROR_STOP=1']; argv.remove('-v')
    else: argv += ['-c', statement]
    return run(argv, name or 'sql-%03d' % serial, check, user=True,
               input=statement if input_mode else None)


def proof(gid, name):
    r = sql("SELECT partdist.native_prepared_proof('%s')" % gid, name)
    value = json.loads(r.stdout)
    assert value['gid'] == gid and value['authorizes_vote'] is False
    assert len(value['digest']) == 64 and int(value['full_xid']) >= 3
    assert value['image_bytes'] > 0
    return value


def prepare(gid, row):
    sql("BEGIN; INSERT INTO public.native_proof_rows VALUES (%d); PREPARE TRANSACTION '%s'" % (row, gid), 'prepare-'+gid)


def reap():
    while True:
        try:
            pid, _ = os.waitpid(-1, os.WNOHANG)
            if pid == 0: return
        except ChildProcessError: return


def start(name):
    global started
    run([prefix/'bin/pg_ctl', '-D', data, '-l', root/'server.log', '-w', '-t', '45', 'start'], name, user=True)
    started = True


def stop(name):
    global started
    r = run([prefix/'bin/pg_ctl', '-D', data, '-w', '-t', '30', '-m', 'fast', 'stop'], name, user=True, check=False, timeout=40)
    if r.returncode:
        run([prefix/'bin/pg_ctl', '-D', data, '-w', '-t', '15', '-m', 'immediate', 'stop'], name+'-immediate', user=True, check=False, timeout=25)
    started = False
    for _ in range(100):
        reap()
        if not pg_pids(): return
        time.sleep(.05)
    assert not pg_pids(), pg_pids()


try:
    # Copy only Citus's extension headers/library into this NEW private prefix.
    # Neither the old SDK nor any five-node cluster runtime is modified.
    old = Path('/work/pg-install')
    citus_include = None
    citus_library_dir = prefix/'lib/postgresql'
    if args.citus_build:
        citus_root = base/args.citus_build
        assert json.loads((citus_root/'status.json').read_text())['stage'] == 'complete'
        citus_manifest = json.loads((citus_root/'manifest.json').read_text())
        citus_library = Path(citus_manifest['citus_library'])
        assert hashlib.sha256(citus_library.read_bytes()).hexdigest() == citus_manifest['sha256']
        citus_library_dir = citus_library.parent
        # Citus may have been staged against an earlier compatible PG prefix.
        # Use its actual build manifest, never invent a stage at the new path.
        citus_pg_prefix=Path(citus_manifest['pg_config']).parent.parent
        citus_include = citus_root/'stage'/str(citus_pg_prefix/'include/postgresql/server').lstrip('/')
        assert (citus_include/'distributed/remote_transaction.h').exists()
    for sub in ['distributed', 'columnar']:
        source = old/'include/postgresql/server'/sub
        if source.exists():
            destination = prefix/'include/postgresql/server'/sub
            if not destination.exists(): shutil.copytree(source, destination)
    for library_file in (old/'lib/postgresql').glob('citus*.so'):
        shutil.copy2(library_file, prefix/'lib/postgresql'/library_file.name)
    for source in (old/'share/postgresql/extension').glob('citus*'):
        if source.is_file(): shutil.copy2(source, prefix/'share/postgresql/extension'/source.name)
    library = prefix/'lib/postgresql/pg_partdist.so'
    include = prefix/'include/postgresql/server'
    observer = root/'native_observer.so'
    if args.reuse_build:
        previous = base/args.reuse_build
        source = previous/'partdist-source'
        prior_result = json.loads((previous/'result.json').read_text())
        assert prior_result.get('matched_citus_build')==args.citus_build,'A changed Citus build requires matching headers and a fresh production build.'
        assert hashlib.sha256((prefix/'bin/postgres').read_bytes()).hexdigest()==prior_result['artifacts'][str(prefix/'bin/postgres')]
        assert hashlib.sha256(library.read_bytes()).hexdigest() == prior_result['artifacts'][str(library)]
        assert hashlib.sha256((previous/'native_observer.so').read_bytes()).hexdigest() == prior_result['artifacts'][str(previous/'native_observer.so')]
        # Reuse a successful build only when every compilation input and the
        # SQL/observer used below still match the current working tree.
        for relative in ['src', 'include', 'sql', 'test']:
            current = Path('/source/pg-partdist-src')/relative
            for file in current.rglob('*'):
                if file.is_file() and file.suffix in ('.c', '.h', '.sql'):
                    counterpart = source/file.relative_to(Path('/source/pg-partdist-src'))
                    assert counterpart.read_bytes() == file.read_bytes(), str(file)
        assert (source/'Makefile').read_bytes() == Path('/source/pg-partdist-src/Makefile').read_bytes()
        result['reused_unchanged_successful_build'] = str(previous)
    else:
        source = root/'partdist-source'
        shutil.copytree('/source/pg-partdist-src', source,
                        ignore=shutil.ignore_patterns('*.o', '*.so', '*.bc', '.git', '__pycache__'))
        build_command = ['nice', '-n', '10', 'make', '-C', source, '-j2', 'PG_CONFIG='+str(prefix/'bin/pg_config')]
        if citus_include:
            build_command += ['PG_CPPFLAGS=-I'+str(source/'include')+' -I'+str(citus_include)+' -I'+str(prefix/'include')]
        run(build_command, 'partdist-build', timeout=1200)
        shutil.copy2(source/'pg_partdist.so', library)
    # The helper uses the versioned production rendezvous, not a private C
    # symbol (PGXS builds extension-internal functions with hidden visibility).
    run(['cc', '-Wall', '-Werror=implicit-function-declaration', '-fPIC', '-shared',
         '-I'+str(include), '-I/source/pg-partdist-src/include',
         '/source/pg-partdist-src/test/native_prepared_observer.c',
         '-o', observer], 'observer-build')
    result['artifacts'] = {str(p): hashlib.sha256(p.read_bytes()).hexdigest()
                           for p in [prefix/'bin/postgres', library, observer,
                                     citus_library_dir/'citus.so', citus_library_dir/'citus_columnar.so']}
    os.chmod(root, 0o755)
    data.mkdir()
    # Query the actual account IDs rather than assume the image's UID layout.
    import pwd
    account = pwd.getpwnam('postgres')
    os.chown(data, account.pw_uid, account.pw_gid)
    log = root/'server.log'; log.touch(); os.chown(log, account.pw_uid, account.pw_gid)
    run([prefix/'bin/initdb', '-D', data, '-A', 'trust', '--locale=C', '--no-instructions'], 'initdb', user=True)
    with (data/'postgresql.conf').open('a') as f:
        preload = str(citus_library_dir/'citus.so') if args.citus_build else 'citus'
        f.write("\nport=19421\nlisten_addresses='127.0.0.1'\nshared_preload_libraries='%s'\ndynamic_library_path='%s:$libdir'\nmax_prepared_transactions=32\ncheckpoint_timeout='1h'\nmax_wal_size='1GB'\nfsync=on\nsynchronous_commit=on\n" % (preload, citus_library_dir))
    start('start-initial')
    sql("CREATE SCHEMA partdist; CREATE TABLE public.native_proof_rows(id integer PRIMARY KEY)", 'schema')
    sql((source/'sql/native_prepared_proof.sql').read_text(), 'install-production-proof')
    sql("CREATE FUNCTION public.hold_native(text,integer) RETURNS boolean LANGUAGE C STRICT AS '%s','test_native_prepared_hold'; "
        "CREATE FUNCTION public.error_native(text) RETURNS boolean LANGUAGE C STRICT AS '%s','test_native_prepared_error'; "
        "CREATE FUNCTION public.decline_native(text) RETURNS boolean LANGUAGE C STRICT AS '%s','test_native_prepared_decline'" % (observer, observer, observer), 'install-observers')
    sql("CREATE FUNCTION partdist.driver_protocol_status() RETURNS jsonb LANGUAGE C AS '$libdir/pg_partdist','partdist_dtx_driver_protocol_status'", 'install-status')
    status = json.loads(sql('SELECT partdist.driver_protocol_status()', 'protocol-status').stdout)
    assert status['native_prepared_image_ready'] and not status['driver_prepare_ready']
    if args.citus_build:
        assert status['kernel_hook_slots_present'] and status['citus_scoped_hook_present']
        result['matched_citus_build'] = args.citus_build
    result['protocol_status'] = status
    if not args.scope_only:
        prepare('native_proof_wal', 1)
        wal = proof('native_proof_wal', 'wal-image')
        assert wal['source'] == 'pg_wal'
        assert sql('SELECT count(*) FROM public.native_proof_rows', 'prepared-invisible').stdout.strip() == '0'
        sql('CHECKPOINT', 'checkpoint')
        checkpoint = proof('native_proof_wal', 'checkpoint-image')
        assert checkpoint['source'] == 'pg_twophase' and checkpoint['digest'] == wal['digest']
        stop('stop-normal'); start('restart-normal')
        normal = proof('native_proof_wal', 'normal-restart-image')
        assert normal['digest'] == wal['digest'] and normal['full_xid'] == wal['full_xid']
        # Concurrent native completion is refused during the actual observer.
        env = dict(os.environ, PGAPPNAME='native-proof-holder')
        with (root/'hold.stdout').open('w') as out, (root/'hold.stderr').open('w') as err:
            holder = subprocess.Popen(['runuser', '-u', 'postgres', '--']+list(map(str, psql))+['-c', "SELECT public.hold_native('native_proof_wal',4000)"], stdout=out, stderr=err, env=env)
            try:
                held = False
                for _ in range(50):
                    r = sql("SELECT count(*) FROM pg_stat_activity WHERE application_name='native-proof-holder' AND wait_event_type='Extension'", check=True)
                    if r.stdout.strip() == '1': held = True; break
                    time.sleep(.04)
                assert held, 'observer never acquired the native GXACT'
                blocked = sql("COMMIT PREPARED 'native_proof_wal'", 'concurrent-finish', check=False)
                assert blocked.returncode != 0 and 'busy' in blocked.stderr.lower(), blocked.stderr
                assert holder.wait(timeout=15) == 0
            finally:
                if holder.poll() is None: holder.terminate(); holder.wait(timeout=10)
        # ERROR and a declined observation release the native lock in this same
        # backend; connection exit is not used as the mechanism that releases it.
        r = sql("SELECT public.error_native('native_proof_wal');\nSELECT (partdist.native_prepared_proof('native_proof_wal')->>'gid');\nSELECT public.decline_native('native_proof_wal');\nSELECT (partdist.native_prepared_proof('native_proof_wal')->>'gid');\n", 'same-backend-error-and-decline', input_mode=True)
        assert r.stderr.count('native image observer test error') == 1, r.stderr
        assert r.stdout.strip().splitlines() == ['native_proof_wal', 'f', 'native_proof_wal'], r.stdout
        file = data/'pg_twophase'/('%08X' % (int(wal['full_xid']) & 0xffffffff))
        original = file.read_bytes(); damaged = bytearray(original); damaged[-1] ^= 1
        (root/'twophase-original.bin').write_bytes(original)
        try:
            with file.open('wb') as f: f.write(damaged); f.flush(); os.fsync(f.fileno())
            bad = sql("SELECT partdist.native_prepared_proof('native_proof_wal')", 'corrupt-file', check=False)
            assert bad.returncode != 0 and 'CRC checksum' in bad.stderr, bad.stderr
            assert sql("SELECT count(*) FROM pg_prepared_xacts WHERE gid='native_proof_wal'", 'corrupt-still-prepared').stdout.strip() == '1'
        finally:
            with file.open('wb') as f: f.write(original); f.flush(); os.fsync(f.fileno())
        assert proof('native_proof_wal', 'restored-file')['digest'] == wal['digest']
        sql("COMMIT PREPARED 'native_proof_wal'", 'commit-original')
        assert sql('SELECT array_agg(id ORDER BY id) FROM public.native_proof_rows', 'committed-data').stdout.strip() == '{1}'
        assert sql("SELECT partdist.native_prepared_proof('native_proof_wal')", 'completed-not-prepared', check=False).returncode != 0
        prepare('native_proof_wal', 2)
        reused = proof('native_proof_wal', 'reused-gid')
        assert reused['full_xid'] != wal['full_xid'] and reused['digest'] != wal['digest']
        # Kill the exact new test postmaster, retain all original files, and let
        # native crash recovery rediscover the still-prepared transaction.
        before = pg_pids()
        postmaster = int((data/'postmaster.pid').read_text().splitlines()[0])
        assert postmaster in before
        os.kill(postmaster, signal.SIGKILL); started = False
        for _ in range(200):
            reap()
            if not pg_pids(): break
            time.sleep(.05)
        assert not pg_pids(), pg_pids()
        (root/'crash.json').write_text(json.dumps({'kind': 'SIGKILL of exact disposable postmaster, not power loss', 'postmaster': postmaster, 'original_pids': before}))
        start('restart-after-process-crash')
        recovered = proof('native_proof_wal', 'crash-recovered-image')
        assert recovered['digest'] == reused['digest'] and recovered['full_xid'] == reused['full_xid']
        sql("ROLLBACK PREPARED 'native_proof_wal'", 'rollback-recovered')
        assert sql('SELECT array_agg(id ORDER BY id) FROM public.native_proof_rows', 'rollback-data').stdout.strip() == '{1}'
        assert sql('SELECT count(*) FROM pg_prepared_xacts', 'no-prepared-left').stdout.strip() == '0'
        for gid in ['', 'x'*64, 'not present']:
            assert sql("SELECT partdist.native_prepared_proof('%s')" % gid, check=False).returncode != 0
        result.update(passed=True, wal=wal, checkpoint=checkpoint, normal_restart=normal,
                      reused_gid=reused, process_crash_recovery=recovered,
                      concurrent_finish_refused=True, same_backend_error_and_decline_cleanup=True,
                      corrupted_file_refused_without_completing=True, driver_prepare_ready=False)
    if args.driver_seal:
        from test_native_driver_seal import run as driver_seal_tests
        driver_seal_tests(globals())
    if args.prepared_scope:
        from test_native_prepared_scope import run as prepared_scope_tests
        prepared_scope_tests(globals())
        if args.scope_only:
            result.update(passed=True,scope='Production native prepared transaction-lifetime exclusion only; no Raft vote or business acceptance.',driver_prepare_ready=False)
    if args.branch_seal:
        from test_native_prepared_branch import run as prepared_branch_tests
        prepared_branch_tests(globals())
    if args.prepared_finish:
        from test_native_prepared_finish import run as prepared_finish_tests
        prepared_finish_tests(globals())
    if args.finish_policy:
        from test_native_finish_policy import run as finish_policy_tests
        finish_policy_tests(globals())
except BaseException:
    result['passed'] = False
    result['failure'] = traceback.format_exc()
    raise
finally:
    try:
        if started or pg_pids(): stop('final-stop')
        reap()
        result['remaining_postgres_pids'] = pg_pids()
        result['remaining_zombies'] = [str(p.parent.name) for p in Path('/proc').glob('[0-9]*/status')
                                       if 'State:\tZ' in p.read_text()]
    finally:
        (root/'result.json').write_text(json.dumps(result, indent=2))
        print(json.dumps(result))
