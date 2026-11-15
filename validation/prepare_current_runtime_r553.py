"""Assemble a private runtime from verified Raft and unchanged partdist builds.

The partdist C build is reused only after checking the complete C/header/control
and Makefile set against the earlier successful build. Current SQL and CLI
scripts are copied into the private runtime. No server is started or installed
into an existing PostgreSQL prefix.
"""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import time
import traceback

root = Path('/work/scale-e2e-v8')
source = Path('/source')
base = Path('/work/pg-install-r506-legacy')
raft_build = root / 'build-current-extensions-r548/pg-raft-src'
old_partdist = Path('/work/pg-partdist-src-r426-candidates/pg_partdist.so')
runtime = root / 'runtime-current-r553'
out = root / 'evidence/prepare-current-runtime-r553'
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and base.resolve() == base and base.is_dir()
assert not os.path.lexists(runtime) and not os.path.lexists(out)
current = json.loads((root / 'evidence/build-current-extensions-r548/result.json').read_text())
raft = next(x for x in current['steps'] if x['project'] == 'pg-raft-src')
assert raft['returncode'] == 0
assert hashlib.sha256((raft_build / 'pg_raft.so').read_bytes()).hexdigest() == raft['library_sha256']
for key, digest in current['source_hashes'].items():
    assert hashlib.sha256((source / key).read_bytes()).hexdigest() == digest, key
old_dir = source / 'validation/evidence_candidate_build_r431'
old = json.loads((old_dir / 'build-prepare-candidates-r426/result.json').read_text())
assert old['passed'] is True
old_hashes = {key: digest for key, digest in old['source_hashes'].items()
              if key.startswith('pg-partdist-src/') and
              (key.endswith(('.c', '.h', '.control')) or key.endswith('/Makefile'))}
src_dir = source / 'pg-partdist-src'
current_keys = {str(path.relative_to(source)) for path in src_dir.rglob('*') if path.is_file()
                and (path.suffix in ('.c', '.h', '.control') or path.name == 'Makefile')}
assert current_keys == set(old_hashes)
for key, digest in old_hashes.items():
    assert hashlib.sha256((source / key).read_bytes()).hexdigest() == digest, key
installed = json.loads((old_dir / 'stage-private-runtime-r429/result.json').read_text())
assert hashlib.sha256(old_partdist.read_bytes()).hexdigest() == installed['files']['lib/postgresql/pg_partdist.so']['sha256']
out.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'files': {}, 'passed': False,
          'raft_sha256': raft['library_sha256'],
          'partdist_sha256': installed['files']['lib/postgresql/pg_partdist.so']['sha256'],
          'verified_partdist_source_files': len(old_hashes)}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, out / 'result.json')

def install(src, relative, executable=False):
    dst = runtime / relative
    assert src.is_file() and not src.is_symlink(), str(src)
    assert dst.parent.is_dir() and dst.parent.resolve().is_relative_to(runtime), str(dst)
    temp = dst.parent / (dst.name + '.r553-new')
    assert not os.path.lexists(temp)
    data = src.read_bytes()
    with temp.open('xb') as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())
    os.chmod(temp, 0o755 if executable else 0o644)
    os.replace(temp, dst)
    assert dst.is_file() and not dst.is_symlink() and dst.read_bytes() == data
    result['files'][str(relative)] = hashlib.sha256(data).hexdigest()

try:
    save()
    with (out / 'copy_runtime.log').open('x') as stream:
        proc = subprocess.run(['cp', '-a', '--reflink=auto', str(base), str(runtime)],
                              stdout=stream, stderr=subprocess.STDOUT, timeout=300, check=False)
    assert proc.returncode == 0
    assert runtime.is_dir() and runtime.resolve() == runtime and not os.path.samefile(runtime, base)
    for path in runtime.rglob('*'):
        if path.is_symlink():
            assert path.resolve(strict=False).is_relative_to(runtime), 'external runtime symlink: ' + str(path)
    install(raft_build / 'pg_raft.so', Path('lib/postgresql/pg_raft.so'), True)
    install(old_partdist, Path('lib/postgresql/pg_partdist.so'), True)
    for project, control in (('pg-raft-src', 'pg_raft.control'), ('pg-partdist-src', 'pg_partdist.control')):
        install(source / project / control, Path('share/postgresql/extension') / control)
        for sql in sorted((source / project / 'sql').glob('*.sql')):
            install(sql, Path('share/postgresql/extension') / sql.name)
    for name in ('pg_raft_init_history', 'pg_raft_repair_history_component',
                 'pg_raft_repair_cluster_identity', 'pg_raft_repair_local_incarnation', 'pg_raft_node_genesis'):
        install(raft_build / name, Path('bin') / name, True)
    install(source / 'pg-raft-src/tools/pg_raft_initdb', Path('bin/pg_raft_initdb'), True)
    for name in ('shardpgctl', 'shardpgctl.py'):
        install(source / 'pg-partdist-src/tools/shardpgctl' / name, Path('bin') / name, True)
    for option in ('--bindir', '--pkglibdir', '--sharedir', '--pgxs'):
        path = Path(subprocess.check_output([str(runtime / 'bin/pg_config'), option], text=True).strip())
        assert path.is_relative_to(runtime), (option, str(path))
    assert result['files']['lib/postgresql/pg_raft.so'] == result['raft_sha256']
    assert result['files']['lib/postgresql/pg_partdist.so'] == result['partdist_sha256']
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out), 'runtime': str(runtime)}))
