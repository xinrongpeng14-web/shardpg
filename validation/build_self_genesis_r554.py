"""Build the self-address fix in a fresh isolated Raft build/runtime copy.

Unchanged Raft objects come from r548; only raft_consensus.c is recompiled at
O0 for this test. The resulting mixed-optimization library is test-only.
"""
import hashlib
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import time
import traceback

root = Path('/work/scale-e2e-v8')
source = Path('/source/pg-raft-src')
old_build = root / 'build-current-extensions-r548/pg-raft-src'
old_runtime = root / 'runtime-current-r553'
build = root / 'build-self-genesis-r554'
runtime = root / 'runtime-self-genesis-r554'
out = root / 'evidence/build-self-genesis-r554'
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and old_build.is_dir() and old_runtime.is_dir()
assert all(not os.path.lexists(p) for p in (build, runtime, out))
previous = json.loads((root / 'evidence/build-current-extensions-r548/result.json').read_text())
old_raft = next(step for step in previous['steps'] if step['project'] == 'pg-raft-src')
assert old_raft['returncode'] == 0
assert hashlib.sha256((old_build / 'pg_raft.so').read_bytes()).hexdigest() == old_raft['library_sha256']
for key, digest in previous['source_hashes'].items():
    if key.startswith('pg-raft-src/') and key != 'pg-raft-src/src/raft_consensus.c':
        assert hashlib.sha256((Path('/source') / key).read_bytes()).hexdigest() == digest, key
out.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'steps': [], 'passed': False,
          'source_sha256': hashlib.sha256((source / 'src/raft_consensus.c').read_bytes()).hexdigest()}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, out / 'result.json')

def run(label, command, timeout=1200):
    step = {'label': label, 'command': command, 'started': time.time()}
    result['steps'].append(step)
    save()
    with (out / (label + '.log')).open('x') as log:
        proc = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, timeout=timeout,
                              check=False, env=dict(os.environ, TMPDIR=str(root)))
    step.update({'returncode': proc.returncode, 'finished': time.time()})
    save()
    if proc.returncode:
        raise RuntimeError(label + ' failed; inspect retained log')

try:
    save()
    run('copy_build', ['cp', '-a', '--reflink=auto', str(old_build), str(build)])
    assert build.resolve() == build
    candidate = build / 'src/raft_consensus.c'
    assert candidate.is_file() and not candidate.is_symlink() and candidate.resolve().is_relative_to(build)
    candidate.write_bytes((source / 'src/raft_consensus.c').read_bytes())
    assert hashlib.sha256(candidate.read_bytes()).hexdigest() == result['source_sha256']
    run('build', ['make', '-C', str(build), '-j1', 'PG_CONFIG=/work/pg-install-r506-legacy/bin/pg_config',
                  'SHARDPG_FAULT_TESTING=1', 'CFLAGS=-O0 -fPIC -fvisibility=hidden'])
    new_lib = build / 'pg_raft.so'
    assert new_lib.is_file()
    result['library_sha256'] = hashlib.sha256(new_lib.read_bytes()).hexdigest()
    assert result['library_sha256'] != old_raft['library_sha256']
    run('copy_runtime', ['cp', '-a', '--reflink=auto', str(old_runtime), str(runtime)])
    assert runtime.resolve() == runtime and not os.path.samefile(runtime, old_runtime)
    for path in runtime.rglob('*'):
        if path.is_symlink():
            assert path.resolve(strict=False).is_relative_to(runtime), str(path)
    dst = runtime / 'lib/postgresql/pg_raft.so'
    assert dst.parent.resolve().is_relative_to(runtime) and dst.is_file() and not dst.is_symlink()
    temp = dst.parent / 'pg_raft.so.r554-new'
    assert not os.path.lexists(temp)
    with temp.open('xb') as stream:
        stream.write(new_lib.read_bytes())
        stream.flush()
        os.fsync(stream.fileno())
    os.chmod(temp, 0o755)
    os.replace(temp, dst)
    assert hashlib.sha256(dst.read_bytes()).hexdigest() == result['library_sha256']
    for option in ('--bindir', '--pkglibdir', '--sharedir', '--pgxs'):
        path = Path(subprocess.check_output([str(runtime / 'bin/pg_config'), option], text=True).strip())
        assert path.is_relative_to(runtime), (option, str(path))
    assert hashlib.sha256((source / 'src/raft_consensus.c').read_bytes()).hexdigest() == result['source_sha256']
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out), 'runtime': str(runtime)}))
