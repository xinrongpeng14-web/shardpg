"""Prepare a fresh private runtime from the validated build, without starting it.

Install first into a new DESTDIR, then copy its regular files only into a new
private runtime. Never install into the original PostgreSQL prefix.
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
base = Path('/work/pg-install-r506-legacy')
build = root / 'build-current-extensions-r548'
out = root / 'evidence/prepare-current-runtime-r550'
runtime = root / 'runtime-current-r550'
stage = root / 'runtime-stage-r550'
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and base.resolve() == base and base.is_dir()
assert all(not p.exists() and not p.is_symlink() for p in (out, runtime, stage))
prior = json.loads((root / 'evidence/build-current-extensions-r548/result.json').read_text())
assert prior['passed'] is True
for key, digest in prior['source_hashes'].items():
    assert hashlib.sha256((Path('/source') / key).read_bytes()).hexdigest() == digest, key
out.mkdir(exist_ok=False)
stage.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'steps': [], 'files': {}, 'passed': False}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, out / 'result.json')

def run(label, command, timeout=1200):
    step = {'label': label, 'command': command, 'started': time.time()}
    result['steps'].append(step)
    save()
    with (out / (label + '.log')).open('x') as log:
        proc = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT,
                              timeout=timeout, check=False, env=dict(os.environ, TMPDIR=str(stage)))
    step.update({'returncode': proc.returncode, 'finished': time.time()})
    save()
    if proc.returncode:
        raise RuntimeError(label + ' failed; inspect retained log')

try:
    save()
    run('copy_runtime', ['cp', '-a', '--reflink=auto', str(base), str(runtime)])
    assert runtime.is_dir() and runtime.resolve() == runtime and not os.path.samefile(runtime, base)
    for path in runtime.rglob('*'):
        if path.is_symlink():
            assert path.resolve(strict=False).is_relative_to(runtime), 'external runtime symlink: ' + str(path)
    for project in ('pg-raft-src', 'pg-partdist-src'):
        run('stage_' + project, ['make', '-C', str(build / project), 'install',
            'PG_CONFIG=' + str(base / 'bin/pg_config'), 'SHARDPG_FAULT_TESTING=1',
            'DESTDIR=' + str(stage)])
    staged_prefix = stage / base.relative_to('/')
    assert staged_prefix.is_dir() and staged_prefix.resolve().is_relative_to(stage)
    for src in sorted(staged_prefix.rglob('*')):
        if src.is_dir():
            continue
        assert src.is_file() and not src.is_symlink(), str(src)
        dst = runtime / src.relative_to(staged_prefix)
        assert dst.parent.is_dir() and dst.parent.resolve().is_relative_to(runtime), str(dst)
        temp = dst.parent / (dst.name + '.r550-new')
        assert not temp.exists() and not temp.is_symlink()
        data = src.read_bytes()
        with temp.open('xb') as stream:
            stream.write(data)
            stream.flush()
            os.fsync(stream.fileno())
        os.chmod(temp, src.stat().st_mode & 0o777)
        os.replace(temp, dst)
        assert dst.is_file() and not dst.is_symlink() and dst.read_bytes() == data
        result['files'][str(dst.relative_to(runtime))] = hashlib.sha256(data).hexdigest()
    for project, so in (('pg-raft-src', 'pg_raft.so'), ('pg-partdist-src', 'pg_partdist.so')):
        assert result['files']['lib/postgresql/' + so] == next(
            s['library_sha256'] for s in prior['steps'] if s['project'] == project)
    pg_config = runtime / 'bin/pg_config'
    for option in ('--bindir', '--pkglibdir', '--sharedir', '--pgxs'):
        path = Path(subprocess.check_output([str(pg_config), option], text=True).strip())
        assert path.is_relative_to(runtime), (option, str(path))
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out), 'runtime': str(runtime)}))
