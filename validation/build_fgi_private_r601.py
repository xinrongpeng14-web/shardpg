"""Build one hash-checked private runtime inside the disposable fixture only."""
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
source = Path('/source')
work = root / 'build-fgi-private-r601'
runtime = root / 'runtime-fgi-private-r601'
stage = root / 'stage-fgi-private-r601'
out = root / 'evidence/build-fgi-private-r601'
base = Path('/work/pg-install-r506-legacy')
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and base.resolve() == base and base.is_dir()
assert all(not os.path.lexists(p) for p in (work, runtime, stage, out))
for p in (work, stage, out):
    p.mkdir()
result = {'started': time.time(), 'steps': [], 'passed': False}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False))
    os.replace(tmp, out / 'result.json')

def manifest(path):
    return {str(p.relative_to(path)): hashlib.sha256(p.read_bytes()).hexdigest()
            for p in sorted(path.rglob('*')) if p.is_file() and not p.is_symlink()}

def run(label, cmd, timeout=1800):
    step = {'name': label, 'command': cmd, 'started': time.time()}
    result['steps'].append(step)
    save()
    with (out / (label + '.log')).open('x') as log:
        proc = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT,
                              check=False, timeout=timeout, env=dict(os.environ, LC_ALL='C'))
    step.update(returncode=proc.returncode, finished=time.time())
    save()
    if proc.returncode:
        raise RuntimeError(label + ' failed; inspect log')

try:
    save()
    result['source_sha256'] = {}
    for project in ('pg-raft-src', 'pg-partdist-src'):
        before = manifest(source / project)
        shutil.copytree(source / project, work / project, symlinks=True)
        after = manifest(source / project)
        copied = manifest(work / project)
        if before != after or before != copied:
            raise RuntimeError(project + ' changed while copying; discard this build and use a new path')
        result['source_sha256'][project] = copied
    save()
    for project in ('pg-raft-src', 'pg-partdist-src'):
        run('clean_' + project, ['make', '-C', str(work / project), 'clean',
                                 'PG_CONFIG=' + str(base / 'bin/pg_config')])
        run('build_' + project, ['make', '-C', str(work / project), '-j2',
                                 'PG_CONFIG=' + str(base / 'bin/pg_config')])
        run('stage_' + project, ['make', '-C', str(work / project), 'install',
                                 'PG_CONFIG=' + str(base / 'bin/pg_config'), 'DESTDIR=' + str(stage)])
    run('copy_private_runtime', ['cp', '-a', '--reflink=auto', str(base), str(runtime)])
    for p in runtime.rglob('*'):
        if p.is_symlink():
            assert p.resolve(strict=False).is_relative_to(runtime), 'external runtime symlink: ' + str(p)
    prefix = stage / base.relative_to('/')
    for src in sorted(prefix.rglob('*')):
        if src.is_dir():
            continue
        assert src.is_file() and not src.is_symlink()
        dst = runtime / src.relative_to(prefix)
        assert dst.parent.is_dir() and dst.parent.resolve().is_relative_to(runtime)
        tmp = dst.parent / (dst.name + '.r601-new')
        assert not os.path.lexists(tmp)
        with tmp.open('xb') as f:
            f.write(src.read_bytes())
            f.flush()
            os.fsync(f.fileno())
        os.chmod(tmp, src.stat().st_mode & 0o777)
        os.replace(tmp, dst)
    result['libraries'] = {name: hashlib.sha256((runtime / 'lib/postgresql' / name).read_bytes()).hexdigest()
                           for name in ('pg_raft.so', 'pg_partdist.so')}
    for flag in ('--bindir', '--pkglibdir', '--sharedir', '--pgxs'):
        assert Path(subprocess.check_output([str(runtime / 'bin/pg_config'), flag], text=True).strip()).is_relative_to(runtime)
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'runtime': str(runtime), 'evidence': str(out)}))
