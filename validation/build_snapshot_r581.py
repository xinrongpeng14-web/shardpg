"""Build current extension sources in isolated copies with default production flags, without installation.

Does not modify PostgreSQL runtime, a data directory, or any existing build.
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
source_root = root / 'build-current-extensions-r579'
out = root / 'evidence/build-snapshot-r581'
build = root / 'build-snapshot-r581'
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and not out.exists() and not build.exists()
assert os.stat(root).st_dev == os.stat('/work').st_dev == os.stat('/').st_dev
out.mkdir(exist_ok=False)
build.mkdir(exist_ok=False)
result = {'scope': 'Clean default-flags build of the immutable r579 source snapshot, not the subsequent workspace state.', 'started': time.time(), 'steps': [], 'source_hashes': {}, 'passed': False}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, out / 'result.json')

try:
    save()
    captured=json.loads((root/'evidence/build-current-extensions-r579/result.json').read_text())
    assert captured['source_hashes'] and captured.get('error', '').startswith('TimeoutExpired')
    for project in ('pg-raft-src', 'pg-partdist-src'):
        src, dst = source_root / project, build / project
        for directory, names, files in os.walk(src, followlinks=False):
            for name in names + files:
                path = Path(directory) / name
                assert not path.is_symlink(), 'source symlink cannot enter isolated build: ' + str(path)
        shutil.copytree(src, dst, ignore=shutil.ignore_patterns('.git', '__pycache__', '*.o', '*.so', '*.bc', '*.pyc'))
        for path in src.rglob('*'):
            if path.is_file() and (path.suffix in ('.c', '.h', '.sql', '.control') or path.name == 'Makefile'):
                rel = path.relative_to(src)
                data = path.read_bytes()
                assert (dst / rel).read_bytes() == data, str(path)
                key=project + '/' + str(rel)
                result['source_hashes'][key] = hashlib.sha256(data).hexdigest()
                assert captured['source_hashes'][key] == result['source_hashes'][key], key
        save()
    for project in ('pg-raft-src', 'pg-partdist-src'):
        command = ['make', '-C', str(build / project), '-j2',
                   'PG_CONFIG=/work/pg-install-r506-legacy/bin/pg_config']
        step = {'project': project, 'command': command, 'started': time.time()}
        result['steps'].append(step)
        save()
        with (out / (project + '.log')).open('x') as stream:
            proc = subprocess.run(command, stdout=stream, stderr=subprocess.STDOUT,
                                  timeout=3600, check=False, env=dict(os.environ, TMPDIR=str(build)))
        step.update({'returncode': proc.returncode, 'finished': time.time()})
        save()
        if proc.returncode:
            raise RuntimeError(project + ' build failed; inspect retained log')
        library = build / project / ('pg_raft.so' if project == 'pg-raft-src' else 'pg_partdist.so')
        assert library.is_file()
        step['library_sha256'] = hashlib.sha256(library.read_bytes()).hexdigest()
        save()
    for key, digest in result['source_hashes'].items():
        assert hashlib.sha256((source_root / key).read_bytes()).hexdigest() == digest, key
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out)}))
