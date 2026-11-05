"""Offline incremental build in the one disposable container; no host install."""
import json
import pathlib
import shutil
import socket
import subprocess
import time

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
# Compile only after the live runner ended and the marked fixture stopped.
assert json.loads((root/'evidence/quiesce-r117/result.json').read_text())['passed']
assert json.loads((root/'evidence/component-retry-r114/result.json').read_text())['passed']
out = root/'evidence/build-r117'
out.mkdir(exist_ok=False)
result = {'scope': __doc__, 'steps': [], 'changed_files': {}}
def save():
    (out/'result.json').write_text(json.dumps(result, indent=2))
def run(args, label):
    t = time.monotonic()
    with (out/(label+'.log')).open('w') as f:
        p = subprocess.run(args, stdout=f, stderr=subprocess.STDOUT, timeout=600)
    result['steps'].append({'label': label, 'code': p.returncode, 'seconds': time.monotonic()-t})
    save()
    assert p.returncode == 0, label
    print(label, 'PASS', flush=True)
try:
    for name, previous in [('pg-raft-src', 'r115-recovery'), ('pg-partdist-src', 'r115-recovery')]:
        dest = pathlib.Path('/work')/(name+'-r117-recovery')
        shutil.copytree(pathlib.Path('/work')/(name+'-'+previous), dest)
        changed = []
        for source in (pathlib.Path('/source')/name).rglob('*'):
            if not source.is_file() or not (source.suffix in ('.c','.h','.sql','.py','.control') or source.name=='Makefile'):
                continue
            rel = source.relative_to(pathlib.Path('/source')/name)
            target = dest/rel
            if not target.exists() or target.read_bytes()!=source.read_bytes():
                target.parent.mkdir(parents=True, exist_ok=True)
                shutil.copyfile(source, target)
                changed.append(str(rel))
        result['changed_files'][name] = changed
        save()
    raft = '/work/pg-raft-src-r117-recovery'
    for name in (raft, '/work/pg-partdist-src-r117-recovery'):
        run(['make', '-C', name, '-j2', 'PG_CONFIG=/work/pg-install/bin/pg_config',
             'SHARDPG_FAULT_TESTING=1'], pathlib.Path(name).name)
    run(['python3','/work/pg-partdist-src-r117-recovery/test/test_retired_storage_io.py'],'test_retired_storage_io')
    run(['python3','/work/pg-partdist-src-r117-recovery/test/test_clog_baseline_batch.py'],'test_clog_baseline_batch')
    result['passed'] = True
except BaseException as e:
    result['error'] = repr(e)
    raise
finally:
    save()
