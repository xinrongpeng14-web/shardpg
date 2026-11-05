"""Offline build and semantic configuration regression in the disposable fixture."""
import json
import pathlib
import shutil
import socket
import subprocess
import time

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
# Never build in parallel with live protocol acceptance in this small fixture.
assert json.loads((root/'evidence/upgrade-delivery-r140/result.json').read_text())['passed']
assert json.loads((root/'evidence/quiesce-r165/result.json').read_text())['passed']
assert json.loads((root/'evidence/business-vacu-r161-resume/result.json').read_text())['passed']
out = root/'evidence/build-r165'
out.mkdir(exist_ok=False)
assert all(not (root/f'node{n}/postmaster.pid').exists() for n in (1,2,3,47,49,51,57))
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
    for name, previous in [('pg-raft-src', 'r161-prepare-batch'), ('pg-partdist-src', 'r161-prepare-batch')]:
        dest = pathlib.Path('/work')/(name+'-r165-apply-scheduling')
        assert not dest.exists()
        shutil.copytree(pathlib.Path('/work')/(name+'-'+previous),dest)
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
    run(['python3','/source/pg-partdist-src/test/test_handover_touch_lifetime.py'],'test_handover_touch_lifetime')
    run(['python3','/source/pg-raft-src/test/test_control_apply_scheduling.py'],'test_control_apply_scheduling')
    raft = '/work/pg-raft-src-r165-apply-scheduling'
    for name in (raft, '/work/pg-partdist-src-r165-apply-scheduling'):
        run(['make', '-C', name, '-j1', 'PG_CONFIG=/work/pg-install/bin/pg_config',
             'SHARDPG_FAULT_TESTING=1'], pathlib.Path(name).name)
    result['passed'] = True
except BaseException as e:
    result['error'] = repr(e)
    raise
finally:
    save()
