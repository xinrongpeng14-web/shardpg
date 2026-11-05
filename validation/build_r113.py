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
assert json.loads((root/'evidence/quiesce-r113/result.json').read_text())['passed']
assert json.loads((root/'evidence/build-r112/result.json').read_text())['passed']
out = root/'evidence/build-r113'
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
    for name, previous in [('pg-raft-src', 'r112-refresh'), ('pg-partdist-src', 'r112-refresh')]:
        dest = pathlib.Path('/work')/(name+'-r113-recovery')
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
    raft = '/work/pg-raft-src-r113-recovery'
    for name in (raft, '/work/pg-partdist-src-r113-recovery'):
        run(['make', '-C', name, '-j2', 'PG_CONFIG=/work/pg-install/bin/pg_config',
             'SHARDPG_FAULT_TESTING=1'], pathlib.Path(name).name)
    run(['python3',raft+'/test/test_ingress_reconcile_batch.py'],'test_ingress_reconcile_batch')
    run(['python3',raft+'/test/test_durable_log_crc_compatibility.py'],'test_durable_log_crc_compatibility')
    run(['python3',raft+'/test/test_durable_log_read_window.py'],'test_durable_log_read_window')
    result['passed'] = True
except BaseException as e:
    result['error'] = repr(e)
    raise
finally:
    save()
