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
assert all(not (root/f'node{n}/postmaster.pid').exists() for n in (1,2,3,47,49,51,57))
assert json.loads((root/'evidence/quiesce-r96/result.json').read_text())['passed']
out = root/'evidence/build-r96'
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
    for name, previous in [('pg-raft-src', 'r95-batch-scope'), ('pg-partdist-src', 'r89-clog-batch')]:
        dest = pathlib.Path('/work')/(name+'-r96-physical-batch')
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
    raft = '/work/pg-raft-src-r96-physical-batch'
    for name in ('test_append_batch_scope', 'test_follower_append_term_fence', 'test_ingress_batch_retry', 'test_durable_prefix_visit', 'test_physical_verification_batch'):
        run(['python3', raft+'/test/'+name+'.py'], name)
    run(['python3','/work/pg-partdist-src-r96-physical-batch/test/test_parwal_batch_verification.py'], 'test_parwal_batch_verification')
    for name in (raft, '/work/pg-partdist-src-r96-physical-batch'):
        run(['make', '-C', name, '-j2', 'PG_CONFIG=/work/pg-install/bin/pg_config',
             'SHARDPG_FAULT_TESTING=1'], pathlib.Path(name).name)
    result['passed'] = True
except BaseException as e:
    result['error'] = repr(e)
    raise
finally:
    save()
