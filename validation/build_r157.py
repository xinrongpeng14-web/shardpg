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
assert json.loads((root/'evidence/quiesce-r157/result.json').read_text())['passed']
out = root/'evidence/build-r157'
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
    for name, previous in [('pg-raft-src', 'r156-abort-repair'), ('pg-partdist-src', 'r156-abort-repair')]:
        dest = pathlib.Path('/work')/(name+'-r157-journal-lock')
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
    run(['python3','/source/pg-raft-src/test/test_journal_lock_retry.py'],'test_journal_lock_retry')
    run(['python3','/source/pg-raft-src/test/test_durable_log_read_window.py'],'test_durable_log_read_window')
    run(['python3','/source/pg-partdist-src/test/test_abort_marker_lifetime.py'],'test_abort_marker_lifetime')
    run(['python3','/source/pg-partdist-src/test/test_reprovision_reply_boundary.py'],'test_reprovision_reply_boundary')
    raft = '/work/pg-raft-src-r157-journal-lock'
    for name in (raft, '/work/pg-partdist-src-r157-journal-lock'):
        run(['make', '-C', name, '-j1', 'PG_CONFIG=/work/pg-install/bin/pg_config',
             'SHARDPG_FAULT_TESTING=1'], pathlib.Path(name).name)
    result['passed'] = True
except BaseException as e:
    result['error'] = repr(e)
    raise
finally:
    save()
