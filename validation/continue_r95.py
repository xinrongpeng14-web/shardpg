"""Finish the existing r94 attempt, then build/test only the marked fixture."""
import json
import pathlib
import socket
import subprocess
import time

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out = root/'evidence/continue-r95'
out.mkdir(exist_ok=False)
result = {'scope': __doc__, 'stages': []}
def save():
    (out/'result.json').write_text(json.dumps(result, indent=2))
try:
    deadline = time.monotonic()+1200
    while True:
        previous = json.loads((root/'evidence/original-replica-recovery-r94/result.json').read_text())
        if previous.get('passed') or previous.get('error'):
            result['previous_outcome'] = {k: previous.get(k) for k in ('passed', 'error')}
            save()
            break
        assert time.monotonic() < deadline, 'previous attempt still active; no restart performed'
        time.sleep(5)
    for stage in ('quiesce_r95', 'build_r95', 'upgrade_original_recovery_r95',
                  'original_replica_recovery_r95', 'original_recovery_restart_r95'):
        record = {'stage': stage, 'start': time.time()}
        result['stages'].append(record)
        save()
        with (out/(stage+'.log')).open('w') as log:
            p = subprocess.run(['python3', '/source/validation/'+stage+'.py'],
                               stdout=log, stderr=subprocess.STDOUT, timeout=2000)
        record.update(code=p.returncode, seconds=time.time()-record['start'])
        save()
        print(stage, record['code'], flush=True)
        assert p.returncode == 0, stage
    result['passed'] = True
except BaseException as e:
    result['error'] = repr(e)
    raise
finally:
    save()
