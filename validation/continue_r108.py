"""Compile exact proposal retry and scoped native metadata commit, resume the committed node51 join, then verify real VACU business data."""
import json
import pathlib
import socket
import subprocess
import time

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out = root/'evidence/continue-r108'
out.mkdir(exist_ok=False)
result = {'scope': __doc__, 'stages': []}
def save():
    (out/'result.json').write_text(json.dumps(result, indent=2))
try:
    deadline = time.monotonic()+3600
    while True:
        previous = json.loads((root/'evidence/continue-r97-r3/result.json').read_text())
        if previous.get('passed') or previous.get('error'):
            result['previous_outcome'] = {k: previous.get(k) for k in ('passed', 'error')}
            save()
            break
        assert time.monotonic() < deadline, 'previous attempt still active; no restart performed'
        time.sleep(5)
    assert previous.get('passed'), 'r96 did not complete'
    for stage in ('quiesce_r108', 'build_r108', 'upgrade_metadata_retry_r108', 'node_admission_resume_r108', 'business_vacu_r108'):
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
