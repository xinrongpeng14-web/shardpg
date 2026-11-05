"""Sequential isolated upgrade, unchanged-history checks and real VACU tests.
No parent timeout kills fault-test cleanup. Each SQL, pg_ctl and build has
its own bounded wait, and failure stops dependent stages with evidence.
"""
import json
import pathlib
import socket
import subprocess
import time

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out = root/'evidence/continue-r145-resume'
out.mkdir(exist_ok=False)
r = {'scope': __doc__, 'steps': []}
def save():
    (out/'result.json').write_text(json.dumps(r, indent=2))

try:
    previous=json.loads((root/'evidence/upgrade-recovery-r144/result.json').read_text())
    assert previous.get('error') == 'KeyboardInterrupt()'
    assert (root/'evidence/upgrade-recovery-r144/observer-cancel.json').exists()
    r['previous_recovery_not_passed'] = True
    save()
    for script in ('quiesce_r145', 'profile_identity_r145', 'build_r145',
                   'upgrade_membership_r145', 'business_vacu_r145',
                   'native_delivery_fault_r143'):
        item = {'script': script, 'at': time.time()}
        r['steps'].append(item)
        save()
        print('starting', script, flush=True)
        with (out/(script+'.log')).open('w') as f:
            p = subprocess.run(['python3', '/source/validation/'+script+'.py'],
                               stdout=f, stderr=subprocess.STDOUT)
        item['seconds'] = time.time()-item['at']
        item['code'] = p.returncode
        save()
        assert p.returncode == 0, script
        print('passed', script, flush=True)
    r['passed'] = True
except BaseException as e:
    r['error'] = repr(e)
    raise
finally:
    save()
