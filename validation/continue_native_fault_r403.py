"""Run the real native PREPARE fault only after normal closure and admission.

This queue performs no database operation while prerequisites are pending.
A failed prerequisite stops it and preserves the original failure evidence.
"""
import json
import os
import pathlib
import socket
import subprocess
import time

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out = root/'evidence/continue-native-fault-r403'
out.mkdir(exist_ok=False)
result = {'scope': __doc__, 'commands': [], 'prerequisites': {}}


def save():
    temporary = out/'result.tmp'
    temporary.write_text(json.dumps(result, indent=2))
    temporary.replace(out/'result.json')


try:
    deadline = time.monotonic()+24000
    save()
    while True:
        complete = True
        for name in ('finish-migrations-resume-r395', 'phase2-admission-r396',
                     'prepare-fault-replicas-r398'):
            path = root/'evidence'/name/'result.json'
            if not path.exists():
                complete = False
                continue
            evidence = json.loads(path.read_text())
            result['prerequisites'][name] = {
                'passed': evidence.get('passed', False),
                'error': evidence.get('error')}
            save()
            assert not evidence.get('error'), (name, evidence['error'])
            complete = complete and evidence.get('passed', False)
        if complete:
            break
        assert time.monotonic() < deadline, 'prerequisites incomplete; no fault started'
        time.sleep(10)
    command = ['python3', '/source/validation/native_delivery_fault_r389.py']
    step = {'command': command, 'at': time.time()}
    result['commands'].append(step)
    save()
    with (out/'native-delivery-fault.log').open('x') as stream:
        process = subprocess.run(command, stdout=stream, stderr=subprocess.STDOUT,
            env=dict(os.environ, PYTHONDONTWRITEBYTECODE='1'))
    step['code'] = process.returncode
    step['seconds'] = time.time()-step['at']
    save()
    assert process.returncode == 0
    assert json.loads((root/'evidence/native-delivery-fault-r389/result.json').read_text())['passed']
    result['passed'] = True
except BaseException as error:
    result['error'] = repr(error)
    raise
finally:
    save()
print(json.dumps({'passed': result.get('passed', False), 'evidence': str(out)}))
