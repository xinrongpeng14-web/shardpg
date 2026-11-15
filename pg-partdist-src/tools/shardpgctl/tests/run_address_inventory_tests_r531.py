"""Run CLI component tests in the marked disposable fixture, retaining logs.

The suite mocks initdb and pg_ctl; it does not launch PostgreSQL or invoke
admission. It is not a substitute for the separately recorded live check.
"""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import time
import traceback

ROOT = Path('/work/scale-e2e-v8')
OUT = ROOT / 'evidence/address-inventory-tests-r531'
TESTS = Path('/source/pg-partdist-src/tools/shardpgctl/tests')
CLI = TESTS.parent / 'shardpgctl.py'
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (ROOT / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
OUT.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'completed': False,
          'sha256': {str(p.relative_to(TESTS.parent)): hashlib.sha256(p.read_bytes()).hexdigest()
                     for p in (CLI, TESTS / 'test_shardpgctl.py', TESTS / 'fixtures/address_inventory_r528.json')}}


def save():
    temp = OUT / 'result.tmp'
    temp.write_text(json.dumps(result, indent=2, ensure_ascii=False))
    temp.replace(OUT / 'result.json')


try:
    save()
    command = ['python3', '-m', 'unittest', 'discover', '-s', str(TESTS), '-p', 'test_shardpgctl.py']
    result['command'] = command
    save()
    with (OUT / 'test.log').open('x') as log:
        done = subprocess.run(command, stdout=log, stderr=subprocess.STDOUT, check=False,
            env=dict(os.environ, TMPDIR=str(ROOT), PYTHONDONTWRITEBYTECODE='1', PYTHONUNBUFFERED='1'))
    result.update({'completed': True, 'returncode': done.returncode, 'passed': done.returncode == 0})
except BaseException as exc:
    result['error_type'] = type(exc).__name__
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()

print(json.dumps({'passed': result.get('passed', False), 'returncode': result.get('returncode'),
                  'evidence': str(OUT)}))
if result['returncode']:
    raise SystemExit(result['returncode'])
