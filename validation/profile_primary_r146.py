"""Read-only local physical readiness latency and optional argument-free stack sample.
Only a backend opened by this script in disposable node 3 may be attached.
This diagnostic pauses that backend briefly; it is not a durability test.
"""
import json
import pathlib
import socket
import subprocess
import threading
import time
import psycopg2

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
upgrade = json.loads((root/'evidence/upgrade-membership-r145/result.json').read_text())
assert len([s for s in upgrade['steps'] if s['label'].startswith('start-') and s['code'] == 0]) == 7
out = root/'evidence/profile-primary-r146'
out.mkdir(exist_ok=False)
r = {'scope': __doc__, 'queries': []}
c = psycopg2.connect(host='127.0.0.1', port=18734, user='postgres', dbname='postgres',
                     passfile=str(root/'pgpass'), connect_timeout=20,
                     options='-c statement_timeout=180000 -c lock_timeout=2000',
                     application_name='r146-own-profile')
c.autocommit = True
pid = c.get_backend_pid()
status = (pathlib.Path('/proc')/str(pid)/'status').read_text()
parent = int(next(line for line in status.splitlines() if line.startswith('PPid:')).split()[1])
args = (pathlib.Path('/proc')/str(parent)/'cmdline').read_bytes().split(b'\0')
assert str(root/'node3').encode() in args
r['pid'] = pid
def query():
    item = {'sql': 'SELECT partdist.pg_raft_group_local_primary_ready(102013,26233::oid,745)', 'at': time.time()}
    r['queries'].append(item)
    try:
        with c.cursor() as q:
            q.execute(item['sql'])
            item['rows'] = q.fetchall()
    except psycopg2.Error as e:
        item['error'] = {'code': e.pgcode, 'message': e.diag.message_primary}
    finally:
        item['seconds'] = time.time()-item['at']
try:
    worker = threading.Thread(target=query)
    worker.start()
    worker.join(2)
    if worker.is_alive():
        command = ['gdb', '-nx', '-batch', '-ex', 'set print frame-arguments none',
                   '-ex', 'attach '+str(pid), '-ex', 'bt 18', '-ex', 'detach']
        try:
            p = subprocess.run(command, capture_output=True, text=True, timeout=15)
            (out/'stack.log').write_text(p.stdout+p.stderr)
            r['gdb_code'] = p.returncode
        except subprocess.TimeoutExpired:
            r['gdb_error'] = 'bounded stack observation timed out'
    worker.join()
    for _ in range(0):
        query()
finally:
    c.close()
    (out/'result.json').write_text(json.dumps(r, indent=2, default=str))
print(json.dumps(r, default=str))
