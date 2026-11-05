"""Cancel only this fixture's exact live migration runner to install its diagnosed repair.
Preserve independently committed changes and original request IDs. No member,
operation phase, data directory or database process is manually changed.
"""
import json
import os
from pathlib import Path
import signal
import socket
import time

root=Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/switch-business-migration-r119'
result=json.loads((out/'result.json').read_text())
record={'scope':__doc__,'signals':[],'at':time.time()}
def argv(pid):
    try:return (Path('/proc')/str(pid)/'cmdline').read_bytes().rstrip(b'\0').split(b'\0')
    except FileNotFoundError:return []
if not result.get('passed') and not result.get('error'):
    runners=[int(p.name) for p in Path('/proc').iterdir() if p.name.isdigit()
             and argv(p.name)==[b'python3',b'/source/validation/switch_business_migration_r119.py']]
    assert len(runners)==1,runners
    # SIGINT at subprocess.run unwinds the Python runner and waits for its
    # child briefly. Tell its exact psql child to cancel its own active SQL
    # first, so no detached management call overlaps the offline build.
    runner=runners[0]
    def children(pid):
        return [int(x) for x in (Path('/proc')/str(pid)/'task'/str(pid)/'children').read_text().split()]
    for cli in children(runner):
        args=argv(cli)
        assert args[:2]==[b'python3',b'/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py']
        assert args[-3:]==[b'switch-replica',b'--operation-key',b'move:4:0:49:51']
        for psql in children(cli):
            command=argv(psql)
            assert command and command[0]==b'/work/pg-install/bin/psql'
            assert command[-1]==b"SELECT * FROM shardpg.switch_replica_move(E'move:4:0:49:51');"
            os.kill(psql,signal.SIGINT);record['signals'].append({'pid':psql,'signal':'SIGINT','target':'exact test psql'})
    os.kill(runner,signal.SIGINT);record['signals'].append({'pid':runner,'signal':'SIGINT','target':'exact Python runner'})
(out/'repair-cancellation.json').write_text(json.dumps(record,indent=2))
print(json.dumps(record))
