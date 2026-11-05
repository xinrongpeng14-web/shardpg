"""Stop only the repeated original r128 learner-preparation test after the
same product retry defect was reproduced. Preserve all storage and requests.
"""
import json,os,pathlib,signal,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/cancel-populated-r129';out.mkdir(exist_ok=False)
r={'scope':__doc__,'at':time.time(),'runner':[],'cancel':[]}
for p in pathlib.Path('/proc').glob('[0-9]*/cmdline'):
 try:args=p.read_bytes().split(b'\0')
 except (FileNotFoundError,ProcessLookupError):continue
 if args[:2]==[b'python3',b'/source/validation/prepare_populated_target_r128.py']:
  pid=int(p.parent.name);r['runner'].append(pid);os.kill(pid,signal.SIGINT)
c=psycopg2.connect(host='127.0.0.1',port=18732,user='postgres',dbname='postgres',
 passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=15000')
c.autocommit=True
with c.cursor() as q:
 q.execute("SELECT pid,query FROM pg_stat_activity WHERE application_name='shardpgctl' AND state='active' AND query LIKE 'SELECT * FROM shardpg.prepare_replica_move(%%'")
 for pid,statement in q.fetchall():
  assert '102012' in statement and '18749' in statement and '18751' in statement
  q.execute('SELECT pg_cancel_backend(%s)',(pid,));r['cancel'].append([pid,statement,q.fetchone()[0]])
c.close();(out/'result.json').write_text(json.dumps(r,indent=2))
print(json.dumps(r))
