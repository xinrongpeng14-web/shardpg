"""Cancel only our r177 acceptance statement after the next identity defect was reproduced.
No background workers, business sessions, transaction decisions or data changed.
The original native PREPARE remains for the next binary's normal retry.
"""
import pathlib,json,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
r0=json.loads((root/'evidence/native-identity-observe-r180/result.json').read_text());assert r0['calls'][0]['rows'][0][0]=={'gxid':562949953550440,'status':2,'start_ts':3400008,'commit_ts':3400009}
assert r0['calls'][3]['rows']==[[1]] and r0['calls'][4]['rows']==[[False]]
out=root/'evidence/pause-native-recovery-r180';out.mkdir(exist_ok=False);r={'scope':__doc__,'reason':'r177 cannot adopt the independently verified physical representation of the original logical pending branch; r180 reproduced after durable replay1065','observations':[]}
for attempt in range(15):
 state=json.loads((root/'evidence/upgrade-recovery-r177/result.json').read_text())
 if state.get('error') or state.get('passed'):r['already_finished']=state.get('error') or 'passed';break
 canceled=False
 for n,port in ((3,18734),(51,18751),(47,18747),(1,18732),(2,18733)):
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=10000',application_name='r180-pause-own-test');c.autocommit=True
  with c.cursor() as q:
   q.execute("SELECT pid,left(query,200) FROM pg_stat_activity WHERE application_name='r177-recovery' AND state='active' AND pid<>pg_backend_pid()")
   rows=q.fetchall();r['observations'].append({'node':n,'rows':rows})
   for pid,statement in rows:q.execute('SELECT pg_cancel_backend(%s)',(pid,));r['canceled']={'node':n,'pid':pid,'statement':statement,'answer':q.fetchone()};canceled=True
  c.close()
  if canceled:break
 (out/'result.json').write_text(json.dumps(r,indent=2,default=str))
 if canceled:break
 time.sleep(2)
else:raise RuntimeError('no own test statement found')
r['passed']=True;(out/'result.json').write_text(json.dumps(r,indent=2,default=str));print(json.dumps(r))
