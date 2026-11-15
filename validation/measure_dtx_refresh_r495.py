"""Measure safe existing-outcome and committed-index reads after r492.
No status arbitration, decision proposal, business write or repeated transaction.
The production functions may rebuild SQL projections and sync/repair physical
state; this is not physically read-only. Sequential timings do not establish
what caused the earlier concurrent transaction delay.
"""
import json,os,pathlib,socket,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/verify-postjoin-vacu-r492/result.json').read_text())['passed']
assert json.loads((root/'evidence/observe-read-outcome-r493/result.json').read_text())['complete']
out=root/'evidence/measure-dtx-refresh-r495';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));p.replace(out/'result.json')
def call(n,p,s):
 x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x);save();c=None
 try:
  c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=30000 -c lock_timeout=2000',application_name='r495-dtx-timing');c.autocommit=True
  with c.cursor() as q:q.execute(s);x['rows']=q.fetchall() if q.description else None
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail}
 finally:
  if c:c.close()
  x['elapsed']=time.time()-x['at'];save()
 return x
try:
 save();statuses=[]
 for n,p in ((3,18734),(47,18747)):
  x=call(n,p,'SELECT state,current_term,leader_node_id,commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=102013')
  if x.get('rows') and x['rows'][0][0]=='leader':statuses.append((n,p))
 assert len(statuses)==1,('expected one observed leader',statuses)
 n,p=statuses[0];r['observed_leader']=n;save()
 for s in ('SELECT partdist.pg_raft_group_committed_plsn(102013)',
           'SELECT * FROM partdist.dtx_peek(102013,155660)',
           'SELECT partdist.dtx_refresh_required(102013)'):
  x=call(n,p,s)
  if x.get('error'):r['query_error']=True;break
 r['complete']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();save()
print(json.dumps({'complete':r.get('complete',False),'query_error':r.get('query_error',False),'evidence':str(out)}))
