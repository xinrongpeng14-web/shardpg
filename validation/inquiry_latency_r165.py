"""Actual identity-bound terminal inquiry with its production 2s SQL budget.
Read the same original COMMIT on both replicas; no business write, outcome
repair, timeout change, cache edit or new decision. Keep failed samples.
"""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r165/result.json').read_text())['passed']
prior=json.loads((root/'evidence/outcome-read-lock-r162/result.json').read_text());assert prior['passed']
out=root/'evidence/inquiry-latency-r165';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'rounds':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
try:
 for round in range(3):
  answered=[]
  for n,p in ((3,18734),(51,18751)):
   c=None;x={'node':n,'round':round,'at':time.time()};r['calls'].append(x);save()
   try:
    c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=2,options='-c statement_timeout=2000',application_name='r165-inquiry-latency');c.autocommit=True
    with c.cursor() as q:
     q.execute('SELECT verdict,commit_ts FROM partdist.dtx_peek_identity(%s::jsonb,102012,110593)',(json.dumps(prior['proofs'][str(n)]['identity']),))
     x['rows']=q.fetchall();assert x['rows']==[(1,3300002)];answered.append(n)
   except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary or str(e)}
   finally:
    if c:c.close()
    x['seconds']=time.time()-x['at'];save()
  r['rounds'].append({'round':round,'answered_nodes':answered});save()
 r['passed']=all(x['answered_nodes'] for x in r['rounds'])
 r['all_samples_answered']=all('rows' in x for x in r['calls']);save()
 assert r['passed'],'at least one inquiry round had no available coordinator replica'
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':r['passed'],'all_samples_answered':r['all_samples_answered'],'evidence':str(out)}))
