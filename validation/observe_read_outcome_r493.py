"""Observe the original r492 read transaction 155660 after normal completion.
No repeated read transaction or decision submission. Production dtx_peek can
validate, sync or repair physical state; this is not physically read-only.
"""
import json,os,pathlib,socket,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/verify-postjoin-vacu-r492/result.json').read_text())['passed']
out=root/'evidence/observe-read-outcome-r493';out.mkdir(exist_ok=False)
r={'scope':__doc__,'coord_group':102013,'dtxid':155660,'calls':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));p.replace(out/'result.json')
try:
 save()
 for n,p in ((3,18734),(47,18747)):
  c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=120000 -c lock_timeout=2000',application_name='r493-original-outcome');c.autocommit=True
  try:
   for s in ('SELECT * FROM partdist.dtx_peek(102013,155660)',"SELECT coord_gsid,dtxid,verdict,commit_ts,chosen_plsn,decided_plsn FROM partdist.dtx_outcome WHERE coord_gsid=102013 AND dtxid=155660", "SELECT gid FROM pg_prepared_xacts WHERE gid LIKE 'shardpg_fc_155660_%'"):
    x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x);save()
    try:
     with c.cursor() as q:q.execute(s);x['rows']=q.fetchall()
    except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail}
    finally:x['elapsed']=time.time()-x['at'];save()
  finally:c.close()
 r['complete']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();save()
print(json.dumps({'complete':r.get('complete',False),'evidence':str(out)}))
