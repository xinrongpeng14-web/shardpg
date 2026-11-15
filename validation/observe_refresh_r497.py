"""Observe one real coordinator-index refresh with a 90-second SQL limit.
The production refresh may rebuild projections and sync/repair physical state;
it does not propose a decision or write business data. This is not read-only.
"""
import json,os,pathlib,socket,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
previous=json.loads((root/'evidence/measure-dtx-refresh-r495/result.json').read_text());assert previous['complete'] and previous.get('query_error')
out=root/'evidence/observe-refresh-r497';out.mkdir(exist_ok=False)
r={'scope':__doc__,'started':time.time(),'query_started':False,'query_returned':False}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));p.replace(out/'result.json')
try:
 save();c=psycopg2.connect(host='127.0.0.1',port=18747,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r497-dtx-refresh');c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute("SELECT current_setting('pg_raft.node_id')::int,current_setting('data_directory'),state,current_term FROM partdist.pg_raft_group_status() WHERE group_id=102013");r['before']=q.fetchall();assert len(r['before'])==1 and r['before'][0][0:3]==(47,str(root/'node47'),'leader')
   r['query_started']=True;r['query_at']=time.time();save()
   try:q.execute('SELECT partdist.dtx_refresh_required(102013)');r['rows']=q.fetchall()
   except psycopg2.Error as e:r['query_error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint,'context':e.diag.context}
   r['query_returned']=True;r['query_seconds']=time.time()-r['query_at'];save()
 finally:c.close()
 r['complete']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();save()
print(json.dumps({'complete':r.get('complete',False),'query_error':r.get('query_error'),'evidence':str(out)}))
