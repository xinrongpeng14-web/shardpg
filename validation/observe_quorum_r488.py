"""Observe live control quorum hints after the original retry precheck failed.
Status readers may perform normal recovery; no membership operation is issued.
"""
import json,os,pathlib,socket,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/repeat-admit-node64-r487/result.json').read_text());assert old['repeat_returned'] and old['returncode']!=0
log=(root/'evidence/repeat-admit-node64-r487/repeat.log').read_text();assert 'control_quorum' in log and '未发起新的成员变更' in log
out=root/'evidence/observe-quorum-r488';out.mkdir(exist_ok=False);r={'scope':__doc__,'samples':[]}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));p.replace(out/'result.json')
try:
 save()
 for _ in range(6):
  sample={'at':time.time()};r['samples'].append(sample);save()
  try:
   c=psycopg2.connect(host='127.0.0.1',port=18732,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=30000 -c lock_timeout=2000',application_name='r488-quorum-observe')
   try:
    with c.cursor() as q:q.execute("SELECT partdist.pg_raft_group_quorum_alive(0),state,current_term,leader_node_id,commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0");sample['rows']=q.fetchall()
   finally:c.close()
  except (psycopg2.Error,OSError) as e:sample['error']=repr(e)
  save();time.sleep(5)
 r['complete']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();save()
print(json.dumps({'complete':r.get('complete',False),'evidence':str(out)}))
