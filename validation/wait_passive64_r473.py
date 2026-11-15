"""Wait for node64's original passive control prefix to catch up; never retry.
Status functions can validate or recover on-disk state despite no business DML.
"""
import json,pathlib,socket,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/admit-node64-r466/result.json').read_text());assert prior['request_returned'] and prior['returncode']!=0
last=json.loads((root/'evidence/wait-passive64-r470/result.json').read_text());assert 'finished' in last and not last['passed']
out=root/'evidence/wait-passive64-r473';out.mkdir(exist_ok=False)
r={'scope':__doc__,'operation_key':prior['operation_key'],'samples':[],'passed':False}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));p.replace(out/'result.json')
def get(port):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=30000 -c lock_timeout=2000',application_name='r473-passive-followup')
 try:
  with c.cursor() as q:
   q.execute("SELECT partdist.pg_raft_membership_status(0),partdist.pg_raft_node_identity_status(),(SELECT row_to_json(s) FROM (SELECT state,current_term,leader_node_id,commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0) s)")
   return q.fetchone()
 finally:c.close()
try:
 end=time.monotonic()+1200;save()
 while time.monotonic()<end:
  try:
   leader,li,lg=get(18734);target,ti,tg=get(18764)
   sample={'at':time.time(),'leader':leader,'leader_identity':li,'leader_group':lg,'target':target,'target_identity':ti,'target_group':tg}
   r['samples'].append(sample);save()
   if (lg and lg['state']=='leader' and li['node_id']==3 and ti['node_id']==64 and ti['state'] in ('staging','active') and
       target['phase']=='stable' and all(target[k]==leader[k] for k in ('config_index','config_term','committed_voters','learners')) and
       target['last_applied']>=leader['journal_commit_index'] and target['journal_commit_index']>=leader['journal_commit_index']):
    r['passed']=True;break
  except (psycopg2.Error,OSError,KeyError,TypeError) as e:r['samples'].append({'at':time.time(),'error':repr(e)});save()
  time.sleep(15)
 if not r['passed']:r['error']='timed out waiting for observed passive prefix; retain identity and original operation key'
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();save()
print(json.dumps({'passed':r['passed'],'samples':len(r['samples']),'evidence':str(out)}))
