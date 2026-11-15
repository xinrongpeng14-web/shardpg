"""Verify original target identity and prefix against the current control leader.
Normal Raft status functions may perform recovery; no membership request is sent.
"""
import json,pathlib,socket,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
old=json.loads((root/'evidence/wait-passive64-r473/result.json').read_text());assert 'finished' in old and not old['passed']
original=json.loads((root/'evidence/prepare-node64-r459/result.json').read_text())['identity']
out=root/'evidence/verify-passive64-r475';out.mkdir(exist_ok=False)
r={'scope':__doc__,'samples':[],'passed':False}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));p.replace(out/'result.json')
def get(port):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=30000 -c lock_timeout=2000',application_name='r475-current-leader-check')
 try:
  with c.cursor() as q:
   q.execute("SELECT partdist.pg_raft_membership_status(0),partdist.pg_raft_node_identity_status(),(SELECT row_to_json(s) FROM (SELECT state,current_term,leader_node_id,commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0) s),partdist.pg_raft_registered_node_identity(64)")
   return q.fetchone()
 finally:c.close()
ports={1:18732,2:18733,3:18734,47:18747}
try:
 end=time.monotonic()+300;save()
 while time.monotonic()<end:
  try:
   first=get(18732);gid=first[2]['leader_node_id'];assert gid in ports
   leader=first if gid==1 else get(ports[gid]);target=get(18764);confirm=get(ports[gid])
   lm,li,lg,registered=leader;tm,ti,tg,_=target;cm,ci,cg,_=confirm
   sample={'at':time.time(),'leader_id':gid,'leader_membership':lm,'leader_group':lg,'registered':registered,'target_membership':tm,'target_identity':ti,'target_group':tg,'confirm_membership':cm,'confirm_group':cg}
   r['samples'].append(sample);save()
   assert all(ti[k]==original[k] for k in ('node_id','cluster_uuid','incarnation','system_identifier','genesis'))
   assert registered and all(str(registered[k])==str(original[k]) for k in ('node_id','cluster_uuid','incarnation','system_identifier'))
   assert (registered['hostname'],registered['port'])==('127.0.0.1',18764)
   if (lg['state']=='leader' and cg['state']=='leader' and lg['current_term']==cg['current_term'] and li['node_id']==gid and ci['node_id']==gid and
       registered['state'] in ('staging','active') and ti['state'] in ('staging','active') and tm['phase']=='stable' and cm['phase']=='stable' and
       all(tm[k]==cm[k] for k in ('config_index','config_term','committed_voters','learners')) and
       tm['last_applied']>=cm['journal_commit_index'] and tm['journal_commit_index']>=cm['journal_commit_index']):
    r['passed']=True;break
  except (psycopg2.Error,OSError,KeyError,TypeError,AssertionError) as e:r['samples'].append({'at':time.time(),'error':repr(e)});save()
  time.sleep(15)
 if not r['passed']:r['error']='current leader and target did not satisfy all observed conditions in time'
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();save()
print(json.dumps({'passed':r['passed'],'samples':len(r['samples']),'evidence':str(out)}))
