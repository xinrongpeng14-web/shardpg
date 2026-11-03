"""Resume evidence/recovery after an overly broad shared-fence assertion.
A PID-specific read-sync failure invalidates that reader's identity proof;
other backends can independently validate the intact file. No repeated injection.
"""
import json,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=root/'evidence'/'control-barrier-fault-r32';before=json.loads((prior/'result.json').read_text())
assert before['reply_loss']['retry_index']==before['before_reply_loss']['state'][2]
assert before['reply_loss']['client_result_received'] is False and before['explicit_transaction_sqlstate']=='25001'
assert before['io_result']==0 and 'fsync pid='+str(before['io_backend_pid']) in before['hits']
assert before['fenced'][2]==before['fenced'][4]==before['before_io']['state'][2]
assert before['steps'][-1]['step']=='12-start-3' and all(not (prior/f'node{n}.trigger').exists() for n in (1,2,3))
out=root/'evidence'/'control-barrier-fault-r32-resume';out.mkdir(exist_ok=False)
r={'resumes':str(prior),'scope':'PID-specific RDL read synchronization failure; existing file intact; historical barrier retry and real discarded reply; not whole-node storage failure','prior_reply_loss':before['reply_loss'],'prior_io_result':before['io_result'],'prior_io_hit':before['hits'],'prior_assertion_issue':'expected a shared hardstate fence although failure occurred in this reader identity validation; the failing request returned 0 and did not append','steps':[]};stopped=set()
ports={1:18732,2:18733,3:18734,49:18749,51:18751,57:18757}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=()):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=15);c.autocommit=True
 try:
  with c.cursor() as q:q.execute('SET statement_timeout=15000');q.execute(s,args);return q.fetchall()
 finally:c.close()
def state(n):return sql(n,'SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]
def run(cmd,label):
 p=subprocess.run(cmd,text=True,capture_output=True,timeout=60);(out/(label+'.log')).write_text(p.stdout+p.stderr);r['steps'].append({'step':label,'code':p.returncode});save();assert p.returncode==0
 return p.stdout
def ctl(n,action):
 cmd=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/f'node{n}'),'-w','-t','45']+(['-m','fast','stop'] if action=='stop' else ['-l',str(root/f'node{n}'/'server.log'),'start'])
 run(cmd,f'{len(r["steps"]):02}-{action}-{n}')
 if action=='stop':stopped.add(n)
 else:stopped.discard(n)
try:
 n=before['before_io']['leader'];index=before['before_io']['state'][2]
 r['recovered_before_inspection']=state(n);assert r['recovered_before_inspection'][0] in ('leader','follower') and r['recovered_before_inspection'][2]>=index
 ctl(n,'stop');text=run(['/work/inspect-control-prefix',str(root/f'node{n}'),str(index)],'durable-prefix-after-recovery')
 r['original_barrier_term']=int(text.splitlines()[-1].split()[1]);assert r['original_barrier_term']==before['before_io']['state'][1];ctl(n,'start')
 end=time.monotonic()+120
 while True:
  states={n:state(n) for n in ports};r['states']=states;save();ls=[n for n in (1,2,3) if states[n][0]=='leader']
  if len(ls)==1:
   l=ls[0];s=states[l]
   if all(v[0] in ('leader','follower') and v[2]>=s[2] and v[3]>=s[2] for v in states.values()):break
  assert time.monotonic()<end,states;time.sleep(.5)
 r['retry_index']=sql(l,'SELECT partdist.pg_raft_control_term_barrier(%s)',(s[1],))[0][0];assert r['retry_index']==s[2] and state(l)[4]==s[4]
 r['vacu_and_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports};assert all(v==('on',0) for v in r['vacu_and_prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out),'retry_index':r['retry_index'],'preserved_original_barrier_term':r['original_barrier_term']}))
except BaseException as e:r['error']=repr(e);save();raise
finally:
 for n in list(stopped):ctl(n,'start')
