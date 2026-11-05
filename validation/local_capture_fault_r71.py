"""Actual SIGKILL and simulated ENOSPC after independent local capture, before physical append; restart/retry the same product learner-baseline request. Process crash is not power loss."""
import hashlib,json,pathlib,socket,struct,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-local-capture-r71/result.json').read_text())['passed']
prior=json.loads((root/'evidence/learner49-capture-r71/result.json').read_text());assert prior['invite']>0
out=root/'evidence/local-capture-fault-r71';out.mkdir(exist_ok=False);r={'scope':__doc__,'request':prior['request'],'calls':[],'transient':[]};gid=102012;oid=26300
qbaseline='SELECT partdist.pg_raft_group_prepare_learner_baseline(%s,%s,%s::uuid)';args=(gid,49,r['request'])
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def connect(n=3):
 c=psycopg2.connect(host='127.0.0.1',port={2:18733,3:18734}[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r71-capture-fault');c.autocommit=True;return c
def query(s,a=(),n=3):
 c=connect(n)
 try:
  with c.cursor() as q:q.execute(s,a) if a else q.execute(s);return q.fetchall() if q.description else None
 finally:c.close()
def evidence(label):
 b=(root/f'node3/pg_raft_durable_log.{gid}').read_bytes();(out/(label+'.rdl')).write_bytes(b);p=64;entries={};stages={};commit=0;events=[]
 while p<len(b):
  magic,kind,seq,idx,t,n,flags,crc=struct.unpack_from('<IIQQQIII',b,p);assert magic==0x314c4452 and p+44+n<=len(b);data=b[p+44:p+44+n];p+=44+n
  if kind==1:entries[idx]=(t,hashlib.sha256(data).hexdigest())
  elif kind==2:entries={k:v for k,v in entries.items() if k<=idx}
  elif kind==3:commit=idx
  elif kind==8:stages[idx]={'term':t,'hash':hashlib.sha256(data[24:]).hexdigest(),'descriptor':data[24:].hex()}
  elif kind==9:stages.pop(idx,None)
  events.append({'kind':kind,'index':idx,'term':t})
 chk=(root/f'node3/pg_parwal/{oid}/checkpoint').read_bytes();assert len(chk)==24
 (out/(label+'.checkpoint')).write_bytes(chk)
 return {'commit':commit,'entries':entries,'stages':stages,'events':events[-25:],'physical_checkpoint':struct.unpack_from('<Q',chk,16)[0]}
def ready(label):
 deadline=time.monotonic()+300
 while True:
  try:
   m=query('SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0];r[label]=m;save()
   if m and m['role']=='leader' and m['committed_voters']==[3] and m['learners']==[49] and m['last_log_index']==m['journal_commit_index']==m['last_applied']:return m
  except psycopg2.Error as e:r['transient'].append({'phase':label,'code':e.pgcode,'message':e.diag.message_primary or 'connection unavailable'});save()
  assert time.monotonic()<deadline,'recovery did not converge: '+label;time.sleep(2)
def inject(action,label):
 c=connect();item={'label':label,'sql':qbaseline,'args':args,'fault':action};r['calls'].append(item);save()
 try:
  with c.cursor() as q:
   q.execute('SET shardpg.test_partwal_after_capture=%s',(action,));q.execute(qbaseline,args);item['unexpected_result']=q.fetchone();raise AssertionError('fault did not fire')
 except psycopg2.Error as e:
  item['error']={'code':e.pgcode,'message':e.diag.message_primary or 'connection lost'}
  if action==1:assert e.pgcode=='53100',item
  else:assert e.pgcode is None or e.pgcode.startswith('08') or e.pgcode=='57P02',item
 finally:c.close();save()
try:
 ready('before_membership');r['before']=evidence('before');save()
 inject(2,'sigkill_before_physical');r['after_kill']=evidence('after-kill');save()
 assert r['after_kill']['stages'],'no durable pending capture observed after actual process exit'
 for plsn,stage in r['after_kill']['stages'].items():assert plsn>r['after_kill']['physical_checkpoint']
 ready('recovered_after_kill');r['recovered']=evidence('recovered');save();assert not r['recovered']['stages']
 for plsn,stage in r['after_kill']['stages'].items():assert any(t==stage['term'] and h==stage['hash'] for t,h in r['recovered']['entries'].values())
 assert r['recovered']['physical_checkpoint']>=max(r['after_kill']['stages'])
 for i,e in r['before']['entries'].items():
  if i<=r['before']['commit']:assert r['recovered']['entries'][i]==e
 inject(1,'enospc_before_physical');r['after_enospc']=evidence('after-enospc');save()
 ready('recovered_after_enospc')
 # A fresh complete FULL/END can supersede an incomplete emission for the
 # same learner invitation. The first successful return still needs verify.
 r['retry_first']=query(qbaseline,args)[0][0];save()
 r['retry_verified']=query(qbaseline,args)[0][0];assert r['retry_verified']['state']=='baseline_committed';save()
 r['retry_repeat']=query(qbaseline,args)[0][0];assert r['retry_repeat']==r['retry_verified']
 ready('final_membership');r['final']=evidence('final');assert not r['final']['stages']
 r['vacu_prepared']=query("SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0];assert r['vacu_prepared']==('on',0)
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);save();raise
finally:
 for n in [2,3]:(out/f'node{n}-tail.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-180000:])
