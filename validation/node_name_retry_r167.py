"""Real name management: recover old lost reply, A-B-A, repeat and cancellation.
Read independent control RDL under its file lock; never edit SQL intent or
projection. Cancellation is directed only at this test's own client backend.
"""
import fcntl,json,pathlib,socket,struct,subprocess,threading,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/admit-fault-target-r168-resume/result.json').read_text())['passed']
subprocess.run(['python3','/source/validation/upgrade_name_claims_r168.py'],check=True)
out=root/'evidence/node-name-retry-r167';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[]};connections=[]
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def connect(label):
 c=psycopg2.connect(host='127.0.0.1',port=18732,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r167-name-'+label);c.autocommit=True;connections.append(c);return c
def sql(c,s,args=()):
 x={'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:x['seconds']=time.time()-x['at'];save()
def journal(n=1):
 directory=root/f'node{n}'
 with (directory/'.raft-group-0000000000000000.lock').open('rb') as lock:
  end=time.monotonic()+30
  while True:
   try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);break
   except BlockingIOError:
    assert time.monotonic()<end,'original control journal lock unavailable';time.sleep(.02)
  b=(directory/'pg_raft_durable_log.0').read_bytes()
 assert b[:8]==b'SRLOG003';o=52;es={};commit=0
 while o<len(b):
  magic,kind,seq,idx,term,n,flags,crc=struct.unpack_from('<IIQQQIII',b,o);assert magic==0x314c4452 and o+44+n<=len(b)
  payload=b[o+44:o+44+n];o+=44+n
  if kind==1:
   assert payload[:4]==b'RLE1';oplen,plen,hexlen=struct.unpack_from('<III',payload,4)
   op=payload[16:16+oplen].decode();p=payload[16+oplen:16+oplen+plen].decode()
   es[idx]={'index':idx,'term':term,'op':op,'payload':json.loads(p) if op=='OP_NODE_STATUS' else None}
  elif kind==2:es={k:v for k,v in es.items() if k<=idx}
  elif kind==3:commit=idx
  elif kind==4:raise AssertionError('unexpected full snapshot')
 return [v for k,v in es.items() if k<=commit and v['op']=='OP_NODE_STATUS' and v['payload'].get('node_id')==47 and 'display_name' in v['payload']]
def name(c,label):return sql(c,'SELECT * FROM shardpg.set_node_name(%s,%s,%s)',('127.0.0.1',18747,label))
def ticket(c,label):
 return sql(c,"SELECT to_jsonb(i) FROM partdist.control_proposal_intent i WHERE operation_type='OP_NODE_STATUS' AND payload->>'node_id'='47' AND payload->>'display_name'=%s ORDER BY applied ASC,journal_index DESC NULLS FIRST LIMIT 1",(label,))[0][0]
try:
 c=connect('main');before=journal();r['before']=before;save()
 old=sql(c,"SELECT to_jsonb(i) FROM partdist.control_proposal_intent i WHERE operation_key='node-name:47:edge47'")[0][0]
 assert old['applied'] and old['journal_index'] is not None
 original=[x for x in before if x['payload']==old['payload']];assert len(original)==1 and original[0]['index']==old['journal_index']
 name(c,'edge47');assert journal()==before
 name(c,'edge47-alt');b=ticket(c,'edge47-alt');assert b['applied'] and b['journal_index']>old['journal_index'] and b['payload']['name_request']
 name(c,'edge47-alt');assert {k:v for k,v in ticket(c,'edge47-alt').items() if k!='updated_at'}=={k:v for k,v in b.items() if k!='updated_at'}
 name(c,'edge47');a=ticket(c,'edge47');assert a['applied'] and a['journal_index']>b['journal_index'] and a['payload']['name_request']!=b['payload']['name_request']
 name(c,'edge47');assert {k:v for k,v in ticket(c,'edge47').items() if k!='updated_at'}=={k:v for k,v in a.items() if k!='updated_at'}
 # Cancel after the real autonomous reservation, before its client receives
 # completion. No row is inserted or edited by the fixture. A competing node
 # and removal must respect this durable pending claim until same-request retry.
 r['claim_cases']=[];claim_guard_seen=False
 for attempt in range(3):
  label='edge47-claim-'+str(attempt);client=connect('claim');pid=client.get_backend_pid();result={}
  def reserve_request():
   try:
    with client.cursor() as q:q.execute('SELECT * FROM shardpg.set_node_name(%s,%s,%s)',('127.0.0.1',18747,label));result['rows']=q.fetchall()
   except psycopg2.Error as e:result['error']={'code':e.pgcode,'message':e.diag.message_primary}
  th=threading.Thread(target=reserve_request);th.start();end=time.monotonic()+180
  while True:
   found=sql(c,"SELECT applied,journal_index FROM partdist.control_proposal_intent WHERE payload->>'node_id'='47' AND payload->>'display_name'=%s",(label,))
   if found:break
   assert th.is_alive() and time.monotonic()<end;time.sleep(.1)
  if th.is_alive():
   sql(c,'SELECT pg_cancel_backend(%s)',(pid,));th.join(200);assert not th.is_alive()
  case={'name':label,'reservation_observed':found,'request':result};r['claim_cases'].append(case);save();client.close()
  pending=sql(c,"SELECT applied,journal_index FROM partdist.control_proposal_intent WHERE payload->>'node_id'='47' AND payload->>'display_name'=%s",(label,))
  case['after_cancel']=pending
  if pending and pending[0][0] is False:
   try:
    sql(c,'SELECT * FROM shardpg.set_node_name(%s,%s,%s)',('127.0.0.1',18751,label));raise AssertionError('competing node stole pending name')
   except psycopg2.Error as e:
    assert e.pgcode in ('55000','23505');case['conflict']={'code':e.pgcode,'message':e.diag.message_primary}
    claim_guard_seen=claim_guard_seen or 'reserved by another node pending request' in e.diag.message_primary
   try:
    sql(c,'SELECT * FROM shardpg.remove_node(%s,%s)',('127.0.0.1',18747));raise AssertionError('removal ignored pending name')
   except psycopg2.Error as e:
    assert 'waiting for the original display-name request' in e.diag.message_primary;case['removal_error']=e.diag.message_primary
  name(c,label);assert ticket(c,label)['applied'];save()
  if claim_guard_seen:break
 assert claim_guard_seen,'fixture missed pending-name claim window; retain evidence'
 name(c,'edge47')
 # Do not lose the actual test outcome. Cancel only after observing a newly
 # committed name command, while this client still awaits complete response.
 lost=connect('cancelled');pid=lost.get_backend_pid();result={}
 def request():
  try:
   with lost.cursor() as q:q.execute('SELECT * FROM shardpg.set_node_name(%s,%s,%s)',('127.0.0.1',18747,'edge47-replyloss'));result['rows']=q.fetchall()
  except psycopg2.Error as e:result['error']={'code':e.pgcode,'message':e.diag.message_primary}
 th=threading.Thread(target=request);th.start();end=time.monotonic()+180
 while True:
  matches=[x for x in journal() if x['payload']['display_name']=='edge47-replyloss']
  if matches:break
  assert th.is_alive(),'test request ended before committed command was observed'
  assert time.monotonic()<end;time.sleep(.25)
 assert len(matches)==1;assert th.is_alive(),'fixture missed the live response-loss window'
 assert sql(c,'SELECT pg_cancel_backend(%s)',(pid,))==[(True,)]
 th.join(200);assert not th.is_alive();r['cancelled_request']=result;r['committed_before_cancel']=matches;save()
 assert result.get('error',{}).get('code')=='57014',result
 lost.close();name(c,'edge47-replyloss');recovered=ticket(c,'edge47-replyloss')
 assert recovered['applied'] and recovered['journal_index']==matches[0]['index']
 assert len([x for x in journal() if x['payload']['display_name']=='edge47-replyloss'])==1
 name(c,'edge47');r['after']=journal();r['final_ticket']=ticket(c,'edge47');save()
 assert r['final_ticket']['journal_index']>recovered['journal_index']
 assert sql(c,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),current_setting('shardpg.first_shard_coordinator')")==[(0,0,'on')]
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if 'th' in globals() and th.is_alive():
  (lost if 'lost' in globals() else client).cancel();th.join(200)
 for c in connections:
  if not c.closed:c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
