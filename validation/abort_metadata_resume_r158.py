"""Verify original committed repair after the r158 per-slot fault fixture failed.
Fault 2 fires after EACH slot sync, not after the entire multi-slot record.
The original fixture wrongly expected a later slot to have run already. Both
real errors and original warnings were observed; do not rewrite that failed
result. Verify automatic continuation, original records and full proof now.
No reinjection or mutation of old data/warnings/history is performed here.
"""
import fcntl,hashlib,json,pathlib,socket,struct,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/abort-metadata-recovery-r158/result.json').read_text())
assert prior['before_write_failure_verified'] and prior['error']=='AssertionError()' and prior['faults_cleared_after_failure']
assert prior['faults'][-1]['observation']==prior['faults'][-1]['replay']==0
out=root/'evidence/abort-metadata-resume-r158';out.mkdir(exist_ok=False)
r={'scope':__doc__,'original_failure':'abort-metadata-recovery-r158','calls':[],'records':{},'proofs':{},'decoded':{}}
ports={1:18732,2:18733,3:18734,51:18751};oids={(3,102012):26300,(51,102012):18689,(3,102013):26233,(51,102013):18496};connections={}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  c=connections.get(n)
  if c is None or c.closed:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=300000 -c lock_timeout=2000',application_name='r158-repair-resume');c.autocommit=True;connections[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':str(e)};raise
 finally:x['seconds']=time.time()-x['at'];save()
def ready(n,s,args=()):
 end=time.monotonic()+900
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in ('55P03','55000','57014','08006') or time.monotonic()>end:raise
   time.sleep(4)
def records(n,g):
 found=[]
 for p in sorted((root/f'node{n}/pg_parwal/{oids[n,g]}').iterdir()):
  if len(p.name)!=24:continue
  with p.open('rb') as f:
   while True:
    h=f.read(40)
    if not h:break
    assert len(h)==40
    magic,part,lsn,plsn,rm,info,version,flags,length,gxid=struct.unpack('<IIQQBBBBIQ',h);assert magic==0x50415254
    b=f.read(length);assert len(b)==length
    if flags&4 and info==10:found.append({'plsn':plsn,'payload_hex':b.hex()})
 return found
def journal(n,g):
 d=root/f'node{n}'
 with (d/f'.raft-group-{g:016x}.lock').open('rb') as lock:
  end=time.monotonic()+30
  while True:
   try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);break
   except BlockingIOError:assert time.monotonic()<end;time.sleep(.02)
  b=(d/f'pg_raft_durable_log.{g}').read_bytes()
 assert b[:8]==b'SRLOG004';o=64;es={};commit=0
 while o<len(b):
  magic,kind,seq,idx,term,length,flags,crc=struct.unpack_from('<IIQQQIII',b,o);assert magic==0x314c4452 and o+44+length<=len(b)
  data=b[o+44:o+44+length];o+=44+length
  if kind==1:es[idx]=(term,data)
  elif kind==2:es={k:v for k,v in es.items() if k<=idx}
  elif kind==3:commit=idx
  elif kind==4:raise AssertionError('unexpected full snapshot')
 return commit,{k:v for k,v in es.items() if k<=commit}
try:
 r['per_slot_fault_evidence']={}
 for n in (3,51):
  log=(root/f'evidence/abort-metadata-recovery-r158/node{n}.log').read_text(errors='replace')
  assert 'test-only error after durable abort metadata write' in log
  r['per_slot_fault_evidence'][n]='actual error retained in original failure tail; no whole-record completion asserted'
 for n in (3,51):
  for g in (102012,102013):
   key=f'{n}:{g}';rs=records(n,g);assert rs==prior['records_fault1'][key] and len(rs)==1,(key,rs)
   r['records'][key]=rs;body=bytes.fromhex(rs[0]['payload_hex']);version,count=struct.unpack_from('<II',body);assert version==1 and len(body)==8+count*16
   entries=[struct.unpack_from('<IIQ',body,8+i*16) for i in range(count)];assert count>1 and all(e[1]==0 for e in entries)
   missing=36865 if g==102012 else 32769;assert entries[0][0]<missing and entries[-1]==(missing,0,2600014)
   for xid,reserved,ts in entries:
    p=root/f'node{n}/pg_shard_clog/{oids[n,g]}/{xid>>20:08X}'
    with p.open('rb') as f:f.seek((xid%(1<<20))*32);actual=list(struct.unpack('<QQQII',f.read(32)))
    assert actual==[0,ts,0,3,0],(key,xid,actual,ts)
   r['decoded'][key]={'entries':entries,'fault2_stops_at_first_slot':entries[0][0],'all_slots_after_retry_match':True}
   commit,es=journal(n,g);before=prior['prefix_before'][key]
   assert commit>=before['commit'] and all(k in es and (es[k][0],hashlib.sha256(es[k][1]).hexdigest())==tuple(v) for k,v in ((int(k),v) for k,v in before['entries'].items()))
   matches=[]
   for idx,(term,data) in es.items():
    assert data[:4]==b'RLE1';a,b,h=struct.unpack_from('<III',data,4);assert len(data)==16+a+b+h
    op=data[16:16+a].decode();payload=json.loads(data[16+a:16+a+b])
    if op=='OP_PARWAL' and payload.get('partition_lsn')==rs[0]['plsn']:
     assert payload['info']==10 and payload['flags']&4 and data[16+a+b:].decode()==rs[0]['payload_hex'];matches.append({'index':idx,'term':term,'commit':commit})
   assert len(matches)==1,(key,matches)
   r['decoded'][key]['committed_descriptor']=matches[0];save()
 for key,old in prior['original'].items():
  d=root/f'node{old["node"]}/pg_parwal/{old["oid"]}';assert not (d/'diverged').exists()
  archives=[p for p in d.glob('reconciled_*.warning') if hashlib.sha256(p.read_bytes()).hexdigest()==old['sha256']];assert len(archives)==1
  proof=json.loads(pathlib.Path(str(archives[0])+'.json').read_text())
  assert proof['mode']=='verified_clean_follower_v1' and proof['clean_followers']>=1
  assert all(p['fingerprint']==proof['local']['fingerprint'] for p in proof['peers'])
  r['proofs'][key]=proof;save()
 for n,g in ((3,102012),(51,102013)):
  proof=ready(n,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
  assert proof['state']=='voting_replicas_verified' and proof['committed_voters']==[3,51]
  assert ready(n,'SELECT partdist.pg_raft_group_repair_abort_metadata(%s)',(g,))[0][0]['state']=='no_warning'
 for n in ports:
  assert sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator'),current_setting('shardpg.test_abort_metadata_fault'),current_setting('shardpg.test_replica_observation_fault')")==[(0,0,0,'on','0','0')]
 for n in (3,51):
  for g in (102012,102013):assert records(n,g)==r['records'][f'{n}:{g}']
 r['passed']=True;r['normal_repair_and_same_record_retry_verified']=True;r['whole_record_after_write_fault_not_tested']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
 for c in connections.values():c.close()
print(json.dumps({'passed':True,'evidence':str(out)}))
