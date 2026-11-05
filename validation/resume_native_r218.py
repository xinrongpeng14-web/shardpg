"""Complete original failed r143 transaction after r217 repair; never repeat its business writes.
Verify original data and canonical CTS, old bad descriptor retained alongside
correct committed marker, three real physical replicas, native close, and a
normal former-origin restart. This is not a new crash/power-loss experiment.
"""
import fcntl,hashlib,json,pathlib,socket,struct,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
original=json.loads((root/'evidence/native-delivery-fault-r143/result.json').read_text())
assert original.get('error') and original['client_commit_returned'] and original['dtxid']==114689
assert json.loads((root/'evidence/upgrade-recovery-r217/result.json').read_text())['passed']
# Install the SQL-only original-endpoint coverage guard before any new
# business read. Record this mixed runtime separately from r217's manifest.
coverage=root/'evidence/install-dispatch-r220/result.json'
if not coverage.exists():
 subprocess.run(['python3','/source/validation/install_dispatch_r220.py'],check=True)
assert json.loads(coverage.read_text())['passed']
out=root/'evidence/native-r143-resume-r218';out.mkdir(exist_ok=False)
r={'scope':__doc__,'runtime':'r217 C + r220 original-enrolment SQL','calls':[],'commands':[]};connections={};ports={1:18732,2:18733,3:18734,47:18747,51:18751};stopped=False
retry_codes=(None,'40001','55000','55P03','57014','08006','08001')
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
 x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save()
 try:
  c=connections.get(n)
  if c is None or c.closed:
   c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r218-native-resume');c.autocommit=True;connections[n]=c
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall() if q.description else None;return x['rows']
 except psycopg2.Error as e:
  x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'context':e.diag.context};raise
 finally:x['seconds']=time.time()-x['at'];save()
def ready(n,s,args=(),budget=900):
 end=time.monotonic()+budget
 while True:
  try:return sql(n,s,args)
  except psycopg2.Error as e:
   if e.pgcode not in retry_codes or time.monotonic()>end:raise
   c=connections.pop(n,None)
   if c:c.close()
   time.sleep(5)
def prefix(n,g):
 path=root/f'node{n}'
 with (path/f'.raft-group-{g:016x}.lock').open('rb') as lock:
  end=time.monotonic()+30
  while True:
   try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);break
   except BlockingIOError:
    assert time.monotonic()<end;time.sleep(.02)
  b=(path/f'pg_raft_durable_log.{g}').read_bytes()
 assert b[:8]==b'SRLOG004';o=64;es={};commit=0
 while o<len(b):
  magic,kind,seq,index,term,length,flags,crc=struct.unpack_from('<IIQQQIII',b,o);assert magic==0x314c4452 and o+44+length<=len(b)
  payload=b[o+44:o+44+length];o+=44+length
  if kind==1:es[index]=[term,hashlib.sha256(payload).hexdigest()]
  elif kind==2:es={k:v for k,v in es.items() if k<=index}
  elif kind==3:commit=index
  elif kind==4:raise AssertionError('unexpected full snapshot')
 return {'commit':commit,'entries':{str(k):v for k,v in es.items() if k<=commit}}
def check_original():
 r['pending']={n:ready(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")[0] for n in ports}
 assert all(x==(0,0,0,'on') for x in r['pending'].values())
 for n in (3,47,51):assert ready(n,'SELECT * FROM partdist.dtx_peek(102012,114689)')==[(1,3400009)]
 rows=ready(1,'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe WHERE id=ANY(%s::bigint[]) ORDER BY id',(list(original['chosen'].values()),))
 assert [list(x) for x in rows]==original['expected'];return rows

def proofs(label):
 answers={}
 for g in (102012,102013):
  end=time.monotonic()+1200
  while True:
   ms={n:ready(n,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for n in (3,47,51)}
   leaders=[n for n,m in ms.items() if m['role']=='leader']
   if len(leaders)==1:
    try:
     result=sql(leaders[0],'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
     assert result['state']=='voting_replicas_verified' and result['committed_voters']==[3,47,51]
     answers[g]=result;break
    except psycopg2.Error as e:
     if e.pgcode not in retry_codes:raise
   assert time.monotonic()<end,'real physical replicas did not verify';time.sleep(5)
 r[label]=answers;save()

def ctl(action):
 global stopped
 c=connections.pop(3,None)
 if c:c.close()
 command=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/'node3'),'-w','-t','60']
 command+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node3/server.log'),'start']
 if action=='stop':stopped=True
 p=subprocess.run(command,capture_output=True,text=True,timeout=90);(out/(action+'-3.log')).write_text(p.stdout+p.stderr)
 r['commands'].append({'command':command,'code':p.returncode});save();assert p.returncode==0
 if action=='start':stopped=False
try:
 # Compare both production readers on the same committed boundary before any
 # business read. This proves exact selected bytes, not merely row counts.
 r['writer_read_validation']={}
 for group,writer in ((102012,562949953550440),(102013,1407374883678733)):
  bound=ready(3,'SELECT partdist.pg_raft_group_committed_plsn(%s)',(group,))[0][0]
  full=ready(3,"SELECT * FROM partdist.pg_raft_group_committed_records(%s,0,%s) WHERE (descriptor->>'gxid')::bigint=%s ORDER BY plsn",(group,bound,writer))
  selected=ready(3,'SELECT * FROM partdist.pg_raft_group_committed_writer_records(%s,0,%s,%s) ORDER BY plsn',(group,bound,writer))
  assert full and full==selected,(group,'writer-filter byte mismatch')
  assert ready(3,'SELECT count(*) FROM partdist.pg_raft_group_committed_writer_records(%s,0,%s,9223372036854775807)',(group,bound))==[(0,)]
  r['writer_read_validation'][group]={'bound':bound,'writer':writer,'records':len(full),'sha256':hashlib.sha256(json.dumps(full,sort_keys=True,default=str).encode()).hexdigest(),'exact_equal':True};save()
 r['rows_before_restart']=check_original();save()
 # Verify both historical bad marker and append-only canonical correction
 # with the production committed-prefix reader, independently from SQL rows.
 for n in (3,47,51):
  rows=ready(n,"SELECT plsn,info,flags,record_hex,descriptor FROM partdist.pg_raft_group_committed_records(102012,1054,partdist.pg_raft_group_committed_plsn(102012)) WHERE flags=2 AND (info & 112)=0")
  markers=[]
  for plsn,info,flags,hexbody,descriptor in rows:
   b=bytes.fromhex(hexbody);sts,cts,nsub,mflags=struct.unpack_from('<QQII',b)
   assert not (mflags & ~15) and len(b)==24+4*nsub+4*bool(mflags&1)+4*bool(mflags&2)
   if not (mflags&1):continue # read-only terminal has no shard xid tail
   sxid=struct.unpack_from('<I',b,24+nsub*4)[0]
   if sts==3400008 and sxid==65536:markers.append({'plsn':plsn,'cts':cts,'flags':mflags,'descriptor':descriptor})
  assert any(x['plsn']==1061 and x['cts']==0 for x in markers)
  assert any(x['plsn']>1061 and x['cts']==3400009 and int(x['descriptor']['gxid'])==562949953550440 for x in markers)
  r.setdefault('original_markers',{})[n]=markers;save()
 for key,old in original['prefix_before'].items():
  n,g=map(int,key.split(':'));new=prefix(n,g)
  assert new['commit']>=old['commit'] and all(new['entries'][k]==v for k,v in old['entries'].items()),key
 r['original_committed_prefix_preserved']=True;save()
 proofs('three_voter_proofs_before_restart')
 r['membership_before']={g:ready(3,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for g in (0,102012,102013)}
 r['identity_before']=ready(3,'SELECT partdist.pg_raft_node_identity_status()')[0][0];save()
 ctl('stop');ctl('start')
 fields=('generation','config_index','config_term','phase','committed_voters','learners','effective_old_voters','effective_new_voters','configuration_snapshot_index','configuration_snapshot_term')
 for g,old in r['membership_before'].items():
  new=ready(3,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0]
  assert all(old[k]==new[k] for k in fields) and new['current_term']>=old['current_term']
 identity=ready(3,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
 for k in ('node_id','system_identifier','incarnation','cluster_uuid','state','genesis'):assert identity[k]==r['identity_before'][k]
 r['rows_after_restart']=check_original();proofs('three_voter_proofs_after_restart')
 r['passed']=True;save()
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  p=root/f'node{n}/server.log'
  with p.open('rb') as f:f.seek(max(0,p.stat().st_size-180000));(out/f'failure-node{n}.log').write_bytes(f.read())
 raise
finally:
 if stopped:
  try:ctl('start')
  except BaseException as e:r['restore_error']=repr(e);save()
 for c in connections.values():c.close()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
