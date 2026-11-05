"""Resume only unchecked r117 assertions after fixing a test display-unit assumption; do not repeat installation or restart."""
import hashlib,json,pathlib,socket,struct,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
for name in ('quiesce-r117','build-r117','build-r117-final','retirement-live-r115','outcome-r116-before-r117'):assert json.loads((root/'evidence'/name/'result.json').read_text())['passed']
ports={1:18732,2:18733,3:18734,47:18747,49:18749,51:18751,57:18757}
failed=json.loads((root/'evidence/upgrade-recovery-r117/result.json').read_text())
assert failed['error']=='AssertionError()' and all(v==['on','3min',0,0] for v in failed['vacu'].values())
out=root/'evidence/upgrade-recovery-r117-r2';out.mkdir(exist_ok=False)
r={'scope':__doc__,'steps':[],'transient':[]};conns={}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s,args=()):
 c=conns.get(n)
 if c is None or c.closed:
  c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/('node47.pgpass' if n==47 else 'pgpass')),connect_timeout=10,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r117-recovery');c.autocommit=True;conns[n]=c
 with c.cursor() as q:
  q.execute(s,args) if args else q.execute(s)
  return q.fetchall() if q.description else None
def run(args,label):
 p=subprocess.run(args,capture_output=True,text=True,timeout=180);(out/(label+'.log')).write_text(p.stdout+p.stderr);r['steps'].append({'label':label,'code':p.returncode});save();assert p.returncode==0,label
def entries(path):
 b=path.read_bytes();o=64;es={};commit=0
 assert struct.unpack_from('<I',b,8)[0]==4
 while o<len(b):
  magic,kind,seq,idx,term,n,flags,crc=struct.unpack_from('<IIQQQIII',b,o);assert magic==0x314c4452 and o+44+n<=len(b)
  data=b[o+44:o+44+n];o+=44+n
  if kind==1:es[idx]=(term,hashlib.sha256(data).hexdigest())
  elif kind==2:es={k:v for k,v in es.items() if k<=idx}
  elif kind==3:commit=idx
  elif kind==4:raise AssertionError('unexpected physical snapshot')
 return es,commit
pairs=[(2,102012),(3,102012),(49,102012),(3,102013),(49,102013)]
try:
 r['before_prefix']=failed['before_prefix'];r['memberships']=failed['memberships'];r['previous_fixture_failure']=failed['error'];m=r['memberships']
 r['vacu']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT setting FROM pg_settings WHERE name='shardpg.coordinate_timeout_ms'),(SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count()")[0] for n in ports}
 assert all(v==('on','180000',0,0) for v in r['vacu'].values())
 for n,g in pairs:
  after,ci=entries(root/f'node{n}/pg_raft_durable_log.{g}');before,cb=r['before_prefix'][f'{n}:{g}'];assert ci>=cb and all(after[int(k)]==tuple(v) for k,v in before.items() if int(k)<=cb)
 r['committed_prefix_preserved']=True
 old=json.loads((root/'evidence/business-vacu-r116/result.json').read_text());r['business']={}
 for g in (102012,102013):
  leader=next(n for n in (3,49) if m[f'{n}:{g}']['role']=='leader')
  rows=sql(leader,f'SELECT id,length(payload),md5(payload) FROM public.r29_witness_probe_{g} WHERE id=%s',(old['chosen'][str(g)],))
  assert rows==[(old['chosen'][str(g)],256,old['payload_checksums'][str(g)])];r['business'][g]={'leader':leader,'rows':rows}
 r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in ports:
  f=root/f'node{n}/server.log'
  if f.exists():
   with f.open('rb') as h:h.seek(max(0,f.stat().st_size-160000));(out/f'failure-node{n}.log').write_bytes(h.read())
 raise
finally:
 for c in conns.values():c.close()
