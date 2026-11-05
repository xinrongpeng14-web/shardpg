"""Read-only locked journal decoding for projection-conflict diagnosis.
This decoder records bytes and positions; it does not replace production CRC/identity validation or mutate any recovery state.
"""
import fcntl,hashlib,json,pathlib,socket,struct,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/outcome-journal-r193-r2';out.mkdir(exist_ok=False);r={'scope':__doc__,'nodes':{}}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
for n,port in ((3,18734),(47,18747),(51,18751)):
 p=root/f'node{n}';group=102013
 with (p/f'.raft-group-{group:016x}.lock').open('rb') as lock:
  deadline=time.monotonic()+40
  while True:
   try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);break
   except BlockingIOError:assert time.monotonic()<deadline;time.sleep(.02)
  raw=(p/f'pg_raft_durable_log.{group}').read_bytes()
 assert raw[:8]==b'SRLOG004';offset=64;es={};commit=0
 while offset<len(raw):
  magic,kind,seq,idx,term,sz,flags,crc=struct.unpack_from('<IIQQQIII',raw,offset);assert magic==0x314c4452 and offset+44+sz<=len(raw)
  data=raw[offset+44:offset+44+sz];offset+=44+sz
  if kind==1:es[idx]=(term,data)
  elif kind==2:es={i:e for i,e in es.items() if i<=idx}
  elif kind==3:commit=idx
 records=[]
 for idx,(term,data) in es.items():
  assert data[:4]==b'RLE1';ol,pl,hl=struct.unpack_from('<III',data,4);assert len(data)==16+ol+pl+hl
  op=data[16:16+ol].decode();d=json.loads(data[16+ol:16+ol+pl])
  if op!='OP_PARWAL' or d.get('flags')!=8 or d.get('partition_lsn',0)<1100:continue
  body=bytes.fromhex(data[16+ol+pl:].decode());tx,coord,cts,verdict,count=struct.unpack_from('<QqQII',body);assert len(body)==32+8*count
  records.append({'index':idx,'term':term,'committed':idx<=commit,'descriptor':d,'dtxid':tx,'coord':coord,'cts':cts,'verdict':verdict,'participants':list(struct.unpack_from('<'+'q'*count,body,32))})
 x={'sha256':hashlib.sha256(raw).hexdigest(),'commit':commit,'last':max(es),'records':records,'sql':{}};r['nodes'][n]=x;save()
 found=[v for v in records if v['descriptor']['partition_lsn']==1140];print(n,'at1140',found,'commit',commit,flush=True)
 txs=list({v['dtxid'] for v in found})
 if txs:
  c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=20000 -c lock_timeout=1000',application_name='r193-outcome-observer');c.autocommit=True
  try:
   for table in ('dtx_outcome','dtx_decision','dtx_commit_decided','dtx_coord_tx','dtx_coord_branch','dtx_participant'):
    with c.cursor() as q:q.execute('SELECT to_jsonb(x) FROM partdist.'+table+' x WHERE dtxid=ANY(%s)',(txs,));x['sql'][table]=q.fetchall();save();print(n,table,x['sql'][table],flush=True)
  finally:c.close()
r['finished']=True;save()
