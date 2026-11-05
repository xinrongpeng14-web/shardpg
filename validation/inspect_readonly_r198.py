"""Read-only locked bytes for original read-only native branches; diagnostic parser, not production validation."""
import fcntl,hashlib,json,pathlib,socket,struct,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/readonly-journal-r198';out.mkdir(exist_ok=False);result={}
for n in (3,47,51):
 for group in (102012,102013):
  p=root/f'node{n}'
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
   if op!='OP_PARWAL' or d.get('partition_lsn',0)<(1090 if group==102012 else 1137):continue
   body=bytes.fromhex(data[16+ol+pl:].decode());r={'index':idx,'term':term,'committed':idx<=commit,'descriptor':d}
   if d['flags']==8:
    tx,coord,cts,v,count=struct.unpack_from('<QqQII',body);r['dtx']={'tx':tx,'coord':coord,'cts':cts,'verdict':v,'participants':list(struct.unpack_from('<'+'q'*count,body,32))}
   elif d['flags']==2:r['marker_hex']=body.hex()
   records.append(r)
  result[f'{n}:{group}']={'sha256':hashlib.sha256(raw).hexdigest(),'commit':commit,'last':max(es),'records':records}
(out/'result.json').write_text(json.dumps(result,indent=2))
for k,v in result.items():print(k,json.dumps(v['records']))
