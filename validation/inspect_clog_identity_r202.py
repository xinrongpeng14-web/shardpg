"""Read-only diagnostic for original 114689 PREPARE identity versus per-replica CLOG bytes.
Locked journal snapshot decoder is diagnostic, not a replacement for production physical verification.
"""
import fcntl,hashlib,json,pathlib,socket,struct,time
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/clog-identity-r202';out.mkdir(exist_ok=False);result={}
for n,oids in ((3,(26300,26233)),(47,(27042,27054)),(51,(18689,18496))):
 for group,oid in zip((102012,102013),oids):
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
  writers=set();records=[]
  for idx,(term,data) in sorted(es.items()):
   if idx>commit:continue
   assert data[:4]==b'RLE1';ol,pl,hl=struct.unpack_from('<III',data,4);assert len(data)==16+ol+pl+hl
   op=data[16:16+ol].decode();d=json.loads(data[16+ol:16+ol+pl])
   if op!='OP_PARWAL':continue
   body=bytes.fromhex(data[16+ol+pl:].decode())
   if d['flags']==8 and d['info']==1 and struct.unpack_from('<Q',body)[0]==114689:writers.add(d['gxid'])
   if d['flags']!=2 or d['info']!=16 or d['gxid'] not in writers:continue
   sts,cts,count,flags=struct.unpack_from('<QQII',body);assert flags&1;sxid=struct.unpack_from('<I',body,24+count*4)[0]
   file=p/f'pg_shard_clog/{oid}/{sxid//(1<<20):08X}'
   with file.open('rb') as h:h.seek(sxid%(1<<20)*32);slot=h.read(32)
   assert len(slot)==32
   values=struct.unpack('<QQQII',slot)
   records.append({'index':idx,'plsn':d['partition_lsn'],'transport':d['gxid'],'sxid':sxid,'prepare_sts':sts,'clog':dict(zip(('gxid','sts','cts','status','parent'),values)),'slot_hex':slot.hex(),'file':str(file)})
  result[f'{n}:{group}']={'sha256':hashlib.sha256(raw).hexdigest(),'commit':commit,'records':records}
(out/'result.json').write_text(json.dumps(result,indent=2));print(json.dumps(result))
