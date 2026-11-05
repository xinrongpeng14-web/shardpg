"""Read-only byte diagnosis for original VACU 114689; does not certify CRCs or mutate logs."""
import fcntl,json,pathlib,socket,struct,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/verdict-bytes-r176-r2';out.mkdir(exist_ok=False)
r={'scope':__doc__,'nodes':{}}
for n in (3,51):
 d=root/f'node{n}';x=r['nodes'][n]={}
 b=(d/'pg_shard_clog/dtx_pending.jrnl').read_bytes();fmt='<IIqqqqi512I4x';size=struct.calcsize(fmt)
 x['pending_bytes']=len(b);x['partial_pending_bytes']=len(b)%size
 records=[]
 for off in range(0,len(b)-size+1,size):
  v=struct.unpack_from(fmt,b,off)
  if v[2]==114689:records.append({'magic':v[0],'kind':v[1],'gxid':v[2],'coord':v[3],'dtxid':v[4],'sts':v[5],'nxids':v[6],'pairs':v[7:7+max(0,min(v[6],256))*2]})
 x['pending_records']=records
 with (d/'.raft-group-0000000000018e7c.lock').open('rb') as lock:
  deadline=time.monotonic()+30
  while True:
   try:fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB);break
   except BlockingIOError:
    assert time.monotonic()<deadline;time.sleep(.05)
  b=(d/'pg_raft_durable_log.102012').read_bytes()
 assert b[:8]==b'SRLOG004';o=64;entries={};commit=0
 while o<len(b):
  magic,kind,seq,idx,term,length,flags,crc=struct.unpack_from('<IIQQQIII',b,o)
  assert magic==0x314c4452 and o+44+length<=len(b);payload=b[o+44:o+44+length];o+=44+length
  if kind==1:entries[idx]=(term,payload)
  elif kind==2:entries={k:v for k,v in entries.items() if k<=idx}
  elif kind==3:commit=idx
  elif kind==4:raise AssertionError('not a compacted fixture')
 x['commit']=commit;x['records']=[]
 for idx,(term,b) in sorted(entries.items()):
  assert b[:4]==b'RLE1';oplen,plen,hlen=struct.unpack_from('<III',b,4)
  op=b[16:16+oplen].decode();p=json.loads(b[16+oplen:16+oplen+plen]);body=bytes.fromhex(b[16+oplen+plen:].decode())
  if op!='OP_PARWAL' or p.get('partition_lsn',0)<1050:continue
  y={'index':idx,'term':term,'committed':idx<=commit,'descriptor':p}
  if p.get('flags')==2 and len(body)>=24:
   sts,cts,nsub,flags=struct.unpack_from('<QQII',body);y['marker']={'sts':sts,'cts':cts,'nsub':nsub,'flags':flags,'tail':list(struct.unpack_from('<'+'I'*((len(body)-24)//4),body,24))}
  if p.get('flags')==8 and len(body)>=32:
   tx,coord,cts,v,np=struct.unpack_from('<QqQII',body);y['dtx']={'id':tx,'coord':coord,'cts':cts,'verdict':v,'participants':np}
  x['records'].append(y)
 for record in records:
  if record['kind']!=1:continue
  for oid,sxid in zip(record['pairs'][::2],record['pairs'][1::2]):
   # Clog segment names are inspected without guessing missing data.
   path=d/f'pg_shard_clog/{oid}'
   x.setdefault('clog_files',{})[oid]=[p.name for p in path.iterdir()] if path.is_dir() else None
   p=path/f'{sxid//1048576:08X}'
   if p.is_file():
    with p.open('rb') as f:f.seek((sxid%1048576)*32);raw=f.read(32)
    x.setdefault('clog_slots',{})[str(oid)+':'+str(sxid)]=struct.unpack('<QQQII',raw) if len(raw)==32 else {'bytes':len(raw)}
 (out/'result.json').write_text(json.dumps(r,indent=2))
print(json.dumps(r,indent=2))
