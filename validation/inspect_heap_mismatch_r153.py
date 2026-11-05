"""Offline byte diagnosis of the four exact disposable heaps, read only.
Raw snapshots and differences are retained before any normalization or repair.
"""
import hashlib,json,pathlib,socket,struct
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/inspect-heap-mismatch-r153';out.mkdir(exist_ok=False)
r={'scope':__doc__,'groups':{}}
def clog(n,oid,xid):
 if xid<3:return None
 p=root/f'node{n}/pg_shard_clog/{oid}/{xid>>20:08X}'
 if not p.exists():return {'file_missing':str(p)}
 with p.open('rb') as f:f.seek((xid%(1<<20))*32);b=f.read(32)
 return list(struct.unpack('<QQQII',b)) if len(b)==32 else {'short':len(b)}
for g,oids in ((102012,{3:26300,51:18689}),(102013,{3:26233,51:18496})):
 raw={n:(root/f'node{n}/base/5/{oid}').read_bytes() for n,oid in oids.items()};a,b=raw[3],raw[51];assert len(a)==len(b)==8192
 item=r['groups'][g]={'sha256':{n:hashlib.sha256(v).hexdigest() for n,v in raw.items()},'differing_offsets':[i for i in range(len(a)) if a[i]!=b[i]],'tuples':[]}
 for n,v in raw.items():(out/f'{g}-{n}-heap.bin').write_bytes(v)
 lower=struct.unpack_from('<H',a,12)[0];assert lower==struct.unpack_from('<H',b,12)[0]
 for pos in range(24,lower,4):
  slots={n:struct.unpack_from('<I',data,pos)[0] for n,data in raw.items()}
  if all((v>>15)&3!=1 for v in slots.values()):continue
  row={'line_pointer':(pos-24)//4+1,'nodes':{}}
  for n,v in slots.items():
   start=v&32767;length=v>>17
   if (v>>15)&3!=1:row['nodes'][n]={'non_normal':v};continue
   data=raw[n];xmin,xmax,cid=struct.unpack_from('<III',data,start);im2,im,hoff=struct.unpack_from('<HHB',data,start+18)
   row['nodes'][n]={'offset':start,'length':length,'xmin':xmin,'xmax':xmax,'cid_or_xvac':cid,'infomask2':im2,'infomask':im,'hoff':hoff,'header_hex':data[start:start+hoff].hex(),'xmin_slot':clog(n,oids[n],xmin),'xmax_slot':clog(n,oids[n],xmax),'payload_sha256':hashlib.sha256(data[start+hoff:start+length]).hexdigest()}
  item['tuples'].append(row)
(root/'evidence/inspect-heap-mismatch-r153/result.json').write_text(json.dumps(r,indent=2))
for g,item in r['groups'].items():
 print('group',g,'offsets',item['differing_offsets'])
 for row in item['tuples']:
  values=list(row['nodes'].values())
  diffs={k:[x.get(k) for x in values] for k in values[0] if values[0].get(k)!=values[1].get(k)}
  if diffs:print('tuple',row['line_pointer'],json.dumps(diffs))
