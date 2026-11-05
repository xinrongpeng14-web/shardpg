"""Read-only diagnosis of the retained DTX payloads rejected by r277.
No records are rewritten or ignored, and no warning/replay state changes.
"""
import json,pathlib,re,socket,struct,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/dtx-image-diagnosis-r283';out.mkdir(exist_ok=False)
r={'scope':__doc__,'at':time.time(),'nodes':{}}
for n,oid in ((47,27054),(3,26233),(51,18496)):
 rows=[]
 for p in (root/f'node{n}/pg_parwal/{oid}').iterdir():
  if not re.fullmatch('[0-9A-F]{24}',p.name):continue
  b=p.read_bytes();o=0
  while o<len(b):
   magic,partition,lsn,plsn,rmid,info,version,flags,size,writer=struct.unpack_from('<IIQQBBBBIQ',b,o)
   assert magic==0x50415254 and partition==oid and o+40+size<=len(b)
   body=b[o+40:o+40+size];o+=40+size
   if flags!=8:continue
   row={'plsn':plsn,'info':info,'size':size,'writer':writer,'hex':body.hex()}
   if size>=32:
    tx,coord,cts,verdict,count=struct.unpack_from('<QqQII',body)
    row.update(dtxid=tx,coord=coord,cts=cts,verdict=verdict,count=count)
    row['valid_by_current_check']=1<=info<=6 and 32+count*8==size and tx>0 and coord>0
   else:row['valid_by_current_check']=False
   rows.append(row)
 r['nodes'][n]=sorted(rows,key=lambda x:x['plsn'])
(out/'result.json').write_text(json.dumps(r,indent=2))
print(json.dumps({n:[x for x in rows if not x['valid_by_current_check']] for n,rows in r['nodes'].items()},indent=2))
