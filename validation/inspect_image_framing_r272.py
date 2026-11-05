"""Read-only diagnosis of physical segment order, local headers and framing.
File observations are diagnostic only, not a durable consensus proof.
"""
import json,pathlib,re,socket,struct,time
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/image-framing-r272';out.mkdir(exist_ok=False)
r={'scope':__doc__,'at':time.time(),'nodes':{}}
for node,oid in ((47,27054),(3,26233),(51,18496)):
 s={'files':[],'issues':[]};r['nodes'][node]=s;next_plsn=1;all_plsns=[]
 for p in sorted((root/f'node{node}/pg_parwal/{oid}').iterdir()):
  if not re.fullmatch('[0-9A-F]{24}',p.name):continue
  b=p.read_bytes();offset=0;records=[]
  while offset<len(b):
   if len(b)-offset<40:s['issues'].append({'file':p.name,'offset':offset,'short':len(b)-offset});break
   magic,partition,lsn,plsn,rmid,info,version,flags,size,writer=struct.unpack_from('<IIQQBBBBIQ',b,offset)
   h={'offset':offset,'partition':partition,'lsn':lsn,'plsn':plsn,'rmid':rmid,'info':info,'version':version,'flags':flags,'size':size,'writer':writer}
   if magic!=0x50415254 or partition!=oid or version!=3 or plsn!=next_plsn or offset+40+size>len(b):s['issues'].append({'file':p.name,'expected_plsn':next_plsn,**h})
   records.append(h);all_plsns.append(plsn);next_plsn=plsn+1;offset+=40+size
  s['files'].append({'file':p.name,'size':len(b),'records':records})
 s['missing']=[x for x in range(1,max(all_plsns)+1) if x not in set(all_plsns)]
 s['duplicates']=sorted({x for x in all_plsns if all_plsns.count(x)>1})
 s['record_count']=len(all_plsns)
(out/'result.json').write_text(json.dumps(r,indent=2))
print(json.dumps({n:{k:v for k,v in s.items() if k!='files'} for n,s in r['nodes'].items()},indent=2))
