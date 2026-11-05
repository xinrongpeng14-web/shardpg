"""Read-only record-header diagnostic in the sole disposable fixture.
Does not authenticate WAL, grant recovery permission, or edit data.
"""
import json,pathlib,re,socket,struct
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/diagnose-log-images-r123';out.mkdir(exist_ok=False)
records=[]
for p in sorted((root/'node51/pg_parwal/18496').iterdir()):
 if not re.fullmatch('[0-9A-F]{24}',p.name):continue
 b=p.read_bytes();o=0
 while o<len(b):
  magic,oid,lsn,plsn,rmid,info,version,flags,n,gxid=struct.unpack_from('<IIQQBBBBIQ',b,o);assert magic==0x50415254
  records.append((plsn,rmid,info,flags,b[o+40:o+40+n]));o+=40+n
assert len(records)==len({r[0] for r in records})
mapping={};pages={};baseline=0;last_image={};all_images=[];maxima={}
for plsn,rmid,info,flags,b in sorted(records):
 if flags&4:
  # FILESET_UPDATE opcode 3, recognizable fixed payload geometry.
  if len(b)==72:
   n,fl,target=struct.unpack_from('<IHH',b)
   if n==4 and fl in (2,4):
    mapping={}
    for j in range(n):
     a,d,f,role,ord,_=struct.unpack_from('<IIIBBH',b,8+16*j);mapping[(a,d,f)]=(role,ord)
    if fl==2:baseline=plsn
  continue
 if flags&10:continue
 assert len(b)>=24
 o=24;data=0;loc=None
 while o+data<len(b):
  bid=b[o]
  if bid==255:data+=b[o+1];o+=2;continue
  if bid==254:data+=struct.unpack_from('<I',b,o+1)[0];o+=5;continue
  if bid==253:o+=3;continue
  if bid==252:o+=5;continue
  assert bid<=32,(plsn,bid)
  bid,ff,dl=struct.unpack_from('<BBH',b,o);o+=4;bi=0
  if ff&16:
   length,hole,bi=struct.unpack_from('<HHB',b,o);o+=5;data+=length
   if bi&1 and bi&28:o+=2
  if not ff&128:loc=struct.unpack_from('<III',b,o);o+=12
  block=struct.unpack_from('<I',b,o)[0];o+=4;data+=dl
  key=(*mapping[loc],ff&15,block)
  pages[key]={'plsn':plsn,'rmid':rmid,'info':info,'bimg_info':bi,'fork_flags':ff}
  maxima[key[:3]]=max(maxima.get(key[:3],0),block+1)
  if rmid==0 and info&240 in (160,176) and ff&16 and bi&2:
   last_image[key]=plsn
  if plsn>=577 and ff&16:all_images.append({'key':key,**pages[key]})
 assert o+data==len(b),(plsn,o,data,len(b))
r={'scope':__doc__,'last_full':baseline,'records':len(records),'pages':len(pages),'maxima':{str(k):v for k,v in maxima.items()},'missing_final_images':[{'key':k,'last_image':last_image.get(k),**v} for k,v in pages.items() if last_image.get(k,0)<=baseline or last_image.get(k,0)!=v['plsn']],'images':all_images}
(out/'result.json').write_text(json.dumps(r,indent=2));print(json.dumps({k:v for k,v in r.items() if k!='images'}))
