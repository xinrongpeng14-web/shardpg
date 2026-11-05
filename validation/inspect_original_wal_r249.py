"""Read-only original physical WAL layout diagnosis. Uses production committed-record reader; layout decoding is diagnostic, not a recovery certificate."""
import json,pathlib,socket,struct,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/original-wal-layout-r249';out.mkdir(exist_ok=False)
r={'scope':__doc__,'records':[]};c=None
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
try:
 c=psycopg2.connect(host='127.0.0.1',port=18751,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=180000',application_name='r249-wal-layout');c.autocommit=True
 with c.cursor() as q:
  q.execute('SELECT plsn,descriptor,record_hex FROM partdist.pg_raft_group_committed_records(102013,1104,1106) WHERE flags=1 ORDER BY plsn');rows=q.fetchall()
 for plsn,descriptor,encoded in rows:
  raw=bytes.fromhex(encoded);total,xid,prev,info,rmid=struct.unpack_from('<IIQBB',raw)
  assert total==len(raw);at=24;payload=0;blocks=[];loc=None;main=0
  while at<len(raw)-payload:
   ident=raw[at];at+=1
   if ident==255:main=raw[at];at+=1;payload+=main
   elif ident==254:main=struct.unpack_from('<I',raw,at)[0];at+=4;payload+=main
   elif ident==253:at+=2
   elif ident==252:at+=4
   else:
    assert ident<=32
    flags,n=struct.unpack_from('<BH',raw,at);at+=3
    b={'id':ident,'fork':flags&15,'data_len':n,'has_image':bool(flags&16),'will_init':bool(flags&64)};payload+=n
    if flags&16:
     length,hole,im=struct.unpack_from('<HHB',raw,at);at+=5;payload+=length
     b.update(image_length=length,hole_offset=hole,image_info=im,image_applied=bool(im&2))
     if im&1 and im&28:b['hole_length']=struct.unpack_from('<H',raw,at)[0];at+=2
    if not flags&128:loc=struct.unpack_from('<III',raw,at);at+=12
    assert loc is not None;b['locator']=loc;b['block']=struct.unpack_from('<I',raw,at)[0];at+=4;blocks.append(b)
  assert at+payload==len(raw)
  r['records'].append({'plsn':plsn,'descriptor':descriptor,'native_xid':xid,'info':info,'rmid':rmid,'blocks':blocks,'main_length':main,'record_hex':encoded});save()
 r['finished']=True
except BaseException as e:r['error']=repr(e);save();raise
finally:
 if c:c.close()
 save()
print(json.dumps({**r,'records':[{k:v for k,v in x.items() if k!='record_hex'} for x in r['records']]},indent=2))
