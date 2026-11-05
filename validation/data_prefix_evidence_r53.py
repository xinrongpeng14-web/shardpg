"""Exercise the real source prefix endpoint after learner CONFIG survived a restart. No target baseline/admission claim."""
import hashlib,json,pathlib,socket,struct,time,uuid,zlib
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-learner-stage-r53/result.json').read_text())['passed']
prior=json.loads((root/'evidence/data-learner-invitation-r50/result.json').read_text());assert prior['passed']
out=root/'evidence/data-prefix-evidence-r53';out.mkdir(exist_ok=False)
request=prior['request'];gid=102012;r={'scope':__doc__,'request':request,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,q,a=(),auto=True,binary=False):
 c=psycopg2.connect(host='127.0.0.1',port={1:18732,2:18733,3:18734}[n],dbname='postgres',user='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=30000 -c lock_timeout=2000',application_name='r53-prefix-evidence');c.autocommit=auto;item={'node':n,'sql':q,'args':a};start=time.monotonic()
 try:
  with c.cursor() as cur:
   cur.execute(q,a) if a else cur.execute(q);v=cur.fetchall() if cur.description else None
  item['result']='binary proof retained separately' if binary else v;return v
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:c.close();item['seconds']=time.monotonic()-start;r['calls'].append(item);save()
try:
 q='SELECT partdist.pg_raft_data_prefix_evidence(%s,%s,%s::uuid)'
 for target,req,auto,code in [(3,request,False,'25001'),(51,request,True,'23505'),(3,str(uuid.uuid4()),True,'55000')]:
  try:sql(2,q,(gid,target,req),auto);raise AssertionError('invalid export accepted')
  except psycopg2.Error as e:assert e.pgcode==code,(e.pgcode,code)
 before=sql(2,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0];r['source_before']=before
 raw=bytes(sql(2,q,(gid,3,request),binary=True)[0][0]);(out/'source-prefix.bin').write_bytes(raw)
 assert raw[:4]==b'RDP1' and struct.unpack_from('<I',raw,4)[0]==1
 assert raw[8:24]==uuid.UUID(before['cluster_uuid']).bytes
 group,generation,source,target,term,commit=struct.unpack_from('<QQIIQQ',raw,24)
 assert (group,generation,source,target)==(gid,gid+1,2,3)
 assert raw[64:80]==uuid.UUID(request).bytes
 assert struct.unpack_from('<Q',raw,80)[0]==len(raw) and raw[88:96]==bytes(8)
 assert struct.unpack_from('<I',raw,len(raw)-4)[0]==zlib.crc32(raw[:-4])
 assert commit>=prior['index'] and term==before['current_term']
 entries=[];pos=96
 for index in range(1,commit+1):
  t,n=struct.unpack_from('<QI',raw,pos);pos+=12;body=raw[pos:pos+n];pos+=n
  assert body[:4]==b'RLE1';a,b,h=struct.unpack_from('<III',body,4);assert n==16+a+b+h
  op=body[16:16+a].decode('ascii');assert op in ('OP_NOOP','OP_CONFIG','OP_PARWAL')
  entries.append({'index':index,'term':t,'op':op,'parwal_hex_bytes':h})
 assert pos==len(raw)-4 and entries[-1]['term']==term
 assert entries[prior['index']-1]['op']=='OP_CONFIG'
 r['prefix']={'sha256':hashlib.sha256(raw).hexdigest(),'bytes':len(raw),'group':group,'generation':generation,'source':source,'target':target,'term':term,'commit':commit,'entries':entries};save()
 # Export is read-only with respect to both group authority and target storage.
 assert sql(3,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0] is None
 assert not (root/'node3'/f'pg_raft_durable_log.{gid}').exists()
 r['other_target_groups']={g:sql(3,'SELECT partdist.pg_raft_membership_status(%s)',(g,))[0][0] for g in (102011,102013)}
 assert all(m and m['committed_voters']==[3] for m in r['other_target_groups'].values())
 r['source_after']=sql(2,'SELECT partdist.pg_raft_membership_status(%s)',(gid,))[0][0]
 assert r['source_after']['config_index']==prior['index'] and r['source_after']['learners']==[3]
 assert not r['source_after']['membership_change_supported']
 r['passed']=True;save();print(json.dumps({'passed':True,'prefix':{k:v for k,v in r['prefix'].items() if k!='entries'},'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 for n in (1,2,3):(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-100000:])
 raise
