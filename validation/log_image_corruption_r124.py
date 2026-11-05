"""Real file corruption/truncation negatives in the disposable fixture only.
All seven instances stop before each edit. Only node51 runs for the read-only
comparison, without quorum. Original bytes are restored while stopped and
hash-verified in finally. These are simulated corruption tests, not power loss.
"""
import hashlib,json,os,pathlib,socket,struct,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin';node=root/'node51'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/log-image-diagnostic-r124-r2/result.json').read_text())['proof']['physical_images_verified']
out=root/'evidence/log-image-corruption-r124';out.mkdir(exist_ok=False)
r={'scope':__doc__,'cases':[],'commands':[]};started=False;modified=None
marker=node/'pg_parwal/18496/diverged';warning=marker.read_bytes()
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def stopped():assert all(not (root/f'node{n}/postmaster.pid').exists() for n in (1,2,3,47,49,51,57))
def digest(b):return hashlib.sha256(b).hexdigest()
def write(path,b):
 with path.open('r+b') as f:f.seek(0);f.write(b);f.truncate();f.flush();os.fsync(f.fileno())
def ctl(action,label):
 global started
 args=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(node),'-w','-t','60']
 args+=['-l',str(node/'server.log'),'start'] if action=='start' else ['-m','fast','stop']
 p=subprocess.run(args,capture_output=True,text=True,timeout=75);(out/(label+'.log')).write_text(p.stdout+p.stderr);r['commands'].append({'args':args,'code':p.returncode});save();assert p.returncode==0,label;started=action=='start'
def check(label):
 c=psycopg2.connect(host='127.0.0.1',port=18751,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=60000 -c lock_timeout=5000',application_name='r124-corruption-diagnostic');c.autocommit=True
 result={'label':label}
 try:
  with c.cursor() as q:q.execute('SELECT partdist.shard_log_image_status(18496,708)');result['proof']=q.fetchone()[0]
 except psycopg2.Error as e:result['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail}
 finally:c.close()
 r['cases'].append(result);save();return result
stopped()
fsm,=list((node/'base').glob('*/18499_fsm'));main,=list((node/'base').glob('*/18496'))
fbytes=fsm.read_bytes();mbytes=main.read_bytes();assert len(fbytes)==24576 and fbytes[8192:16384]==bytes(8192)
lower=struct.unpack_from('<H',mbytes,12)[0];xids=[]
for pos in range(24,lower,4):
 word=struct.unpack_from('<I',mbytes,pos)[0]
 if (word>>15)&3==1:
  xmin=struct.unpack_from('<I',mbytes,word&32767)[0]
  if xmin>=3:xids.append(xmin)
assert xids
xid=xids[0];clog=node/f'pg_shard_clog/18496/{xid//1048576:08X}';cbytes=clog.read_bytes();coff=(xid%1048576)*32+16;assert coff+16<=len(cbytes)
r['originals']={str(p.relative_to(node)):digest(b) for p,b in ((fsm,fbytes),(main,mbytes),(clog,cbytes))};r['xid']=xid;save()
try:
 bad=bytearray(fbytes);bad[8192+100]=1
 cases=[('nonzero_unlogged_hole',fsm,fbytes,bytes(bad),'complete final baseline image'),('short_physical_file',fsm,fbytes,fbytes[:16384],'physical length differs')]
 bad=bytearray(fbytes);bad[100]^=1;cases.append(('changed_logged_page',fsm,fbytes,bytes(bad),'image'))
 bad=bytearray(cbytes);bad[coff]^=1;cases.append(('changed_referenced_outcome',clog,cbytes,bytes(bad),'referenced transaction outcome'))
 for label,path,original,corrupted,expected in cases:
  stopped();assert path.read_bytes()==original
  backup=out/(label+'.original');backup.write_bytes(original);os.chmod(backup,0o600)
  modified=(path,original);write(path,corrupted);assert digest(path.read_bytes())==digest(corrupted)
  ctl('start',label+'-start');answer=check(label);ctl('stop',label+'-stop')
  assert 'error' in answer and expected in answer['error']['message'],answer
  assert marker.read_bytes()==warning
  write(path,original);assert path.read_bytes()==original;modified=None
  answer['restored_sha256']=digest(original);save()
 # A negative test must not leave the product permanently fenced by the test:
 # the same unchanged files again pass the actual checker after restart.
 stopped();ctl('start','restored-start');answer=check('restored_positive');ctl('stop','restored-stop')
 assert answer['proof']['physical_images_verified'] and answer['proof']['implicit_zero_holes']==1
 assert marker.read_bytes()==warning
 r['passed']=True;save()
finally:
 if started:ctl('stop','finally-stop')
 stopped()
 if modified:
  path,original=modified;write(path,original);assert path.read_bytes()==original;r['failure_restored']=str(path.relative_to(node))
 r['all_original_files_restored']=all(digest((node/relative).read_bytes())==sha for relative,sha in r['originals'].items());save()
 assert r['all_original_files_restored']
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
