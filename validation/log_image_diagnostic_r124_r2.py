"""Run the real read-only image verifier on node51 while all other disposable
nodes remain stopped. No quorum, no warning archival, no membership mutation.
The supplied retained-stream boundary is diagnostic, not recovery authority.
"""
import hashlib,json,pathlib,re,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/build-r124-r3/result.json').read_text())['passed']
assert all(not (root/f'node{n}/postmaster.pid').exists() for n in (1,2,3,47,49,51,57))
out=root/'evidence/log-image-diagnostic-r124-r2';out.mkdir(exist_ok=False)
r={'scope':__doc__,'commands':[]};started=False
marker=root/'node51/pg_parwal/18496/diverged'
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def run(args,label):
 p=subprocess.run(args,capture_output=True,text=True,timeout=120);(out/(label+'.log')).write_text(p.stdout+p.stderr);r['commands'].append({'args':args,'code':p.returncode});save();assert p.returncode==0,label
try:
 r['warning_before']=hashlib.sha256(marker.read_bytes()).hexdigest();save()
 for project in ('pg-raft-src','pg-partdist-src'):
  run(['make','-C',f'/work/{project}-r124-recovery','install','PG_CONFIG='+pg+'/pg_config'],'install-'+project)
 run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(root/'node51'),'-w','-t','60','-l',str(root/'node51/server.log'),'start'],'start-51');started=True
 c=psycopg2.connect(host='127.0.0.1',port=18751,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=60000 -c lock_timeout=5000',application_name='r124-image-diagnostic');c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute('SELECT partdist.shard_log_image_status(18496,708)');r['proof']=q.fetchone()[0]
 except psycopg2.Error as e:r['observed_error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail}
 finally:c.close()
 r['warning_after']=hashlib.sha256(marker.read_bytes()).hexdigest();assert r['warning_before']==r['warning_after'];r['diagnostic_complete']=True;save()
finally:
 if started:run(['runuser','-u','postgres','--',pg+'/pg_ctl','-D',str(root/'node51'),'-w','-t','60','-m','fast','stop'],'stop-51')
 save()
print(json.dumps({k:v for k,v in r.items() if k!='commands'}))
