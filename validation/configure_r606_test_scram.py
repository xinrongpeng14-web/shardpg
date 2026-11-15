"""Configure SCRAM only in the disposable r606 cluster, then restart its own nodes."""
import json, os, socket, subprocess, time, traceback
from pathlib import Path
import psycopg2
root=Path('/work/scale-e2e-v8'); work=root/'normal-fgi-r606'; out=root/'evidence/shardpgctl-r606'
bin_dir=root/'runtime-fgi-private-r601/bin'; ports={1:19131,2:19132,3:19133}
assert os.geteuid()!=0 and Path('/.dockerenv').exists() and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/normal-fgi-r606/result.json').read_text())['passed']
assert work.resolve()==work and work.is_dir()
secret=(out/'private-password').read_text().splitlines()[0]
assert secret and '\\' not in secret and ':' not in secret
passfile=out/'cluster.pgpass'; assert not os.path.lexists(passfile)
fd=os.open(passfile,os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600)
with os.fdopen(fd,'w') as f:
 for host in ('127.0.0.1','localhost'):
  for port in (*ports.values(),19134):f.write(f'{host}:{port}:postgres:postgres:{secret}\n')
 f.flush();os.fsync(f.fileno())
result={'scope':__doc__,'started':time.time(),'steps':[],'passfile':'private file in evidence directory; value omitted','passed':False}
def save():
 p=out/'scram-configuration.tmp';p.write_text(json.dumps(result,ensure_ascii=False,indent=2));os.replace(p,out/'scram-configuration.json')
def owns(n):
 data=work/f'node{n}';lines=(data/'postmaster.pid').read_text().splitlines()
 assert len(lines)>=4 and lines[1]==str(data) and int(lines[3])==ports[n]
 pid=int(lines[0]);assert pid>1 and str(data).encode() in Path(f'/proc/{pid}/cmdline').read_bytes().split(b'\0')
 return data
try:
 save()
 for n,port in ports.items():
  data=owns(n);c=psycopg2.connect(host=str(work/'socket'),port=port,user='postgres',dbname='postgres',connect_timeout=20)
  c.autocommit=True
  try:
   with c.cursor() as q:
    q.execute('SHOW data_directory');assert q.fetchone()[0]==str(data)
    q.execute("SET citus.enable_ddl_propagation=off")
    q.execute("SET password_encryption='scram-sha-256'")
    q.execute('ALTER ROLE postgres PASSWORD %s',(secret,))
    q.execute("SELECT rolpassword LIKE 'SCRAM-SHA-256$%' FROM pg_catalog.pg_authid WHERE rolname='postgres'")
    assert q.fetchone()[0] is True
  finally:c.close()
  result['steps'].append({'node':n,'operation':'set and verify SCRAM role password','ok':True});save()
 for n in ports:
  data=owns(n)
  for action,args in [('stop',['-m','fast','-w','-t','180','stop']),('start',['-l',str(out/f'scram-restart-{n}.log'),'-w','-t','180','start'])]:
   env=dict(os.environ,PGPASSFILE=str(passfile))
   proc=subprocess.run([str(bin_dir/'pg_ctl'),'-D',str(data),*args],env=env,text=True,stdout=subprocess.PIPE,stderr=subprocess.STDOUT,timeout=200)
   result['steps'].append({'node':n,'operation':action,'returncode':proc.returncode,'output':proc.stdout});save()
   if proc.returncode:raise RuntimeError(f'node {n} {action} failed')
   if action=='start':owns(n)
 result['passed']=True
except BaseException as e:
 result['error']=repr(e);result['traceback']=traceback.format_exc();raise
finally:
 result['finished']=time.time();save()
print(json.dumps({'passed':result['passed'],'evidence':str(out/'scram-configuration.json')}))
