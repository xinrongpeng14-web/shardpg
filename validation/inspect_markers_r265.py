"""Read-only original committed marker layout; does not alter transaction or replay state."""
import json,pathlib,socket,struct,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/marker-layout-r265';out.mkdir(exist_ok=False)
r={'scope':__doc__}
c=psycopg2.connect(host='127.0.0.1',port=18747,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=120000',application_name='r265-marker-layout');c.autocommit=True
try:
 with c.cursor() as q:
  q.execute("SELECT plsn,info,record_hex,descriptor FROM partdist.pg_raft_group_committed_records(102013,0,partdist.pg_raft_group_committed_plsn(102013)) WHERE flags=2 ORDER BY plsn");rows=q.fetchall()
 r['markers']=[]
 for plsn,info,raw,desc in rows:
  b=bytes.fromhex(raw);sts,cts,nsub,flags=struct.unpack_from('<QQII',b)
  sxid=struct.unpack_from('<I',b,24+4*nsub)[0] if flags&1 else None
  r['markers'].append({'plsn':plsn,'info':info,'sts':sts,'cts':cts,'nsub':nsub,'flags':flags,'sxid':sxid,'descriptor':desc,'record_hex':raw})
 r['finished']=True
 print(json.dumps([x for x in r['markers'] if x['sxid'] is not None and x['sxid']<3],indent=2))
except BaseException as e:r['error']=repr(e);raise
finally:c.close();(out/'result.json').write_text(json.dumps(r,indent=2))
