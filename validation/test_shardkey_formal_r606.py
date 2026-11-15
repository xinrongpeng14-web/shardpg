"""Attempt the product SHARD KEY creation path in the disposable r606 cluster."""
import json, os, socket, time, traceback
from pathlib import Path
import psycopg2
root=Path('/work/scale-e2e-v8'); work=root/'normal-fgi-r606'; out=root/'evidence/formal-shardkey-r606'
assert os.geteuid()!=0 and Path('/.dockerenv').exists() and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/normal-fgi-r606/result.json').read_text())['passed']
assert not os.path.lexists(out);out.mkdir()
result={'scope':__doc__,'started':time.time(),'passed':False,'sql':'CREATE TABLE public.fgi_formal_r606 (id bigint PRIMARY KEY, value text NOT NULL, SHARD KEY (id) SHARDS 1 REPLICAS 1)'}
try:
 c=psycopg2.connect(host=str(work/'socket'),port=19131,user='postgres',dbname='postgres',connect_timeout=15,options='-c statement_timeout=600000')
 c.autocommit=True
 try:
  with c.cursor() as q:
   q.execute("SELECT current_setting('shardpg.first_shard_coordinator'),to_regprocedure('partdist.shardpg_onboarding_protocol_version()')::text")
   result['before']=q.fetchall()
   q.execute(result['sql'])
   result['status']=q.statusmessage
   result['passed']=True
 finally:c.close()
except BaseException as e:
 result['error']=repr(e)
 if isinstance(e,psycopg2.Error): result['diagnostic']={'sqlstate':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint}
 result['traceback']=traceback.format_exc()
finally:
 result['finished']=time.time();(out/'result.json').write_text(json.dumps(result,ensure_ascii=False,indent=2,default=str))
print(json.dumps(result,ensure_ascii=False))
