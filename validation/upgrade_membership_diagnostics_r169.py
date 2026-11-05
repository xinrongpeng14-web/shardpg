"""Install management diagnostics only, preserving the acceptance predicate.
Only the five active dedicated nodes; no rows, requests or memberships edited.
"""
import hashlib,json,pathlib,re,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/upgrade-membership-diagnostics-r169';out.mkdir(exist_ok=False)
r={'scope':__doc__,'nodes':[]}
source=pathlib.Path('/source/pg-partdist-src/sql/replica_move_switch.sql').read_text()
definition=re.search(r'CREATE OR REPLACE FUNCTION partdist\.replica_move_member_request\(.*?END \$fn\$;',source,re.S).group()
assert definition in pathlib.Path('/source/pg-partdist-src/sql/pg_partdist--1.0.sql').read_text()
r['definition_sha256']=hashlib.sha256(definition.encode()).hexdigest()
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def predicate(s):
 return re.search(r"IF answer->>'target_node'.*? THEN",s,re.S).group()
try:
 for n,p in ((1,18732),(2,18733),(3,18734),(47,18747),(51,18751)):
  c=psycopg2.connect(host='127.0.0.1',port=p,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=90000 -c lock_timeout=2000',application_name='r169-member-diagnostic-upgrade');c.autocommit=True
  x={'node':n,'at':time.time()};r['nodes'].append(x);save()
  try:
   with c.cursor() as q:
    q.execute("SELECT pg_get_functiondef('partdist.replica_move_member_request(text,bigint,text)'::regprocedure)");old=q.fetchone()[0]
    assert predicate(old)==predicate(definition)
    x['old_definition_sha256']=hashlib.sha256(old.encode()).hexdigest()
    q.execute('BEGIN; SET LOCAL citus.enable_ddl_propagation=off;\n'+definition+'\nCOMMIT;')
    q.execute("SELECT pg_get_functiondef('partdist.replica_move_member_request(text,bigint,text)'::regprocedure)");actual=q.fetchone()[0]
    assert 'observation_error' in actual and predicate(actual)==predicate(old)
    q.execute("SELECT current_setting('shardpg.first_shard_coordinator')");assert q.fetchone()==('on',)
    x['installed']=True;x['acceptance_predicate_unchanged']=True
  except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary};raise
  finally:c.close();x['seconds']=time.time()-x['at'];save()
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
