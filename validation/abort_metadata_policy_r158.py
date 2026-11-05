"""Production SQL predicate evaluated by actual PostgreSQL over the four real
r157 physical observations; this is a component policy check, not a repair.
"""
import ast,copy,hashlib,json,pathlib,re,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
prior=json.loads((root/'evidence/abort-metadata-recovery-r157/result.json').read_text())
assert prior['observation_fence_retained'] and 'AmbiguousFunction' in prior['error'] and len(prior['observations'])==4
out=root/'evidence/abort-metadata-policy-r158';out.mkdir(exist_ok=False)
s=pathlib.Path('/source/pg-raft-src/src/raft_consensus.c').read_text()
fragment=s.split('static const char *abort_metadata_peer_policy =',1)[1].split(';',1)[0]
policy=''.join(ast.literal_eval(x) for x in re.findall(r'"(?:[^"\\]|\\.)*"',fragment))
r={'scope':__doc__,'checks':[],'source_sha256':hashlib.sha256(s.encode()).hexdigest(),'sql':policy}
def save():(out/'result.json').write_text(json.dumps(r,indent=2))
c=psycopg2.connect(host='127.0.0.1',port=18732,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,options='-c statement_timeout=60000',application_name='r158-predicate-check');c.autocommit=True
try:
 with c.cursor() as q:
  q.execute('PREPARE r158_policy(jsonb,jsonb,integer) AS '+policy)
  def check(label,a,b,want):
   q.execute('EXECUTE r158_policy(%s,%s,3)',(json.dumps(a),json.dumps(b)));got=q.fetchone()[0]
   r['checks'].append({'label':label,'expected':want,'actual':got});save();assert (got is True)==want,label
  for leader,g in ((3,102012),(51,102013)):
   a=prior['observations'][f'{leader}:{g}'];b=prior['observations'][f'{54-leader}:{g}']
   check(f'{g}-actual-missing-start',a,b,True);check(f'{g}-reverse-source',b,a,False);check(f'{g}-already-identical',a,a,True)
   key=str(36865 if g==102012 else 32769)
   for name in ('different_nonzero','missing_slots','unsupported_decoder','changed_page','missing_digest','unexplained_full_digest'):
    bad=copy.deepcopy(b)
    if name=='different_nonzero':bad['fingerprint']['abort_start_slots'][key]=2600015
    elif name=='missing_slots':bad['fingerprint'].pop('abort_start_slots')
    elif name=='unsupported_decoder':bad['fingerprint']['abort_metadata_protocol']=0
    elif name=='changed_page':bad['fingerprint']['forks'][0]['abort_metadata_sha256']='0'*64
    elif name=='missing_digest':bad['fingerprint']['forks'][0].pop('abort_metadata_sha256')
    else:bad=copy.deepcopy(a);bad['fingerprint']['forks'][0]['sha256']='0'*64
    check(f'{g}-{name}',a,bad,False)
 r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:c.close()
print(json.dumps({'passed':True,'checks':len(r['checks']),'evidence':str(out)}))
