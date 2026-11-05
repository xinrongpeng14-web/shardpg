"""Actual VACU multi-shard commit/rollback; populate the source and a different target-owned shard."""
import json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/data-learner-import-r55/result.json').read_text())['passed']
assert json.loads((root/'evidence/upgrade-learner-baseline-r57/result.json').read_text())['passed']
out=root/'evidence/business-before-baseline-r57';out.mkdir(exist_ok=False);r={'scope':__doc__,'commands':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def conn(n,auto=True):
 c=psycopg2.connect(host='127.0.0.1',port={1:18732,2:18733,3:18734}[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=45000 -c lock_timeout=1000',application_name='r57-business-vacu');c.autocommit=auto;return c
def execute(c,s,a=()):
 item={'sql':s,'args':a};r['commands'].append(item);save()
 try:
  with c.cursor() as q:q.execute(s,a) if a else q.execute(s);v=q.fetchall() if q.description else None
  item['result']=v;return v
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail,'hint':e.diag.message_hint};raise
 finally:save()
c=None
try:
 c=conn(1)
 r['vacu']=execute(c,"SELECT current_setting('shardpg.first_shard_coordinator')")[0][0];assert r['vacu']=='on'
 ids=execute(c,"SELECT i,get_shard_id_for_distribution_column('public.r29_witness_probe'::regclass,i::bigint) FROM generate_series(560001,560020) i")
 chosen={g:next(i for i,s in ids if s==g) for g in (102012,102013)};r['chosen']=chosen;save()
 for i in chosen.values():assert execute(c,'SELECT count(*) FROM public.r29_witness_probe WHERE id=%s',(i,))[0][0]==0
 execute(c,'BEGIN')
 for g,i in chosen.items():execute(c,'INSERT INTO public.r29_witness_probe(id,payload) VALUES(%s,%s)',(i,f'r56 committed group {g}'))
 execute(c,'COMMIT');r['committed']=True;save()
 r['before_rollback']=execute(c,'SELECT id,payload FROM public.r29_witness_probe ORDER BY id')
 assert all((i,f'r56 committed group {g}') in r['before_rollback'] for g,i in chosen.items())
 execute(c,'BEGIN')
 for i in chosen.values():execute(c,"UPDATE public.r29_witness_probe SET payload='r56 rollback must disappear' WHERE id=%s",(i,))
 execute(c,'ROLLBACK')
 r['after_rollback']=execute(c,'SELECT id,payload FROM public.r29_witness_probe ORDER BY id');assert r['before_rollback']==r['after_rollback']
 c.close();c=None
 r['prepared']={}
 for n in (1,2,3):
  c=conn(n);r['prepared'][n]=execute(c,'SELECT gid FROM pg_prepared_xacts');c.close();c=None
 assert not any(r['prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'chosen':chosen,'rows':r['after_rollback'],'evidence':str(out)}))
except BaseException as e:
 r['error']=repr(e);save()
 if c:c.close()
 for n in (1,2,3):(out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-120000:])
 raise
