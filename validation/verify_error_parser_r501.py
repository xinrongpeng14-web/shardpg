"""Test psql's real verbose error format and the safe pause parser.
The RAISE is synthetic and has no membership, decision or business effects;
this is a parser test, not verification of automatic admission retry.
"""
import importlib.util,json,os,pathlib,socket,subprocess,time,traceback
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
key=json.loads((root/'evidence/resume-admit-node64-r479/result.json').read_text())['operation_key']
out=root/'evidence/verify-error-parser-r501';out.mkdir(exist_ok=False)
r={'scope':__doc__,'started':time.time()}
def save():
 p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,ensure_ascii=False,default=str));p.replace(out/'result.json')
try:
 save();c=psycopg2.connect(host='127.0.0.1',port=18763,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20)
 try:
  with c.cursor() as q:q.execute("SELECT current_setting('pg_raft.node_id')::int,current_setting('data_directory'),partdist.pg_raft_node_identity_status()->>'state'");assert q.fetchone()==(63,str(root/'node63'),'not_admitted')
 finally:c.close()
 path=pathlib.Path('/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py');spec=importlib.util.spec_from_file_location('scalecli_r501',path);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
 msg='node admission paused at passive control-prefix catch-up'
 sql="DO $$ BEGIN RAISE EXCEPTION USING ERRCODE='55000', MESSAGE='"+msg+"', DETAIL='operation="+key+" target_commit=12', HINT='retry original request'; END $$;"
 command=['/work/pg-install-r458-legacy/bin/psql','-X','-qAt','-v','ON_ERROR_STOP=1','-v','VERBOSITY=verbose','-h','127.0.0.1','-p','18763','-U','postgres','-d','postgres','-c',sql]
 p=subprocess.run(command,env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),capture_output=True,text=True,timeout=90)
 r.update({'returncode':p.returncode,'stdout':p.stdout,'stderr':p.stderr});save()
 assert module._confirmed_add_pause(p.stderr,key,p.stdout,p.returncode)==msg
 assert module._confirmed_add_pause(p.stderr+'server closed the connection unexpectedly\n',key,p.stdout,p.returncode) is None
 assert module._confirmed_add_pause(p.stderr,key,'\n',p.returncode) is None
 assert module._confirmed_add_pause(p.stderr,key+'x',p.stdout,p.returncode) is None
 r['passed']=True
except BaseException as e:r['error']=repr(e);r['traceback']=traceback.format_exc();raise
finally:r['finished']=time.time();save()
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
