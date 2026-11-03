#!/usr/bin/env python3
"""Server credentials vs management credentials, inside the named disposable fixture."""
import json,os,pathlib,socket,subprocess,time,importlib.util
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
evidence=root/'evidence'/'service-probe-r19';evidence.mkdir(exist_ok=False)
report={'steps':[],'scope':'service self-connection diagnostics, no voting or membership changes'}
seq=0;bad_running=False;stopped=False
def save():(evidence/'result.json').write_text(json.dumps(report,indent=2))
def sql(query):
    c=psycopg2.connect(host='127.0.0.1',port=18757,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5);c.autocommit=True
    try:
        with c.cursor() as cur:
            cur.execute('SET statement_timeout=35000');cur.execute(query);return cur.fetchall()
    finally:c.close()
def ctl(action,bad=False):
    global seq,stopped,bad_running
    seq+=1
    password_file=str(evidence/'deliberately-absent-passfile') if bad else str(root/'pgpass')
    cmd=['runuser','-u','postgres','--','env','-u','PGPASSWORD','PGPASSFILE='+password_file,pg+'/pg_ctl','-D',str(root/'node57'),'-w','-t','45']
    cmd+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node57'/'server.log'),'start']
    p=subprocess.run(cmd,text=True,capture_output=True,timeout=50)
    (evidence/f'{seq}-{action}.log').write_text(p.stdout+p.stderr)
    report['steps'].append({'action':action,'bad_service_passfile':bad,'code':p.returncode});save();assert p.returncode==0
    stopped=action=='stop';bad_running=action=='start' and bad
try:
    report['before']=sql('SELECT partdist.pg_raft_service_connectivity()')[0][0];assert report['before']['ok'] is True
    ctl('stop');ctl('start',True)
    start=time.monotonic();report['missing_service_password']=sql('SELECT partdist.pg_raft_service_connectivity()')[0][0]
    report['probe_seconds']=time.monotonic()-start;save()
    assert report['missing_service_password']['ok'] is False and report['missing_service_password']['reason']=='password_missing'
    cli='/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py'
    cmd=['python3',cli,'--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres','--psql',pg+'/psql','check-node','--host','127.0.0.1','--port','18757']
    p=subprocess.run(cmd,env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),text=True,capture_output=True,timeout=90)
    (evidence/'cli-missing-service-password.log').write_text(p.stdout+p.stderr)
    report['cli']={'command':cmd,'code':p.returncode};save()
    assert p.returncode!=0 and '服务自连接阶段失败：password_missing' in p.stderr and 'PGPASSFILE' in p.stderr
    ctl('stop');ctl('start')
    report['restored']=sql('SELECT partdist.pg_raft_service_connectivity()')[0][0];assert report['restored']['ok'] is True
    spec=importlib.util.spec_from_file_location('scalecli',cli);module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
    from types import SimpleNamespace
    os.environ['PGPASSFILE']=str(root/'pgpass')
    args=SimpleNamespace(psql=pg+'/psql',timeout=35,connect_timeout=5,user='postgres',database='postgres')
    info=module.probe(module.Psql(args),'127.0.0.1',18757,'目标节点')
    module.basic_check(info,'目标节点')
    report['product_target_preflight_after_repair']='passed'
    assert sql("SELECT EXISTS (SELECT 1 FROM pg_proc p, LATERAL aclexplode(coalesce(p.proacl,acldefault('f',p.proowner))) a WHERE p.oid='partdist.pg_raft_service_connectivity()'::regprocedure AND a.grantee=0 AND a.privilege_type='EXECUTE')")[0][0] is False
    report['passed']=True;save();print(json.dumps(report,ensure_ascii=False))
except BaseException as e:
    report['error']=repr(e);save();raise
finally:
    if bad_running:ctl('stop')
    if stopped:ctl('start')
