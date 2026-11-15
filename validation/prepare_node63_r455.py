#!/usr/bin/env python3
import json,os,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert os.geteuid()!=0 and socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/post-remove-read-resume-r419/result.json').read_text())['passed']
assert json.loads((root/'evidence/cli-timing-probe-r376/result.json').read_text())['passed']
assert json.loads((root/'evidence/stage-private-runtime-r429/result.json').read_text())['passed']
first=json.loads((root/'evidence/prepare-node63-r452/result.json').read_text())
assert first.get('error') and first['steps'][0]['returncode']!=0
assert json.loads((root/'evidence/control-quorum-sample-r454/result.json').read_text())['complete']
data=root/'node63';assert not data.exists()
# This command only creates a never-admitted local identity. Prove its local
# port and exact Unix socket names are unused without touching other sockets.
for suffix in ('','.lock'):
    assert not os.path.lexists('/tmp/.s.PGSQL.18763'+suffix),'requested local socket already exists'
with socket.socket(socket.AF_INET,socket.SOCK_STREAM) as probe:
    probe.bind(('127.0.0.1',18763))

evidence=root/'evidence'/'prepare-node63-r455';evidence.mkdir(exist_ok=False)
os.environ['PGPASSFILE']=str(root/'pgpass')
args=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
      '--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres',
      '--psql','/work/pg-install-r428-isolated/bin/psql','--timeout','300','--connect-timeout','30','prepare-node',
      '--host','127.0.0.1','--port','18763','--node-id','63','--node-name','edge63-recovery',
      '--data-dir',str(data),'--pg-bin','/work/pg-install-r428-isolated/bin',
      '--password-file',str(root/'new-node-password'),'--allow-cidr','127.0.0.1/32',
      '--listen-address','127.0.0.1','--tso-host','127.0.0.1','--tso-port','18732',
      '--max-prepared-transactions','100','--max-worker-processes','32','--max-groups','256']
report={'command':args,'scope':'new node preparation only; no voting admission','steps':[]}
def save(): (evidence/'result.json').write_text(json.dumps(report,ensure_ascii=False,indent=2,default=str))
def run(label):
    p=subprocess.run(args,text=True,capture_output=True,timeout=660)
    (evidence/(label+'.log')).write_text(p.stdout+p.stderr)
    report['steps'].append({'step':label,'returncode':p.returncode});save()
    assert p.returncode==0,(label,p.stdout,p.stderr)
    return p.stdout
def sql(port,q):
    c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',connect_timeout=20)
    c.autocommit=True
    try:
        with c.cursor() as cur:cur.execute(q);return cur.fetchall()
    finally:c.close()
try:
    run('first')
    identity=sql(18763,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    report['identity']=identity;assert identity['node_id']==63 and identity['state']=='not_admitted'
    assert 'already_prepared' in run('repeat')
    assert sql(18763,'SELECT partdist.pg_raft_node_identity_status()')[0][0]==identity
    time.sleep(5)
    report['actual_timing']=sql(18763,"SELECT name,setting::bigint FROM pg_settings WHERE name IN ('pg_raft.election_timeout_ms','pg_raft.heartbeat_ms','shardpg.prepare_timeout_ms','shardpg.coordinate_timeout_ms') ORDER BY name")
    expected_profile=json.loads((root/'evidence/cli-timing-probe-r376/result.json').read_text())['profile']
    assert dict(report['actual_timing'])==expected_profile
    report['new_node_state']=sql(18763,'SELECT state,current_term,leader_node_id,commit_index,last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0')
    assert report['new_node_state'][0][:3]==('follower',0,0)
    report['coordinator_registration']=sql(18732,'SELECT (SELECT count(*) FROM partdist.node_map WHERE node_id=63),(SELECT count(*) FROM pg_dist_node WHERE nodeport=18763)')
    assert report['coordinator_registration']==[(0,0)]
    report['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(evidence),'identity':identity}))
except BaseException as e:
    report['error']=repr(e);save();raise
