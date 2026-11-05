"""Join prepared node47 through the real CLI for the three-voter business tests.
The local instance was never admitted. Preserve its original identity and
PGDATA, start with the existing cluster service credentials (same password),
then use precheck/add/retry; no peers, votes or metadata are patched manually.
"""
import json,os,pathlib,socket,subprocess,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r161/result.json').read_text())['passed']
assert json.loads((root/'evidence/business-vacu-r161-resume/result.json').read_text())['passed']
# Original node47 learner/JOINT/FINAL and activation are already committed.
# Reconcile only the same endpoint, immutable intent and lost name reply.
assert json.loads((root/'evidence/upgrade-recovery-r167/result.json').read_text())['passed']
prior=json.loads((root/'evidence/admit-fault-target-r148/result.json').read_text());assert prior.get('error')
out=root/'evidence/admit-fault-target-r168-resume';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'commands':[]};ports={1:18732,2:18733,3:18734,47:18747,51:18751}
stopped=False
def save():
    p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
    item={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(item);save();c=None
    try:
        c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',
            passfile=str(root/'pgpass'),connect_timeout=20,
            options='-c statement_timeout=180000 -c lock_timeout=2000',application_name='r148-real-admission')
        c.autocommit=True
        with c.cursor() as q:
            q.execute(s,args) if args else q.execute(s)
            item['rows']=q.fetchall() if q.description else None
            return item['rows']
    except psycopg2.Error as e:
        item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
    finally:
        if c:c.close()
        item['seconds']=time.time()-item['at'];save()
def command(args,label,limit=660):
    item={'command':args,'label':label,'at':time.time()};r['commands'].append(item);save()
    p=subprocess.run(args,env=dict(os.environ,PGPASSFILE=str(root/'pgpass')),
        capture_output=True,text=True,timeout=limit)
    (out/(label+'.log')).write_text(p.stdout+p.stderr)
    item['code']=p.returncode;item['seconds']=time.time()-item['at'];save()
    assert p.returncode==0,(label,p.returncode)
def ctl(action):
    global stopped
    cmd=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),
         '/work/pg-install/bin/pg_ctl','-D',str(root/'node47'),'-w','-t','60']
    cmd+=['-m','fast','stop'] if action=='stop' else ['-l',str(root/'node47/server.log'),'start']
    # Record unknown stop before sending; cleanup may need to observe it.
    if action=='stop':stopped=True
    command(cmd,action+'-node47',90)
    if action=='start':stopped=False
def cli(label,check=False):
    cmd=['python3','/source/pg-partdist-src/tools/shardpgctl/shardpgctl.py',
         '--coordinator-host','127.0.0.1','--coordinator-port','18732','--user','postgres',
         '--psql','/work/pg-install/bin/psql','--timeout','600','--connect-timeout','20',
         'add-node','--host','127.0.0.1','--port','18747','--node-name','edge47']
    if check:cmd+=['--check']
    command(cmd,label)
try:
    original_run=json.loads((root/'evidence/admit-fault-target-r167-resume/result.json').read_text())
    assert original_run['commands'][0]['code']==0 and original_run.get('error')
    original=prior['original_identity']
    current=sql(47,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    assert all(current[k]==original[k] for k in ('cluster_uuid','node_id','incarnation','system_identifier'))
    r['original_identity']=original;r['current_identity_before']=current
    query="SELECT to_jsonb(i) FROM partdist.node_admission_intent i WHERE identity->>'node_id'='47'"
    r['intent_before']=sql(1,query)[0][0];save()
    assert r['intent_before']['activate_id']=='6d9f3900-71c5-453d-96e2-643a5efdef73'
    end=time.monotonic()+1200;attempt=0
    while True:
        attempt+=1;label='add-completed-retry-'+str(attempt)
        try:cli(label);break
        except AssertionError:
            message=(out/(label+'.log')).read_text()
            assert (('node admission phase' in message and 'pending or its outcome is unknown' in message) or 'passive control-prefix catch-up' in message or '控制组 Leader 不稳定或近期没有观察到多数派应答' in message or 'node display-name proposal outcome is unknown' in message),message[-3000:]
            assert time.monotonic()<end,'original admission still pending; preserve all files'
            time.sleep(5)
    # The first original CLI completion is already recorded in r167; this
    # is its completed-state repeat, not a new identity/admission request.
    r['intent_after']=sql(1,query)[0][0]
    assert r['intent_after']==r['intent_before'],'same endpoint retry changed immutable request IDs'
    r['operation']=sql(1,"SELECT to_jsonb(o) FROM partdist.scale_operation o WHERE operation_kind='add_node' AND target_node=47")[0][0]
    assert r['operation']['confirmed_stage']=='complete'
    r['memberships']={}
    for n in ports:
        m=sql(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
        ident=sql(n,'SELECT partdist.pg_raft_registered_node_identity(47)')[0][0]
        assert m['phase']=='stable' and m['committed_voters']==[1,2,3,47,51]
        assert ident['state']=='active'
        assert all(ident[k]==original[k] for k in ('cluster_uuid','node_id','incarnation','system_identifier'))
        assert sql(n,"SELECT count(*) FROM partdist.node_map WHERE node_id=47 AND hostname='127.0.0.1' AND port=18747 AND display_name='edge47' AND status='active'")==[(1,)]
        assert sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")==[(0,0,0,'on')]
        r['memberships'][n]=m;save()
    r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
    if stopped:
        try:ctl('start')
        except BaseException as e:r['restart_error']=repr(e);save()
    for n in ports:
        p=root/f'node{n}/server.log'
        with p.open('rb') as f:
            f.seek(max(0,p.stat().st_size-160000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
