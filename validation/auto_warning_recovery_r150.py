"""Observe production background reconciliation of the original legacy warnings.
This script does not call a cleanup endpoint or delete/alter any marker. Require
the archived original and full retained-image/peer proof, then verify actual
replicas through the ordinary product endpoint. No business write is repeated.
"""
import hashlib,json,pathlib,socket,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r151/result.json').read_text())['passed']
before=json.loads((root/'evidence/quiesce-r150/result.json').read_text())
out=root/'evidence/auto-warning-recovery-r150';out.mkdir(exist_ok=False)
r={'scope':__doc__,'calls':[],'original':{},'proofs':{}}
def save():
    p=out/'result.tmp';p.write_text(json.dumps(r,indent=2,default=str));p.replace(out/'result.json')
def sql(n,s,args=()):
    x={'node':n,'sql':s,'args':args,'at':time.time()};r['calls'].append(x);save();c=None
    try:
        c=psycopg2.connect(host='127.0.0.1',port={1:18732,3:18734,51:18751}[n],
            user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,
            options='-c statement_timeout=240000 -c lock_timeout=2000',application_name='r150-recovery-observer');c.autocommit=True
        with c.cursor() as q:q.execute(s,args) if args else q.execute(s);x['rows']=q.fetchall();return x['rows']
    except psycopg2.Error as e:
        x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
    finally:
        if c:c.close()
        x['seconds']=time.time()-x['at'];save()
try:
    for n in (3,51):
        for g,oid,warning in before['inventory'][str(n)]['warnings']:
            if warning is not None and g in (102012,102013):
                r['original'][f'{n}:{g}']={'node':n,'group':g,'oid':oid,'warning':warning}
    assert len(r['original'])==2
    end=time.monotonic()+900
    while True:
        remaining=[]
        for key,old in r['original'].items():
            directory=root/f"node{old['node']}/pg_parwal/{old['oid']}"
            if (directory/'diverged').exists():
                remaining.append(key);continue
            archives=[p for p in directory.glob('reconciled_*.warning') if p.read_text().strip()==old['warning'].strip()]
            assert len(archives)==1,(key,'original warning archive missing or ambiguous')
            archive=archives[0];proof_path=pathlib.Path(str(archive)+'.json')
            proof=json.loads(proof_path.read_text())
            local=proof['local'];assert len(proof['peers'])==1
            for obs in [local]+proof['peers']:
                assert obs['recovery']['local_recovery_verified']
                assert obs['log_images']['physical_images_verified']
                assert obs['log_images']['verified_from_plsn']==1
                assert obs['log_images']['verified_through_plsn']==obs['recovery']['physical_plsn']
                assert obs['log_images']==local['log_images'] and obs['fingerprint']==local['fingerprint'] and obs['schema']==local['schema']
                assert obs['recovery']['committed_voters']==[3,51]
            r['proofs'][key]={'archive':str(archive),'warning_sha256':hashlib.sha256(archive.read_bytes()).hexdigest(),
                              'proof_sha256':hashlib.sha256(proof_path.read_bytes()).hexdigest()}
            (out/(key.replace(':','-')+'-proof.json')).write_text(json.dumps(proof,indent=2))
            (out/(key.replace(':','-')+'-warning.log')).write_bytes(archive.read_bytes())
        r['remaining']=remaining;save()
        if not remaining:break
        assert time.monotonic()<end,'background reconciliation did not complete; original evidence retained'
        time.sleep(5)
    for g in (102012,102013):
        end=time.monotonic()+600
        while True:
            try:
                n=sql(1,'SELECT partdist.group_leader_now(%s,ARRAY[3,51])',(g,))[0][0]
                assert n in (3,51)
                proof=sql(n,'SELECT partdist.pg_raft_group_verify_replicas(%s)',(g,))[0][0]
                assert proof['state']=='voting_replicas_verified' and proof['committed_voters']==[3,51]
                r.setdefault('physical',{})[g]=proof;save();break
            except psycopg2.Error as e:
                if e.pgcode not in ('55000','55P03','57014','08006') or time.monotonic()>end:raise
                time.sleep(4)
    for n in (1,3,51):
        assert sql(n,"SELECT (SELECT count(*) FROM pg_prepared_xacts),partdist.dtx_pending_count(),(SELECT count(*) FROM partdist.dtx_coord_tx),current_setting('shardpg.first_shard_coordinator')")==[(0,0,0,'on')]
    r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:
    for n in (3,51):
        p=root/f'node{n}/server.log'
        with p.open('rb') as f:f.seek(max(0,p.stat().st_size-250000));(out/f'node{n}.log').write_bytes(f.read())
print(json.dumps({'passed':r.get('passed',False),'evidence':str(out)}))
