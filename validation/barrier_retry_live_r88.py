"""Real data-group barrier retry after recovering the full-window failure; no new fault/power-loss claim."""
import json,pathlib,socket,time,struct
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-original-recovery-r88/result.json').read_text())['passed']
out=root/'evidence/barrier-retry-live-r88';out.mkdir(exist_ok=False)
ports={3:18734,49:18749};r={'scope':__doc__,'calls':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def sql(n,s):
    x={'node':n,'sql':s,'at':time.time()};r['calls'].append(x);save()
    c=psycopg2.connect(host='127.0.0.1',port=ports[n],dbname='postgres',user='postgres',passfile=str(root/'pgpass'),connect_timeout=10,options='-c statement_timeout=60000 -c lock_timeout=2000');c.autocommit=True
    try:
        with c.cursor() as q:q.execute(s);x['result']=q.fetchall();return x['result']
    finally:c.close();save()
def noops(n):
    b=(root/f'node{n}/pg_raft_durable_log.102013').read_bytes();p=64;entries={}
    while p<len(b):
        assert len(b)-p>=44
        magic,kind,seq,ix,term,length,flags,crc=struct.unpack_from('<IIQQQIII',b,p);data=b[p+44:p+44+length];p+=44+length
        assert magic==0x314c4452 and p<=len(b)
        if kind==1:
            a=struct.unpack_from('<I',data,4)[0];entries[ix]=(term,data[16:16+a].decode())
        elif kind==2:entries={k:v for k,v in entries.items() if k<=ix}
    return [[i,t] for i,(t,op) in entries.items() if op=='OP_NOOP']
try:
    r['before']={n:sql(n,'SELECT partdist.pg_raft_membership_status(102013)')[0][0] for n in ports}
    leaders=[n for n,v in r['before'].items() if v['role']=='leader'];assert len(leaders)==1
    n=leaders[0];term=r['before'][n]['current_term'];r['noops_before']=noops(n)
    assert sum(t==term for i,t in r['noops_before'])==1
    r['replies']=[sql(n,"SELECT partdist.pg_raft_group_propose(102013,'OP_NOOP','{}')")[0][0] for _ in range(3)]
    assert all(i>0 for i in r['replies'])
    r['after']=sql(n,'SELECT partdist.pg_raft_membership_status(102013)')[0][0];r['noops_after']=noops(n)
    assert r['after']['current_term']==term and r['after']['role']=='leader'
    assert r['noops_before']==r['noops_after']
    assert r['after']['config_index']==106 and r['after']['committed_voters']==[3,49]
    assert sql(n,"SELECT current_setting('shardpg.first_shard_coordinator')")[0][0]=='on'
    r['passed']=True;save();print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);save();raise
