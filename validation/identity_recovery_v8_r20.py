#!/usr/bin/env python3
"""Partial history loss under runtime config replay; only this fixture's node3."""
import hashlib,json,os,pathlib,shutil,socket,subprocess,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8');data=root/'node3';pg='/work/pg-install/bin'
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
evidence=root/'evidence'/'identity-recovery-r20';evidence.mkdir(exist_ok=False)
report={'steps':[],'scope':'partial control history loss and exact single-component RLI repair; not whole-PGDATA rollback/clone/rejoin'}
stopped=False;hidden={};seq=0
def save():(evidence/'result.json').write_text(json.dumps(report,indent=2,default=str))
def conn(n):
    c=psycopg2.connect(host='127.0.0.1',port=18731+n,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=5);c.autocommit=True;return c
def sql(n,q,args=()):
    c=conn(n)
    try:
        with c.cursor() as cur:
            cur.execute('SET statement_timeout=10000');cur.execute(q,args);return cur.fetchall()
    finally:c.close()
def state():return sql(3,'SELECT state,current_term,leader_node_id,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')
def ctl(action):
    global stopped,seq
    seq+=1;cmd=['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),pg+'/pg_ctl','-D',str(data),'-w','-t','45']
    cmd+=['-m','fast','stop'] if action=='stop' else ['-l',str(data/'server.log'),'start']
    p=subprocess.run(cmd,text=True,capture_output=True,timeout=50)
    (evidence/f'{seq}-{action}.log').write_text(p.stdout+p.stderr)
    report['steps'].append({'action':action,'code':p.returncode});save();assert p.returncode==0
    stopped=action=='stop'
def sync_dir():
    fd=os.open(data,os.O_DIRECTORY)
    try:os.fsync(fd)
    finally:os.close(fd)
def hide(name):
    assert stopped and (data/name).is_file() and not (data/name).is_symlink()
    path=evidence/('hidden-'+name);os.rename(data/name,path);hidden[name]=path;sync_dir()
def undo():
    assert stopped
    for name,path in list(hidden.items()):
        assert not (data/name).exists();os.rename(path,data/name);hidden.pop(name)
    sync_dir()
def rejected_vote(sender,term):
    identity=sql(sender,'SELECT partdist.pg_raft_node_identity_status()')[0][0];c=conn(3)
    try:
        with c.cursor() as q:
            q.execute('SET statement_timeout=10000')
            q.execute('SELECT partdist.pg_raft_peer_hello_v2(%s,%s,%s,%s,%s,%s,%s)',
                (psycopg2.Binary(uuid.UUID(identity['cluster_uuid']).bytes),[1,2,3],sender,3,
                 psycopg2.Binary((root/f'node{sender}'/'pg_raft_node_genesis').read_bytes()),identity['system_identifier'],psycopg2.Binary(uuid.UUID(identity['incarnation']).bytes)))
            hello=q.fetchone()[0]
            q.execute('SELECT partdist.pg_raft_rpc(%s)',(f'RV {term} {sender} {before[5]} {before[1]} 0',))
            reply=q.fetchone()[0];assert reply.split()[1]=='0'
            return {'hello':hello,'reply':reply}
    except psycopg2.Error as e:
        assert e.pgcode not in (None,'57014','55P03'), 'timeout/connection failure is an unknown vote result'
        return {'sqlstate':e.pgcode,'rejected':e.diag.message_primary}
    finally:c.close()
def recovered(floor):
    end=time.monotonic()+120
    while True:
        s=state()
        if len(s)==1 and s[0][0] in ('leader','follower') and s[0][3]>=floor and s[0][4]>=floor:return s
        if time.monotonic()>end:raise RuntimeError(('did not recover',s))
        time.sleep(.4)
try:
    before=state()[0];identity=sql(3,'SELECT partdist.pg_raft_node_identity_status()')[0][0];report['before']=before
    assert before[0] in ('leader','follower');ctl('stop')
    originals={n:(data/n).read_bytes() for n in ('pg_raft_hardstate','pg_raft_seen')}
    for name,blob in originals.items():(evidence/('original-'+name)).write_bytes(blob);hide(name)
    ctl('start');report['lost_hardstate_and_seen']=state();save()
    assert not report['lost_hardstate_and_seen'] or report['lost_hardstate_and_seen'][0][0]=='hardstate_error'
    report['lost_vote_replies']={n:rejected_vote(n,before[1]+100) for n in (1,2)}
    assert all(not (data/n).exists() for n in originals);save()
    ctl('stop');undo();ctl('start');report['restored_original_injected_files']=recovered(before[3]);save()
    # This is undo of controlled injected loss, not a general production hardstate restore tool.
    ctl('stop');backup=evidence/'exact-rli-backup';backup.mkdir()
    owner=data.stat();os.chown(backup,owner.st_uid,owner.st_gid)
    for suffix in ('lock','history','witness'):
        name='pg_raft_local_incarnation.'+suffix;shutil.copy2(data/name,backup/name);os.chown(backup/name,owner.st_uid,owner.st_gid)
    hide('pg_raft_local_incarnation.witness');ctl('start')
    report['lost_rli_witness']=state();report['rli_lost_votes']={n:rejected_vote(n,before[1]+200) for n in (1,2)}
    assert not report['lost_rli_witness'] or report['lost_rli_witness'][0][0]=='hardstate_error'
    assert not (data/'pg_raft_local_incarnation.witness').exists();save();ctl('stop')
    cmd=['runuser','-u','postgres','--',pg+'/pg_raft_repair_local_incarnation',str(data),str(backup),identity['system_identifier'],'3',identity['cluster_uuid'],'witness']
    p=subprocess.run(cmd,text=True,capture_output=True,timeout=30);(evidence/'repair-tool.log').write_text(p.stdout+p.stderr)
    report['repair']={'command':cmd,'code':p.returncode};save();assert p.returncode==0
    witness='pg_raft_local_incarnation.witness';assert (data/witness).read_bytes()==hidden[witness].read_bytes()
    hidden.pop(witness)  # Original injection file remains in evidence; tool created the verified replacement.
    ctl('start');report['after_repair']=recovered(before[3]);report['passed']=True;save();print(json.dumps(report))
except BaseException as e:
    report['error']=repr(e);save();raise
finally:
    if hidden:
        if not stopped:ctl('stop')
        undo()
    if stopped:ctl('start')
