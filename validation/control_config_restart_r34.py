"""Only the named disposable fixture; checkpoint restart and byte-corruption test.

Restore only the exact file saved immediately before this deliberate injection.
No peer edits, new membership, business writes, or power-loss claims.
"""
import hashlib
import json
import os
import pathlib
import socket
import struct
import subprocess
import time
import psycopg2

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out = root / 'evidence' / 'control-config-restart-r34'
out.mkdir(exist_ok=False)
ports = {1:18732, 2:18733, 3:18734, 49:18749, 51:18751, 57:18757}
r = {'scope':'configuration-only checkpoint; full prefix retained; no actual membership change', 'steps':[]}
stopped = False
injected = False
original = None
node = None

def save():
    (out / 'result.json').write_text(json.dumps(r, indent=2, default=str))

def sql(n, query, args=()):
    c = psycopg2.connect(host='127.0.0.1', port=ports[n], user='postgres', dbname='postgres',
                         passfile=str(root / 'pgpass'), connect_timeout=15)
    c.autocommit = True
    try:
        with c.cursor() as q:
            q.execute('SET statement_timeout=15000')
            q.execute(query, args)
            return q.fetchall()
    finally:
        c.close()

def state(n):
    return sql(n, 'SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0')[0]

def run(command, label):
    p = subprocess.run(command, capture_output=True, text=True, timeout=60)
    (out / (label+'.log')).write_text(p.stdout+p.stderr)
    r['steps'].append({'stage':label, 'returncode':p.returncode}); save()
    assert p.returncode == 0, label
    return p.stdout

def ctl(action, mode='fast'):
    global stopped
    run(['runuser','-u','postgres','--','env','PGPASSFILE='+str(root/'pgpass'),
         '/work/pg-install/bin/pg_ctl','-D',str(root/f'node{node}'),'-w','-t','45'] +
        (['-m',mode,'stop'] if action=='stop' else ['-l',str(root/f'node{node}'/'server.log'),'start']),
        f'{len(r["steps"]):02}-{action}-{mode}')
    stopped = action == 'stop'

def write_synced(path, data):
    with path.open('wb') as f:
        f.write(data); f.flush(); os.fsync(f.fileno())
    fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try: os.fsync(fd)
    finally: os.close(fd)

def healthy(floor):
    deadline = time.monotonic()+90
    while True:
        s = state(node)
        if s[0] in ('follower','leader') and s[2]>=floor and s[3]>=floor:
            m = sql(node,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
            if m and m['configuration_snapshot_index']>0:
                return {'state':s, 'membership':m}
        assert time.monotonic()<deadline, s
        time.sleep(.5)

try:
    initial = {n:state(n) for n in ports}
    node = next(n for n in (2,3) if initial[n][0]=='follower')
    r['node'] = node; r['before'] = initial; floor = initial[node][2]
    r['identity'] = sql(node,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    r['membership_before'] = sql(node,'SELECT partdist.pg_raft_membership_status(0)')[0][0]; save()
    ctl('stop')
    r['offline'] = json.loads(run(['/work/inspect-control-config-r34',str(root/f'node{node}'),str(floor)],'checkpoint-oracle'))
    assert r['offline']['snapshot_index'] == r['membership_before']['configuration_snapshot_index']
    ctl('start'); r['normal_restart'] = healthy(floor); save()
    ctl('stop','immediate'); ctl('start'); r['immediate_restart'] = healthy(floor); save()
    ctl('stop')
    path = root / f'node{node}' / 'pg_raft_durable_log.0'
    original = path.read_bytes(); (out/'before-injected-checkpoint-corruption.rdl').write_bytes(original)
    damaged = bytearray(original); offset=52; found=[]
    while offset < len(damaged):
        assert struct.unpack_from('<I',damaged,offset)[0]==0x314c4452
        kind=struct.unpack_from('<I',damaged,offset+4)[0]
        length=struct.unpack_from('<I',damaged,offset+32)[0]
        assert offset+44+length<=len(damaged)
        if kind==6: found.append((offset,length))
        offset+=44+length
    assert offset==len(damaged) and found
    offset,length=found[-1]; assert length>16
    damaged[offset+44+8]^=1  # corrupt the configuration bytes, retain original CRC
    r['injection']={'kind':'one byte of config checkpoint payload; CRC deliberately not rewritten',
                    'offset':offset+44+8,'before_sha256':hashlib.sha256(original).hexdigest(),
                    'damaged_sha256':hashlib.sha256(damaged).hexdigest()}
    injected=True; write_synced(path,damaged); ctl('start')
    r['corrupt_state']=state(node)
    r['corrupt_membership']=sql(node,'SELECT partdist.pg_raft_membership_status(0)')[0][0]
    assert r['corrupt_state'][0]!='leader' and r['corrupt_membership'] is None
    (out/'corrupt-node-server-tail.log').write_bytes((root/f'node{node}'/'server.log').read_bytes()[-80000:])
    save(); ctl('stop')
    assert path.read_bytes()==damaged, 'corruption must not be silently rewritten'
    write_synced(path,original); injected=False
    r['restored_exact_bytes']=hashlib.sha256(path.read_bytes()).hexdigest()==r['injection']['before_sha256']
    assert r['restored_exact_bytes']; ctl('start'); r['recovery']=healthy(floor)
    assert sql(node,'SELECT partdist.pg_raft_node_identity_status()')[0][0]['incarnation']==r['identity']['incarnation']
    r['vacu_prepared']={n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports}
    assert all(v==('on',0) for v in r['vacu_prepared'].values())
    r['passed']=True; save(); print(json.dumps({'passed':True,'node':node,'evidence':str(out)}))
except BaseException as e:
    r['error']=repr(e); save(); raise
finally:
    if node is not None:
        if injected:
            if not stopped: ctl('stop')
            write_synced(root/f'node{node}'/'pg_raft_durable_log.0',original)
            r['cleanup_restored_exact_backup']=True; save()
        if stopped: ctl('start')
