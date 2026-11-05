"""Real follower retransmission of existing committed ParWAL descriptors.

Checks full/partial/conflicting batch replies and rollback with unchanged
independent history. Does not claim new-log crash or power-loss verification.
"""
import hashlib
import json
import pathlib
import socket
import struct
import time
import uuid

import psycopg2

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-original-recovery-r95/result.json').read_text())['passed']
out = root/'evidence/append-batch-live-r95-r2'
out.mkdir(exist_ok=False)
ports = {3:18734, 49:18749}
group = 102012
result = {'scope': __doc__, 'calls': []}
def save():
    (out/'result.json').write_text(json.dumps(result, indent=2, default=str))
def connect(n):
    c = psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',
        passfile=str(root/'pgpass'),connect_timeout=10,
        options='-c statement_timeout=30000 -c lock_timeout=2000',application_name='r95-batch-live')
    c.autocommit = True
    return c
def sql(n, statement, args=(), rollback=False):
    item = {'node':n, 'sql':statement, 'at':time.time(), 'rollback':rollback}
    result['calls'].append(item)
    save()
    c = connect(n)
    try:
        c.autocommit = not rollback
        with c.cursor() as q:
            if statement.startswith('SELECT partdist.pg_raft_append_entries_batch'):
                q.execute('SELECT partdist.pg_raft_peer_hello_v2(%s,%s,%s,%s,%s,%s,%s)',
                    (psycopg2.Binary(uuid.UUID(sender_identity['cluster_uuid']).bytes),
                     [x['node_id'] for x in sender_identity['genesis']],leader,n,
                     psycopg2.Binary((root/f'node{leader}/pg_raft_node_genesis').read_bytes()),
                     sender_identity['system_identifier'],psycopg2.Binary(uuid.UUID(sender_identity['incarnation']).bytes)))
                item['hello'] = q.fetchone()[0]
                assert item['hello']==f"{n}:{target_identity['system_identifier']}:{target_identity['incarnation']}"
            q.execute(statement, args) if args else q.execute(statement)
            answer = q.fetchall()
        item['result'] = answer
        if rollback:
            c.rollback()
        return answer
    except psycopg2.Error as exc:
        item['error'] = {'code':exc.pgcode,'message':exc.diag.message_primary}
        raise
    finally:
        c.close()
        item['seconds'] = time.time()-item['at']
        save()
def entries(n):
    # This reader selects a bounded historical retransmission, never an
    # authoritative prefix for the product. The RPC verifies full RDL/ParWAL.
    b = (root/f'node{n}/pg_raft_durable_log.{group}').read_bytes()
    assert b[:8] == b'SRLOG004'
    offset = 64
    es = {}
    commit = 0
    while offset+44 <= len(b):
        magic,kind,seq,idx,term,size,flags,crc = struct.unpack_from('<IIQQQIII',b,offset)
        assert magic == 0x314c4452
        if offset+44+size > len(b):
            break  # Concurrent, uncommitted tail is never selected.
        body = b[offset+44:offset+44+size]
        offset += 44+size
        if kind == 1:
            assert body[:4] == b'RLE1'
            a,p,h = struct.unpack_from('<III',body,4)
            assert len(body) == 16+a+p+h
            es[idx] = {'term':term,'op':body[16:16+a].decode(),
                       'payload':body[16+a:16+a+p].decode(),
                       'hex':body[16+a+p:].decode(),
                       'sha256':hashlib.sha256(body).hexdigest()}
        elif kind == 2:
            es = {k:v for k,v in es.items() if k <= idx}
        elif kind == 3:
            commit = idx
        elif kind == 4:
            raise AssertionError('fixture unexpectedly compacted')
    return {k:v for k,v in es.items() if k <= commit},commit

try:
    states = {n:sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(group,))[0][0] for n in ports}
    result['before'] = states
    leaders = [n for n,s in states.items() if s['role']=='leader']
    assert len(leaders) == 1
    leader = leaders[0]
    follower = next(n for n in ports if n != leader)
    sender_identity = sql(leader,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    target_identity = sql(follower,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
    result['fixture_correction'] = 'First attempt omitted required peer_hello_v2 on fresh connections and was correctly rejected with 0 0. This retry performs and checks the real identity handshake; no product admission check changed.'
    term = states[leader]['current_term']
    assert states[follower]['current_term'] == term
    before,commit = entries(follower)
    source,_ = entries(leader)
    batch = []
    for idx in sorted(before):
        v = before[idx]
        if v['op']!='OP_PARWAL' or not v['hex'] or idx-1 not in before or source.get(idx)!=v:
            batch = []
            continue
        if batch and (idx!=batch[-1]+1 or v['term']!=before[batch[-1]]['term']):
            batch = []
        batch.append(idx)
        if len(batch)==8:
            break
    assert len(batch)==8, 'no eight-entry historical batch; fixture precondition'
    result['batch'] = {'leader':leader,'follower':follower,'term':term,'indices':batch,
        'entry_term':before[batch[0]]['term'],'hashes':{i:before[i]['sha256'] for i in batch}}
    statement = 'SELECT partdist.pg_raft_append_entries_batch(%s,%s,%s,%s,%s,%s,%s::bigint[],%s,%s::text[],%s::text[])'
    args = [term,leader,batch[0]-1,before[batch[0]-1]['term'],commit,group,batch,
            before[batch[0]]['term'],[before[i]['payload'] for i in batch],[before[i]['hex'] for i in batch]]
    for label,mode in [('first','ok'),('null_tail','null'),('retry_after_partial','ok'),
                       ('conflicting_bytes','conflict'),('rollback','rollback'),('retry_after_rollback','ok')]:
        changed = args[:]
        changed[9] = args[9][:]
        if mode=='null':
            changed[9][-1] = None
        elif mode=='conflict':
            old = changed[9][0]
            changed[9][0] = ('0' if old[0]!='0' else '1')+old[1:]
        answer = sql(follower,statement,changed,mode=='rollback')[0][0]
        result[label] = answer
        assert answer == f'{term} {0 if mode in ("null","conflict") else 1}', (label,answer)
        after,after_commit = entries(follower)
        assert after_commit >= commit and all(after[k]==v for k,v in before.items())
        save()
    result['after'] = {n:sql(n,'SELECT partdist.pg_raft_membership_status(%s)',(group,))[0][0] for n in ports}
    assert all(s['current_term']==term and s['committed_voters']==[3,49] and s['config_index']==198 for s in result['after'].values())
    result['passed'] = True
    print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as exc:
    result['error'] = repr(exc)
    for n in ports:
        (out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-180000:])
    raise
finally:
    save()
