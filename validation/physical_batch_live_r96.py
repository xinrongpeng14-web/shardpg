"""Real SQL physical batch verification against committed RDL and ParWAL.

Covers exact bytes, conflicting input, SQL rollback, checkpoint write/file-sync/
directory-sync errors and retries. No lost-reply, new Raft proposal or power-loss claim.
"""
import hashlib
import json
import pathlib
import socket
import struct
import time

import psycopg2

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-original-recovery-r96/result.json').read_text())['passed']
out = root/'evidence/physical-batch-live-r96'
out.mkdir(exist_ok=False)
ports = {3:18734, 49:18749}
group = 102012
result = {'scope': __doc__, 'calls': []}
def save():
    (out/'result.json').write_text(json.dumps(result, indent=2, default=str))
def connect(n):
    c = psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',
        passfile=str(root/'pgpass'),connect_timeout=10,
        options='-c statement_timeout=30000 -c lock_timeout=2000',application_name='r96-batch-live')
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
    result['observations'] = {}
    for node in ports:
        es,commit = entries(node)
        chosen = [i for i,v in sorted(es.items()) if v['op']=='OP_PARWAL'][:32]
        assert len(chosen)==32, 'fixture needs 32 real historical data descriptors'
        local = sql(node,'SELECT local_oid::bigint FROM partdist.shard_identity WHERE global_shard_id=%s',(group,))[0][0]
        payloads = [es[i]['payload'] for i in chosen]
        hexes = [es[i]['hex'] for i in chosen]
        statement = 'SELECT partdist.partwal_verify_and_sync_batch(%s::oid,%s::text[],%s::text[])'
        args = (local,payloads,hexes)
        result['observations'][node] = {'local_oid':local,'commit':commit,'indices':chosen,
            'hashes':{i:es[i]['sha256'] for i in chosen},'raw_bytes':sum(len(h)//2 for h in hexes)}
        assert sql(node,statement,args)==[(32,)]
        assert sql(node,statement,args,True)==[(32,)]
        altered = hexes[:]
        index = next(i for i,h in enumerate(altered) if h)
        altered[index] = ('0' if altered[index][0]!='0' else '1')+altered[index][1:]
        try:
            sql(node,statement,(local,payloads,altered))
        except psycopg2.Error as exc:
            assert 'payload conflicts with RDL' in exc.diag.message_primary
        else:
            raise AssertionError('conflicting physical byte input accepted')
        for fault in (1,2,3):
            try:
                sql(node,'SET shardpg.test_partwal_checkpoint_fault='+str(fault)+'; '+statement,args)
            except psycopg2.Error as exc:
                assert 'simulated checkpoint' in exc.diag.message_primary
            else:
                raise AssertionError('checkpoint persistence error returned success')
            assert sql(node,statement,args)==[(32,)]
        after,new_commit = entries(node)
        assert new_commit>=commit and all(after[i]==es[i] for i in chosen)
        result['observations'][node]['retry_verified'] = True
        save()
    result['vacu_prepared'] = {n:sql(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports}
    assert all(v==('on',0) for v in result['vacu_prepared'].values())
    result['passed'] = True
    print(json.dumps({'passed':True,'evidence':str(out)}))
except BaseException as exc:
    result['error'] = repr(exc)
    for n in ports:
        (out/f'failure-node{n}.log').write_bytes((root/f'node{n}/server.log').read_bytes()[-180000:])
    raise
finally:
    save()
