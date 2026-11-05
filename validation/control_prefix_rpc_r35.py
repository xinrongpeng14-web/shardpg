"""Production prefix RPC, on the disposable cluster's unchanged voter set.

Tests authentication scope and response/retry; not a real member transition.
"""
import json
import pathlib
import socket
import struct
import time
import psycopg2

root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence'/'control-prefix-rpc-r35';out.mkdir(exist_ok=False)
ports={1:18732,2:18733,3:18734,49:18749,51:18751,57:18757}
r={'scope':'real prefix export/handshake and ordinary heartbeat; unchanged control voters; no membership/physical migration proof'}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def connect(n):
 c=psycopg2.connect(host='127.0.0.1',port=ports[n],user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=15)
 c.autocommit=True
 with c.cursor() as q:q.execute('SET statement_timeout=15000')
 return c
def sql(c,s,args=()):
 with c.cursor() as q:q.execute(s,args);return q.fetchall()
def query(n,s,args=()):
 c=connect(n)
 try:return sql(c,s,args)
 finally:c.close()
state_sql='SELECT state,current_term,commit_index,last_applied,last_log_index FROM partdist.pg_raft_group_status() WHERE group_id=0'
connections=[]
try:
 deadline=time.monotonic()+90
 while True:
  states={n:query(n,state_sql)[0] for n in (1,2,3)}
  leaders=[n for n,v in states.items() if v[0]=='leader']
  if len(leaders)==1:
   leader=leaders[0];value=query(leader,'SELECT partdist.pg_raft_control_prefix_evidence()')[0][0]
   if value is not None:break
  assert time.monotonic()<deadline;time.sleep(.5)
 proof=bytes(value);term=struct.unpack_from('<Q',proof,40)[0];commit=struct.unpack_from('<Q',proof,48)[0]
 target=next(n for n in (2,3,1) if n!=leader)
 cert=(root/f'node{leader}'/'pg_raft_node_genesis').read_bytes()
 assert proof[:4]==b'RCP1' and struct.unpack_from('<I',proof,32)[0]==leader
 c=connect(target);connections.append(c)
 r.update({'leader':leader,'target':target,'term':term,'commit':commit,'proof_length':len(proof),'before':states})
 fn='SELECT partdist.pg_raft_control_accept_prefix(%s,%s,%s,%s,%s)'
 args=(psycopg2.Binary(cert),leader,target,term,psycopg2.Binary(proof))
 identity=query(target,'SELECT partdist.pg_raft_node_identity_status()')[0][0]
 expected=f'{target}:{identity["system_identifier"]}:{identity["incarnation"]}'
 r['accepted']=sql(c,fn,args)[0][0];assert r['accepted']==expected
 # The handshake alone grants neither votes nor any data-group RPC.
 r['vote_without_hello']=sql(c,'SELECT partdist.pg_raft_rpc(%s)',(f'RV {term+100} {leader} {commit} {term} 0',))[0][0]
 assert r['vote_without_hello']=='0 0'
 r['data_without_hello']=sql(c,'SELECT partdist.pg_raft_append_entries(%s,%s,0,0,0,NULL,NULL,NULL,NULL,102010,NULL)',(term,leader))[0][0]
 assert r['data_without_hello']=='0 0'
 assert query(target,state_sql)[0][1]==term
 for label,values in (
  ('wrong_target',(psycopg2.Binary(cert),leader,target+100,term,psycopg2.Binary(proof))),
  ('wrong_source',(psycopg2.Binary(cert),49,target,term,psycopg2.Binary(proof))),
  ('wrong_term',(psycopg2.Binary(cert),leader,target,term+1,psycopg2.Binary(proof))),
  ('wrong_genesis',(psycopg2.Binary(bytes([cert[0]^1])+cert[1:]),leader,target,term,psycopg2.Binary(proof))),
  ('corrupt_frame',(psycopg2.Binary(cert),leader,target,term,psycopg2.Binary(proof[:-1]+bytes([proof[-1]^1]))))):
  r[label]=sql(c,fn,values)[0][0];assert r[label] is None
 assert sql(c,fn,args)[0][0]==expected
 heartbeat='SELECT partdist.pg_raft_append_entries(%s,%s,%s,%s,%s,NULL,NULL,NULL,NULL,0,NULL)'
 hb=(term,leader,commit,term,commit)
 r['heartbeat']=sql(c,heartbeat,hb)[0][0];assert r['heartbeat']==f'{term} 1'
 r['same_session_retry']=sql(c,fn,args)[0][0];assert r['same_session_retry']==expected
 c.close();connections.remove(c);c=connect(target);connections.append(c)
 r['new_session_no_grant']=sql(c,heartbeat,hb)[0][0];assert r['new_session_no_grant']=='0 0'
 assert sql(c,fn,args)[0][0]==expected
 r['new_session_retry']=sql(c,heartbeat,hb)[0][0];assert r['new_session_retry']==f'{term} 1'
 r['after']={n:query(n,state_sql)[0] for n in ports}
 r['configurations']={n:query(n,'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in ports}
 assert all(v['committed_voters']==[1,2,3] and not v['membership_change_supported'] for v in r['configurations'].values())
 r['vacu_prepared']={n:query(n,"SELECT current_setting('shardpg.first_shard_coordinator'),(SELECT count(*) FROM pg_prepared_xacts)")[0] for n in ports}
 assert all(v==('on',0) for v in r['vacu_prepared'].values())
 r['passed']=True;save();print(json.dumps({'passed':True,'leader':leader,'target':target,'commit':commit,'evidence':str(out)}))
except BaseException as e:r['error']=repr(e);save();raise
finally:
 for c in connections:c.close()
