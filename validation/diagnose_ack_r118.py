"""Measure an authenticated, current-leader empty AppendEntries observation.
Uses the existing committed RDL boundary, no new descriptor/configuration and
no fabricated term or progress. A long diagnostic deadline is not evidence
that the ordinary production RPC deadline succeeds.
"""
import json,pathlib,socket,struct,time,uuid
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
r={'scope':__doc__,'calls':[]};out=root/'evidence/prepare-business-migration-r118'/('ack-diagnostic-'+str(int(time.time()))+'.json')
def save():out.write_text(json.dumps(r,default=str,indent=2))
def conn(port):
 c=psycopg2.connect(host='127.0.0.1',port=port,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=6,options='-c statement_timeout=90000 -c synchronous_commit=on',application_name='r118-ack-diagnostic');c.autocommit=True;return c
def query(c,name,s,args=()):
 item={'name':name,'sql':s,'at':time.time()};r['calls'].append(item);save()
 try:
  with c.cursor() as q:q.execute(s,args) if args else q.execute(s);item['result']=q.fetchall();return item['result'][0][0]
 except psycopg2.Error as e:item['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail};raise
 finally:item['seconds']=time.time()-item['at'];save()
source=conn(18734);target=conn(18751)
try:
 sender=query(source,'sender','SELECT partdist.pg_raft_node_identity_status()');receiver=query(target,'receiver','SELECT partdist.pg_raft_node_identity_status()')
 m=query(source,'source_before','SELECT partdist.pg_raft_membership_status(102013)');assert m['role']=='leader' and m['local_node']==3
 commit=m['journal_commit_index'];data=(root/'node3/pg_raft_durable_log.102013').read_bytes();offset=64;term=None
 while offset+44<=len(data):
  magic,kind,seq,index,t,n,flags,crc=struct.unpack_from('<IIQQQIII',data,offset);assert magic==0x314c4452
  if offset+44+n>len(data):break
  if kind==1 and index==commit:term=t
  offset+=44+n
 assert term is not None
 reply=query(target,'hello','SELECT partdist.pg_raft_peer_hello_v2(%s,%s,3,51,%s,%s,%s)',
  (psycopg2.Binary(uuid.UUID(sender['cluster_uuid']).bytes),[x['node_id'] for x in sender['genesis']],psycopg2.Binary((root/'node3/pg_raft_node_genesis').read_bytes()),sender['system_identifier'],psycopg2.Binary(uuid.UUID(sender['incarnation']).bytes)))
 assert reply==f"51:{receiver['system_identifier']}:{receiver['incarnation']}"
 r['ack']=query(target,'append','SELECT partdist.pg_raft_append_entries(%s,3,%s,%s,%s,NULL,NULL,NULL,NULL,102013,NULL)',(m['current_term'],commit,term,commit))
 r['after']=query(target,'target_after','SELECT partdist.pg_raft_membership_status(102013)')
 r['source_after']=query(source,'source_after','SELECT partdist.pg_raft_membership_status(102013)')
 r['finished']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
finally:source.close();target.close()
print(json.dumps({'file':str(out),'timings':[(c['name'],c['seconds']) for c in r['calls']],'ack':r.get('ack')}))
