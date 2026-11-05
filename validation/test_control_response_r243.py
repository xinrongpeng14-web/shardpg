"""Actual extension with a synthetic PostgreSQL wire peer for response boundaries, plus read-only polling on the real node. Wire tests do NOT prove database commit durability."""
import concurrent.futures,json,pathlib,socket,struct,threading,time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/upgrade-recovery-r241/result.json').read_text())['installed']
out=root/'evidence/control-response-r243';out.mkdir(exist_ok=False)
r={'scope':__doc__,'cases':[]}
def save():(out/'result.json').write_text(json.dumps(r,indent=2,default=str))
def connect(name):
 c=psycopg2.connect(host='127.0.0.1',port=18747,user='postgres',dbname='postgres',passfile=str(root/'pgpass'),connect_timeout=20,application_name=name,options='-c statement_timeout=15000');c.autocommit=True;return c
def msg(t,b):return t+struct.pack('!I',len(b)+4)+b
def exact(s,n):
 b=b''
 while len(b)<n:
  v=s.recv(n-len(b))
  if not v:raise EOFError()
  b+=v
 return b
def peer(listener,mode,x):
 try:
  s,_=listener.accept();s.settimeout(10)
  with s:
   while True:
    n=struct.unpack('!I',exact(s,4))[0];body=exact(s,n-4)
    if n==8:s.sendall(b'N');continue
    break
   x['connections']=1
   s.sendall(msg(b'R',struct.pack('!I',0))+msg(b'S',b'server_version\x0016.0\x00')+msg(b'S',b'client_encoding\x00UTF8\x00')+msg(b'K',struct.pack('!II',999,1))+msg(b'Z',b'I'))
   kind=exact(s,1);n=struct.unpack('!I',exact(s,4))[0];body=exact(s,n-4)
   assert kind==b'Q';x['requests']=1
   if mode=='drop_reply':return
   row=msg(b'T',struct.pack('!h',1)+b'v\x00'+struct.pack('!IhIhih',0,0,25,-1,-1,0))+msg(b'D',struct.pack('!hi',1,1)+b'1')
   s.sendall(row+msg(b'C',b'SELECT 1\x00'))
   if mode=='late_error':
    time.sleep(.15);s.sendall(msg(b'E',b'SERROR\x00C58030\x00Msynthetic late commit failure\x00\x00'))
   if mode=='cancel_wait':
    # No ReadyForQuery. The caller's statement timeout must close the socket.
    while s.recv(1024):pass
    x['closed_after_cancel']=True;return
   s.sendall(msg(b'Z',b'T' if mode=='open_transaction' else b'I'))
   while s.recv(1024):pass
 except (EOFError,ConnectionResetError,BrokenPipeError):pass
 except BaseException as e:x['peer_error']=repr(e)
 finally:listener.close()
try:
 for mode in ('success','late_error','open_transaction','drop_reply','cancel_wait'):
  x={'case':mode};r['cases'].append(x);save()
  listener=socket.socket();listener.bind(('127.0.0.1',0));listener.listen(1);listener.settimeout(20)
  port=listener.getsockname()[1];thread=threading.Thread(target=peer,args=(listener,mode,x),daemon=True);thread.start()
  c=connect('r243-response-'+mode)
  try:
   with c.cursor() as q:
    if mode=='cancel_wait':q.execute("SET statement_timeout='1500ms'")
    started=time.monotonic()
    try:
     q.execute("SELECT partdist.dtx_rpc('127.0.0.1',%s,'SELECT 1')",(port,));x['result']=q.fetchall()
    except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary,'detail':e.diag.message_detail}
    x['seconds']=time.monotonic()-started
  finally:c.close()
  thread.join(12);assert not thread.is_alive(),x
  assert not x.get('peer_error') and x.get('connections')==1 and x.get('requests')==1,x
  if mode=='success':assert x.get('result')==[('1',)],x
  elif mode=='cancel_wait':assert x.get('error',{}).get('code')=='57014' and x.get('closed_after_cancel'),x
  else:assert x.get('error',{}).get('code')=='08006',x
  if mode=='late_error':assert 'synthetic late commit failure' in x['error']['detail'],x
  x['passed']=True;save();print(mode,'PASS',flush=True)
 # No synthetic SQL votes are inserted: this absent positive xid only waits.
 x={'case':'real_scoped_poll','pids':[]};r['cases'].append(x);save()
 finished=threading.Event()
 def poll():
  c=connect('r243-real-poll')
  try:
   with c.cursor() as q:
    q.execute('BEGIN ISOLATION LEVEL REPEATABLE READ')
    try:q.execute('SELECT partdist.dtx_wait_votes(9223372036854775806,4000)');x['result']=q.fetchall()
    except psycopg2.Error as e:x['error']={'code':e.pgcode,'message':e.diag.message_primary}
    q.execute('ROLLBACK')
  finally:c.close();finished.set()
 thread=threading.Thread(target=poll);thread.start();c=connect('r243-poll-observer')
 try:
  while not finished.is_set():
   with c.cursor() as q:
    q.execute("SELECT pid,query FROM pg_stat_activity WHERE application_name='shardpg_dtx_internal' AND query='SELECT partdist.dtx_votes(9223372036854775806)'")
    x['pids']+=q.fetchall()
   time.sleep(.05)
 finally:c.close()
 thread.join(15);assert not thread.is_alive()
 assert len({v[0] for v in x['pids']})==1,x
 assert x.get('result')==[('TIMEOUT',)] or x.get('error',{}).get('code')=='08006',x
 x['passed']=True;r['passed']=True;save()
except BaseException as e:r['error']=repr(e);save();raise
print(json.dumps({'passed':True,'evidence':str(out)}))
