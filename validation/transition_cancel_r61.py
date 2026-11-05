"""Real PostgreSQL grant/cancel race; extracted production lock helper, isolated fixture sessions only."""
import concurrent.futures, json, os, pathlib, re, signal, socket, subprocess, time
import psycopg2
root=pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname()=='118ac2a4668c' and (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
out=root/'evidence/transition-cancel-r61';out.mkdir(exist_ok=False)
r={'scope':__doc__,'cases':[]};pg='/work/pg-install/bin'
def connect():
 c=psycopg2.connect(host='127.0.0.1',port=18747,dbname='postgres',user='postgres',passfile=str(root/'node47.pgpass'),connect_timeout=10,options='-c statement_timeout=15000',application_name='r61-lock-race-fixture');c.autocommit=True;return c
def sql(c,q,args=()):
 with c.cursor() as cur:cur.execute(q,args);return cur.fetchall() if cur.description else None
admin=connect()
try:
 for name,source in [('before','/work/pg-raft-src-r60-learner-admission-r2/src/raft_consensus.c'),('after','/source/pg-raft-src/src/raft_consensus.c')]:
  src=pathlib.Path(source).read_text()
  helper=re.search(r'static void\s+raft_transition_acquire\([^)]*\)\s*\{.*?\n\}',src,re.S).group(0)
  ccode='''#include "postgres.h"
#include "fmgr.h"
#include "storage/lock.h"
#include "storage/proc.h"
#include "miscadmin.h"
PG_MODULE_MAGIC;
'''+helper+'''
PG_FUNCTION_INFO_V1(r61_lock);
Datum r61_lock(PG_FUNCTION_ARGS){
 LOCKTAG tag;SET_LOCKTAG_ADVISORY(tag,InvalidOid,0,PG_GETARG_INT32(0),0x5246);
 if(PG_GETARG_BOOL(1))raft_transition_acquire(&tag);
 else if(!LockRelease(&tag,ExclusiveLock,true))elog(ERROR,"fixture lock not held");
 PG_RETURN_VOID();
}
'''
  path=root/f'r61-lock-{name}.c';path.write_text(ccode);lib=root/f'r61-lock-{name}.so'
  b=subprocess.run(['cc','-shared','-fPIC','-I'+subprocess.check_output([pg+'/pg_config','--includedir-server'],text=True).strip(),str(path),'-o',str(lib)],capture_output=True,text=True)
  (out/f'build-{name}.log').write_text(b.stdout+b.stderr);assert b.returncode==0,b.stderr
  sql(admin,'SET citus.enable_ddl_propagation=off')
  sql(admin,f"CREATE OR REPLACE FUNCTION partdist.r61_lock_{name}(integer,boolean) RETURNS void AS %s,'r61_lock' LANGUAGE C",(str(lib),))
  for phase in ['grant_then_cancel','cancel_while_queued','normal_reentrant']:
   holder=connect();waiter=connect();gid=900061;wpid=waiter.get_backend_pid();stopped=False;rec={'version':name,'phase':phase};pool=concurrent.futures.ThreadPoolExecutor(1)
   def acquire():
    try:sql(waiter,f'SELECT partdist.r61_lock_{name}(%s,true)',(gid,));return {'ok':True}
    except psycopg2.Error as e:return {'code':e.pgcode,'message':e.diag.message_primary}
   try:
    if phase=='normal_reentrant':
     sql(waiter,f'SELECT partdist.r61_lock_{name}(%s,true)',(gid,));rec['first']=acquire()
     sql(waiter,f'SELECT partdist.r61_lock_{name}(%s,false)',(gid,));rec['outer_hold']=sql(admin,"SELECT count(*) FROM pg_locks WHERE pid=%s AND locktype='advisory' AND objsubid=21062 AND granted",(wpid,))[0][0];assert rec['outer_hold']==1
     sql(waiter,f'SELECT partdist.r61_lock_{name}(%s,false)',(gid,))
    else:
     sql(holder,f'SELECT partdist.r61_lock_{name}(%s,true)',(gid,));future=pool.submit(acquire)
     end=time.monotonic()+10
     while not sql(admin,"SELECT count(*) FROM pg_locks WHERE pid=%s AND locktype='advisory' AND objsubid=21062 AND NOT granted",(wpid,))[0][0]:
      assert time.monotonic()<end;time.sleep(.02)
     os.kill(wpid,signal.SIGSTOP);stopped=True
     if phase=='grant_then_cancel':
      sql(holder,f'SELECT partdist.r61_lock_{name}(%s,false)',(gid,))
      assert sql(admin,"SELECT count(*) FROM pg_locks WHERE pid=%s AND locktype='advisory' AND objsubid=21062 AND granted",(wpid,))[0][0]==1
     sql(admin,'SELECT pg_cancel_backend(%s)',(wpid,));os.kill(wpid,signal.SIGCONT);stopped=False
     rec['error']=future.result(timeout=20);assert rec['error'].get('code')=='57014',rec
     if phase=='cancel_while_queued':sql(holder,f'SELECT partdist.r61_lock_{name}(%s,false)',(gid,))
    rec['held_after']=sql(admin,"SELECT count(*) FROM pg_locks WHERE pid=%s AND locktype='advisory' AND objsubid=21062 AND granted",(wpid,))[0][0]
    rec['session_usable']=sql(waiter,'SELECT 1')[0][0]==1
    assert rec['held_after']==(1 if name=='before' and phase=='grant_then_cancel' else 0),rec
    r['cases'].append(rec);(out/'result.json').write_text(json.dumps(r,indent=2))
   finally:
    if stopped:os.kill(wpid,signal.SIGCONT)
    holder.close();waiter.close();pool.shutdown(wait=True)
 r['passed']=True;print(json.dumps(r))
finally:
 admin.close();(out/'result.json').write_text(json.dumps(r,indent=2))
