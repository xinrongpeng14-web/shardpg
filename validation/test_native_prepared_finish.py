"""Real native PG finish exclusion; ordinary non-VACU fixtures only.

The helper refuses to replace a production verifier or accept VACU GIDs.
This proves core identity/lifetime behavior, never a Raft decision or business
finish authorization. All processes/data belong to the existing guarded run.
"""
import json
import os
from pathlib import Path
import signal
import threading
import time

import psycopg2


def run(context):
    sql=context['sql'];root=context['root'];data=context['data']
    result={'passed':False,'scope':'Original native GXACT finish exclusion only; ordinary non-VACU PG 2PC fixtures, no Raft/business authorization.','queries':[],'holds':[]}
    context['result']['prepared_finish']=result
    holder=None
    expected=[]

    def save(): (root/'prepared-finish-result.json').write_text(json.dumps(result,indent=2))

    def query(statement,parameters=None,reject=None):
        item={'sql':statement,'parameters':parameters};result['queries'].append(item)
        try:
            with holder.cursor() as cursor:
                cursor.execute(statement,parameters)
                rows=cursor.fetchall() if cursor.description else None
                item['rows']=rows;save()
                assert reject is None,('expected SQLSTATE',reject)
                return rows
        except psycopg2.Error as error:
            item.update(sqlstate=error.pgcode,error=str(error));save()
            if reject: assert error.pgcode==reject,(reject,error.pgcode,str(error));return None
            raise

    def connect():
        nonlocal holder
        holder=psycopg2.connect(host='127.0.0.1',port=19421,user='postgres',dbname='postgres',application_name='native-finish-component')
        holder.autocommit=True

    def configure(mode,milliseconds=0):
        assert query('SELECT public.native_finish_configure(%s,%s)',(mode,milliseconds))==[(True,)]

    def prepare(gid,row):
        sql("BEGIN; INSERT INTO public.native_finish_rows VALUES(%d); PREPARE TRANSACTION '%s'"%(row,gid))
        return json.loads(sql("SELECT partdist.native_prepared_proof('%s')"%gid).stdout)

    def inspect(gid): return json.loads(sql("SELECT partdist.native_prepared_proof('%s')"%gid).stdout)

    def last(original,committed,observations=1):
        observed=query('SELECT public.native_finish_last()')[0][0]
        assert observed['gid']==original['gid'] and observed['full_xid']==original['full_xid']
        assert observed['digest']==original['digest'] and observed['observations']==observations
        assert observed['held_after_observation'] and not observed['held_now']
        assert observed['committed']==committed and not observed['authorizes_vacu']
        return observed

    def blocked_finish(gid,action,interrupt=None):
        reply={}
        def execute():
            try: reply['rows']=query(action+' PREPARED %s',(gid,))
            except BaseException as error: reply.update(error=str(error),sqlstate=getattr(error,'pgcode',None))
        configure(2,10000 if interrupt else 2500)
        pid=holder.get_backend_pid();thread=threading.Thread(target=execute)
        thread.start()
        try:
            for _ in range(100):
                active=sql("SELECT count(*) FROM pg_stat_activity WHERE application_name='native-finish-component' AND wait_event_type='Extension'")
                if active.stdout.strip()=='1':break
                time.sleep(.025)
            else: raise AssertionError('native finish hook never held its original GXACT')
            for other in ['COMMIT','ROLLBACK']:
                busy=sql(other+" PREPARED '%s'"%gid,check=False)
                assert busy.returncode and 'busy' in busy.stderr.lower(),busy.stderr
            if interrupt=='terminate':
                assert sql('SELECT pg_terminate_backend(%d)'%pid).stdout.strip()=='t'
            elif interrupt=='kill':
                postmaster=int((data/'postmaster.pid').read_text().splitlines()[0])
                status=Path('/proc/%d/status'%pid).read_text()
                assert 'PPid:\t%d\n'%postmaster in status
                os.kill(pid,signal.SIGKILL)
        finally:
            thread.join(timeout=15)
            assert not thread.is_alive(),'finish query did not terminate'
        result['holds'].append({'gid':gid,'action':action,'interrupt':interrupt,'backend_pid':pid,'reply':reply,
                                'kind':'exact disposable backend process failure, not power loss' if interrupt else 'ordinary native finish'})
        if interrupt: assert 'error' in reply
        else: assert 'error' not in reply,reply
        save()

    try:
        helper=root/'native_observer.so'
        sql("CREATE FUNCTION public.native_finish_configure(integer,integer) RETURNS boolean LANGUAGE C STRICT AS '%s','test_native_finish_configure'; CREATE FUNCTION public.native_finish_last() RETURNS jsonb LANGUAGE C AS '%s','test_native_finish_last'; CREATE TABLE public.native_finish_rows(id integer PRIMARY KEY)"%(helper,helper),'finish-install-component')
        connect()
        original=prepare('native_finish_original',1)
        for mode,code in [(1,'55000'),(3,'55000'),(4,'55000'),(5,'55000'),(6,'55000'),(7,'XX000')]:
            configure(mode)
            query('COMMIT PREPARED %s',(original['gid'],),reject=code)
            observed=last(original,True)
            assert inspect(original['gid'])['digest']==original['digest']
        policy='SHARDPG_PREPARED_FINISH_POLICY_VERSION' in (context['prefix']/'include/postgresql/server/access/twophase.h').read_text()
        if policy:
            sql("CREATE FUNCTION public.native_authorize_outside(text,bigint,boolean) RETURNS boolean LANGUAGE C STRICT AS '%s','test_native_finish_authorize_outside'"%helper,'finish-install-policy-refusal')
            query('SELECT public.native_authorize_outside(%s,%s,true)',(original['gid'],int(original['full_xid'])),reject='55000')
            for mode in [10,11,12]:
                configure(mode)
                query('COMMIT PREPARED %s',(original['gid'],),reject='55000')
                last(original,True)
                assert inspect(original['gid'])['digest']==original['digest']
        configure(8)
        query('COMMIT PREPARED %s',(original['gid'],));last(original,True,2);expected.append(1)
        reused=prepare('native_finish_original',2)
        assert reused['full_xid']!=original['full_xid'] and reused['digest']!=original['digest']
        blocked_finish(reused['gid'],'ROLLBACK');last(reused,False)
        checkpoint=prepare('native_finish_file',3)
        sql('CHECKPOINT','finish-checkpoint')
        assert inspect(checkpoint['gid'])['digest']==checkpoint['digest']
        configure(0);query('COMMIT PREPARED %s',(checkpoint['gid'],))
        observed=last(checkpoint,True);assert observed['from_file'];expected.append(3)
        terminated=prepare('native_finish_terminated',4)
        blocked_finish(terminated['gid'],'COMMIT','terminate');holder.close();connect()
        assert inspect(terminated['gid'])['digest']==terminated['digest']
        configure(0);query('ROLLBACK PREPARED %s',(terminated['gid'],));last(terminated,False)
        crashed=prepare('native_finish_crashed',5)
        blocked_finish(crashed['gid'],'COMMIT','kill');holder.close();holder=None
        for _ in range(150):
            context['reap']()
            if sql('SELECT 1',check=False).returncode==0:break
            time.sleep(.1)
        else:raise AssertionError('disposable PG did not recover after exact finisher SIGKILL')
        assert inspect(crashed['gid'])['digest']==crashed['digest']
        connect();configure(0);query('ROLLBACK PREPARED %s',(crashed['gid'],));last(crashed,False)
        if policy:
            authorized=prepare('native_finish_authorized',6)
            configure(9);query('COMMIT PREPARED %s',(authorized['gid'],));last(authorized,True)
            expected.append(6)
            result['ordinary_native_policy_scope_checked']=True
        assert sql('SELECT count(*) FROM pg_prepared_xacts','finish-no-prepared-left').stdout.strip()=='0'
        actual=json.loads(sql('SELECT coalesce(json_agg(id ORDER BY id),\'[]\'::json) FROM public.native_finish_rows','finish-native-data').stdout)
        assert actual==expected,(actual,expected)
        result.update(passed=True,original=original,reused=reused,checkpoint=checkpoint,terminated=terminated,
                      process_crash=crashed,rows=actual,original_prepared_recoverable=True,
                      production_decision_authorization_tested=False,driver_prepare_ready=False)
    finally:
        if holder is not None:holder.close()
        save()
