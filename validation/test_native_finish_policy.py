"""Native durable finish-policy component, never a business decision fixture.

Real original PREPARE records carry the production seal resource tag. No
node, replica, quorum, decision provider or successful sealed finish is forged.
Unresolved fixtures are retained in the stopped disposable PGDATA.
"""
import hashlib
import json
import os
from pathlib import Path
import signal
import time

import psycopg2

from test_native_driver_seal import _frame


def run(context):
    sql=context['sql'];root=context['root'];data=context['data']
    result={'passed':False,'scope':'Native persisted finish requirement and original state preservation only; no positive Raft or sealed business completion.','queries':[],'stages':[]}
    context['result']['finish_policy']=result
    connection=None
    original={}

    def save():
        (root/'finish-policy-result.json').write_text(json.dumps(result,indent=2))

    def connect():
        nonlocal connection
        connection=psycopg2.connect(host='127.0.0.1',port=19421,user='postgres',dbname='postgres',application_name='native-finish-policy-component')
        connection.autocommit=True

    def query(statement,parameters=None,reject=None):
        item={'sql':statement,'parameters':parameters};result['queries'].append(item)
        try:
            with connection.cursor() as cursor:
                cursor.execute(statement,parameters)
                rows=cursor.fetchall() if cursor.description else None
                item['rows']=rows;save()
                assert reject is None,('expected SQLSTATE',reject)
                return rows
        except psycopg2.Error as error:
            item.update(sqlstate=error.pgcode,error=str(error));save()
            if reject:
                assert error.pgcode==reject,(reject,error.pgcode,str(error))
                return None
            raise

    def proof(gid):
        return query('SELECT partdist.native_prepared_proof(%s)',(gid,))[0][0]

    def preserved(stage,noop=False):
        for gid,before in original.items():
            for terminal in ['COMMIT','ROLLBACK']:
                query(terminal+' PREPARED %s',(gid,),reject='XX001' if gid=='native_policy_duplicate' else '55000')
                error=result['queries'][-1]['error']
                if gid=='native_policy_duplicate':
                    assert 'duplicate participant seals' in error,error
                else:
                    expected='lacks explicit finish authorization' if noop else 'requires its durable decision verifier'
                    assert expected in error,error
                after=proof(gid)
                assert after['full_xid']==before['full_xid'] and after['digest']==before['digest']
                assert query('SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s',(gid,))==[(1,)]
        assert query('SELECT array_agg(id ORDER BY id) FROM public.native_policy_rows')==[([301],)]
        result['stages'].append({'stage':stage,'originals_preserved':sorted(original),'noop_verifier':noop})
        save()

    try:
        header=(context['prefix']/'include/postgresql/server/access/twophase.h').read_text()
        assert 'SHARDPG_PREPARED_FINISH_POLICY_VERSION' in header
        helper=root/'native_observer.so'
        sql("CREATE FUNCTION public.native_policy_record(bytea,integer,integer) RETURNS void LANGUAGE C STRICT AS '%s','test_native_driver_record'; CREATE FUNCTION public.native_policy_noop() RETURNS boolean LANGUAGE C AS '%s','test_native_finish_policy_noop'; CREATE TABLE public.native_policy_rows(id integer PRIMARY KEY)"%(helper,helper),'policy-install-native-fixtures')
        connect()
        sid=int(query('SELECT system_identifier::text FROM pg_control_system()')[0][0])
        database=query('SELECT oid::integer FROM pg_database WHERE datname=current_database()')[0][0]
        wire=_frame(sid,database)
        fixtures=[('shardpg_fc_81_11_1',101,1),('native_policy_ordinary_spelling',102,1),('native_policy_duplicate',103,2)]
        for gid,row,repetitions in fixtures:
            query("BEGIN; SELECT public.native_policy_record(decode(%s,'hex'),%s,2); INSERT INTO public.native_policy_rows VALUES(%s); PREPARE TRANSACTION %s",(wire.hex(),repetitions,row,gid))
            original[gid]=proof(gid)
            assert original[gid]['source']=='pg_wal'
        canonical=query('SELECT partdist.native_prepared_driver_proof(%s)',(fixtures[0][0],))[0][0]
        assert canonical['manifest']['seal']==hashlib.sha256(wire).hexdigest()
        # Ordinary native PostgreSQL preparation is still finishable, even in
        # a backend with an ineffective optional callback. It has no seal tag.
        query('SELECT public.native_policy_noop()')
        query("BEGIN; INSERT INTO public.native_policy_rows VALUES(301); PREPARE TRANSACTION 'ordinary_policy_unmarked_commit'")
        query("COMMIT PREPARED 'ordinary_policy_unmarked_commit'")
        query("BEGIN; INSERT INTO public.native_policy_rows VALUES(302); PREPARE TRANSACTION 'ordinary_policy_unmarked_abort'")
        query("ROLLBACK PREPARED 'ordinary_policy_unmarked_abort'")
        preserved('original-wal-with-noop-verifier',noop=True)
        connection.close();connect()
        preserved('original-wal-without-extension-verifier')
        query('CHECKPOINT')
        for gid,before in original.items():
            after=proof(gid)
            assert after['source']=='pg_twophase' and after['digest']==before['digest']
        preserved('checkpointed-original-without-extension-verifier')
        connection.close();connection=None
        context['stop']('policy-stop-normal')
        context['start']('policy-start-normal')
        connect();preserved('normal-restart-without-extension-verifier')
        connection.close();connection=None
        # Kill only this new disposable postmaster. This is a process crash,
        # not a real power loss or proof about host/storage cache behavior.
        postmaster=int((data/'postmaster.pid').read_text().splitlines()[0])
        command=Path('/proc/%d/cmdline'%postmaster).read_bytes().split(b'\0')
        assert str(data).encode() in command and Path('/proc/%d/comm'%postmaster).read_text().strip()=='postgres'
        before=context['pg_pids']()
        os.kill(postmaster,signal.SIGKILL)
        for _ in range(200):
            context['reap']()
            if not context['pg_pids']():break
            time.sleep(.05)
        else:raise AssertionError('owned disposable postmaster children did not exit')
        context['started']=False
        result['process_crash']={'kind':'SIGKILL of the exact disposable postmaster, not power loss','postmaster':postmaster,'original_pids':before}
        save()
        context['start']('policy-start-after-process-crash')
        connect();preserved('process-crash-restart-without-extension-verifier')
        # A hook remains insufficient after restart; neither direction can
        # consume a persisted seal without exact native finish authorization.
        query('SELECT public.native_policy_noop()')
        preserved('restarted-original-with-noop-verifier',noop=True)
        result.update(passed=True,original=original,preserved_prepared=sorted(original),ordinary_rows=[301],
                      positive_sealed_finish_accepted=False,driver_prepare_ready=False)
    finally:
        if connection is not None:connection.close()
        save()
