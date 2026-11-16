"""Actual transaction-lifetime GXACT exclusion with the production provider.

Imported by the isolated native-image runner. No Raft group, vote, capability
or durable participant seal is manufactured. Native driver manifest storage
uses the existing explicit test-only resource-record fixture.
"""
import hashlib
import json
import os
import signal
import time

import psycopg2


def run(context):
    sql=context['sql'];root=context['root'];prepare=context['prepare']
    proof=context['proof'];stop=context['stop'];start=context['start']
    gid='native_scope_original'; holder=None
    result={'passed':False,'scope':'Production transaction-lifetime native GXACT exclusion only; no vote, Raft durability, VACU business or power-loss acceptance.','queries':[]}
    context['result']['prepared_scope']=result

    def save(): (root/'prepared-scope-result.json').write_text(json.dumps(result,indent=2))

    def query(connection,statement,parameters=None,reject=None):
        record={'sql':statement,'parameters':parameters};result['queries'].append(record)
        try:
            with connection.cursor() as cursor:
                cursor.execute(statement,parameters)
                rows=cursor.fetchall() if cursor.description else None
                record['rows']=rows;save();assert reject is None
                return rows
        except psycopg2.Error as error:
            record.update(error=str(error),sqlstate=error.pgcode);save()
            if reject: assert error.pgcode==reject,(error.pgcode,reject,str(error));return None
            raise

    def connect():
        connection=psycopg2.connect(host='127.0.0.1',port=19421,user='postgres',dbname='postgres',
                                    application_name='native-scope-verifier',connect_timeout=2)
        connection.autocommit=True
        assert query(connection,"SELECT current_setting('data_directory')")[0][0]==str(context['data'])
        return connection

    def begin_scope(connection,original=gid):
        query(connection,'BEGIN')
        value=query(connection,'SELECT partdist.native_prepared_scope_proof(%s)',(original,))[0][0]
        assert value['scope_held'] and not value['authorizes_vote']
        assert query(connection,'SELECT partdist.native_prepared_scope_held(%s,%s)',
                     (original,value['full_xid']))==[(True,)]
        return value

    def blocked(original=gid):
        for action in ['COMMIT','ROLLBACK']:
            reply=sql(action+" PREPARED '"+original+"'",check=False)
            assert reply.returncode!=0 and 'busy' in reply.stderr.lower(),reply.stderr

    try:
        sql("CREATE FUNCTION public.error_native_scope(text) RETURNS boolean LANGUAGE C STRICT AS '%s','test_native_prepared_scope_error'; "
            "CREATE FUNCTION public.decline_native_scope(text) RETURNS boolean LANGUAGE C STRICT AS '%s','test_native_prepared_scope_decline'" %
            (root/'native_observer.so',root/'native_observer.so'),'scope-install-observers')
        status=json.loads(sql('SELECT partdist.driver_protocol_status()','scope-protocol-status').stdout)
        assert status['native_prepared_scope_ready'] and not status['driver_prepare_ready']
        prepare(gid,401);original=proof(gid,'scope-original')
        holder=connect()
        query(holder,'SELECT partdist.native_prepared_scope_proof(%s)',(gid,),reject='25001')
        current=begin_scope(holder);assert current['digest']==original['digest']
        assert query(holder,'SELECT partdist.native_prepared_scope_held(%s,%s)',
                     (gid,str(int(current['full_xid'])+1)))==[(False,)]
        assert query(holder,'SELECT partdist.native_prepared_scope_held(%s,%s)',
                     ('different_original_gid',current['full_xid']))==[(False,)]
        # The SELECT has returned and the holder is idle in a transaction.
        # Both native finish directions must still be excluded.
        blocked()
        query(holder,'SELECT 1');blocked()
        query(holder,'COMMIT')
        assert query(holder,'SELECT partdist.native_prepared_scope_held(%s,%s)',(gid,current['full_xid']))==[(False,)]
        assert proof(gid,'scope-after-verifier-commit')['digest']==original['digest']
        current=begin_scope(holder);blocked();query(holder,'ROLLBACK')
        assert proof(gid,'scope-after-verifier-rollback')['digest']==original['digest']

        # Reentrancy error caught in a child transaction cannot revoke the
        # original top-level hold, and no new hold may originate in a child.
        current=begin_scope(holder);query(holder,'SAVEPOINT child')
        query(holder,'SELECT partdist.native_prepared_proof(%s)',(gid,),reject='25001')
        query(holder,'ROLLBACK TO SAVEPOINT child')
        assert query(holder,'SELECT partdist.native_prepared_scope_held(%s,%s)',(gid,current['full_xid']))==[(True,)]
        blocked();query(holder,'ROLLBACK')
        query(holder,'BEGIN');query(holder,'SAVEPOINT child')
        query(holder,'SELECT partdist.native_prepared_scope_proof(%s)',(gid,),reject='25001')
        query(holder,'ROLLBACK')
        begin_scope(holder)
        query(holder,"PREPARE TRANSACTION 'verifier_must_not_prepare'",reject='55000')
        query(holder,'ROLLBACK')
        assert sql("SELECT count(*) FROM pg_prepared_xacts WHERE gid='verifier_must_not_prepare'",'scope-no-verifier-prepare').stdout.strip()=='0'
        assert proof(gid,'scope-after-forbidden-prepare')['digest']==original['digest']

        query(holder,'BEGIN')
        assert query(holder,'SELECT public.decline_native_scope(%s)',(gid,))==[(False,)]
        assert query(holder,'SELECT partdist.native_prepared_scope_held(%s,%s)',(gid,current['full_xid']))==[(False,)]
        query(holder,'SELECT partdist.native_prepared_proof(%s)',(gid,));query(holder,'COMMIT')
        query(holder,'BEGIN');query(holder,'SELECT public.error_native_scope(%s)',(gid,),reject='XX000')
        query(holder,'ROLLBACK')
        assert proof(gid,'scope-after-observer-error')['digest']==original['digest']
        for wrong in ['0','01','+3','18446744073709551616','3 trailing']:
            query(holder,'SELECT partdist.native_prepared_scope_held(%s,%s)',(gid,wrong),reject='22023')

        begin_scope(holder);blocked();holder.close();holder=None
        assert proof(gid,'scope-after-disconnect')['digest']==original['digest']
        holder=connect();begin_scope(holder)
        pid=query(holder,'SELECT pg_backend_pid()')[0][0]
        assert sql('SELECT pg_terminate_backend(%d)'%pid,'scope-terminate-verifier').stdout.strip()=='t'
        holder.close();holder=None
        assert proof(gid,'scope-after-verifier-terminate')['digest']==original['digest']

        holder=connect();begin_scope(holder)
        stop('scope-stop-with-live-verifier');holder.close();holder=None
        start('scope-normal-restart')
        assert proof(gid,'scope-after-normal-restart')['digest']==original['digest']
        holder=connect();begin_scope(holder)
        pid=query(holder,'SELECT pg_backend_pid()')[0][0]
        result['process_crash']={'kind':'SIGKILL of exact isolated verifier backend; PostgreSQL crash recovery, not power loss','pid':pid};save()
        os.kill(pid,signal.SIGKILL);holder.close();holder=None
        for attempt in range(160):
            try: holder=connect();break
            except psycopg2.Error: time.sleep(.05)
        assert holder is not None,'isolated PostgreSQL did not complete backend crash recovery'
        assert proof(gid,'scope-after-verifier-process-crash')['digest']==original['digest']
        begin_scope(holder);blocked();query(holder,'ROLLBACK');holder.close();holder=None
        sql("COMMIT PREPARED '%s'"%gid,'scope-complete-original')
        assert sql('SELECT count(*) FROM public.native_proof_rows WHERE id=401','scope-original-business-result').stdout.strip()=='1'
        result['generic_scope_passed']=True

        # Original driver manifest is observed and held through the same
        # production API. Record registration here is an explicit storage
        # fixture, not consensus-authorized DtxDriverSealEnter admission.
        from test_native_driver_seal import _frame
        sid=int(sql('SELECT system_identifier FROM pg_control_system()').stdout.strip())
        database=int(sql('SELECT oid FROM pg_database WHERE datname=current_database()').stdout.strip())
        driver_gid='shardpg_fc_91_11_1';frame=_frame(sid,database,driver_gid.encode(),gxid=91)
        seal=hashlib.sha256(frame).hexdigest()
        if not context['args'].driver_seal:
            sql("CREATE FUNCTION public.record_driver_frame(bytea,integer,integer) RETURNS void LANGUAGE C STRICT AS '%s','test_native_driver_record'"%(root/'native_observer.so'),'scope-install-driver-fixture')
        sql("BEGIN; SELECT public.record_driver_frame(decode('%s','hex'),1,2); INSERT INTO public.native_proof_rows VALUES(402); PREPARE TRANSACTION '%s'"%(frame.hex(),driver_gid),'scope-prepare-driver')
        holder=connect();query(holder,'BEGIN')
        query(holder,"SELECT partdist.native_prepared_driver_scope_proof(%s,decode(%s,'hex'))",(driver_gid,'00'*32),reject='55000')
        query(holder,'ROLLBACK');query(holder,'BEGIN')
        driver=query(holder,"SELECT partdist.native_prepared_driver_scope_proof(%s,decode(%s,'hex'))",(driver_gid,seal))[0][0]
        assert driver['scope_held'] and not driver['authorizes_vote'] and driver['manifest_frame']==frame.hex()
        assert query(holder,'SELECT partdist.native_prepared_scope_held(%s,%s)',(driver_gid,driver['native']['full_xid']))==[(True,)]
        blocked(driver_gid);query(holder,'COMMIT');holder.close();holder=None
        sql("ROLLBACK PREPARED '%s'"%driver_gid,'scope-rollback-original-driver')
        assert sql('SELECT count(*) FROM public.native_proof_rows WHERE id=402','scope-driver-rollback-result').stdout.strip()=='0'
        assert sql('SELECT count(*) FROM pg_prepared_xacts','scope-no-prepared-left').stdout.strip()=='0'
        result.update(passed=True,driver_scope_passed=True,original=original,driver=driver,
                      native_prepared_vote_accepted=False,driver_prepare_ready=False)
    finally:
        if holder is not None: holder.close()
        save()
