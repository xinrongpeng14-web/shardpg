"""Original non-driver native manifest readback and retained GXACT scope.

Only native PG storage is exercised. The existing resource-record fixture
refuses to replace a production hook; no RNI, group, vote or seal authority
is fabricated. Actual worker seal adoption and consensus remain unaccepted.
"""
import hashlib
import json
import time

import psycopg2

from test_native_driver_seal import _frame


def run(context):
    sql=context['sql'];root=context['root'];stop=context['stop'];start=context['start']
    result={'passed':False,'scope':'Original non-driver native image/branch selection and retained GXACT only; no business/consensus-authorized preparation.','queries':[]}
    context['result']['prepared_branch']=result
    holder=None
    gid='shardpg_fc_81_11_2'

    def save(): (root/'prepared-branch-result.json').write_text(json.dumps(result,indent=2))

    def query(statement,parameters=None,reject=None):
        item={'sql':statement,'parameters':parameters};result['queries'].append(item)
        try:
            with holder.cursor() as cursor:
                cursor.execute(statement,parameters);rows=cursor.fetchall() if cursor.description else None
                item['rows']=rows;save();assert reject is None
                return rows
        except psycopg2.Error as error:
            item.update(sqlstate=error.pgcode,error=str(error));save()
            if reject: assert error.pgcode==reject,(reject,error.pgcode,str(error));return None
            raise

    def prepare(frame,row):
        sql("BEGIN; SELECT public.record_driver_frame(decode('%s','hex'),1,2); INSERT INTO public.native_branch_rows VALUES(%d); PREPARE TRANSACTION '%s'"%(frame.hex(),row,gid))

    def read(name):
        observed=json.loads(sql("SELECT partdist.native_prepared_branch_proof('%s',decode('%s','hex'))"%(gid,seal),name).stdout)
        branch=observed['manifest']['participants'][observed['branch_index']]
        assert observed['branch_index']==1 and not branch['is_driver'] and not observed['authorizes_vote']
        assert branch['system_id']==sid and branch['database_oid']==database and branch['gid']==gid
        assert observed['manifest']['driver_system_id']==22 and observed['manifest_frame']==frame.hex()
        return observed

    try:
        if not context['args'].driver_seal:
            sql("CREATE FUNCTION public.record_driver_frame(bytea,integer,integer) RETURNS void LANGUAGE C STRICT AS '%s','test_native_driver_record'"%(root/'native_observer.so'),'branch-install-fixture')
        sql('CREATE TABLE public.native_branch_rows(id integer PRIMARY KEY)','branch-table')
        sid=int(sql('SELECT system_identifier FROM pg_control_system()').stdout.strip())
        database=int(sql('SELECT oid FROM pg_database WHERE datname=current_database()').stdout.strip())
        frame=_frame(22,database,remote_system=sid,remote_gid=gid.encode())
        seal=hashlib.sha256(frame).hexdigest();prepare(frame,1)
        wal=read('branch-original-wal');assert wal['native']['source']=='pg_wal'
        # The original driver-only contract must not silently accept a peer.
        rejected=sql("SELECT partdist.native_prepared_driver_proof('%s',decode('%s','hex'))"%(gid,seal),'branch-driver-only-refusal',check=False)
        assert rejected.returncode!=0 and 'branch role or identity' in rejected.stderr
        sql('CHECKPOINT','branch-checkpoint');checkpoint=read('branch-original-file')
        assert checkpoint['native']['source']=='pg_twophase' and checkpoint['native']['digest']==wal['native']['digest']
        stop('branch-stop');start('branch-restart');restarted=read('branch-original-restarted')
        assert restarted['native']['digest']==wal['native']['digest']
        holder=psycopg2.connect(host='127.0.0.1',port=19421,user='postgres',dbname='postgres');holder.autocommit=True
        query('SELECT partdist.native_prepared_branch_scope_proof(%s,decode(%s,\'hex\'))',(gid,seal),reject='25001')
        query('BEGIN READ ONLY')
        held=query("SELECT partdist.native_prepared_branch_scope_proof(%s,decode(%s,'hex'))",(gid,seal))[0][0]
        assert held['branch_index']==1 and held['scope_held'] and not held['authorizes_vote']
        assert held['native']['digest']==wal['native']['digest']
        assert query('SELECT partdist.native_prepared_scope_held(%s,%s)',(gid,held['native']['full_xid']))==[(True,)]
        for action in ['COMMIT','ROLLBACK']:
            reply=sql(action+" PREPARED '%s'"%gid,check=False)
            assert reply.returncode!=0 and 'busy' in reply.stderr.lower()
        query('COMMIT')
        assert query('SELECT partdist.native_prepared_scope_held(%s,%s)',(gid,held['native']['full_xid']))==[(False,)]
        query('BEGIN READ ONLY')
        query("SELECT partdist.native_prepared_branch_scope_proof(%s,decode(%s,'hex'))",(gid,'00'*32),reject='55000')
        query('ROLLBACK')
        assert query('SELECT partdist.native_prepared_scope_held(%s,%s)',(gid,held['native']['full_xid']))==[(False,)]
        holder.close();holder=None
        sql("COMMIT PREPARED '%s'"%gid,'branch-complete-native-original')
        assert sql('SELECT array_agg(id ORDER BY id) FROM public.native_branch_rows','branch-native-row-result').stdout.strip()=='{1}'
        refused=[]
        for label,bad in [
            ('wrong-system',_frame(22,database,remote_system=sid+1,remote_gid=gid.encode())),
            ('wrong-database',_frame(22,database,remote_system=sid,remote_gid=gid.encode(),remote_database=database+1)),
            ('wrong-gid',_frame(22,database,remote_system=sid,remote_gid=b'shardpg_fc_81_11_3')),
            ('wrong-global-transaction',_frame(22,database,gxid=82,remote_system=sid,remote_gid=gid.encode())),
            ('duplicate-local-identity',_frame(22,database,remote_system=sid,remote_gid=gid.encode(),duplicate_remote=True))]:
            prepare(bad,2)
            reply=sql("SELECT partdist.native_prepared_branch_proof('%s')"%gid,'branch-refuse-'+label,check=False)
            assert reply.returncode!=0,(label,reply.stdout);refused.append(label)
            sql("ROLLBACK PREPARED '%s'"%gid,'branch-clean-'+label)
        assert sql('SELECT count(*) FROM pg_prepared_xacts','branch-no-prepared-left').stdout.strip()=='0'
        assert sql('SELECT array_agg(id ORDER BY id) FROM public.native_branch_rows','branch-final-native-data').stdout.strip()=='{1}'
        result.update(passed=True,wal=wal,checkpoint=checkpoint,restart=restarted,held=held,refused=refused,
                      driver_only_contract_preserved=True,consensus_vote_accepted=False,driver_prepare_ready=False)
    finally:
        if holder is not None: holder.close()
        save()
