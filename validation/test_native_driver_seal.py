"""Real PG two-phase storage/readback of the production driver manifest.

Invoked by test_native_prepared_image.py. A test-only AtPrepare hook writes
typed fixture records; it refuses to override a production prepare hook.
No committed Raft seal, RNI, vote or capability is fabricated. This does not
exercise the still-unconnected production seal admission or driver decision.
"""
import hashlib
import json
import os
from pathlib import Path
import signal
import struct
import time


def _crc(data):
    n=0xffffffff
    for b in data:
        n ^= b
        for _ in range(8): n=(n>>1)^(0x82f63b78 if n&1 else 0)
    return n^0xffffffff


def _u16(n): return struct.pack('>H',n)
def _u32(n): return struct.pack('>I',n)
def _u64(n): return struct.pack('>Q',n)


def _frame(sid, db, gid=b'shardpg_fc_81_11_1', gxid=81, coord=11,
           remote_system=22,remote_gid=b'remote_branch',remote_database=None,duplicate_remote=False):
    def branch(node, system, name, shards, kind, flags):
        return (_u32(node)+_u64(system)+bytes([node+3])*16+_u32(db)+bytes([kind,flags])+
                _u16(len(shards))+_u16(len(name))+name+b''.join(_u64(s) for s in shards))
    # The original local transaction owns ordinary PG changes. Its remote
    # coordinator shard/branch are manifest format fixtures, not real voters.
    b1=branch(1,sid,gid,[],4,3)
    remote_database=db if remote_database is None else remote_database
    # Per-node database OIDs may legitimately differ. Use a separate helper
    # only for this local native-image fixture, never a Raft admission proof.
    b2=(_u32(2)+_u64(remote_system)+bytes([5])*16+_u32(remote_database)+bytes([1,0])+
        _u16(1)+_u16(len(remote_gid))+remote_gid+_u64(11))
    b3=b''
    if duplicate_remote:
        b3=(_u32(3)+_u64(remote_system)+bytes([6])*16+_u32(remote_database)+bytes([1,0])+
            _u16(1)+_u16(len(remote_gid))+remote_gid+_u64(12))
    wire=bytearray(b'DTS1'+bytes([1,7])+bytes(10)+bytes([1])*16+bytes([2])*16+
                   _u64(coord)+_u64(3)+_u64(gxid)+bytes([3])*16+_u32(1)+_u64(sid)+
                   bytes([4])*16+_u32(db)+_u16(len(gid))+_u16(3 if duplicate_remote else 2)+gid+b1+b2+b3)
    wire[8:12]=_u32(len(wire)); wire[12:16]=_u32(_crc(wire))
    return bytes(wire)


def run_scope_binding(context):
    """Regression: a matching GID string cannot attest a different GXID."""
    sql=context['sql'];gid='shardpg_fc_81_11_1'
    sid=int(sql('SELECT system_identifier FROM pg_control_system()').stdout.strip())
    db=int(sql('SELECT oid FROM pg_database WHERE datname=current_database()').stdout.strip())
    bad=_frame(sid,db,gxid=82)
    sql("BEGIN; SELECT public.record_driver_frame(decode('%s','hex'),1,2); PREPARE TRANSACTION '%s'" % (bad.hex(),gid),'scope-prepare')
    try:
        reply=sql("SELECT partdist.native_prepared_driver_proof('%s')" % gid,'scope-proof',check=False)
        assert reply.returncode!=0,'native driver proof accepted a manifest GXID different from its original GID'
        context['result']['gid_scope_refused']=True
    finally:
        sql("ROLLBACK PREPARED '%s'" % gid,'scope-clean')


def run_ddl(context):
    """Cover native relation/statistics/invalidation arrays and subxacts."""
    sql=context['sql']; stop=context['stop'];start=context['start']
    sid=int(sql('SELECT system_identifier FROM pg_control_system()').stdout.strip())
    db=int(sql('SELECT oid FROM pg_database WHERE datname=current_database()').stdout.strip())
    gid='shardpg_fc_81_11_2'; wire=_frame(sid,db,gid.encode());seal=hashlib.sha256(wire).hexdigest()
    sql('CREATE TABLE public.seal_drop_me(id integer)','ddl-before')
    sql("BEGIN; SELECT public.record_driver_frame(decode('%s','hex'),1,2); "
        "DROP TABLE public.seal_drop_me; CREATE TABLE public.seal_created(id integer PRIMARY KEY); "
        "INSERT INTO public.seal_created VALUES(1); SAVEPOINT native_child; "
        "INSERT INTO public.seal_created VALUES(2); RELEASE SAVEPOINT native_child; "
        "PREPARE TRANSACTION '%s'" % (wire.hex(),gid),'ddl-prepare')

    def read(name):
        value=json.loads(sql("SELECT partdist.native_prepared_driver_proof('%s',decode('%s','hex'))" % (gid,seal),name).stdout)
        assert value['manifest_frame']==wire.hex() and value['manifest']['digest']==seal
        return value

    before=read('ddl-wal')
    assert before['native']['source']=='pg_wal'
    sql('CHECKPOINT','ddl-checkpoint'); checkpoint=read('ddl-file')
    assert checkpoint['native']['source']=='pg_twophase'
    assert checkpoint['native']['digest']==before['native']['digest']
    stop('ddl-stop');start('ddl-restart')
    restarted=read('ddl-restarted')
    assert restarted['native']['digest']==before['native']['digest']
    sql("COMMIT PREPARED '%s'" % gid,'ddl-commit')
    assert sql("SELECT to_regclass('public.seal_drop_me') IS NULL",'ddl-drop-result').stdout.strip()=='t'
    assert sql('SELECT array_agg(id ORDER BY id) FROM public.seal_created','ddl-data-result').stdout.strip()=='{1,2}'
    context['result']['driver_ddl']={'passed':True,'scope':'Native DDL/subtransaction preparation image and typed manifest readback, no VACU business acceptance.','wal':before,'checkpoint':checkpoint,'restart':restarted,'rows':[1,2]}


def run(context):
    sql=context['sql']; root=context['root']; data=context['data']
    result=context['result']; stop=context['stop']; start=context['start']
    output={'passed':False,'scope':'Original native PG 2PC manifest storage and production reader only; test-only record registration, no Raft seal producer, voting, business driver or migration acceptance.'}
    result['driver_seal']=output
    try:
        observer=root/'native_observer.so'
        sql("CREATE FUNCTION public.record_driver_frame(bytea,integer,integer) RETURNS void LANGUAGE C STRICT AS '%s','test_native_driver_record'" % observer,'seal-install-fixture')
        sql('CREATE TABLE public.native_driver_rows(id integer PRIMARY KEY)','seal-table')
        sid=int(sql('SELECT system_identifier FROM pg_control_system()','seal-system').stdout.strip())
        db=int(sql('SELECT oid FROM pg_database WHERE datname=current_database()','seal-database').stdout.strip())
        wire=_frame(sid,db); seal=hashlib.sha256(wire).hexdigest()

        def prepare(payload=wire, repeats=1, info=2, row=1):
            r=sql("BEGIN; SELECT public.record_driver_frame(decode('%s','hex'),%d,%d); INSERT INTO public.native_driver_rows VALUES(%d); PREPARE TRANSACTION 'shardpg_fc_81_11_1'" % (payload.hex(),repeats,info,row))
            assert r.returncode==0

        def proof(name, expected=seal):
            expected_sql="decode('%s','hex')" % expected if expected is not None else 'NULL'
            r=sql("SELECT partdist.native_prepared_driver_proof('shardpg_fc_81_11_1',%s)" % expected_sql,name)
            value=json.loads(r.stdout)
            assert value['manifest_frame']==wire.hex()
            assert value['manifest']['digest']==seal and value['native']['authorizes_vote'] is False
            assert value['manifest']['driver_system_id']==sid and value['native']['system_identifier']==str(sid)
            return value

        prepare()
        wal=proof('seal-wal')
        assert wal['native']['source']=='pg_wal'
        wrong=sql("SELECT partdist.native_prepared_driver_proof('shardpg_fc_81_11_1',decode('%s','hex'))" % ('77'*32),'seal-wrong-expected',check=False)
        assert wrong.returncode and 'differs from the original coordinator seal' in wrong.stderr,wrong.stderr
        assert proof('seal-after-wrong')['native']['digest']==wal['native']['digest']
        sql('CHECKPOINT','seal-checkpoint')
        checkpoint=proof('seal-file')
        assert checkpoint['native']['source']=='pg_twophase' and checkpoint['native']['digest']==wal['native']['digest']
        stop('seal-stop-normal');start('seal-restart-normal')
        restarted=proof('seal-after-normal-restart')
        assert restarted['native']['digest']==wal['native']['digest']
        sql("COMMIT PREPARED 'shardpg_fc_81_11_1'",'seal-commit')
        assert sql('SELECT array_agg(id ORDER BY id) FROM public.native_driver_rows','seal-committed-rows').stdout.strip()=='{1}'
        prepare(row=2)
        before=proof('seal-before-crash')
        postmaster=int((data/'postmaster.pid').read_text().splitlines()[0])
        assert postmaster in context['pg_pids']()
        os.kill(postmaster,signal.SIGKILL)
        for _ in range(200):
            context['reap']()
            if not context['pg_pids'](): break
            time.sleep(.05)
        assert not context['pg_pids']()
        (root/'seal-crash.json').write_text(json.dumps({'postmaster':postmaster,'kind':'exact disposable postmaster SIGKILL; not power loss'}))
        start('seal-restart-after-crash')
        recovered=proof('seal-crash-recovered')
        assert recovered['native']['digest']==before['native']['digest']
        sql("ROLLBACK PREPARED 'shardpg_fc_81_11_1'",'seal-rollback-after-crash')
        assert sql('SELECT array_agg(id ORDER BY id) FROM public.native_driver_rows','seal-rollback-rows').stdout.strip()=='{1}'
        # A similarly shaped byte string in another rmgr subtype is not a seal.
        negatives=[('wrong-subtype',wire,1,3,'no original driver participant seal'),
                   ('duplicate',wire,2,2,'duplicate driver seals'),
                   ('wrong-gid',_frame(sid,db,b'shardpg_fc_81_11_2'),1,2,'branch role or identity'),
                   ('wrong-global-tx',_frame(sid,db,gxid=82),1,2,'another global transaction or coordinator'),
                   ('wrong-coordinator',_frame(sid,db,coord=12),1,2,'another global transaction or coordinator'),
                   ('wrong-system',_frame(sid+1,db),1,2,'branch role or identity'),
                   ('wrong-database',_frame(sid,db+1),1,2,'branch role or identity'),
                   ('damaged-manifest',wire[:-1]+bytes([wire[-1]^1]),1,2,'CRC')]
        output['refused']=[]
        for name,payload,repeats,info,message in negatives:
            prepare(payload,repeats,info,row=3)
            r=sql("SELECT partdist.native_prepared_driver_proof('shardpg_fc_81_11_1')",'seal-negative-'+name,check=False)
            assert r.returncode and message.lower() in r.stderr.lower(),(name,r.stderr)
            assert sql("SELECT count(*) FROM pg_prepared_xacts WHERE gid='shardpg_fc_81_11_1'").stdout.strip()=='1'
            # A failed driver observation must not poison the existing generic
            # image API or complete/delete the original native preparation.
            context['proof']('shardpg_fc_81_11_1','seal-generic-after-'+name)
            sql("ROLLBACK PREPARED 'shardpg_fc_81_11_1'",'seal-clean-'+name)
            output['refused'].append(name)
        assert sql('SELECT count(*) FROM pg_prepared_xacts','seal-no-prepared-left').stdout.strip()=='0'
        status=json.loads(sql('SELECT partdist.driver_protocol_status()','seal-driver-still-closed').stdout)
        assert status['driver_prepare_ready'] is False
        output.update(passed=True,wal=wal,checkpoint=checkpoint,normal_restart=restarted,
                      crash_recovery=recovered,source_manifests_identical=True,
                      production_seal_admission_tested=False,driver_prepare_ready=False)
        run_ddl(context)
    finally:
        (root/'driver-seal-result.json').write_text(json.dumps(output,indent=2))
