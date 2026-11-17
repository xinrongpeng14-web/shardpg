"""Compile both production modules and test driver replay transitions in PG.

Only the designated disposable container is permitted. This tests the real
decoder and projection transition function, not Raft acknowledgements or the
still-unavailable business driver. No group, vote, placement or progress is
manufactured in the cluster catalogs.
"""
import argparse
import ctypes
import hashlib
import json
import os
from pathlib import Path
import pwd
import re
import shutil
import socket
import struct
import subprocess
import time
import traceback

import psycopg2

parser = argparse.ArgumentParser()
parser.add_argument('--run', required=True)
parser.add_argument('--reuse-build')
parser.add_argument('--kernel-build',default='driver-kernel-r2')
parser.add_argument('--citus-build',default='driver-citus-r3')
args = parser.parse_args()
assert re.fullmatch(r'driver-replay-r[0-9]+', args.run)
assert args.reuse_build is None or re.fullmatch(r'driver-replay-r[0-9]+',args.reuse_build)
assert re.fullmatch(r'driver-kernel-r[0-9]+',args.kernel_build)
assert re.fullmatch(r'driver-citus-r[0-9]+',args.citus_build)
assert socket.gethostname() == '118ac2a4668c'
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0
base = Path('/work/scale-e2e-v8/normal-current-afa936b')
prefix = base/args.kernel_build/'install'
citus = base/args.citus_build
assert json.loads((citus/'status.json').read_text())['stage'] == 'complete'
cm = json.loads((citus/'manifest.json').read_text())
citus_lib = Path(cm['citus_library']).parent
citus_prefix=Path(cm['pg_config']).parent.parent
citus_headers = citus/'stage'/str(citus_prefix/'include/postgresql/server').lstrip('/')
root = base/args.run
assert not root.exists()


def processes():
    result = {'postgres': [], 'zombies': []}
    for p in Path('/proc').glob('[0-9]*/status'):
        try:
            text = p.read_text(); comm = (p.parent/'comm').read_text().strip()
        except FileNotFoundError: continue
        if comm == 'postgres': result['postgres'].append(int(p.parent.name))
        if 'State:\tZ' in text: result['zombies'].append(int(p.parent.name))
    return result


assert not any(processes().values()), processes()
root.mkdir(); (root/'source').mkdir()
result = {'passed': False, 'scope': 'Production decoder/state transitions and fresh extension install in real PG; no positive committed-RDL/ParWAL replay, quorum, business, migration or power-loss claim.', 'commands': [], 'queries': [], 'checks': []}
started = False
data = root/'data'


def save(): (root/'result.json').write_text(json.dumps(result, indent=2))


def run(command, name, user=False, check=True, timeout=180):
    command = list(map(str, command))
    if user: command = ['runuser', '-u', 'postgres', '--']+command
    r = subprocess.run(command, capture_output=True, text=True, timeout=timeout)
    (root/(name+'.stdout')).write_text(r.stdout); (root/(name+'.stderr')).write_text(r.stderr)
    result['commands'].append({'name': name, 'command': command, 'code': r.returncode}); save()
    if check: assert r.returncode == 0, (name, r.stderr[-3500:])
    return r


def sql(statement, parameters=None, reject=None):
    item = {'sql': statement, 'parameters': parameters}
    result['queries'].append(item)
    try:
        with connection.cursor() as c:
            c.execute(statement, parameters)
            rows = c.fetchall() if c.description else None
            item['rows'] = rows; save()
            assert reject is None, ('expected rejection', reject)
            return rows
    except psycopg2.Error as e:
        item['error'] = str(e); item['sqlstate'] = e.pgcode; save()
        if reject: assert e.pgcode == reject, (reject, e.pgcode, str(e)); return None
        raise


def crc(data):
    value = 0xffffffff
    for b in data:
        value ^= b
        for _ in range(8): value = (value >> 1) ^ (0x82f63b78 if value & 1 else 0)
    return value ^ 0xffffffff


def u16(n): return struct.pack('>H', n)
def u32(n): return struct.pack('>I', n)
def u64(n): return struct.pack('>Q', n)


def branch(node, gid, shards, driver=False):
    return (u32(node)+u64(node*11)+bytes([node+3])*16+u32(5)+bytes([1, 3 if driver else 0])+
            u16(len(shards))+u16(len(gid))+gid+b''.join(u64(n) for n in shards))


def frame(kind, branches, tail=b'', xid=81, request=3, coord=11):
    gid = b'driver'
    wire = bytearray(b'DTS1'+bytes([1, kind])+bytes(10)+bytes([1])*16+bytes([2])*16+
                     u64(coord)+u64(3)+u64(xid)+bytes([request])*16+u32(1)+u64(11)+
                     bytes([4])*16+u32(5)+u16(len(gid))+u16(len(branches))+gid)
    if kind != 7: wire.extend(tail[:32]); tail = tail[32:]
    wire.extend(b''.join(branches)); wire.extend(tail)
    wire[8:12] = u32(len(wire)); wire[12:16] = u32(crc(wire))
    return bytes(wire)


def step(state, wire, plsn, reject=None):
    rows = sql('SELECT partdist.dtx_driver_transition(%s::jsonb,decode(%s,\'hex\'),%s)',
               (json.dumps(state) if state is not None else None, wire.hex(), plsn), reject)
    return rows[0][0] if rows else None


try:
    # Preload and SQL extension loading must name the same Citus libraries.
    # Absolute staging paths plus SQL's $libdir would load a second columnar
    # binary and redefine its GUCs. Only this new private prefix is changed.
    for library in citus_lib.glob('citus*.so'):
        shutil.copy2(library,prefix/'lib/postgresql'/library.name)
    staged_share=citus/'stage'/str(citus_prefix/'share/postgresql/extension').lstrip('/')
    assert (staged_share/'citus.control').exists(),staged_share
    for file in staged_share.glob('citus*'):
        if file.is_file(): shutil.copy2(file,prefix/'share/postgresql/extension'/file.name)
    citus_lib=prefix/'lib/postgresql'
    sources = {}
    for name in ['pg-partdist-src', 'pg-raft-src']:
        source = root/'source'/name
        changed_c=[]
        if args.reuse_build:
            previous=base/args.reuse_build
            prior=json.loads((previous/'result.json').read_text())
            assert prior['passed']
            # Preserve the prior tree. Reuse its unchanged objects only with
            # identical headers/Makefiles; changed C inputs are rebuilt here.
            for file in Path('/source',name).rglob('*'):
                if file.is_file() and (file.suffix in ('.c','.h') or file.name=='Makefile'):
                    counterpart=previous/'source'/name/file.relative_to(Path('/source',name))
                    if file.read_bytes()!=counterpart.read_bytes():
                        assert file.suffix=='.c', 'Header/Makefile change requires a fresh full build: '+str(file)
                        changed_c.append(file)
            shutil.copytree(previous/'source'/name,source)
            for file in changed_c:
                shutil.copy2(file,source/file.relative_to(Path('/source',name)))
            for file in Path('/source',name).rglob('*.sql'):
                destination=source/file.relative_to(Path('/source',name))
                destination.parent.mkdir(parents=True,exist_ok=True); shutil.copy2(file,destination)
            lib=prefix/'lib/postgresql'/('pg_partdist.so' if name=='pg-partdist-src' else 'pg_raft.so')
            artifact=source/lib.name
            assert hashlib.sha256(artifact.read_bytes()).hexdigest()==prior['artifacts'][str(lib)]
            shutil.copy2(artifact,lib)
        else:
            shutil.copytree('/source/'+name, source,
                            ignore=shutil.ignore_patterns('*.o','*.so','*.bc','.git','__pycache__'))
        cpp = '-I'+str(source/'include')+' -I'+str(root/'source/pg-partdist-src/include')+' -I'+str(citus_headers)+' -I'+str(prefix/'include')
        if not args.reuse_build or changed_c:
            run(['nice','-n','10','make','-C',source,'-j2','PG_CONFIG='+str(prefix/'bin/pg_config'),'PG_CPPFLAGS='+cpp], name+'-build', timeout=1200)
            diagnostics = (root/(name+'-build.stderr')).read_text()
            critical_warnings = (
                '-Wint-conversion', '-Wincompatible-pointer-types',
                '-Wimplicit-function-declaration', '-Wreturn-type', '-Wformat]')
            assert not any(warning in diagnostics for warning in critical_warnings), diagnostics
        run(['make','-C',source,'PG_CONFIG='+str(prefix/'bin/pg_config'),'install'], name+'-private-install')
        sources[name] = source
    result['source_sha256'] = {str(p.relative_to(root/'source')):hashlib.sha256(p.read_bytes()).hexdigest()
        for name,source in sources.items() for p in source.rglob('*')
        if p.is_file() and (p.suffix in ('.c','.h','.sql') or p.name=='Makefile')}
    result['artifacts'] = {str(p):hashlib.sha256(p.read_bytes()).hexdigest()
        for p in [prefix/'bin/postgres',prefix/'lib/postgresql/pg_partdist.so',prefix/'lib/postgresql/pg_raft.so',citus_lib/'citus.so']}
    account = pwd.getpwnam('postgres')
    data.mkdir(); os.chown(data, account.pw_uid, account.pw_gid)
    log = root/'server.log'; log.touch(); os.chown(log, account.pw_uid, account.pw_gid)
    run([prefix/'bin/initdb','-D',data,'-A','trust','--locale=C','--no-instructions'],'initdb',user=True)
    with (data/'postgresql.conf').open('a') as f:
        f.write("\nport=19422\nlisten_addresses='127.0.0.1'\nshared_preload_libraries='citus'\nfsync=on\nmax_prepared_transactions=32\n")
    run([prefix/'bin/pg_ctl','-D',data,'-l',log,'-w','-t','30','start'],'start',user=True); started=True
    connection = psycopg2.connect(host='127.0.0.1',port=19422,user='postgres',dbname='postgres')
    connection.autocommit = True
    sql('CREATE EXTENSION citus; CREATE EXTENSION pg_partdist; CREATE EXTENSION pg_raft')
    result['checks'].append('fresh complete extension installation')
    history_observer = root/'control-history-observer.so'
    run(['gcc','-shared','-fPIC','-g','-O0','-Wall','-Werror',
         '-I'+str(prefix/'include/postgresql/server'),
         '-I'+str(prefix/'include/postgresql/internal'),
         '-I'+str(sources['pg-raft-src']/'include'),
         '/source/validation/control_history_observer.c',
         sources['pg-raft-src']/'src/raft_control_data_history.c','-o',history_observer],
        'control-history-observer-build')
    sql("CREATE FUNCTION public.shardpg_test_control_reference(text,text,integer) RETURNS jsonb "
        "AS %s,'shardpg_test_control_reference' LANGUAGE C STRICT VOLATILE",(str(history_observer),))
    history_cases = [
        ('OP_NOOP','{}',83,True,False),
        ('OP_CONFIG','opaque-existing-native-configuration',83,True,False),
        ('OP_UNKNOWN','{}',83,False,False),
        ('OP_PARWAL','{}',83,False,False),
        ('OP_GROUP_ALLOCATE','{"placement_node":2}',83,True,False),
        ('OP_GROUP_ALLOCATE','{"placement_node":"83"}',83,True,True),
        ('OP_GROUP_ALLOCATE','{"placement_node":65534}',65534,True,True),
        ('OP_GROUP_ALLOCATE','{}',83,False,False),
        ('OP_GROUP_ALLOCATE','{"placement_node":null}',83,False,False),
        ('OP_GROUP_ALLOCATE','{"placement_node":true}',83,False,False),
        ('OP_GROUP_ALLOCATE','{"placement_node":"083"}',83,False,False),
        ('OP_GROUP_ALLOCATE','{"placement_node":0}',83,False,False),
        ('OP_GROUP_ALLOCATE','{"placement_node":65535}',83,False,False),
        ('OP_GROUP_ALLOCATE','{"placement_node":-1}',83,False,False),
        ('OP_GROUP_ALLOCATE','{"placement_node":1.5}',83,False,False),
        ('OP_GROUP_ALLOCATE','{"placement_node":',83,False,False),
        ('OP_GROUP_ALLOCATE','[]',83,False,False),
        ('OP_GROUP_ALLOCATE','null',83,False,False),
        ('OP_PARTITION_PRIMARY','{"primary_node":83,"old_primary_node":2,"secondary_nodes":[3]}',83,True,True),
        ('OP_PARTITION_PRIMARY','{"primary_node":2,"old_primary_node":83,"secondary_nodes":[]}',83,True,True),
        ('OP_PARTITION_PRIMARY','{"primary_node":2,"secondary_nodes":[3,"83"]}',83,True,True),
        ('OP_PARTITION_PRIMARY','{"primary_node":2,"old_primary_node":0}',83,True,False),
        ('OP_PARTITION_PRIMARY','{"secondary_nodes":[2]}',83,False,False),
        ('OP_PARTITION_PRIMARY','{"primary_node":2,"secondary_nodes":"83"}',83,False,False),
        ('OP_PARTITION_PRIMARY','{"primary_node":83,"secondary_nodes":[true]}',83,False,False),
        ('OP_PARTITION_SECONDARIES','{"secondary_nodes":[83]}',83,True,True),
        ('OP_PARTITION_SECONDARIES','{"secondary_nodes":[2,3]}',83,True,False),
        ('OP_PARTITION_SECONDARIES','{"primary_node":83,"secondary_nodes":[],"config_generation":1}',83,True,True),
        ('OP_PARTITION_SECONDARIES','{"secondary_nodes":[],"config_generation":1}',83,False,False),
        ('OP_PARTITION_SECONDARIES','{}',83,False,False),
        ('OP_PARTITION_PRIMARY_BATCH','{"pp":[[11,2,1,0,[3]],[12,83,1,2,[]]]}',83,True,True),
        ('OP_PARTITION_PRIMARY_BATCH','{"pp":[[11,2,1,83,[]]]}',83,True,True),
        ('OP_PARTITION_PRIMARY_BATCH','{"pp":[[11,2,1,0,[83]]]}',83,True,True),
        ('OP_PARTITION_PRIMARY_BATCH','{"pp":[[11,2,1,null,null]]}',83,True,False),
        ('OP_PARTITION_PRIMARY_BATCH','{"pp":[[11,2,1,0,[]]]}',83,True,False),
        ('OP_PARTITION_PRIMARY_BATCH','{"pp":[]}',83,True,False),
        ('OP_PARTITION_PRIMARY_BATCH','{"pp":[[11,2,1,0]]}',83,False,False),
        ('OP_PARTITION_PRIMARY_BATCH','{"pp":[false]}',83,False,False),
        ('OP_PARTITION_PRIMARY_BATCH','{"pp":{}}',83,False,False),
        ('OP_PARTITION_PRIMARY_BATCH','{}',83,False,False),
        ('OP_NOOP','{}',0,False,False),
        ('OP_NOOP','{}',-1,False,False),
        ('OP_NOOP','{}',65535,False,False),
    ]
    for op,payload,target,valid,hit in history_cases:
        assert sql('SELECT public.shardpg_test_control_reference(%s,%s,%s)',
                   (op,payload,target))==[({'valid':valid,'referenced':hit},)]
    result['checks'].append('unchanged production control-history parser source: malformed, legacy and versioned routes')
    assert sql('SELECT partdist.node_recovery_ready()')==[(False,)]
    for oid in [0,1,5,999999]:
        classification=sql('SELECT partdist.pg_raft_citus_database_state(%s::oid)',(oid,))[0][0]
        assert classification=={'state':-1,'binding':None,'classification_only':True,'creation_authorized':False}
    sql('SELECT partdist.dtx_branch_inventory()',reject='55000')
    sql('BEGIN');sql('SELECT partdist.dtx_branch_inventory()',reject='55000');sql('ROLLBACK')
    b1=branch(1,b'driver',[11,12],True); b2=branch(2,b'branch',[13])
    prepare=frame(7,[b1,b2]); seal=hashlib.sha256(prepare).digest()
    vote1=frame(8,[b1],seal+u64((7<<32)|420)+bytes([7])*32)
    vote2=frame(8,[b2],seal+u64((8<<32)|421)+bytes([8])*32)
    choice=frame(9,[],seal)
    commit=frame(10,[],seal+bytes([1])+bytes(7)+u64(42))
    abort=frame(10,[],seal+bytes([2])+bytes(7)+u64(0))
    s0=step(None,prepare,1)
    step({'manifest_frame':prepare.hex()},prepare,2,'XX001')
    changed_state=dict(s0);changed_state['manifest']=dict(s0['manifest'],gxid=82)
    step(changed_state,vote1,2,'XX001')
    assert step(s0,prepare,2)==s0
    step(None,vote1,2,'XX001'); step(s0,choice,2,'XX001'); step(s0,commit,2,'XX001')
    s1=step(s0,vote1,2); assert step(s1,vote1,3)==s1
    assert s1['votes']['0']['native_xid']==(7<<32)|420
    step(s1,choice,3,'XX001')
    s2=step(s1,vote2,3); s3=step(s2,choice,4); final=step(s3,commit,5)
    assert final['terminal']['commit_ts']==42 and final['terminal']['verdict']==1
    assert step(final,commit,6)==final and step(final,choice,6)==final and step(final,vote2,6)==final
    step(final,abort,6,'XX001')
    step(final,frame(10,[],seal+bytes([1])+bytes(7)+u64(43)),6,'XX001')
    aborted=step(s1,abort,3); assert aborted['terminal']['verdict']==2
    step(aborted,choice,4,'XX001'); step(aborted,vote2,4,'XX001'); step(s3,abort,5,'XX001')
    step(s1,frame(8,[b1],seal+u64((7<<32)|422)+bytes([7])*32),3,'XX001')
    step(s1,frame(8,[b1],seal+u64((7<<32)|420)+bytes([9])*32),3,'XX001')
    step(s0,frame(8,[branch(2,b'branch',[14])],seal+u64(421)+bytes([8])*32),2,'XX001')
    step(s0,frame(8,[b2],seal+u64(421)+bytes([8])*32,request=4),2,'XX001')
    step(s0,frame(8,[b2],bytes([6])*32+u64(421)+bytes([8])*32),2,'XX001')
    step(s0,frame(7,[b1,b2],xid=82),2,'XX001')
    step(None,frame(7,[b1,b2],coord=21),1,'XX001')
    step(s0,frame(8,[b2],seal+u64((8<<32)|1)+bytes([8])*32),2,'XX001')
    for bad in [prepare[:-1], prepare[:-1]+bytes([prepare[-1]^1])]: step(None,bad,1,'XX001')
    decoded=sql('SELECT partdist.dtx_driver_wire_decode(decode(%s,\'hex\'))',
                (frame(8,[b2],seal+u64((1<<64)-1)+bytes([8])*32).hex(),))[0][0]
    assert decoded['native_xid']==(1<<64)-1
    result['checks'] += ['sealed complete identity and coordinator validation','full native XID epochs retained','every branch required before irreversible choice','commit timestamp and outcome immutable','exact duplicate requests idempotent','missing manifest/branch/shard/seal or conflicting evidence refused','ABORT before choice only','CRC and truncation refused']
    # No fabricated placement/group rows: the native recovery entry refuses
    # an actually absent group before producing any state or progress.
    sql('SELECT partdist.dtx_driver_reindex_committed(11,16384::oid,0)',reject='55000')
    sql('SELECT partdist.dtx_driver_inspect_committed(0,81)',reject='22023')
    sql('SELECT partdist.dtx_driver_inspect_committed(11,81)',reject='55000')
    assert sql('SELECT partdist.pg_raft_dtx_driver_history(11,81)')==[(None,)]
    assert sql('SELECT * FROM partdist.dtx_driver_outcome_committed(11,81)')==[]
    assert sql('SELECT partdist.dtx_dispatch_driver_terminals()')==[(0,)]
    for bad in [(0,81),(11,0)]:
        sql('SELECT partdist.pg_raft_dtx_driver_history(%s,%s)',bad,reject='22023')
        sql('SELECT * FROM partdist.dtx_driver_outcome_committed(%s,%s)',bad,reject='22023')
    assert sql('SELECT partdist.native_prepared_finish_verdict(%s,true)',('shardpg_fc_81_11_1',))==[(None,)]
    command_sql='SELECT partdist.pg_raft_dtx_branch_command(%s,%s)'
    command_request=(81,'shardpg_fc_81_11_1')
    assert sql(command_sql,command_request)==[(None,)]
    assert sql('SELECT partdist.dtx_branch_command(%s,%s)',command_request)==[(None,)]
    for bad in [(0,command_request[1]),(81,''),(81,'x'*64),(81,'shardpg_fc_82_11_1'),
                (81,'shardpg_fc_081_11_1'),(81,'not_an_original_branch')]:
        sql(command_sql,bad,reject='22023')
    sql('BEGIN');sql(command_sql,command_request,reject='25001');sql('ROLLBACK')
    # Exercise the actual fixed C entry and matching codec rendezvous. These
    # are request validation/refusal tests: no data group is fabricated and
    # a NULL non-leader result is explicitly not a successful native seal.
    seal_sql='SELECT partdist.pg_raft_dtx_driver_seal(%s,%s,%s,%s,%s,%s,%s::jsonb,%s::uuid)'
    request=[11,81,1,'shardpg_fc_81_11_1',[11],True,'[]','61b2e4d1-e762-4197-982c-45896ab5bed1']
    assert sql(seal_sql,request)==[(None,)]
    remote_request=[{'gid':'shardpg_fc_81_11_2','hostname':'edge.example','port':19423,'shards':[12,13]}]
    request_with_remote=list(request); request_with_remote[6]=json.dumps(remote_request)
    assert sql(seal_sql,request_with_remote)==[(None,)]
    malformed=[(0,0,'22023'),(1,0,'22023'),(2,0,'22023'),(3,'shardpg_fc_82_11_1','22023'),
               (3,'shardpg_fc_81_12_1','22023'),(3,'shardpg_fc_081_11_1','22023'),
               (4,[11,11],'XX000'),(4,[12,11],'XX000'),(4,[None],'XX000'),
               (4,[],'XX000'),(6,'{}','22023'),(7,'00000000-0000-0000-0000-000000000000','22023')]
    for index,value,code in malformed:
        altered=list(request);altered[index]=value;sql(seal_sql,altered,reject=code)
    for altered_remote in [
        [dict(remote_request[0],extra=1)], [dict(remote_request[0],port=0)],
        [dict(remote_request[0],gid='shardpg_fc_82_11_2')],
        [dict(remote_request[0],shards=[13,12])], [dict(remote_request[0],shards=[])],
        remote_request*2]:
        altered=list(request);altered[6]=json.dumps(altered_remote);sql(seal_sql,altered,reject='XX000')
    sql('BEGIN');sql(seal_sql,request,reject='25001');sql('ROLLBACK')
    assert sql('SELECT partdist.pg_raft_group_driver_format(11,1,0,0,1,\'11\',%s::uuid,%s::uuid,%s::uuid,5::oid)',
               (request[7],request[7],request[7]))==[(False,)]
    sql('SELECT partdist.pg_raft_dtx_driver_is_sealed(11,81)',reject='55000')
    vote_sql='SELECT partdist.pg_raft_dtx_driver_vote(%s,%s,%s::uuid)'
    assert sql(vote_sql,(11,81,request[7]))==[(None,)]
    for bad in [(0,81,request[7]),(11,0,request[7]),(11,81,'00000000-0000-0000-0000-000000000000')]:
        sql(vote_sql,bad,reject='22023')
    sql('BEGIN');sql(vote_sql,(11,81,request[7]),reject='25001');sql('ROLLBACK')
    branch_vote_sql='SELECT partdist.pg_raft_dtx_branch_vote(%s,%s,%s,%s::uuid)'
    branch_request=(11,81,'shardpg_fc_81_11_2',request[7])
    # An absent coordinator is not a successful prepared vote. This exercises
    # the real entry and canonical GID parser without forging a data group.
    assert sql(branch_vote_sql,branch_request)==[(None,)]
    for index,value in [(0,0),(1,0),(2,''),(2,'x'*64),(2,'shardpg_fc_82_11_2'),
                        (2,'shardpg_fc_81_12_2'),(2,'shardpg_fc_081_11_2'),
                        (3,'00000000-0000-0000-0000-000000000000')]:
        altered=list(branch_request);altered[index]=value
        sql(branch_vote_sql,altered,reject='22023')
    sql('BEGIN');sql(branch_vote_sql,branch_request,reject='25001');sql('ROLLBACK')
    choice_sql='SELECT partdist.pg_raft_dtx_driver_choose_commit(%s,%s,%s::uuid)'
    final_sql='SELECT partdist.pg_raft_dtx_driver_final(%s,%s,%s,%s::uuid)'
    assert sql(choice_sql,(11,81,request[7]))==[(None,)]
    for verdict in [1,2]:
        # No live admitted coordinator means no decision, even with valid
        # arguments. These results do not attest a native decision quorum.
        assert sql(final_sql,(11,81,verdict,request[7]))==[(None,)]
    for bad in [(0,81,request[7]),(11,0,request[7]),(11,81,'00000000-0000-0000-0000-000000000000')]:
        sql(choice_sql,bad,reject='22023')
    for bad in [(0,81,1,request[7]),(11,0,1,request[7]),(11,81,0,request[7]),
                (11,81,3,request[7]),(11,81,1,'00000000-0000-0000-0000-000000000000')]:
        sql(final_sql,bad,reject='22023')
    for statement,parameters in [(choice_sql,(11,81,request[7])),(final_sql,(11,81,1,request[7]))]:
        sql('BEGIN');sql(statement,parameters,reject='25001');sql('ROLLBACK')
    sql('SELECT partdist.native_driver_shard_prepared(0,81,11,1)',reject='22023')
    assert sql('SELECT partdist.native_clog_prepare_sync(16384::oid,3,81,1)')==[(False,)]
    for wire in [prepare,vote1,choice,commit,abort]:
        sql('SELECT partdist.partwal_append_dtx_driver(16384::oid,decode(%s,\'hex\'))',(wire.hex(),),reject='55000')
    sql('CREATE ROLE unprivileged_driver_test')
    for statement in ['SELECT partdist.pg_raft_dtx_driver_history(11,81)',
                      'SELECT * FROM partdist.dtx_driver_outcome_committed(11,81)',
                      'SELECT partdist.dtx_dispatch_driver_terminals()',
                      'SELECT partdist.pg_raft_citus_database_state(5::oid)',
                      'SELECT partdist.dtx_branch_inventory()']:
        sql('SET ROLE unprivileged_driver_test');sql(statement,reject='42501');sql('RESET ROLE')
    sql('SET ROLE unprivileged_driver_test')
    sql(seal_sql,request,reject='42501');sql('RESET ROLE')
    sql('SET ROLE unprivileged_driver_test');sql(vote_sql,(11,81,request[7]),reject='42501');sql('RESET ROLE')
    sql('SET ROLE unprivileged_driver_test');sql(branch_vote_sql,branch_request,reject='42501');sql('RESET ROLE')
    sql('SET ROLE unprivileged_driver_test');sql('SELECT partdist.native_prepared_finish_verdict(%s,true)',('shardpg_fc_81_11_1',),reject='42501');sql('RESET ROLE')
    sql('SET ROLE unprivileged_driver_test');sql(command_sql,command_request,reject='42501');sql('RESET ROLE')
    for statement,parameters in [(choice_sql,(11,81,request[7])),(final_sql,(11,81,1,request[7]))]:
        sql('SET ROLE unprivileged_driver_test');sql(statement,parameters,reject='42501');sql('RESET ROLE')
    if args.kernel_build!='driver-kernel-r2':
        policy_kernel='SHARDPG_PREPARED_FINISH_POLICY_VERSION' in (prefix/'include/postgresql/server/access/twophase.h').read_text()
        # Actual native PREPARE/scope cleanup when native node admission is
        # absent. No group/identity/baseline or positive vote is fabricated.
        from test_native_driver_seal import _frame
        helper=root/'native-observer.so'
        run(['cc','-Wall','-Werror=implicit-function-declaration','-fPIC','-shared',
             '-I'+str(prefix/'include/postgresql/server'),'-I/source/pg-partdist-src/include',
             '/source/pg-partdist-src/test/native_prepared_observer.c','-o',helper],'native-helper-build')
        sql("CREATE FUNCTION public.record_driver_frame(bytea,integer,integer) RETURNS void LANGUAGE C STRICT AS '%s','test_native_driver_record'"%helper)
        sql('CREATE TABLE public.driver_vote_original(id integer)')
        sid=sql('SELECT system_identifier::text FROM pg_control_system()')[0][0]
        database=sql('SELECT oid::integer FROM pg_database WHERE datname=current_database()')[0][0]
        gid='shardpg_fc_81_11_1';original=_frame(int(sid),database);seal=hashlib.sha256(original).hexdigest()
        sql("BEGIN; SELECT public.record_driver_frame(decode(%s,'hex'),1,2); INSERT INTO public.driver_vote_original VALUES(1); PREPARE TRANSACTION %s",(original.hex(),gid))
        before=sql('SELECT partdist.native_prepared_driver_proof(%s)',(gid,))[0][0]
        sql('BEGIN READ ONLY')
        sql("SELECT partdist.native_prepared_driver_vote_source(%s,decode(%s,'hex'))",(gid,seal),reject='55000')
        assert 'installed native finish verifier' in result['queries'][-1]['error']
        sql('ROLLBACK')
        after=sql('SELECT partdist.native_prepared_driver_proof(%s)',(gid,))[0][0]
        assert before['native']['digest']==after['native']['digest']
        assert sql('SELECT partdist.native_prepared_scope_held(%s,%s)',(gid,before['native']['full_xid']))==[(False,)]
        if policy_kernel:
            for terminal in ['COMMIT','ROLLBACK']:
                sql(terminal+' PREPARED %s',(gid,),reject='55000')
                assert 'requires its durable decision verifier' in result['queries'][-1]['error']
        else:
            sql('ROLLBACK PREPARED %s',(gid,))
        assert sql('SELECT count(*) FROM public.driver_vote_original')[0][0]==0
        assert sql('SELECT count(*) FROM pg_prepared_xacts')[0][0]==(1 if policy_kernel else 0)
        result['checks'].append('native prepared vote source refuses an uninstalled native finish verifier and preserves the original PREPARE')
        # A peer's original native image must select its own manifest branch,
        # never the header's driver identity. Missing node admission remains
        # a refusal and cannot be supplied by this native-storage fixture.
        peer_gid='shardpg_fc_81_11_2'
        peer_frame=_frame(22,database,remote_system=int(sid),remote_gid=peer_gid.encode())
        peer_seal=hashlib.sha256(peer_frame).hexdigest()
        sql("BEGIN; SELECT public.record_driver_frame(decode(%s,'hex'),1,2); INSERT INTO public.driver_vote_original VALUES(3); PREPARE TRANSACTION %s",(peer_frame.hex(),peer_gid))
        peer_before=sql('SELECT partdist.native_prepared_branch_proof(%s)',(peer_gid,))[0][0]
        assert peer_before['branch_index']==1 and not peer_before['manifest']['participants'][1]['is_driver']
        sql('SELECT partdist.native_prepared_driver_proof(%s)',(peer_gid,),reject='XX001')
        sql('BEGIN READ ONLY')
        sql("SELECT partdist.native_prepared_branch_vote_source(%s,decode(%s,'hex'))",(peer_gid,peer_seal),reject='55000')
        assert 'installed native finish verifier' in result['queries'][-1]['error']
        sql('ROLLBACK')
        assert sql('SELECT partdist.native_prepared_scope_held(%s,%s)',(peer_gid,peer_before['native']['full_xid']))==[(False,)]
        peer_after=sql('SELECT partdist.native_prepared_branch_proof(%s)',(peer_gid,))[0][0]
        assert peer_before['native']['digest']==peer_after['native']['digest']
        if policy_kernel:
            sql('ROLLBACK PREPARED %s',(peer_gid,),reject='55000')
            result['preserved_undecided_peer_native_fixture']=peer_gid
        else:
            sql('ROLLBACK PREPARED %s',(peer_gid,))
        assert sql('SELECT count(*) FROM public.driver_vote_original')==[(0,)]
        assert sql('SELECT count(*) FROM pg_prepared_xacts')==[(2 if policy_kernel else 0,)]
        result['checks'].append('non-driver native branch source preserves strict driver-only role, refuses absent identity and releases only its verifier')
        # Restart only this disposable PGDATA with the real utility hook.
        # The deliberately undecided native fixture must remain prepared;
        # changing the legacy coordination GUC cannot authorize completion.
        if not policy_kernel:
            sql("BEGIN; SELECT public.record_driver_frame(decode(%s,'hex'),1,2); INSERT INTO public.driver_vote_original VALUES(2); PREPARE TRANSACTION %s",(original.hex(),gid))
        legacy_gid='shardpg_fc_82_11_3'
        sql('BEGIN; INSERT INTO public.driver_vote_original VALUES(4); PREPARE TRANSACTION %s',(legacy_gid,))
        connection.close()
        run([prefix/'bin/pg_ctl','-D',data,'-w','-t','30','-m','fast','stop'],'guard-stop-before-preload',user=True)
        with (data/'postgresql.conf').open('a') as settings:
            settings.write("\nshared_preload_libraries='citus,pg_partdist'\npg_partdist.dtx_2pc_enabled=off\npg_raft.node_id=1\n")
        run([prefix/'bin/pg_ctl','-D',data,'-l',log,'-w','-t','30','start'],'guard-start-real-hook',user=True)
        connection=psycopg2.connect(host='127.0.0.1',port=19422,user='postgres',dbname='postgres');connection.autocommit=True
        assert sql('SHOW pg_partdist.dtx_2pc_enabled')==[('off',)]
        finish_status=sql('SELECT partdist.dtx_driver_protocol_status()')[0][0]
        finish_kernel=policy_kernel and 'SHARDPG_PREPARED_FINISH_API_VERSION' in (prefix/'include/postgresql/server/access/twophase.h').read_text()
        assert finish_status['native_prepared_finish_ready']==finish_kernel
        assert finish_status['native_prepared_finish_policy_version']==(1 if policy_kernel else 0)
        cleanup_hook='shardpg_driver_prepare_cleanup_version' in (citus_headers/'distributed/remote_transaction.h').read_text()
        assert finish_status['citus_driver_cleanup_version']==(1 if cleanup_hook else 0)
        assert finish_status['native_driver_hooks_installed'] is (cleanup_hook and policy_kernel)
        result['native_finish_hook_installed']=finish_status['native_prepared_finish_ready']
        creation_status=sql('SELECT partdist.worker_create_capabilities()')[0][0]
        assert creation_status['native_immutable_schema_profile_version']==1
        assert creation_status['current_authorization_proven'] is False
        # This unadmitted fixture installs the immutable native machinery;
        # neither its profile nor symbol binding authorizes a CREATE or vote.
        assert creation_status['provider_version']==0
        assert creation_status['provider_callbacks_complete'] is False
        result['worker_creation_protocol_status']=creation_status
        # Load the actual native final reader too; this fixture has no RNI
        # admission and cannot acquire authority from an SQL registration.
        assert sql('SELECT partdist.pg_raft_recovery_database_binding()')[0][0]['state']=='unavailable'
        assert sql('SELECT partdist.pg_raft_citus_database_state(5::oid)')[0][0]['state']==-1
        assert sql('SHOW pg_raft.node_id')==[('1',)]
        assert sql('SELECT partdist.native_prepared_finish_verdict(%s,true)',(gid,))==[(None,)]
        assert sql('SELECT partdist.native_prepared_verdict_verified(%s,1,true)',(gid,))==[(False,)]
        if finish_kernel:
            # In the real protected source, acquisition reaches the original
            # native GXACT, then refuses absent native node/database identity.
            # Rollback releases the verifier, never the original PREPARE.
            held_original=sql('SELECT partdist.native_prepared_branch_proof(%s)',(gid,))[0][0]
            sql('BEGIN READ ONLY')
            sql("SELECT partdist.native_prepared_branch_vote_source(%s,decode(%s,'hex'))",(gid,seal),reject='55000')
            assert 'persisted node identity or control history is unavailable' in result['queries'][-1]['error']
            sql('ROLLBACK')
            assert sql('SELECT partdist.native_prepared_scope_held(%s,%s)',(gid,held_original['native']['full_xid']))==[(False,)]
        if finish_kernel:
            sql("CREATE FUNCTION public.native_finish_configure(integer,integer) RETURNS boolean LANGUAGE C STRICT AS '%s','test_native_finish_configure'"%helper)
            sql('SELECT public.native_finish_configure(0,0)',reject='XX000')
            assert 'refuses to replace a production finish hook' in result['queries'][-1]['error']
            sql('CREATE TABLE public.native_finish_ordinary(id integer)')
            for index,ordinary_gid in enumerate(['ordinary_native_finish','shardpg_fc_not_protocol']):
                sql('BEGIN; INSERT INTO public.native_finish_ordinary VALUES(%s); PREPARE TRANSACTION %s',(index,ordinary_gid))
                sql('COMMIT PREPARED %s',(ordinary_gid,))
            assert sql('SELECT array_agg(id ORDER BY id) FROM public.native_finish_ordinary')==[([0,1],)]
        for command in ['COMMIT PREPARED %s','ROLLBACK PREPARED %s']:
            sql(command,(gid,),reject='55000')
            assert 'native prepared branch lacks a verified durable terminal verdict' in result['queries'][-1]['error']
            if finish_kernel:
                assert 'original native node or managed database identity' in result['queries'][-1]['error']
            sql(command,(legacy_gid,),reject='55000')
            # The legacy image has no committed native node/DB binding in
            # this deliberately unbound component fixture. Completion must
            # refuse that missing authority before using a physical writer
            # tag as a native node. The PREPARE remains present below.
            assert 'VACU native participant has no matching committed node/database binding' in result['queries'][-1]['error']
        assert sql('SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s',(gid,))==[(1,)]
        assert sql('SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s',(legacy_gid,))==[(1,)]
        # No registration row exists for these real native PREPAREs. Delivery
        # must discover them and retain its negative acknowledgement when the
        # core refuses their unproved finish; an empty SQL locator is not done.
        assert sql('SELECT count(*) FROM partdist.dtx_participant WHERE dtxid IN (81,82)')==[(0,)]
        assert sql('SELECT partdist.dtx_pending_exists(81),partdist.dtx_pending_exists(82)')==[(False,False)]
        for args_for_finish in [(81,11,1,42),(81,11,2,0),(82,11,2,0)]:
            assert sql('SELECT partdist.dtx_finish_decision(%s,%s,%s,%s)',args_for_finish)==[(False,)]
        assert sql('SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s',(gid,))==[(1,)]
        assert sql('SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s',(legacy_gid,))==[(1,)]
        result['unregistered_native_finish_discovery_refused_without_verdict']=True
        assert sql('SELECT count(*) FROM public.driver_vote_original')==[(0,)]
        result['preserved_undecided_native_fixture']=gid
        result['preserved_undecided_legacy_native_fixture']=legacy_gid
        result['checks'].append('real preloaded finish hook refuses both native completion directions even with legacy DTX coordination off; original prepared fixture retained')
    result['checks'] += ['actual C seal request and full original remote inventory validation',
                         'unmanaged nonleader never returns a successful seal',
                         'transaction block and unprivileged seal calls refused',
                         'raw canonical driver bytes without exact writer scope refused',
                         'unknown reader identity never acknowledged']
    assert sql('SELECT count(*) FROM partdist.dtx_driver_state')[0][0]==0
    assert sql('SELECT count(*) FROM partdist.dtx_driver_replay')[0][0]==0
    status=sql('SELECT partdist.dtx_driver_protocol_status()')[0][0]
    assert status['driver_prepare_ready'] is False
    result.update(passed=True,final_state=final,aborted_state=aborted,protocol_status=status,
                  positive_native_replay_accepted=False,business_driver_accepted=False)
    result['positive_native_seal_accepted']=False
    result['positive_native_driver_vote_accepted']=False
    result['positive_native_driver_choice_accepted']=False
    result['positive_native_driver_final_accepted']=False
    connection.close()
except BaseException:
    result['failure']=traceback.format_exc(); raise
finally:
    if started or processes()['postgres']:
        r=run([prefix/'bin/pg_ctl','-D',data,'-w','-t','30','-m','fast','stop'],'stop',user=True,check=False,timeout=40)
        if r.returncode: run([prefix/'bin/pg_ctl','-D',data,'-w','-t','15','-m','immediate','stop'],'stop-immediate',user=True,check=False,timeout=25)
    for _ in range(100):
        while True:
            try:
                pid,_=os.waitpid(-1,os.WNOHANG)
                if not pid: break
            except ChildProcessError: break
        if not any(processes().values()): break
        time.sleep(.05)
    result['cleanup']=processes(); save()
    print(json.dumps({k:result[k] for k in ['passed','scope','cleanup']}))
