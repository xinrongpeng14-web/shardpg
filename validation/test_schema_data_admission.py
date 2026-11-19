"""Restart actual committed empty-schema fixture, then use public onboarding.

No votes, peers, routes, capability values, physical files or catalog rows are
manufactured. All admission effects must come from production commands.
"""
import argparse
import ctypes
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import pwd
import re
import socket
import struct
import subprocess
import threading
import time
import traceback

import psycopg2

p = argparse.ArgumentParser()
p.add_argument('--fixture', required=True)
p.add_argument('--build', required=True)
p.add_argument('--run', required=True)
p.add_argument('--followers', action='store_true')
p.add_argument('--verify-mvcc-receipt', action='store_true')
p.add_argument('--through-learner-storage', action='store_true')
p.add_argument('--debug-stacks', action='store_true')
p.add_argument('--default-timeouts', action='store_true')
p.add_argument('--business', action='store_true')
p.add_argument('--await-recovered-nodes', action='store_true')
p.add_argument('--recover-original-shard',type=int,action='append',default=[])
p.add_argument('--recover-originals-on-demand',action='store_true')
p.add_argument('--upgrade-driver-format', action='store_true')
p.add_argument('--reuse-installed-sql-from')
p.add_argument('--continue-business-from')
p.add_argument('--continue-committed-business-from')
p.add_argument('--continue-native-business-from')
p.add_argument('--retest-native-after-recovery',action='store_true')
p.add_argument('--native-first',action='store_true')
p.add_argument('--continue-before-first-write-from')
p.add_argument('--reconcile-prior-business-from')
p.add_argument('--reconcile-prior-branch-gid')
p.add_argument('--inspect-native-request-from')
p.add_argument('--resume-native-request',action='store_true')
p.add_argument('--normal-scale-cycle',action='store_true')
p.add_argument('--scale-from-recovered-run')
p.add_argument('--resume-scale-add-from')
p.add_argument('--election-timeout-ms',type=int)
p.add_argument('--heartbeat-ms',type=int)
p.add_argument('--prepare-timeout-ms',type=int)
p.add_argument('--coordinate-timeout-ms',type=int)
p.add_argument('--poll-seconds',type=float,default=1.0)
p.add_argument('--management-timeout-ms',type=int,default=300000)
p.add_argument('--startup-recovery-timeout',type=int,default=300)
p.add_argument('--no-progress-timeout',type=int,default=300)
a = p.parse_args()
assert not a.inspect_native_request_from or (not a.business and
    re.fullmatch(r'schema-admit-r[0-9]+',a.inspect_native_request_from))
assert not a.resume_native_request or a.inspect_native_request_from
assert not a.retest_native_after_recovery or a.continue_native_business_from
assert not a.native_first or (a.business and not any((a.continue_native_business_from,
    a.continue_business_from,a.continue_committed_business_from,a.continue_before_first_write_from,
    a.reconcile_prior_business_from)))
assert not a.normal_scale_cycle or a.business
assert not a.resume_scale_add_from or (a.scale_from_recovered_run and re.fullmatch(r'schema-admit-r[0-9]+',a.resume_scale_add_from))
assert not a.scale_from_recovered_run or (not a.business and not a.inspect_native_request_from and
    re.fullmatch(r'schema-admit-r[0-9]+',a.scale_from_recovered_run))
assert not a.continue_before_first_write_from or (a.business and not any((
    a.continue_native_business_from, a.continue_business_from,
    a.continue_committed_business_from, a.reconcile_prior_business_from)) and
    re.fullmatch(r'schema-admit-r[0-9]+',a.continue_before_first_write_from))
assert not a.recover_originals_on_demand or (a.business and a.await_recovered_nodes)
assert not a.reconcile_prior_branch_gid or (a.reconcile_prior_business_from and
    re.fullmatch(r'shardpg_fc_[1-9][0-9]*_[1-9][0-9]*_[1-9][0-9]*',a.reconcile_prior_branch_gid))
if a.default_timeouts:
    assert all(v is None for v in [a.election_timeout_ms,a.heartbeat_ms,
                                  a.prepare_timeout_ms,a.coordinate_timeout_ms])
    # Verify these against each actual server's boot_val below. Never use a
    # historical PGDATA override while calling the run a default-budget test.
    a.election_timeout_ms=1500;a.heartbeat_ms=400
    a.prepare_timeout_ms=30000;a.coordinate_timeout_ms=180000
assert not a.through_learner_storage or (a.followers and not a.verify_mvcc_receipt)
assert not a.business or (a.followers and not a.verify_mvcc_receipt and not a.through_learner_storage)
assert not a.upgrade_driver_format or a.business
assert not a.recover_original_shard or (a.business and a.await_recovered_nodes and
    all(g>0 for g in a.recover_original_shard) and
    len(set(a.recover_original_shard))==len(a.recover_original_shard))
assert not a.continue_business_from or (a.business and re.fullmatch(r'schema-admit-r[0-9]+',a.continue_business_from))
assert not a.continue_committed_business_from or (a.business and not a.continue_business_from and
    not a.continue_native_business_from and not a.reconcile_prior_business_from and
    re.fullmatch(r'schema-admit-r[0-9]+',a.continue_committed_business_from))
assert not a.continue_native_business_from or (a.business and not a.continue_business_from and
    re.fullmatch(r'schema-admit-r[0-9]+',a.continue_native_business_from))
assert not a.reconcile_prior_business_from or (a.business and not a.continue_business_from and not a.continue_native_business_from and
    re.fullmatch(r'schema-admit-r[0-9]+',a.reconcile_prior_business_from))
assert not a.reuse_installed_sql_from or re.fullmatch(r'schema-admit-r[0-9]+',a.reuse_installed_sql_from)
assert a.election_timeout_ms is None or 200<=a.election_timeout_ms<=60000
assert a.heartbeat_ms is None or 50<=a.heartbeat_ms<=10000
assert a.prepare_timeout_ms is None or 100<=a.prepare_timeout_ms<=600000
assert a.coordinate_timeout_ms is None or 1000<=a.coordinate_timeout_ms<=3600000
assert a.prepare_timeout_ms is None or a.coordinate_timeout_ms is None or a.coordinate_timeout_ms>=a.prepare_timeout_ms
assert .3<=a.poll_seconds<=5
assert 1000<=a.management_timeout_ms<=600000
assert 60<=a.startup_recovery_timeout<=1800 and 60<=a.no_progress_timeout<=1800
assert re.fullmatch(r'schema-native-r[0-9]+', a.fixture)
assert re.fullmatch(r'driver-replay-r[0-9]+', a.build)
assert re.fullmatch(r'schema-admit-r[0-9]+', a.run)
assert socket.gethostname() == '118ac2a4668c'
assert Path('/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) == 0
base = Path('/work/scale-e2e-v8/normal-current-afa936b')
prefix = base/'driver-kernel-r5/install'
fixture = base/a.fixture
prior = json.loads((fixture/'result.json').read_text())
build = json.loads((base/a.build/'result.json').read_text())
assert prior['passed'] and prior['source_unchanged'] and not any(prior['cleanup'].values())
assert build['passed']
for path, digest in build['artifacts'].items():
    assert hashlib.sha256(Path(path).read_bytes()).hexdigest() == digest
ports = {1: 19371, 2: 19372, 3: 19373, 79: 19379, 80: 19380}
data = {n: fixture/f'node{n}' for n in ports}
for directory in data.values():
    assert directory.is_dir() and not (directory/'postmaster.pid').exists()
root = base/a.run
assert not root.exists()
root.mkdir()
account = pwd.getpwnam('postgres')
os.chown(root, account.pw_uid, account.pw_gid)
passfile = base/'admission/pgpass'
result = {'passed': False, 'scope': __doc__, 'fixture': a.fixture,
          'build': a.build, 'queries': [], 'commands': [], 'steps': []}
result['full_business_acceptance'] = False
result['compiled_default_timeouts_requested']=a.default_timeouts
result['through_learner_storage_only'] = a.through_learner_storage
result['debug_stack_permission_preload'] = a.debug_stacks
result['election_timeout_override_ms']=a.election_timeout_ms
result['heartbeat_override_ms']=a.heartbeat_ms
result['prepare_timeout_override_ms']=a.prepare_timeout_ms
result['coordinate_timeout_override_ms']=a.coordinate_timeout_ms
result['management_poll_seconds']=a.poll_seconds
result['management_statement_timeout_ms']=a.management_timeout_ms
result['await_recovered_nodes']=a.await_recovered_nodes
result['controlled_native_format_upgrade_requested']=a.upgrade_driver_format
result['startup_recovery_timeout_seconds']=a.startup_recovery_timeout
result['no_progress_timeout_seconds']=a.no_progress_timeout
started = set()
connections = {}
business_observers = []
business_observers_stop = threading.Event()
(root/'test-script.py').write_bytes(Path(__file__).read_bytes())
if a.normal_scale_cycle or a.scale_from_recovered_run:
    (root/'native_business_scale_cycle.py').write_bytes(
        Path('/source/validation/native_business_scale_cycle.py').read_bytes())


class NativeInspectionComplete(Exception):
    pass


def save():
    (root/'result.json').write_text(json.dumps(result, indent=2, default=str))


def processes():
    found = {'postgres': [], 'zombies': []}
    for f in Path('/proc').glob('[0-9]*/status'):
        try:
            status = f.read_text(); name = (f.parent/'comm').read_text().strip()
        except FileNotFoundError: continue
        if name == 'postgres': found['postgres'].append(int(f.parent.name))
        if 'State:\tZ' in status: found['zombies'].append(int(f.parent.name))
    return found


assert not any(processes().values()), processes()


def run(argv, label, check=True):
    argv = ['runuser', '-u', 'postgres', '--']+list(map(str, argv))
    if a.debug_stacks:
        argv[4:4] = ['env', 'LD_PRELOAD='+str(root/'isolated-ptrace.so')]
    r = subprocess.run(argv, capture_output=True, text=True, timeout=45,
                       env=dict(os.environ, PGPASSFILE=str(passfile)))
    (root/(label+'.stdout')).write_text(r.stdout)
    (root/(label+'.stderr')).write_text(r.stderr)
    result['commands'].append({'label': label, 'argv': argv, 'returncode': r.returncode})
    save()
    if check: assert r.returncode == 0, (label, r.stderr[-3000:])
    return r


def query(n, sql, params=None):
    item = {'node': n, 'sql': sql, 'parameters': params}
    began = time.monotonic()
    result['queries'].append(item)
    try:
        with connections[n].cursor() as c:
            c.execute(sql, params)
            item['rows'] = c.fetchall() if c.description else None
            return item['rows']
    except psycopg2.Error as e:
        item['error'] = {'sqlstate': e.pgcode, 'primary': e.diag.message_primary,
                         'detail': e.diag.message_detail, 'hint': e.diag.message_hint}
        raise
    finally:
        item['seconds'] = time.monotonic()-began
        save()


def await_prepared_delivery(label):
    # Business COMMIT and asynchronous delivery have separate observations.
    # Poll the original pending transactions; never reissue business DML or
    # infer ABORT from a missing/late decision. Preserve the actual GIDs and
    # require complete drainage before accepting transaction completion.
    deadline=time.monotonic()+120
    while True:
        pending={n:query(n,'SELECT gid,transaction::text,owner,database FROM pg_prepared_xacts ORDER BY gid')
                 for n in ports}
        result.setdefault('prepared_delivery_observations',[]).append({'phase':label,'nodes':pending})
        save()
        if not any(pending.values()):return
        assert time.monotonic()<deadline,('Native prepared delivery did not drain',label,pending)
        time.sleep(.5)


def business_read(sql):
    # Only autocommit reads can be retried here. An INSERT/COMMIT with an
    # unknown outcome must retain its original identity and is never replayed.
    assert sql.startswith('SELECT ') and connections[1].autocommit
    began=time.monotonic(); attempts=0
    while True:
        attempts+=1
        try:
            rows=query(1,sql)
            result.setdefault('business_read_observations',[]).append(
                {'sql':sql,'attempts':attempts,'seconds':time.monotonic()-began})
            save();return rows
        except psycopg2.Error as error:
            message=error.diag.message_primary or ''
            idle=(not connections[1].closed and connections[1].get_transaction_status()==
                  psycopg2.extensions.TRANSACTION_STATUS_IDLE)
            recoverable=idle and (error.pgcode in ('40001','40P01','08006') or (error.pgcode=='55000' and
                any(t in message for t in ('has not completed current-term physical recovery',
                                           'has no active recovered local Raft role'))))
            if not recoverable or time.monotonic()-began>=60:raise
            time.sleep(1)


def observe_business_locks(n):
    # Separate read-only diagnostic connection: never share the business
    # socket or call status functions which reconcile physical history.
    conn = None
    try:
        conn = psycopg2.connect(host='127.0.0.1', port=ports[n], user='postgres',
            dbname='postgres', passfile=str(passfile), connect_timeout=3,
            application_name='isolated_business_lock_observer',
            options='-c statement_timeout=3000 -c default_transaction_read_only=on')
        conn.autocommit = True
        with (root/f'business-locks-node{n}.jsonl').open('w') as out:
            while not business_observers_stop.is_set():
                with conn.cursor() as c:
                    c.execute("SELECT a.pid,a.backend_type,a.state,a.wait_event_type,a.wait_event,"
                        "pg_blocking_pids(a.pid),left(a.query,500),"
                        "(SELECT jsonb_agg(jsonb_build_object('type',l.locktype,'mode',l.mode,"
                        "'granted',l.granted,'database',l.database,'classid',l.classid,"
                        "'objid',l.objid,'objsubid',l.objsubid,'transactionid',l.transactionid)) "
                        "FROM pg_locks l WHERE l.pid=a.pid AND "
                        "(l.locktype='advisory' OR NOT l.granted)) "
                        "FROM pg_stat_activity a WHERE a.datname=current_database() "
                        "AND a.pid<>pg_backend_pid() AND a.state='active'")
                    out.write(json.dumps({'time':time.time(),'activity':c.fetchall()},default=str)+'\n')
                    out.flush()
                business_observers_stop.wait(1)
    except Exception as e:
        # A diagnostic failure is evidence, never a reason to repeat DML.
        (root/f'business-locks-node{n}-error.json').write_text(json.dumps(
            {'class':type(e).__name__,'sqlstate':getattr(e,'pgcode',None)}))
    finally:
        if conn:conn.close()


try:
    if a.debug_stacks:
        # Enable same-UID debugging in these private postmasters only. The
        # disposable container lacks CAP_SYS_PTRACE; never change host Yama.
        subprocess.run(['cc','-shared','-fPIC','-O2','-Wall','-Werror',
            '/source/validation/isolated_ptrace.c','-lpthread','-o',
            str(root/'isolated-ptrace.so')],check=True,timeout=30)
    for n in ports:
        log = root/f'node{n}.log'; log.touch(); os.chown(log, account.pw_uid, account.pw_gid)
        options = ' '.join(['-c data_directory='+str(data[n]), '-c port='+str(ports[n]),
            '-c listen_addresses=127.0.0.1', '-c shared_preload_libraries=citus,pg_partdist,pg_raft',
            '-c dynamic_library_path='+str(prefix/'lib/postgresql'),
            '-c unix_socket_directories='+str(fixture/'socket'), '-c logging_collector=off',
            '-c external_pid_file='+str(root/f'node{n}.pid')])
        if a.election_timeout_ms is not None:
            options+=' -c pg_raft.election_timeout_ms='+str(a.election_timeout_ms)
        if a.heartbeat_ms is not None:
            options+=' -c pg_raft.heartbeat_ms='+str(a.heartbeat_ms)
        if a.prepare_timeout_ms is not None:
            options+=' -c shardpg.prepare_timeout_ms='+str(a.prepare_timeout_ms)
        if a.coordinate_timeout_ms is not None:
            options+=' -c shardpg.coordinate_timeout_ms='+str(a.coordinate_timeout_ms)
        if a.debug_stacks:
            # Keep the server's error location and native lock backtrace if
            # the production lock lifecycle fails. This is observational;
            # it changes no timeout, error handling or lock acquisition.
            options+=' -c log_error_verbosity=verbose'
            options+=' -c backtrace_functions=LockRelease,FastPathGetRelationLockEntry,LockRefindAndRelease,ProcessInterrupts'
        started.add(n)
        run([prefix/'bin/pg_ctl', '-D', data[n], '-l', log, '-o', options, '-w', '-t', '30', 'start'], f'start-{n}')
        c = psycopg2.connect(host='127.0.0.1', port=ports[n], user='postgres', dbname='postgres',
            passfile=str(passfile), connect_timeout=5, options='-c statement_timeout=30000')
        c.autocommit = True; connections[n] = c
        assert query(n, 'SHOW data_directory') == [(str(data[n]),)]
        assert query(n, 'SHOW shardpg.first_shard_coordinator') == [('on',)]
        if a.election_timeout_ms is not None:
            assert query(n,'SHOW pg_raft.election_timeout_ms')==[(str(a.election_timeout_ms),)]
        if a.heartbeat_ms is not None:
            assert query(n,'SHOW pg_raft.heartbeat_ms')==[(str(a.heartbeat_ms),)]
        if a.prepare_timeout_ms is not None:
            assert query(n,"SELECT setting::integer FROM pg_settings WHERE name='shardpg.prepare_timeout_ms'")==[(a.prepare_timeout_ms,)]
        if a.coordinate_timeout_ms is not None:
            assert query(n,"SELECT setting::integer FROM pg_settings WHERE name='shardpg.coordinate_timeout_ms'")==[(a.coordinate_timeout_ms,)]
        observed=query(n,"SELECT name,setting::integer,boot_val::integer FROM pg_settings WHERE name IN "
            "('pg_raft.election_timeout_ms','pg_raft.heartbeat_ms','shardpg.prepare_timeout_ms',"
            "'shardpg.coordinate_timeout_ms') ORDER BY name")
        assert len(observed)==4
        result.setdefault('observed_timeout_profiles',{})[n]=observed;save()
        if a.default_timeouts:assert all(value==boot for name,value,boot in observed),observed
        # The short connection probe is not the management-phase budget.
        # Apply the declared management limit before startup baseline recovery
        # too; protocol PREPARE/coordinate/election defaults stay unchanged.
        query(n,'SET statement_timeout=%s',(a.management_timeout_ms,))
        query(n, 'SET citus.override_table_visibility=off')
        rows = query(n, 'SELECT request::text,shard_id,relation_oid,relfilenumber,creation_xid::text,authorization_frame '
                        'FROM partdist.shardpg_schema_creation_receipt ORDER BY shard_id')
        assert json.loads(json.dumps(rows, default=str)) == prior['physical_receipts'][str(n)], (n, rows)
        result.setdefault('prepared_at_startup',{})[n]=query(n,
            'SELECT gid,transaction::text,owner,database FROM pg_prepared_xacts ORDER BY gid')
        save()
    result['empty_schema_receipts_recovered_after_normal_restart'] = True
    # Startup must allow an election at the actual configured timeout. This
    # changes only this disposable profile's wait budget, never voter rules.
    deadline = time.monotonic()+max(75, 30+2*(a.election_timeout_ms or 1500)/1000)
    while True:
        status = {n: query(n, 'SELECT partdist.pg_raft_membership_status(0)')[0][0] for n in ports}
        leaders = [n for n, s in status.items() if s and s['role'] == 'leader']
        if a.resume_scale_add_from and len(leaders)==1:break  # CLI validates the in-flight configuration
        if len(leaders) == 1 and all(s and s['phase'] == 'stable' and s['committed_voters'] == list(ports) for s in status.values()): break
        assert time.monotonic() < deadline, status
        time.sleep(a.poll_seconds)
    if a.scale_from_recovered_run:
        recovered=json.loads((base/a.scale_from_recovered_run/'result.json').read_text())
        expected=[(i,1,cid,cid*i,(('business-' if cid==1 else 'native-')+str(i))*20)
                  for i in range(1,17) for cid in (1,2)]
        spec=importlib.util.spec_from_file_location('native_business_scale_cycle',root/'native_business_scale_cycle.py')
        module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
        module.run_cycle(query=query,business_read=business_read,run=run,save=save,result=result,
            ports=ports,data=data,connections=connections,started=started,prefix=prefix,fixture=fixture,
            root=root,passfile=passfile,expected_rows=expected,expected_new_audit_marker=False,
            recovered_run=recovered, resume_dir=(base/a.resume_scale_add_from if a.resume_scale_add_from else None))
        raise NativeInspectionComplete()
    if a.inspect_native_request_from:
        previous=json.loads((base/a.inspect_native_request_from/'result.json').read_text())
        assert previous['fixture']==a.fixture and not any(previous['cleanup'].values())
        full_xid=int(previous['mixed_native_driver_full_xid'])
        original=set(re.findall(r'Original VACU driver ([^,]+), request ([0-9a-f-]+), gxid ([0-9]+), coordinator ([0-9]+)',previous['error']))
        if original:
            assert len(original)==1
            gid,request,gxid,coord=original.pop()
        else:
            # A backend exit can lose both the reply and its error context.
            # Locate the original GID by the native XID captured before COMMIT.
            # The GID locates history only. A verdict needs committed proof.
            pending=[row[0] for row in result['prepared_at_startup'][1]
                     if int(row[1])==(full_xid & 0xffffffff)]
            assert len(pending)==1 and query(1,'SELECT pg_xact_status(%s::xid8)',(str(full_xid),))==[('in progress',)]
            gid=pending[0]
            gxid,coord,_=re.fullmatch(r'shardpg_fc_([1-9][0-9]*)_([1-9][0-9]*)_([1-9][0-9]*)',gid).groups()
            request=None
        inspection={'prior_run':a.inspect_native_request_from,'gid':gid,'request':request,
                    'gxid':int(gxid),'coordinator':int(coord),'native_full_xid':str(full_xid),
                    'no_business_reexecution':True,'nodes':{}}
        result['unknown_native_request_inspection']=inspection;save()
        inspection['driver_pg_status']=query(1,'SELECT pg_xact_status(%s::xid8)',
                                             (inspection['native_full_xid'],))
        inspection['driver_local_business']=query(1,'SELECT marker FROM public.schema_ddl_audit WHERE marker IN (999,1000) ORDER BY marker')
        for n in ports:
            state={'prepared':query(n,'SELECT gid,transaction::text FROM pg_prepared_xacts ORDER BY gid')}
            inspection['nodes'][n]=state;save()
            if query(n,'SELECT EXISTS(SELECT FROM partdist.shard_identity WHERE global_shard_id=%s)',(int(coord),))[0][0]:
                try:
                    state['native_history']=query(n,'SELECT partdist.pg_raft_dtx_driver_history(%s,%s)',(int(coord),int(gxid)))
                except psycopg2.Error as error:
                    state['history_error']={'sqlstate':error.pgcode,'message':error.diag.message_primary}
                else:
                    for (history,) in state['native_history']:
                        if not history:continue
                        manifest=history['driver_state']['manifest']
                        assert manifest['driver_gid']==gid and manifest['driver_node']==1
                        if inspection['request'] is None:
                            inspection['request']=manifest['request_uuid']
                        assert inspection['request'].replace('-','')==manifest['request_uuid']
            save()
        result['scope']='Inspect original unknown native request after restart; no business DML, verdict, PREPARE completion or migration is issued.'
        if a.resume_native_request:
            result['scope']='Resume the original requested native COMMIT from its verified committed PREPARE set. No business statement is replayed.'
            assert inspection['driver_pg_status']==[('in progress',)]
            assert inspection['driver_local_business']==[]
            group=int(coord);transaction=int(gxid)
            deadline=time.monotonic()+45
            while True:
                voters={n:member for n in ports if (member:=query(n,
                    'SELECT partdist.pg_raft_membership_status(%s)',(group,))[0][0]) and member['local_voter']}
                stable=voters and all(member['phase']=='stable' and set(member['committed_voters'])==set(voters)
                                      for member in voters.values())
                leaders=[n for n,member in voters.items() if member['role']=='leader']
                result.setdefault('native_resume_election',[]).append(voters);save()
                if stable and len(leaders)==1 and len({(m['generation'],m['config_index'],m['config_term'])
                                                       for m in voters.values()})==1:break
                assert time.monotonic()<deadline,('Original data group did not recover a stable leader',voters)
                time.sleep(2)
            states=[inspection['nodes'][n]['native_history'][0][0]['driver_state'] for n in voters]
            first=states[0]
            manifest=first['manifest'];parts=manifest['participants']
            assert all(s['manifest_frame']==first['manifest_frame'] and s['votes']==first['votes']
                       and (s['terminal'] is None or s['terminal']['verdict']==1) for s in states)
            assert sorted(int(i) for i in first['votes'])==list(range(len(parts)))
            drivers=[i for i,p in enumerate(parts) if p['is_driver']]
            assert len(drivers)==1 and int(first['votes'][str(drivers[0])]['native_xid'])==full_xid
            assert inspection['request']
            inspection['resume']={'voters':voters,'original_vote_set_verified':True};save()
            key=(group,transaction,inspection['request'])
            choice=query(leaders[0],'SELECT partdist.pg_raft_dtx_driver_choose_commit(%s,%s,%s::uuid)',key)[0][0]
            inspection['resume']['choice']=choice['driver_state']['choice'];save()
            final=query(leaders[0],'SELECT partdist.pg_raft_dtx_driver_final(%s,%s,1,%s::uuid)',key)[0][0]
            terminal=final['driver_state']['terminal']
            assert terminal['verdict']==1 and terminal['commit_ts']>0
            inspection['resume']['terminal']=terminal;save()
            deadline=time.monotonic()+120
            while query(1,'SELECT partdist.dtx_finish_decision(%s,%s,1,%s)',
                        (transaction,group,terminal['commit_ts']))!=[(True,)]:
                assert time.monotonic()<deadline,'Original local prepared COMMIT did not finish'
                time.sleep(1)
            await_prepared_delivery('resumed_original_native_commit')
            assert query(1,'SELECT pg_xact_status(%s::xid8)',(str(full_xid),))==[('committed',)]
            assert query(1,'SELECT marker FROM public.schema_ddl_audit WHERE marker IN (999,1000) ORDER BY marker')==[(999,)]
            inspection['resume']['local_original_xid_committed']=True
            assert business_read('SELECT c_w_id,c_d_id,c_id,c_balance,c_data FROM customer ORDER BY c_w_id,c_d_id,c_id')==[
                (i,1,cid,cid*i,(('business-' if cid==1 else 'native-')+str(i))*20)
                for i in range(1,17) for cid in (1,2)]
            inspection['resume']['business_rows_verified']=True
            await_prepared_delivery('resumed_original_native_business_read')
            save()
        raise NativeInspectionComplete()
    # Matching C libraries do not register new SQL entry points in an old
    # database. Install the actual native first-shard interface module before
    # either recovery or the current coordinator SQL can call those symbols.
    raft_driver_sql=Path('/source/pg-raft-src/sql/dtx_driver_seal.sql').read_text()
    native_proof_sql=Path('/source/pg-partdist-src/sql/native_prepared_proof.sql').read_text()
    readonly_finish_sql=Path('/source/pg-partdist-src/sql/readonly_branch_finish.sql').read_text()
    replayed_verdict_sql=Path('/source/pg-partdist-src/sql/replayed_verdict.sql').read_text()
    result['replayed_verdict_sql_installation']={
        'source_sha256':hashlib.sha256(replayed_verdict_sql.encode()).hexdigest(),
        'committed_nodes':[]}
    readonly_bodies=dict(re.findall(r'CREATE OR REPLACE FUNCTION partdist\.([a-z_]+)\(.*?AS \$fn\$(.*?)\$fn\$;',
                                   readonly_finish_sql,re.S))
    assert set(readonly_bodies)=={'readonly_branch_prepare','finish_readonly_branch_identity','finish_readonly_branch'}
    result['readonly_finish_sql_installation']={'source_sha256':hashlib.sha256(readonly_finish_sql.encode()).hexdigest(),
                                               'prior_definitions':{},'committed_nodes':[]}
    raft_installer=Path('/source/pg-raft-src/sql/pg_raft--1.0.sql').read_text()
    promotion_match=re.search(r'CREATE OR REPLACE FUNCTION (?:partdist\.)?pg_raft_promote_prepare_ex\s*\(',raft_installer)
    assert promotion_match,'Canonical promotion definition is missing'
    promotion_start=promotion_match.start()
    promotion_delimiter=re.search(r'\bAS\s+(\$[A-Za-z_0-9]*\$)',raft_installer[promotion_start:])
    assert promotion_delimiter,'Canonical promotion body delimiter is missing'
    promotion_tag=promotion_delimiter.group(1)
    promotion_body=promotion_start+promotion_delimiter.end()
    promotion_end=raft_installer.index(promotion_tag+';',promotion_body)+len(promotion_tag)+1
    promotion_sql=raft_installer[promotion_start:promotion_end]
    promotion_sql=re.sub(r'^(CREATE OR REPLACE FUNCTION )(?:partdist\.)?pg_raft_promote_prepare_ex',
                         r'\1partdist.pg_raft_promote_prepare_ex',promotion_sql,count=1)
    driver_interfaces=[
        'partdist.pg_raft_dtx_driver_seal(bigint,bigint,integer,text,bigint[],boolean,jsonb,uuid)',
        'partdist.pg_raft_group_driver_format(bigint,bigint,bigint,bigint,integer,text,uuid,uuid,uuid,oid)',
        'partdist.pg_raft_dtx_driver_is_sealed(bigint,bigint)',
        'partdist.pg_raft_dtx_driver_vote(bigint,bigint,uuid)',
        'partdist.pg_raft_dtx_branch_vote(bigint,bigint,text,uuid)',
        'partdist.pg_raft_dtx_driver_choose_commit(bigint,bigint,uuid)',
        'partdist.pg_raft_dtx_driver_final(bigint,bigint,integer,uuid)',
        'partdist.pg_raft_dtx_branch_command(bigint,text)',
        'partdist.pg_raft_dtx_driver_history(bigint,bigint)',
        'partdist.native_prepared_proof(text)',
        'partdist.native_prepared_driver_proof(text,bytea)',
        'partdist.native_prepared_scope_proof(text)',
        'partdist.native_prepared_driver_scope_proof(text,bytea)',
        'partdist.native_prepared_scope_held(text,text)',
        'partdist.native_prepared_branch_proof(text,bytea)',
        'partdist.native_prepared_branch_scope_proof(text,bytea)',
        'partdist.pending_finish_native_terminal(bigint)']
    result['raft_driver_sql_installation']={'source_sha256':hashlib.sha256(raft_driver_sql.encode()).hexdigest(),
                                          'native_proof_source_sha256':hashlib.sha256(native_proof_sql.encode()).hexdigest(),
                                          'promotion_source_sha256':hashlib.sha256(promotion_sql.encode()).hexdigest(),
                                          'interfaces':driver_interfaces,'committed_nodes':[]}
    for n in ports:
        query(n,'BEGIN');query(n,'SET LOCAL citus.enable_ddl_propagation=off')
        prior_definitions=query(n,"SELECT p.proname,p.prosrc FROM pg_proc p JOIN pg_namespace ns ON ns.oid=p.pronamespace "
            "WHERE ns.nspname='partdist' AND p.proname=ANY(%s) ORDER BY p.proname",(list(readonly_bodies),))
        result['readonly_finish_sql_installation']['prior_definitions'][n]=[
            {'name':name,'body':body,'matches_current':body.strip()==readonly_bodies[name].strip()}
            for name,body in prior_definitions]
        query(n,raft_driver_sql);query(n,native_proof_sql);query(n,promotion_sql)
        # Copied catalogs predate native-writer terminal recovery. Updating
        # these fixed function definitions is safe with original PREPAREs
        # still held and keeps the actual delivery path in sync with the C
        # binary. It issues no decision, replay or physical write.
        query(n,replayed_verdict_sql)
        query(n,readonly_finish_sql);query(n,'COMMIT')
        result['replayed_verdict_sql_installation']['committed_nodes'].append(n)
        result['readonly_finish_sql_installation']['committed_nodes'].append(n);save()
        assert query(n,'SELECT bool_and(to_regprocedure(s) IS NOT NULL) FROM unnest(%s::text[]) s',
                     (driver_interfaces,))==[(True,)]
        result['raft_driver_sql_installation']['committed_nodes'].append(n);save()
    upgrade_modules=['replica_schema.sql','onboarding_prepare.sql','replica_route.sql','table_activation.sql',
                     'dtx_driver_wire.sql','dtx_driver_replay.sql','dtx_driver_vote.sql',
                     'native_prepared_verdict.sql','dtx_driver_delivery.sql','dtx_scoped_poll.sql']
    result['installed_sql_modules']={module:hashlib.sha256(
        Path('/source/pg-partdist-src/sql',module).read_bytes()).hexdigest() for module in upgrade_modules}
    if a.reuse_installed_sql_from:
        installed=json.loads((base/a.reuse_installed_sql_from/'result.json').read_text())
        assert installed['fixture']==a.fixture and not any(installed['cleanup'].values())
        changed=[m for m in upgrade_modules if installed['installed_sql_modules'][m]!=result['installed_sql_modules'][m]]
        assert set(changed)<= {'native_prepared_verdict.sql'},('SQL schema change requires a separate drained upgrade',changed)
        # All nodes must have committed these EXACT module definitions in the
        # isolated fixture. A later business failure does not roll back their
        # independent installation transactions. Do not reissue ALTER TABLE
        # while an original PREPARED transaction retains its relation locks.
        expected=[installed['installed_sql_modules'][m] for m in upgrade_modules]
        for n in ports:
            history=[q for q in installed['queries'] if q['node']==n]
            first=next(i for i,q in enumerate(history) if hashlib.sha256(q['sql'].encode()).hexdigest()==expected[0])
            assert [hashlib.sha256(q['sql'].encode()).hexdigest() for q in history[first:first+len(expected)]]==expected
            assert history[first+len(expected)]['sql']=='COMMIT'
            assert all('error' not in q and 'rows' in q
                       for q in history[first:first+len(expected)+1])
            assert query(n,"SELECT to_regprocedure('partdist.dtx_driver_reindex_committed(bigint,oid,bigint)') IS NOT NULL")==[(True,)]
            if changed:
                query(n,'BEGIN');query(n,'SET LOCAL citus.enable_ddl_propagation=off')
                for module in changed:query(n,Path('/source/pg-partdist-src/sql',module).read_text())
                query(n,'COMMIT')
        result['function_only_sql_upgrade_modules']=changed
        result['reused_committed_sql_installation']=a.reuse_installed_sql_from;save()
    else:
        for n in ports:
            query(n, 'BEGIN'); query(n, 'SET LOCAL citus.enable_ddl_propagation=off')
            for module in upgrade_modules:
                query(n, Path('/source/pg-partdist-src/sql',module).read_text())
            query(n, 'COMMIT')
    operation = query(1, "SELECT operation_id::text FROM partdist.shardpg_onboarding_operation WHERE table_oid='customer'::regclass")[0][0]
    result['original_operation'] = operation;save()
    for shard in a.recover_original_shard:
        # Explicit controlled recovery of an ORIGINAL placement after a
        # demotion, using the existing production journal/OP_REBASE/FULL/END
        # protocol. The test neither edits progress rows nor invents a plan,
        # identity, vote, cursor, baseline, source marker or transaction verdict.
        deadline=time.monotonic()+a.startup_recovery_timeout
        original_request=None
        while True:
            recovery=query(1,'SELECT partdist.shardpg_onboarding_recover_original(%s::uuid,%s)',
                           (operation,shard))[0][0]
            result.setdefault('explicit_original_replica_recovery',[]).append({'shard':shard,'result':recovery});save()
            request=recovery.get('request')
            if request:
                if original_request is None:original_request=request
                assert request==original_request
            if recovery.get('state')=='original_replica_baseline_restored':break
            assert time.monotonic()<deadline,('Original replica recovery remains pending',shard,recovery)
            time.sleep(1)
    if a.await_recovered_nodes:
        # Startup readiness is a prerequisite for this test's business and
        # management traffic. Do not race full readiness scans against the
        # demux's exclusive recovery scope on each poll. This waits for the
        # actual production recovery workers; it installs no proof or cursor.
        deadline=time.monotonic()+a.startup_recovery_timeout
        while True:
            recovery={n:query(n,'SELECT partdist.node_recovery_ready(),partdist.demux_is_ready()')
                      for n in ports}
            result.setdefault('startup_recovery_observations',[]).append(recovery);save()
            if all(value==[(True,True)] for value in recovery.values()):break
            if a.recover_originals_on_demand:
                originals=query(1,'SELECT s.shard_id,s.placement_node,r.stage '
                    'FROM partdist.shardpg_onboarding_shard s '
                    'LEFT JOIN partdist.shardpg_onboarding_original_recovery r USING(operation_id,shard_id) '
                    'WHERE s.operation_id=%s ORDER BY s.shard_id',(operation,))
                for shard,node,stage in originals:
                    # The test's own observation history is lost on restart.
                    # Resume persistent requests even when their incomplete
                    # baseline causes the local readiness probe to fail early.
                    # Once restored, let demux certify the node without
                    # taking competing relation locks in this polling loop.
                    if stage=='restored':continue
                    if stage is None:
                        if recovery[node]==[(True,True)]:continue
                        try:
                            query(node,'SELECT partdist.pg_raft_group_local_recovery_status(%s)',(shard,))
                            continue
                        except psycopg2.Error as error:
                            if error.pgcode!='55000' or 'original replica requires a verified replay baseline after demotion' not in (error.diag.message_primary or ''):
                                continue
                    receipt=query(1,'SELECT partdist.shardpg_onboarding_recover_original(%s::uuid,%s)',(operation,shard))[0][0]
                    result.setdefault('on_demand_original_recovery',[]).append(
                        {'node':node,'group':shard,'prior_stage':stage,'receipt':receipt});save()
            assert time.monotonic()<deadline,('Native startup recovery did not finish',recovery)
            time.sleep(2)
    continued=(a.continue_native_business_from or a.continue_business_from or
               a.continue_committed_business_from or a.continue_before_first_write_from)
    if continued:
        preceding=json.loads((base/continued/'result.json').read_text())
        assert preceding['fixture']==a.fixture
        assert not any(preceding['cleanup'].values())
        previous_admission=preceding
        if a.retest_native_after_recovery:
            original=preceding['unknown_native_request_inspection']
            resumed=original['resume']
            assert preceding['passed'] and original['no_business_reexecution']
            assert resumed['local_original_xid_committed'] and resumed['business_rows_verified']
            previous_admission=json.loads((base/original['prior_run']/'result.json').read_text())
            assert previous_admission['fixture']==a.fixture
        assert previous_admission['original_operation']==operation
        if a.continue_before_first_write_from:
            assert preceding['followers_completed'] and not preceding['passed']
            assert any(q['node']==1 and q['sql']=='SELECT count(*) FROM customer' and
                       'error' in q for q in preceding['queries'])
            assert not any(q['node']==1 and q['sql'].startswith(
                ('INSERT INTO customer','UPDATE customer','INSERT INTO public.schema_ddl_audit'))
                for q in preceding['queries'])
            result['continued_before_first_write_from']=continued
        elif a.continue_committed_business_from:
            old_queries=preceding['queries']
            writes=[i for i,q in enumerate(old_queries) if q['node']==1 and
                    q['sql'].startswith('INSERT INTO customer')]
            assert len(writes)==1
            i=writes[0];write=old_queries[i];commit=old_queries[i+1]
            assert "SELECT i,1,1,i::numeric" in write['sql'] and 'error' not in write and 'rows' in write
            assert commit['node']==1 and commit['sql']=='COMMIT'
            later_writes=[]
            for j,q in enumerate(old_queries[i+2:],i+2):
                if q['node']==1 and q['sql'].startswith(
                    ('INSERT INTO customer','UPDATE customer','INSERT INTO public.schema_ddl_audit')):
                    later_writes.append(j)
            if later_writes:
                assert 'error' not in commit and len(later_writes)==1
                j=later_writes[0]
                transaction=old_queries[j-1:j+2]
                assert [q['sql'] for q in transaction]==[
                    'BEGIN','UPDATE customer SET c_balance=c_balance+1000','ROLLBACK']
                assert all(q['node']==1 and 'error' not in q and 'rows' in q for q in transaction)
                result['continuing_original_successful_rollback']={'run':continued,'rollback':transaction[-1]}
            result['normal_path_timings_seconds']=preceding['normal_path_timings_seconds']
            if 'error' not in commit:
                assert 'rows' in commit
                result['continuing_original_successful_write_commit']={'run':continued,'commit':commit}
            else:
                # A failed reply can be resumed only with a positive terminal
                # result from the original coordinator's durable replicas.
                # A chosen COMMIT without a timestamp still stops this test.
                identities=set(re.findall(r'VACU transaction ([0-9]+), coordinator shard ([0-9]+)',
                                          preceding['error']))
                assert len(identities)==1, identities
                gxid,coord=map(int,identities.pop())
                voters=None
                outcomes={}
                for n in ports:
                    members=query(n,'SELECT partdist.pg_raft_membership_status(%s)',(coord,))[0][0]
                    if not members or not members['local_voter']:continue
                    assert members['phase']=='stable' and n in members['committed_voters'],members
                    if voters is None:voters=members['committed_voters']
                    assert voters==members['committed_voters'],members
                    outcomes[n]=query(n,'SELECT * FROM partdist.dtx_peek(%s,%s)',(coord,gxid))
                assert voters and set(outcomes)==set(voters),outcomes
                assert all(len(rows)==1 and rows[0][0]==1 and rows[0][1]>0
                           for rows in outcomes.values()),outcomes
                assert len({rows[0][1] for rows in outcomes.values()})==1,outcomes
                result['continuing_original_recovered_write_commit']={
                    'run':continued,'client_commit':commit,'gxid':gxid,
                    'coordinator':coord,'voter_outcomes':outcomes}
                save()
        elif not a.retest_native_after_recovery:
            assert preceding.get('business_commit_and_rollback')
        assert previous_admission['onboarding']['state']=='active'
        result['onboarding']=query(1,"SELECT partdist.shardpg_onboarding_status('customer'::regclass)")[0][0]
        assert result['onboarding']['state']=='active'
        result['initial_data_groups_admitted']=True
        result['followers_completed']=True
        result['continuing_confirmed_business_run']=continued
        if a.continue_native_business_from and not a.retest_native_after_recovery:
            assert preceding.get('native_driver_original_prepare_choice_and_final_verified')
            assert preceding.get('native_driver_delivery_drained')
            result['mixed_native_driver_full_xid']=preceding['mixed_native_driver_full_xid']
    if a.verify_mvcc_receipt:
        source, gid, allocation = query(1,
            'SELECT f.source_node,f.shard_id,s.allocation_request::text '
            'FROM partdist.shardpg_onboarding_follower f '
            'JOIN partdist.shardpg_onboarding_shard s USING(operation_id,shard_id) '
            "WHERE f.operation_id=%s AND f.stage<>'planned' ORDER BY f.shard_id,f.target_node LIMIT 1",
            (operation,))[0]
        receipt_path = data[source]/'pg_shard_mvcc_admission'/str(gid)
        receipt_bytes = receipt_path.read_bytes()
        status = query(source, 'SELECT partdist.pg_raft_membership_status(%s)', (gid,))[0][0]
        # The same immutable receipt must remain observable after FINAL too;
        # requiring a pending learner made the fixture reject actual progress.
        assert status['local_voter'] and status['phase'] == 'stable', status

        def recovered(request=allocation):
            for retry in range(10):
                try:
                    return query(source, 'SELECT partdist.pg_raft_mvcc_install_initial_receipt(%s,%s::uuid)',
                                 (gid, request))[0][0]
                except psycopg2.Error as error:
                    # The authority lookup can race an ordinary election or
                    # control catchup. This retry retains all original IDs.
                    if not any(word in (error.diag.message_primary or str(error)) for word in
                               ['fresh control', 'control epoch changed', 'transition is busy',
                                'physical relation is busy']): raise
                    if retry == 9: raise
                    time.sleep(.3)

        first = recovered()
        assert first['state'] == 'registration_durable' and first['already_registered']
        try:
            query(source, 'SELECT partdist.shard_mvcc_onboarding_register(%s,%s::uuid)', (gid, allocation))
            raise AssertionError('Direct MVCC writer accepted an absent native proof')
        except psycopg2.Error as error:
            # After FINAL/restart this original node may still be a follower.
            # Either of these explicit guards must reject the direct writer;
            # the native read-only DONE observation does not grant that scope.
            assert ((error.pgcode == '0A000' and 'verified, locked initial-history proof' in error.diag.message_primary)
                    or (error.pgcode == '55000' and 'original allocated, fenced, active data-group leader' in error.diag.message_primary))
        try:
            recovered('11111111-2222-4333-8444-555555555555')
            raise AssertionError('Native MVCC accepted a different original allocation')
        except psycopg2.Error as error:
            assert error.pgcode == '22023' and 'allocation UUID differs' in error.diag.message_primary
        second = recovered()
        assert second == first and receipt_path.read_bytes() == receipt_bytes
        after = query(source, 'SELECT partdist.pg_raft_membership_status(%s)', (gid,))[0][0]
        assert after['committed_voters'] == status['committed_voters']
        assert after['learners'] == status['learners']
        result['mvcc_receipt_recovered'] = {
            'source': source, 'group': gid, 'allocation': allocation,
            'receipt_sha256_unchanged': hashlib.sha256(receipt_bytes).hexdigest(),
            'first': first, 'second': second, 'membership_unchanged': True,
            'absent_proof_and_wrong_allocation_rejected': True}
    last_unconfirmed = None
    same_unconfirmed = 0
    unconfirmed_since = None
    # The bounded physical baseline may take longer than the short status
    # probes on a CPU-limited five-postmaster fixture. Its original UUID and
    # durable phase are retained; a timed-out caller is an unknown result.
    # Match shardpgctl's ordinary 300-second management request budget.
    # A baseline emits a whole bounded image before returning its next
    # durable stage; the former 90-second fixture canceled it prematurely.
    # Neither a larger budget nor partial descriptors count as acceptance.
    query(1, 'SET statement_timeout=%s', (a.management_timeout_ms,))
    phase_budget=max(180,a.management_timeout_ms/1000,a.no_progress_timeout)
    admission_deadline = time.monotonic()+phase_budget
    confirmed_progress = set()
    for attempt in range(0 if (a.verify_mvcc_receipt or continued) else (512 if a.followers else 20)):
        assert time.monotonic() < admission_deadline, 'Original onboarding did not progress within the bounded admission window'
        try:
            rows = query(1, 'SELECT * FROM shardpg.resume_table_onboarding(%s)', (operation,))
        except psycopg2.Error as error:
            if error.pgcode != '57014': raise
            # This is a management observation with independently committed
            # remote steps, not a business write. Cancellation loses its
            # reply, not necessarily its effect. Resume the SAME operation;
            # retain the failed query and the existing no-progress deadline.
            rows = [('management_reply_unknown', {
                'operation_id': operation, 'sqlstate': error.pgcode,
                'message': error.diag.message_primary,
                'retry_same_operation': True, 'source_cleanup_allowed': False})]
        result['steps'].append({'attempt': attempt, 'rows': rows})
        if a.debug_stacks and 'native fileset group transition is busy' in json.dumps(rows):
            gid=rows[0][1].get('shard_id')
            evidence=result.setdefault('transition_lock_evidence',{})
            if gid and str(gid) not in evidence:
                evidence[str(gid)]={}
                for n in ports:
                    evidence[str(gid)][n]=query(n,
                        "SELECT l.pid,l.database,l.classid,l.objid,l.objsubid,l.mode,l.granted,"
                        "a.backend_type,a.state,a.wait_event_type,a.wait_event,left(a.query,250) "
                        "FROM pg_locks l LEFT JOIN pg_stat_activity a ON a.pid=l.pid "
                        "WHERE l.locktype='advisory' AND l.objid=%s ORDER BY l.pid,l.granted",(gid,))
                save()
        for state, detail in rows:
            if state=='original_replica_recovery':
                recovery=detail.get('result') or {}
                phase=recovery.get('state')
                if phase in ('original_recovery_request_recorded','baseline_committed',
                             'original_replica_baseline_restored'):
                    key=(phase,detail.get('shard_id'),recovery.get('request'))
                    if key not in confirmed_progress:
                        confirmed_progress.add(key)
                        admission_deadline=time.monotonic()+phase_budget
            if state in ('mvcc_registered', 'invited', 'storage_prepared',
                         'baseline_committed', 'baseline_restored', 'admitted',
                         'verified', 'joint_committed', 'final_committed',
                         'follower_request_recorded', 'membership_ready'):
                key = (state, detail.get('shard_id'), detail.get('target_node'), detail.get('invitation'))
                if key not in confirmed_progress:
                    confirmed_progress.add(key)
                    admission_deadline = time.monotonic()+phase_budget
        observed = query(1, "SELECT partdist.shardpg_onboarding_status('customer'::regclass)")[0][0]
        result['onboarding'] = observed; save()
        if all(s['stage'] == 'placement_admitted' and s['outcome'] == 'confirmed' for s in observed['shards']):
            result['initial_data_groups_admitted'] = True
            if not a.followers: break
        if a.business and (rows[0][0] in ('membership_ready','activation_pending') or
                           observed['state'] in ('activation_authorized','active')):
            assert observed['operation_id']==operation
            try:
                activation=query(1,"SELECT * FROM shardpg.activate_table('customer')")
            except psycopg2.Error as error:
                message=error.diag.message_primary or ''
                if error.pgcode not in ('57014','55000','55P03','P0001') or not (
                        error.pgcode=='57014' or any(word in message for word in
                        ('pending','unknown','changed','quorum','busy','not physically ready',
                         'replica route is not current at',
                         'replica route requires the stable committed data leader configuration'))): raise
                activation={'outcome':'unknown_or_pending','sqlstate':error.pgcode,
                            'message':message,'retry_same_operation':operation}
            result.setdefault('activation_steps',[]).append(activation); save()
            observed=query(1,"SELECT partdist.shardpg_onboarding_status('customer'::regclass)")[0][0]
            assert observed['operation_id']==operation
            result['onboarding']=observed; save()
            if observed['state']=='activation_authorized' and ('activation_authorized',) not in confirmed_progress:
                confirmed_progress.add(('activation_authorized',))
                admission_deadline=time.monotonic()+phase_budget
            if observed['state']!='active': continue
        if a.followers and (observed['state'] in ('activation_authorized', 'active') or
                            (not a.business and rows[0][0]=='membership_ready')):
            result['followers_completed'] = True
            break
        if a.through_learner_storage and rows[0][0] == 'storage_prepared':
            detail = rows[0][1]
            gid, source, target = detail['shard_id'], detail['source_node'], detail['target_node']
            membership = query(source, 'SELECT partdist.pg_raft_membership_status(%s)', (gid,))[0][0]
            assert membership['committed_voters'] == [source] and target in membership['learners']
            local = query(target, 'SELECT partdist.pg_raft_local_incarnation_status(%s)', (gid,))[0][0]
            assert local['state'] == 'staging' and local['request_id'] == detail['invitation']
            saved = query(target,
                'SELECT invitation::text,source_node,target_node,local_oid,relfilenode '
                'FROM partdist.learner_storage_prepare WHERE group_id=%s', (gid,))[0]
            assert saved[:3] == (detail['invitation'], source, target)
            assert saved[3:] == (detail['result']['local_oid'], detail['result']['relfilenode'])
            own = [r for r in prior['physical_receipts'][str(target)] if r[1] != gid]
            assert own, 'Target must already have another original shard'
            for original in own:
                assert query(target, 'SELECT relfilenode,pg_relation_size(oid) FROM pg_class WHERE oid=%s',
                             (original[2],)) == [(original[3], 0)]
            result['learner_storage_completed'] = {'detail': detail, 'membership': membership,
                'target_incarnation': local, 'original_shards_preserved': own}
            break
        combined = json.dumps(rows)
        if any(word in combined for word in ['unknown', 'failed', 'unavailable']) or any(
                (row[0].endswith('_pending') or row[0]=='pending') and row[1].get('message') for row in rows):
            result.setdefault('first_unconfirmed', {'attempt': attempt, 'rows': rows})
            if combined == last_unconfirmed:
                same_unconfirmed += 1
            else:
                same_unconfirmed = 1
                unconfirmed_since = time.monotonic()
            last_unconfirmed = combined
            transient = any(word in combined for word in (
                'no stable current-term committed prefix', 'fresh control',
                'waiting for its control anchor', 'Resource temporarily unavailable',
                'did not acknowledge group', 'current-term quorum barrier',
                'native fileset group transition is busy',
                'replay or business access is busy', 'replay is busy',
                'replica physical replay is still behind',
                'stable applied source prefix', 'prefix or another membership change is still pending'))
            # Conditional lock/quorum observations retain the same request.
            # Let the existing bounded per-phase deadline govern them; three
            # quick polls are not evidence that an active peer has failed.
            if same_unconfirmed >= 3 and not transient:
                raise AssertionError('Same production stage remains unconfirmed after idempotent retries: '+combined)
        time.sleep(a.poll_seconds)
    assert a.verify_mvcc_receipt or result.get('initial_data_groups_admitted'), result.get('onboarding')
    if not a.followers and not a.verify_mvcc_receipt:
        result['initial_checkpoints'] = {}
        for n, receipts in prior['physical_receipts'].items():
            for receipt in receipts:
                path = data[int(n)]/'pg_parwal'/str(receipt[2])/'checkpoint'
                raw = path.read_bytes()
                assert len(raw) == struct.calcsize('@IIQQ'), path
                magic, relation, wal_lsn, part_lsn = struct.unpack('@IIQQ', raw)
                assert (magic, relation, wal_lsn, part_lsn) == (0x43484B50, receipt[3], 0, 0), path
                result['initial_checkpoints'][str(path)] = {
                    'relfilenumber': relation, 'pg_wal_lsn': wal_lsn, 'partition_lsn': part_lsn}
    if a.followers:
        assert result.get('learner_storage_completed') if a.through_learner_storage else result.get('followers_completed'), result.get('onboarding')
    if a.business:
        assert result['onboarding']['state']=='active',result['onboarding']
        recovery_deadline=time.monotonic()+90
        while True:
            recovery={n:query(n,'SELECT partdist.node_recovery_ready(),partdist.demux_is_ready()')
                      for n in ports}
            result['used_node_recovery_status']=recovery;save()
            if all(value==[(True,True)] for value in recovery.values()):break
            assert time.monotonic()<recovery_deadline,('Used-node recovery is incomplete',recovery)
            time.sleep(a.poll_seconds)
        result['recovered_follower_replay_roles']={}
        for n in ports:
            roles=query(n,'SELECT g.group_id,g.state,s.local_oid,r.armed '
                        'FROM partdist.pg_raft_group_status() g '
                        'JOIN partdist.shard_identity s ON s.global_shard_id=g.group_id '
                        'LEFT JOIN partdist.replay_status() r ON r.shard=s.local_oid '
                        "WHERE g.group_id>0 ORDER BY g.group_id")
            result['recovered_follower_replay_roles'][n]=roles;save()
            assert all(armed is True for gid,role,oid,armed in roles if role=='follower'),roles
        result['driver_protocol_before_business']=query(1,'SELECT partdist.dtx_driver_protocol_status()')[0][0]
        if a.upgrade_driver_format:
            # Real controlled upgrade of this legacy fixture's durable reader
            # format, never a capability-return override. The subreaper
            # verified zero postmasters before startup and the exact private
            # binary hashes above; no external application can connect to
            # these loopback-only private ports. Invoke the production upgrade
            # API separately on every actual voter using its original current
            # configuration and exact postmaster identity. It validates the
            # full RDL + physical prefix before syncing its minimum format.
            # It explicitly grants NO driver authorization or positive vote.
            # Install the actual reader format before the first business
            # transaction, including a distributed SELECT. The unchanged
            # empty-table assertion below still runs before any INSERT;
            # this administrative upgrade grants no transaction outcome.
            result['native_format_upgrade']={'artifacts':build['artifacts'],
                'all_old_postmasters_stopped_before_start':True,'nodes':{}}
            for n in ports:
                # This is a full-history administrative verifier, with the
                # same budget as the other management statements. The
                # startup connection's short probe timeout must not cancel
                # its independently durable format installation midway.
                query(n,'SET statement_timeout=%s',(a.management_timeout_ms,))
                status=query(n,'SELECT partdist.dtx_driver_protocol_status()')[0][0]
                assert all(status.get(key) is True for key in (
                    'native_driver_hooks_installed','native_prepared_image_ready',
                    'native_prepared_scope_ready','native_prepared_finish_ready')),status
                members=query(n,'SELECT partdist.pg_raft_membership_status(group_id) '
                              'FROM partdist.pg_raft_group_status() WHERE group_id>0 ORDER BY group_id')
                original_startup=query(n,'SELECT pg_postmaster_start_time()')[0][0]
                receipts=[]
                result['native_format_upgrade']['nodes'][n]=receipts
                for (m,) in members:
                    assert m['local_voter'] and m['phase']=='stable' and not m['learners'],m
                    fixed=(m['group_id'],m['generation'],m['config_index'],m['config_term'],original_startup)
                    deadline=time.monotonic()+120
                    while True:
                        try:
                            receipt=query(n,'SELECT partdist.pg_raft_group_dtx_driver_capability('
                                '%s,%s,%s,%s,%s::timestamptz)',fixed)[0][0]
                            break
                        except psycopg2.Error as error:
                            # This fixed idempotent installer re-reads/syncs
                            # the real marker and complete durable history on
                            # every call. An idle-prefix/lease race therefore
                            # retains the exact group/config/startup identity;
                            # it cannot allocate a new history or grant a vote.
                            # Connection loss is not transparently reissued.
                            if error.pgcode not in ('55P03','55000','57014'):raise
                            result.setdefault('native_format_upgrade_pending',[]).append({
                                'node':n,'fixed_request':fixed,'sqlstate':error.pgcode,
                                'message':error.diag.message_primary,
                                'detail':error.diag.message_detail,
                                'retry_same_request':True})
                            save()
                            if time.monotonic()>=deadline:raise
                            time.sleep(1)
                    receipts.append(receipt);save()
                    assert receipt['node_id']==n and receipt['group_id']==m['group_id']
                    assert receipt['capabilities'] & 8 and receipt['driver_authorized'] is False
        # A historical activation receipt proves completion of that request,
        # not that a subsequent restart has finished the current-term leader
        # handover. Wait for the actual production promotion and routing
        # workers; never publish a test route or change a promotion marker.
        deadline=time.monotonic()+300
        previous_ready=None
        while True:
            leaders=[]
            for n in ports:
                for row in query(n,'SELECT g.group_id,g.current_term,s.local_oid,'
                        'partdist.pg_raft_group_service_ready(g.group_id),'
                        'partdist.shard_promoted_selfheld(s.local_oid) '
                        'FROM partdist.pg_raft_group_status() g '
                        'JOIN partdist.shard_identity s ON s.global_shard_id=g.group_id '
                        "WHERE g.group_id>0 AND g.state='leader' ORDER BY g.group_id"):
                    leaders.append((n,*row))
            routes=query(1,'SELECT partition_id::bigint,primary_node,primary_term '
                           'FROM partdist.partition_map ORDER BY partition_id')
            observation={'leaders':leaders,'routes':routes}
            if observation!=previous_ready:
                result.setdefault('current_service_readiness',[]).append(observation);save()
                previous_ready=observation
            ready=(len(leaders)==4 and len({r[1] for r in leaders})==4 and
                   all(service and promoted for n,gid,term,oid,service,promoted in leaders) and
                   all((gid,n,term) in routes for n,gid,term,oid,service,promoted in leaders))
            if ready:break
            assert time.monotonic()<deadline,('Current data leader handover or route is incomplete',observation)
            time.sleep(2)
        # Start every original node before asking normal decision delivery to
        # resolve a prepared transaction retained by a preceding failed run.
        # Its absence before peers start is not a restart requirement. No
        # manual verdict or business re-execution is permitted here.
        await_prepared_delivery('recovered_prior_requests_before_business')
        # This legacy fixture predates native driver orchestration. Upgrade
        # its actual coordinator definitions after its retained PREPAREs have
        # drained, before any new business transaction. Matching libraries
        # and a few wrapper declarations do not make old SQL a current VACU
        # runtime. These are the exact product modules, with ordinary atomic
        # local DDL commits and no table/route/history edits by the fixture.
        protocol_modules=['first_shard_coordinator.sql','dtx_outcomes.sql',
            'dtx_driver_wire.sql','dtx_driver_replay.sql','dtx_driver_vote.sql',
            'native_prepared_verdict.sql','dtx_driver_delivery.sql','dtx_scoped_poll.sql']
        result['business_protocol_sql_installation']={
            'modules':{m:hashlib.sha256(Path('/source/pg-partdist-src/sql',m).read_bytes()).hexdigest()
                       for m in protocol_modules},'committed_nodes':[]}
        for n in ports:
            query(n,'BEGIN');query(n,'SET LOCAL citus.enable_ddl_propagation=off')
            for module in protocol_modules:query(n,Path('/source/pg-partdist-src/sql',module).read_text())
            query(n,'COMMIT')
            result['business_protocol_sql_installation']['committed_nodes'].append(n);save()
        if a.debug_stacks:
            for n in ports:
                observer=threading.Thread(target=observe_business_locks,args=(n,),daemon=True)
                observer.start();business_observers.append(observer)
        if a.reconcile_prior_business_from:
            previous=json.loads((base/a.reconcile_prior_business_from/'result.json').read_text())
            assert previous['fixture']==a.fixture and not any(previous['cleanup'].values())
            failed=[q for q in previous['queries'] if q['node']==1 and
                    (q['sql']=='COMMIT' or q['sql'].startswith('INSERT INTO customer')) and 'error' in q]
            identities=re.findall(r'VACU transaction ([0-9]+), coordinator shard ([0-9]+)',previous['error'])
            if a.reconcile_prior_branch_gid:
                # Accept a locator only if the ORIGINAL failed runtime logged
                # that exact GID in a production enlistment request. This does
                # not infer an outcome; native committed ABORT is still
                # independently required below before ANY replacement DML.
                matches=re.fullmatch(r'shardpg_fc_([0-9]+)_([0-9]+)_([0-9]+)',a.reconcile_prior_branch_gid)
                gxid,coord,connection=matches.groups()
                needle=f"partdist.dtx_enlist({gxid},{coord},'{a.reconcile_prior_branch_gid}'"
                assert any(needle in log.read_text() for log in (base/a.reconcile_prior_business_from).glob('node*.log'))
                assert not identities or set(identities)=={(gxid,coord)}
                identities=[(gxid,coord)]
            assert len(failed)==1 and len(set(identities))==1
            gxid,coord=map(int,identities[0])
            recovered={'prior_run':a.reconcile_prior_business_from,'gxid':gxid,
                       'coordinator':coord,'outcomes':{}}
            result['prior_business_outcome_reconciliation']=recovered;save()
            for n in ports:
                if query(n,'SELECT EXISTS(SELECT FROM partdist.shard_identity WHERE global_shard_id=%s)',(coord,))[0][0]:
                    # dtx_peek validates committed RDL and exact physical
                    # decision bytes. A SQL locator or absence is insufficient.
                    rows=query(n,'SELECT * FROM partdist.dtx_peek(%s,%s)',(coord,gxid))
                    recovered['outcomes'][n]=rows;save()
                    assert not rows or rows==[(2,0)],('Prior write requires outcome-specific continuation',recovered)
            assert any(rows==[(2,0)] for rows in recovered['outcomes'].values()),(
                'Original write has no verified ABORT; preserve it without repeating DML',recovered)
            recovered['verified_abort_before_new_write']=True;save()
        # Real user DML, no control capability, test hook or metadata commit
        # scope. An error/lost reply is retained and NEVER retries the write.
        if not a.continue_native_business_from and not a.native_first:
            if not (a.continue_business_from or a.continue_committed_business_from):
                assert business_read('SELECT count(*) FROM customer')==[(0,)]
                result['normal_path_timings_seconds']={'empty_distributed_read':result['business_read_observations'][-1]['seconds']};save()
                query(1,'BEGIN')
                query(1,"INSERT INTO customer(c_w_id,c_d_id,c_id,c_balance,c_data) "
                        "SELECT i,1,1,i::numeric,repeat('business-'||i::text,20) FROM generate_series(1,16) i")
                result['normal_path_timings_seconds']['initial_insert_execution']=result['queries'][-1]['seconds'];save()
                query(1,'COMMIT')
                result['normal_path_timings_seconds']['initial_write_commit']=result['queries'][-1]['seconds'];save()
            assert business_read('SELECT count(*),sum(c_balance) FROM customer')==[(16,136)]
            assert business_read("SELECT c_w_id,c_d_id,c_id,c_balance,c_data FROM customer ORDER BY c_w_id")==[
                (i,1,1,i,('business-'+str(i))*20) for i in range(1,17)]
            if 'continuing_original_successful_rollback' not in result:
                query(1,'BEGIN')
                query(1,'UPDATE customer SET c_balance=c_balance+1000')
                query(1,'ROLLBACK')
                assert business_read('SELECT count(*),sum(c_balance) FROM customer')==[(16,136)]
            result['business_commit_and_rollback']=True
            await_prepared_delivery('business_commit_and_rollback')
        if not a.continue_native_business_from:
            # Force a native PG driver with real local state and remote shard
            # branches. A router-only commit does not accept this path.
            assert business_read('SELECT count(*) FROM public.schema_ddl_audit WHERE marker=999')==[(0,)]
            query(1,'BEGIN')
            query(1,'INSERT INTO public.schema_ddl_audit VALUES(999)')
            if a.native_first:
                query(1,"INSERT INTO customer(c_w_id,c_d_id,c_id,c_balance,c_data) "
                        "SELECT i,1,1,i::numeric,repeat('business-'||i::text,20) FROM generate_series(1,16) i")
            query(1,"INSERT INTO customer(c_w_id,c_d_id,c_id,c_balance,c_data) "
                    "SELECT i,1,2,(2*i)::numeric,repeat('native-'||i::text,20) FROM generate_series(1,16) i")
            result['mixed_native_driver_full_xid']=query(1,'SELECT pg_current_xact_id()::text')[0][0]
            save()
            query(1,'COMMIT')
            result.setdefault('normal_path_timings_seconds',{})['mixed_native_commit']=result['queries'][-1]['seconds'];save()
            assert business_read('SELECT count(*),sum(c_balance) FROM customer')==[(32,408)]
            assert business_read('SELECT count(*) FROM public.schema_ddl_audit WHERE marker=999')==[(1,)]
            query(1,'BEGIN')
            query(1,'INSERT INTO public.schema_ddl_audit VALUES(1000)')
            query(1,'UPDATE customer SET c_balance=c_balance+2000')
            query(1,'ROLLBACK')
        additional_balance=0
        if a.retest_native_after_recovery:
            # The preceding request already committed; these are new business
            # writes with a different audit marker and different shard effects.
            # The original recovery run verified every existing row. Measure
            # the independent distributed read on the new committed data.
            result['normal_path_timings_seconds']={}
            assert query(1,'SELECT count(*) FROM public.schema_ddl_audit WHERE marker=1001')==[(0,)]
            query(1,'BEGIN')
            query(1,'INSERT INTO public.schema_ddl_audit VALUES(1001)')
            query(1,'UPDATE customer SET c_balance=c_balance+10 WHERE c_id=2')
            result['mixed_native_driver_full_xid']=query(1,'SELECT pg_current_xact_id()::text')[0][0];save()
            query(1,'COMMIT')
            result['normal_path_timings_seconds']['mixed_native_commit']=result['queries'][-1]['seconds'];save()
            additional_balance=10
            assert business_read('SELECT count(*),sum(c_balance) FROM customer')==[(32,568)]
            result['normal_path_timings_seconds']['read_after_new_native_commit']=result['business_read_observations'][-1]['seconds'];save()
            assert query(1,'SELECT count(*) FROM public.schema_ddl_audit WHERE marker=1001')==[(1,)]
            query(1,'BEGIN')
            query(1,'INSERT INTO public.schema_ddl_audit VALUES(1000)')
            query(1,'UPDATE customer SET c_balance=c_balance+2000')
            query(1,'ROLLBACK')
        # On the restart path, re-read the committed data and exact original
        # native history below, without issuing either original INSERT again.
        assert business_read('SELECT count(*),sum(c_balance) FROM customer')==[(32,408+16*additional_balance)]
        expected_rows=[
            (i,1,cid,cid*i+(additional_balance if cid==2 else 0),(('business-' if cid==1 else 'native-')+str(i))*20)
            for i in range(1,17) for cid in (1,2)]
        assert business_read('SELECT c_w_id,c_d_id,c_id,c_balance,c_data FROM customer ORDER BY c_w_id,c_d_id,c_id')==expected_rows
        assert business_read('SELECT count(*) FROM public.schema_ddl_audit WHERE marker=999')==[(1,)]
        assert business_read('SELECT count(*) FROM public.schema_ddl_audit WHERE marker=1000')==[(0,)]
        result['business_commit_and_rollback']=True
        result['native_driver_local_and_remote_commit_and_rollback']=True
        await_prepared_delivery('native_driver_local_and_remote_commit_and_rollback')
        result['native_driver_delivery_drained']=True
        # Prove the mixed local/remote COMMIT actually used the native driver.
        # SQL state rows locate requests only. Every positive inspection below
        # independently re-reads committed RDL + exact ParWAL and reconstructs
        # the immutable manifest, native PREPARE votes, choice and final.
        locators={}
        for n in ports:
            for coord,gxid in query(n,"SELECT coord_gsid,gxid FROM partdist.dtx_driver_state "
                    "WHERE state->'manifest'->>'driver_node'='1' ORDER BY coord_gsid,gxid"):
                locators.setdefault((coord,gxid),[]).append(n)
        native_evidence=[]
        expected_xid=int(result['mixed_native_driver_full_xid'])
        for (coord,gxid),nodes in locators.items():
            for n in nodes:
                inspection=query(n,'SELECT partdist.pg_raft_dtx_driver_history(%s,%s)',(coord,gxid))[0][0]
                if not inspection:continue
                state=inspection['driver_state'];manifest=state['manifest']
                parts=manifest['participants']
                drivers=[(i,p) for i,p in enumerate(parts) if p['is_driver']]
                if len(drivers)!=1:continue
                driver_index,driver=drivers[0]
                vote=state['votes'].get(str(driver_index))
                if not vote or int(vote['native_xid'])!=expected_xid:continue
                assert inspection['legacy_outcome'] is False,inspection
                assert manifest['kind']==7 and manifest['driver_node']==1
                assert driver['node']==1 and driver['local_nonshard_writes'] is True
                assert not driver['shards'] and len(parts)>=2
                assert sorted({g for p in parts for g in p['shards']})==[
                    s['shard_id'] for s in result['onboarding']['shards']]
                assert len(state['votes'])==len(parts)
                assert all(int(v['native_xid'])>0 and len(v['evidence'])==64 and
                           int(v['evidence'],16)!=0 for v in state['votes'].values())
                choice=state['choice'];terminal=state['terminal']
                assert max(v['plsn'] for v in state['votes'].values())<choice['plsn']<terminal['plsn']
                assert terminal['verdict']==1 and terminal['commit_ts']>0
                assert terminal['plsn']<=inspection['committed_plsn']
                native_evidence.append({'node':n,'coordinator':coord,'gxid':gxid,
                                        'inspection':inspection})
                result['native_driver_positive_history']=native_evidence;save()
        assert native_evidence,'Mixed business rows alone cannot prove native PREPARE and decision delivery'
        assert len({(e['coordinator'],e['gxid']) for e in native_evidence})==1,native_evidence
        result['native_driver_original_prepare_choice_and_final_verified']=True
        result['native_driver_restart_recovery_verified']=bool(a.continue_native_business_from and not a.retest_native_after_recovery)
        result['original_crashed_native_request_recovery_verified']=a.retest_native_after_recovery
        result['business_native_driver_and_migration_accepted']=False
        if a.normal_scale_cycle:
            spec=importlib.util.spec_from_file_location('native_business_scale_cycle',
                root/'native_business_scale_cycle.py')
            module=importlib.util.module_from_spec(spec);spec.loader.exec_module(module)
            module.run_cycle(query=query,business_read=business_read,run=run,save=save,
                result=result,ports=ports,data=data,connections=connections,started=started,
                prefix=prefix,fixture=fixture,root=root,passfile=passfile,
                expected_rows=expected_rows,expected_new_audit_marker=a.retest_native_after_recovery)
    result['passed'] = True
except NativeInspectionComplete:
    result['passed']=True
except BaseException:
    result['error'] = traceback.format_exc()
    result['diagnostics'] = {}
    for n in connections:
        try:
            if connections[n].get_transaction_status()==psycopg2.extensions.TRANSACTION_STATUS_INERROR:
                query(n,'ROLLBACK')
            query(n, 'SET statement_timeout=3000')
            result['diagnostics'][n] = {
                'activity': query(n, "SELECT pid,backend_type,state,wait_event_type,wait_event,pg_blocking_pids(pid),left(query,500) FROM pg_stat_activity WHERE datname=current_database() AND pid<>pg_backend_pid()"),
                'recovery': query(n, 'SELECT partdist.node_recovery_ready(),partdist.demux_is_ready()'),
                'groups': query(n, 'SELECT * FROM partdist.pg_raft_group_status()')}
        except BaseException as error:
            result['diagnostics'][n] = {'error': str(error)}
    raise
finally:
    business_observers_stop.set()
    for observer in business_observers:observer.join(10)
    for n in sorted(started, reverse=True):
        if n in connections: connections.pop(n).close()
        if not (data[n]/'postmaster.pid').exists(): continue
        r = run([prefix/'bin/pg_ctl', '-D', data[n], '-w', '-t', '25', '-m', 'fast', 'stop'], f'stop-{n}', check=False)
        if r.returncode: run([prefix/'bin/pg_ctl', '-D', data[n], '-w', '-t', '15', '-m', 'immediate', 'stop'], f'stop-immediate-{n}')
    for _ in range(100):
        while True:
            try:
                pid, _ = os.waitpid(-1, os.WNOHANG)
                if not pid: break
            except ChildProcessError: break
        if not any(processes().values()): break
        time.sleep(.05)
    result['cleanup'] = processes(); save()
    assert not any(result['cleanup'].values()), result['cleanup']
print(json.dumps({'passed': result['passed'], 'queries': len(result['queries']), 'result': str(root/'result.json')}))
