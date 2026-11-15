"""Batch-sample node3 client activity and correlate verified BGW sockets.

Read-only SQL and /proc inspection only; no process signals, business retries,
or preflight changes. All results are transient observations, never permission
to interrupt a connection. Query text is retained only as a recognized function
label and SHA-256. A changed or unverifiable source remains unknown.
"""
import hashlib
import ipaddress
import json
import os
import pathlib
import re
import socket
import time

import psycopg2

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert pathlib.Path('/.dockerenv').exists()
assert root.is_dir() and root.resolve(strict=True) == root
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
evidence = root/'evidence'
assert evidence.is_dir() and not evidence.is_symlink() and evidence.resolve(strict=True) == evidence
out = evidence/'observe-internal-connections-r450'
out.mkdir(exist_ok=False)
ports = {1:18732, 2:18733, 3:18734, 47:18747, 51:18751}
connections = {}
result = {'scope':__doc__, 'started_unix':time.time(), 'phases':[], 'source_nodes':{},
          'observations':[], 'errors':[],
          'limitation':'Finite snapshots are not atomic or a gate, and cannot prove later inactivity or fault safety.', 'stop_authorized':False}


def save():
    tmp = out/'result.tmp'
    tmp.write_text(json.dumps(result,indent=2,ensure_ascii=False,default=str))
    tmp.replace(out/'result.json')


def phase(name):
    result['phases'].append({'name':name, 'at_unix':time.time()})
    save()


def pg(node,sql,args=()):
    c = connections.get(node)
    if c is None or c.closed:
        c = psycopg2.connect(host='127.0.0.1',port=ports[node],user='postgres',dbname='postgres',
            passfile=str(root/'pgpass'),connect_timeout=10,
            options='-c default_transaction_read_only=on -c statement_timeout=15000 -c lock_timeout=1000',
            application_name='r450-internal-observer')
        c.autocommit = True
        connections[node] = c
    with c.cursor() as cur:
        cur.execute(sql,args) if args else cur.execute(sql)
        return cur.fetchall()


def process(pid):
    directory = pathlib.Path('/proc')/str(pid)
    value = {}
    for line in (directory/'status').read_text().splitlines():
        if line.startswith('PPid:'):
            value['ppid'] = int(line.split()[1])
        elif line.startswith('Uid:'):
            value['uid'] = int(line.split()[1])
        elif line.startswith('State:'):
            value['state'] = line.split()[1]
    raw = (directory/'stat').read_text()
    close = raw.rfind(')')
    assert close > 0
    value['start_ticks'] = int(raw[close+2:].split()[19])
    value['cmdline'] = (directory/'cmdline').read_bytes().replace(b'\0',b' ').decode(errors='replace')
    return value


def node_workers(node):
    directory = root/f'node{node}'
    assert directory.is_dir() and directory.resolve(strict=True) == directory
    assert pg(node,"SELECT current_setting('pg_raft.node_id')::integer,current_setting('data_directory'),"
                   "current_setting('port')::integer,current_setting('transaction_read_only')") == [(node,str(directory),ports[node],'on')]
    pidfile = directory/'postmaster.pid'
    assert pidfile.is_file() and not pidfile.is_symlink()
    lines = pidfile.read_text().splitlines()
    postmaster_pid = int(lines[0])
    assert pathlib.Path(lines[1]).resolve(strict=True)==directory and int(lines[3])==ports[node]
    parent = process(postmaster_pid)
    assert parent['uid']==directory.stat().st_uid and parent['state']!='Z'
    executable = os.readlink(f'/proc/{postmaster_pid}/exe')
    assert executable in ('/work/pg-install/bin/postgres','/work/pg-install-r428-isolated/bin/postgres')
    rows = pg(node,'SELECT pid,backend_type,backend_start FROM pg_stat_activity WHERE backend_type IN (%s,%s)',
              ('pg_raft','pg_raft apply'))
    workers = {}
    for pid,kind,started in rows:
        try:
            child = process(pid)
            if child['ppid']!=postmaster_pid or child['uid']!=parent['uid'] or child['state']=='Z':
                continue
            title = child['cmdline'].lower()
            role = ('apply' if kind=='pg_raft apply' and 'pg_raft apply' in title else
                    'maintenance' if kind=='pg_raft' and 'pg_raft maintenance' in title else
                    'topology' if kind=='pg_raft' and 'pg_raft topology monitor' in title else None)
            if role:
                workers[pid] = {'node':node,'pid':pid,'backend_type':kind,'backend_start':str(started),
                                'start_ticks':child['start_ticks'],'role':role,'uid':child['uid'],
                                'postmaster_pid':postmaster_pid,'postmaster_start_ticks':parent['start_ticks']}
        except (OSError,ValueError,KeyError,AssertionError,IndexError):
            continue
    return workers


def function_kind(query,limit):
    if query is None or len(query.encode())>=limit-1:
        return None
    query = query.strip()
    if query.endswith(';'):
        query = query[:-1].rstrip()
    if query == 'SELECT partdist.pg_raft_apply_committed()':
        return 'apply_committed'
    if query == 'SELECT partdist.pg_raft_catchup()':
        return 'catchup'
    if re.fullmatch(r"SELECT partdist\.pg_raft_heartbeat_multi\([0-9]+, '[0-9 ;]+'\)",query):
        return 'heartbeat_multi'
    return None


def sample_clients(limit):
    # Query all client sessions, not just active: this distinguishes an
    # ended backend from an existing backend observed idle after its query.
    rows = pg(3,"SELECT pid,backend_start,state,host(client_addr),client_port,"
                "xact_start,query_start,query FROM pg_stat_activity "
                "WHERE backend_type='client backend' AND pid<>pg_backend_pid() ORDER BY pid")
    values = []
    for pid,started,state,address,port,xact_start,query_start,query in rows:
        values.append({'pid':pid,'backend_start':str(started),'state':state,'client_addr':address,
            'client_port':port,'xact_start':None if xact_start is None else str(xact_start),
            'query_start':None if query_start is None else str(query_start),
            'function':function_kind(query,limit),
            'query_sha256':hashlib.sha256((query or '').encode()).hexdigest()})
    return values


def active(item):
    return item['state']!='idle' or item['xact_start'] is not None


def session(item):
    return (item['pid'],item['backend_start'])


def endpoint(item,destination):
    try:
        source=ipaddress.ip_address(item['client_addr'])
        target=ipaddress.ip_address(destination)
        if source.version!=4 or target.version!=4 or not item['client_port'] or item['client_port']<=0:
            return None
        return (str(source),item['client_port'],str(target),ports[3])
    except (ValueError,TypeError):
        return None


def tcp_snapshot(wanted):
    result_map = {key:set() for key in wanted}
    for line in pathlib.Path('/proc/net/tcp').read_text().splitlines()[1:]:
        fields = line.split()
        if len(fields)<10 or fields[3]!='01':
            continue
        try:
            a,ap = fields[1].split(':'); b,bp = fields[2].split(':')
            pair = (str(ipaddress.IPv4Address(bytes.fromhex(a)[::-1])),int(ap,16),
                    str(ipaddress.IPv4Address(bytes.fromhex(b)[::-1])),int(bp,16))
            if pair in result_map:
                result_map[pair].add(fields[9])
        except (ValueError,IndexError):
            continue
    return result_map


def holders_snapshot(inodes,uid):
    """One batched scan for all candidate inodes; inaccessible live UID is unknown."""
    holders = {inode:set() for inode in inodes}
    incomplete = False
    for directory in pathlib.Path('/proc').iterdir():
        if not directory.name.isdigit():
            continue
        try:
            if directory.stat().st_uid!=uid:
                continue
            states = [line.split()[1] for line in (directory/'status').read_text().splitlines() if line.startswith('State:')]
            if states==['Z']:
                continue
            if len(states)!=1:
                incomplete=True
                continue
            for descriptor in (directory/'fd').iterdir():
                try:
                    link=os.readlink(descriptor)
                except (FileNotFoundError,ProcessLookupError):
                    continue
                except PermissionError:
                    incomplete=True
                    continue
                match=re.fullmatch(r'socket:\[(\d+)\]',link)
                if match and match.group(1) in holders:
                    holders[match.group(1)].add(int(directory.name))
        except (FileNotFoundError,ProcessLookupError):
            continue
        except PermissionError:
            incomplete=True
    return holders,incomplete


try:
    phase('source_inventory_begin')
    workers={}
    for node in ports:
        try:
            found=node_workers(node)
            workers.update(found)
            result['source_nodes'][node]={'checked':True,'worker_count':len(found)}
        except (psycopg2.Error,OSError,ValueError,AssertionError,KeyError,IndexError) as error:
            result['source_nodes'][node]={'checked':False,'error_type':type(error).__name__}
            if node==3:
                raise
    uids={worker['uid'] for worker in workers.values()}
    assert len(uids)==1, 'verified fixture workers do not have a unique UID'
    uid=next(iter(uids))
    query_limit=int(pg(3,"SELECT setting FROM pg_settings WHERE name='track_activity_query_size'")[0][0])
    server,server_port=pg(3,'SELECT host(inet_server_addr()),inet_server_port()')[0]
    assert ipaddress.ip_address(server)==ipaddress.ip_address('127.0.0.1') and server_port==ports[3]
    phase('initial_clients_begin')
    initial=sample_clients(query_limit)
    initial_active={session(row):row for row in initial if active(row)}
    allowed={'apply_committed':'apply','catchup':'maintenance','heartbeat_multi':'topology'}
    pairs={endpoint(row,server) for row in initial_active.values() if row['state']=='active' and row['function'] in allowed}
    pairs.discard(None)
    phase('first_socket_and_fd_scan_begin')
    tcp_before=tcp_snapshot(pairs)
    candidate_inodes=set().union(*tcp_before.values()) if tcp_before else set()
    before_holders,before_incomplete=holders_snapshot(candidate_inodes,uid)
    # Recheck each fixture source once, not once per connection.
    phase('source_recheck_begin')
    workers_after={}
    for node in ports:
        if not result['source_nodes'].get(node,{}).get('checked'):
            continue
        try:
            workers_after.update(node_workers(node))
        except (psycopg2.Error,OSError,ValueError,AssertionError,KeyError,IndexError) as error:
            result['source_nodes'][node]['recheck_error_type']=type(error).__name__
    phase('second_socket_and_fd_scan_begin')
    tcp_after=tcp_snapshot(pairs)
    after_holders,after_incomplete=holders_snapshot(candidate_inodes,uid)
    phase('final_clients_begin')
    final=sample_clients(query_limit)
    final_all={session(row):row for row in final}
    final_active={session(row):row for row in final if active(row)}
    result['initial_active_count']=len(initial_active)
    result['final_active_count']=len(final_active)
    result['same_uid_scan_incomplete']={'first':before_incomplete,'second':after_incomplete}
    # All fields (including query_start and xact_start) are part of equality;
    # a repeated identical SQL string in the same backend is a new operation.
    result['active_set_stable'] = initial_active==final_active
    result['source_endpoint_count'] = len(pairs)
    for key,row in initial_active.items():
        item={'initial':row,'classification':'unknown'}
        result['observations'].append(item)
        current=final_all.get(key)
        if current is None:
            item['classification']='original_backend_absent_at_recheck'
            item['reason']='backend identity not present in final all-client snapshot; resample complete activity'
            continue
        item['final']=current
        if (current['client_addr'],current['client_port']) != (row['client_addr'],row['client_port']):
            item['reason']='client endpoint changed; resample'
            continue
        if current['state']=='idle' and current['xact_start'] is None:
            item['classification']='idle_at_recheck'
            item['reason']='same backend observed idle; it may later become active'
            continue
        if current!=row:
            item['reason']='session state, query_start, xact_start or SQL hash changed; resample as a new operation'
            continue
        # This is only an individual connection observation. Another client
        # may have appeared or changed, so this never authorizes node stop.
        item['overall_active_set_stable']=result['active_set_stable']
        kind=row['function'];pair=endpoint(row,server)
        if row['state']!='active' or not row['query_start'] or not row['xact_start'] or kind not in allowed or pair is None:
            item['reason']='unrecognized, truncated, non-IPv4, or missing operation identity'
            continue
        inodes=tcp_before.get(pair,set())
        if before_incomplete or after_incomplete or len(inodes)!=1 or tcp_after.get(pair,set())!=inodes:
            item['reason']='source socket missing, changed, ambiguous, or UID descriptor scan incomplete'
            continue
        inode=next(iter(inodes));owners=before_holders.get(inode,set())
        if len(owners)!=1 or after_holders.get(inode,set())!=owners:
            item['reason']='source inode owner changed or is not unique'
            continue
        source_pid=next(iter(owners));worker=workers.get(source_pid)
        if worker is None or worker['role']!=allowed[kind] or workers_after.get(source_pid)!=worker:
            item['reason']='owner is not the same verified fixture background worker on recheck'
            continue
        item['source']={k:worker[k] for k in ('node','pid','backend_type','backend_start','start_ticks','role','postmaster_pid')}
        item['socket_inode']=inode
        item['classification']='verified_internal_same_operation_at_sample'
        item['reason']='same statement, unique socket and unchanged fixture BGW at both samples; this is not a stop gate'
    for key,row in final_active.items():
        if key not in initial_active:
            result['observations'].append({'final':row,'classification':'unknown',
                                           'reason':'new active session or new operation appeared; resample'})
    result['complete']=True
except BaseException as error:
    result['errors'].append({'type':type(error).__name__,
                             'sqlstate':getattr(error,'pgcode',None)})
    raise
finally:
    result['ended_unix']=time.time()
    for connection in connections.values():
        connection.close()
    save()
print(json.dumps({'complete':result.get('complete',False),'evidence':str(out),
                  'active_set_stable':result.get('active_set_stable',False),
                  'observations':len(result['observations'])}))
