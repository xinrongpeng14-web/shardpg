"""Observe node3 active client connections in the marked disposable fixture.

This diagnostic issues read-only catalog queries and reads /proc; it does not
kill a process, retry business work, or change preflight protections. An exact
source-worker/socket match is only an instantaneous observation, not an
authorization to interrupt it or proof of recovery after a failure. Unmatched,
disappearing, truncated or ambiguous connections remain unknown. SQL text and
connection credentials are not retained; only a small function label and hash.
"""
import datetime
import hashlib
import ipaddress
import json
import os
import pathlib
import re
import socket
import time
import traceback

import psycopg2

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert pathlib.Path('/.dockerenv').exists()
assert root.is_dir() and root.resolve(strict=True) == root
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
evidence = root/'evidence'
assert evidence.is_dir() and not evidence.is_symlink() and evidence.resolve(strict=True) == evidence
out = evidence/'observe-internal-connections-r443'
out.mkdir(exist_ok=False)
ports = {1:18732, 2:18733, 3:18734, 47:18747, 51:18751}
result = {'scope':__doc__, 'source_nodes':{}, 'observations':[], 'errors':[],
          'limitation':'Each result is a transient correlated observation, never permission to stop a backend.'}
conns = {}
postmasters = {}


def save():
    temporary = out/'result.tmp'
    temporary.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    temporary.replace(out/'result.json')


def pg(node, sql, args=()):
    c = conns.get(node)
    if c is None or c.closed:
        c = psycopg2.connect(host='127.0.0.1', port=ports[node], user='postgres',
            dbname='postgres', passfile=str(root/'pgpass'), connect_timeout=10,
            options='-c default_transaction_read_only=on -c statement_timeout=15000 -c lock_timeout=1000',
            application_name='r443-internal-observer')
        c.autocommit = True
        conns[node] = c
    with c.cursor() as cur:
        cur.execute(sql,args) if args else cur.execute(sql)
        return cur.fetchall()


def process(pid):
    directory = pathlib.Path('/proc')/str(pid)
    info = {}
    for line in (directory/'status').read_text().splitlines():
        if line.startswith('PPid:'):
            info['ppid'] = int(line.split()[1])
        elif line.startswith('Uid:'):
            info['uid'] = int(line.split()[1])
    info['cmdline'] = (directory/'cmdline').read_bytes().replace(b'\0',b' ').decode(errors='replace')
    return info


def node_processes(node):
    """Only PG background processes of the checked fixture postmaster."""
    directory = root/f'node{node}'
    assert directory.is_dir() and directory.resolve(strict=True) == directory
    identity = pg(node, "SELECT current_setting('pg_raft.node_id')::integer,"
                        "current_setting('data_directory'),current_setting('port')::integer,"
                        "current_setting('transaction_read_only')")
    assert identity == [(node,str(directory),ports[node],'on')]
    pidfile = directory/'postmaster.pid'
    assert pidfile.is_file() and not pidfile.is_symlink()
    lines = pidfile.read_text().splitlines()
    pid = int(lines[0])
    assert pathlib.Path(lines[1]).resolve(strict=True) == directory and int(lines[3]) == ports[node]
    parent = process(pid)
    assert parent['uid'] == directory.stat().st_uid
    postmasters[node] = {'pid':pid, 'uid':parent['uid']}
    rows = pg(node, 'SELECT pid,backend_type,backend_start FROM pg_stat_activity WHERE backend_type IN (%s,%s)',
              ('pg_raft','pg_raft apply'))
    workers = {}
    for worker_pid,kind,started in rows:
        try:
            value = process(worker_pid)
            if value['ppid'] != pid or value['uid'] != parent['uid']:
                continue
            # PG process titles, worker registration type and postmaster
            # ancestry must all agree; application_name is not authority.
            title = value['cmdline'].lower()
            role = ('apply' if kind == 'pg_raft apply' and 'pg_raft apply' in title else
                    'maintenance' if kind == 'pg_raft' and 'pg_raft maintenance' in title else
                    'topology' if kind == 'pg_raft' and 'pg_raft topology monitor' in title else None)
            if role:
                workers[worker_pid] = {'node':node, 'pid':worker_pid, 'backend_type':kind,
                                       'backend_start':str(started), 'role':role,
                                       'postmaster_pid':pid, 'uid':parent['uid']}
        except (OSError,ValueError,KeyError):
            continue
    return workers


def tcp_inodes(source_address, source_port, dest_address, dest_port):
    """Find established IPv4 source endpoint inode(s), without guessing v6."""
    source = ipaddress.ip_address(source_address)
    destination = ipaddress.ip_address(dest_address)
    if source.version != 4 or destination.version != 4:
        return set()
    found = set()
    for line in pathlib.Path('/proc/net/tcp').read_text().splitlines()[1:]:
        fields = line.split()
        if len(fields) < 10 or fields[3] != '01':
            continue
        try:
            left_ip,left_port = fields[1].split(':')
            right_ip,right_port = fields[2].split(':')
            left = (ipaddress.IPv4Address(bytes.fromhex(left_ip)[::-1]),int(left_port,16))
            right = (ipaddress.IPv4Address(bytes.fromhex(right_ip)[::-1]),int(right_port,16))
            if left == (source,source_port) and right == (destination,dest_port):
                found.add(fields[9])
        except (ValueError,IndexError):
            continue
    return found


denied_pids = set()

def socket_holders(workers, inodes):
    """Find all visible same-UID owners, and mark incomplete scans unknown."""
    holders = set()
    incomplete = False
    uids = {worker['uid'] for worker in workers.values()}
    if len(uids) != 1:
        return holders, True
    uid = next(iter(uids))
    for directory in pathlib.Path('/proc').iterdir():
        if not directory.name.isdigit():
            continue
        try:
            if directory.stat().st_uid != uid:
                continue
            # Zombie tasks have exited and cannot retain open descriptors;
            # /proc can deny their fd directory even though no socket exists.
            # If status cannot be read, the enclosing handler keeps the scan
            # incomplete instead of assuming an inaccessible live task safe.
            status=(directory/'status').read_text().splitlines()
            states=[line.split()[1] for line in status if line.startswith('State:')]
            if states==['Z']:
                continue
            if len(states)!=1:
                incomplete=True
                denied_pids.add(int(directory.name))
                continue
            for descriptor in (directory/'fd').iterdir():
                try:
                    link = os.readlink(descriptor)
                except (FileNotFoundError,ProcessLookupError):
                    continue
                except PermissionError:
                    incomplete = True
                    denied_pids.add(int(directory.name))
                    continue
                match = re.fullmatch(r'socket:\[(\d+)\]',link)
                if match and match.group(1) in inodes:
                    holders.add((int(directory.name),match.group(1)))
        except (FileNotFoundError,ProcessLookupError):
            continue
        except PermissionError:
            incomplete = True
            denied_pids.add(int(directory.name))
    return holders, incomplete


def function_kind(query, max_bytes):
    if query is None or len(query.encode()) >= max_bytes-1:
        return None
    normalized = query.strip()
    exact = {
        'SELECT partdist.pg_raft_apply_committed()':'apply_committed',
        'SELECT partdist.pg_raft_catchup()':'catchup',
    }
    normalized = normalized[:-1].rstrip() if normalized.endswith(';') else normalized
    if normalized in exact:
        return exact[normalized]
    if re.fullmatch(r"SELECT partdist\.pg_raft_heartbeat_multi\([0-9]+, '[0-9 ;]+'\)",normalized):
        return 'heartbeat_multi'
    return None


activity_sql = ("SELECT pid,backend_start,application_name,state,host(client_addr),client_port,"
                "xact_start,query FROM pg_stat_activity WHERE backend_type='client backend' "
                "AND pid<>pg_backend_pid() AND (state IS DISTINCT FROM 'idle' OR xact_start IS NOT NULL) ORDER BY pid")

try:
    save()
    workers = {}
    for node in ports:
        try:
            found = node_processes(node)
            workers.update(found)
            result['source_nodes'][node] = {'checked':True, 'postmaster_pid':postmasters[node]['pid'],
                                            'background_workers':list(found.values())}
        except (psycopg2.Error,OSError,ValueError,AssertionError,KeyError,IndexError) as error:
            # A missing source node is not evidence that its clients are safe.
            result['source_nodes'][node] = {'checked':False, 'error_type':type(error).__name__}
            if node == 3:
                raise
    size = int(pg(3,"SELECT setting FROM pg_settings WHERE name='track_activity_query_size'")[0][0])
    initial = pg(3,activity_sql)
    self_addr,self_port = pg(3,'SELECT host(inet_server_addr()),inet_server_port()')[0]
    assert ipaddress.ip_address(self_addr) == ipaddress.ip_address('127.0.0.1') and self_port == ports[3]
    allowed = {'apply_committed':'apply','catchup':'maintenance','heartbeat_multi':'topology'}
    for pid,started,app,state,address,client_port,xact_start,query in initial:
        item = {'pid':pid,'backend_start':str(started),'state':state,
                'client_addr':address,'client_port':client_port,
                'query_sha256':hashlib.sha256((query or '').encode()).hexdigest(),
                'function':function_kind(query,size),'classification':'unknown'}
        result['observations'].append(item)
        save()
        try:
            if state != 'active' or address is None or not client_port or client_port <= 0:
                item['reason'] = 'not a currently active identifiable IPv4 TCP client'
                continue
            kind = item['function']
            if kind not in allowed:
                item['reason'] = 'statement is not an exact recognized internal call'
                continue
            inodes = tcp_inodes(address,client_port,self_addr,self_port)
            holders,incomplete = socket_holders(workers,inodes)
            item['source_endpoint_inode_count']=len(inodes)
            item['visible_holder_count']=len(holders)
            item['same_uid_scan_incomplete']=incomplete
            item['denied_pid_sample']=sorted(denied_pids)[:30]
            save()
            if incomplete or len(inodes) != 1 or len(holders) != 1:
                item['reason'] = 'socket/source worker is absent, ambiguous, or not the expected role'
                continue
            source_pid,inode = next(iter(holders))
            worker = workers.get(source_pid)
            if worker is None or worker['role'] != allowed[kind]:
                item['reason'] = 'socket owner is not the expected verified fixture background worker'
                continue
            # Re-read both ends so a vanished session, changed query, PID or
            # reused TCP tuple is never promoted to a verified observation.
            after = pg(3, "SELECT backend_start,state,host(client_addr),client_port,query FROM pg_stat_activity WHERE pid=%s", (pid,))
            source_after = node_processes(worker['node']).get(worker['pid'])
            holders_after,incomplete_after = socket_holders(workers,{inode})
            if (len(after) != 1 or str(after[0][0]) != str(started) or after[0][1] != state or
                after[0][2] != address or after[0][3] != client_port or
                hashlib.sha256((after[0][4] or '').encode()).hexdigest() != item['query_sha256'] or
                source_after != worker or tcp_inodes(address,client_port,self_addr,self_port) != {inode} or
                incomplete_after or holders_after != {(source_pid,inode)}):
                item['reason'] = 'connection, statement, source identity or socket changed during observation'
                continue
            item['source'] = {key:worker[key] for key in ('node','pid','backend_type','backend_start','role','postmaster_pid')}
            item['socket_inode'] = inode
            item['classification'] = 'verified_internal_at_observation'
            item['reason'] = 'exact statement and established socket held by matching fixture background worker'
        except (OSError,ValueError,KeyError,IndexError,AssertionError,psycopg2.Error) as error:
            item['reason'] = 'observation incomplete: '+type(error).__name__
        finally:
            save()
    result['complete'] = True
except BaseException as error:
    result['errors'].append({'type':type(error).__name__,'message':str(error),'traceback':traceback.format_exc()})
    raise
finally:
    for connection in conns.values():
        connection.close()
    save()
print(json.dumps({'complete':result.get('complete',False),'evidence':str(out),
                  'verified_internal':sum(x['classification']=='verified_internal_at_observation' for x in result['observations']),
                  'unknown':sum(x['classification']=='unknown' for x in result['observations'])}))
