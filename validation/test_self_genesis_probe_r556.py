"""Exercise the production self-address probe against the isolated cluster.

The test uses a temporary SQL function and fixture-supplied local identity;
the probe connects to the real node and reads its actual durable identity.
It does not exercise control-log proposal or the node-address commit itself.
"""
import hashlib
import json
import os
from pathlib import Path
import socket
import subprocess
import time
import traceback
import uuid

import psycopg2

root = Path('/work/scale-e2e-v8')
work = root / 'self-genesis-probe-r556'
out = root / 'evidence/self-genesis-probe-r556'
fixture = root / 'normal-fresh-r551'
src = Path('/source/pg-raft-src')
runtime = root / 'runtime-self-genesis-r554'
ports = {1: 19071, 2: 19072, 3: 19073}
assert os.geteuid() != 0 and Path('/.dockerenv').exists() and socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert root.resolve() == root and fixture.resolve() == fixture and runtime.resolve() == runtime
assert not os.path.lexists(work) and not os.path.lexists(out)
original = json.loads((root / 'evidence/normal-fresh-r551/result.json').read_text())
assert json.loads((root / 'evidence/resume-fresh-bootstrap-r555/result.json').read_text())['passed'] is True
build = json.loads((root / 'evidence/build-self-genesis-r554/result.json').read_text())
assert build['passed'] is True
source = (src / 'src/raft_consensus.c').read_text()
assert hashlib.sha256(source.encode()).hexdigest() == build['source_sha256']
assert hashlib.sha256((runtime / 'lib/postgresql/pg_raft.so').read_bytes()).hexdigest() == build['library_sha256']
out.mkdir(exist_ok=False)
work.mkdir(exist_ok=False)
result = {'scope': __doc__, 'started': time.time(), 'passed': False, 'steps': [], 'checks': {}}

def save():
    tmp = out / 'result.tmp'
    tmp.write_text(json.dumps(result, indent=2, ensure_ascii=False, default=str))
    os.replace(tmp, out / 'result.json')

def query(node, statement, args=()):
    conn = psycopg2.connect(host=str(fixture / 'socket'), port=ports[node], user='postgres',
                            dbname='postgres', connect_timeout=30)
    conn.autocommit = True
    try:
        with conn.cursor() as q:
            q.execute('SET statement_timeout=120000')
            q.execute(statement, args)
            return q.fetchall() if q.description else None
    finally:
        conn.close()

def bytes_c(value):
    return ','.join(str(b) for b in uuid.UUID(value).bytes)

try:
    save()
    states = {node: query(node, 'SELECT state,current_term,leader_node_id FROM '
                                'partdist.pg_raft_group_status() WHERE group_id=0')[0]
              for node in ports}
    leaders = [node for node, state in states.items() if state[0] == 'leader']
    assert len(leaders) == 1, states
    leader = leaders[0]
    other = next(node for node in ports if node != leader)
    result['leader'] = leader
    helper_start = source.index('static bool\ncontrol_genesis_self_endpoint_verified(')
    helper_end = source.index('/* A genesis address is not present', helper_start)
    equal_start = source.index('static bool\ncontrol_identity_equal(')
    equal_end = source.index('static bool\ncontrol_identity_replication_target(', equal_start)
    pq_start = source.index('#define RAFT_RPC_EXEC_TIMEOUT_MS 5000')
    pq_end = source.index('/* Classification of the immediately preceding send_sql_rpc', pq_start)
    helper, equal, pq = source[helper_start:helper_end], source[equal_start:equal_end], source[pq_start:pq_end]
    result['helper_sha256'] = hashlib.sha256(helper.encode()).hexdigest()
    setup = []
    setup.append('control_node_genesis.cluster_uuid[0] = 0;')
    setup.append('unsigned char cluster[16] = {' + bytes_c(original['cluster_uuid']) + '};')
    setup.append('memcpy(control_cluster_uuid, cluster, 16);')
    setup.append('memcpy(control_node_genesis.cluster_uuid, cluster, 16);')
    setup.append('control_node_genesis.count = 3;')
    for index, node in enumerate((1, 2, 3)):
        inc = bytes_c(original['incarnations'][str(node)])
        sid = original['system_identifiers'][str(node)]
        setup.append(f'unsigned char inc{node}[16] = {{{inc}}};')
        setup.append(f'control_node_genesis.voters[{index}].node_id = {node};')
        setup.append(f'control_node_genesis.voters[{index}].system_identifier = UINT64_C({sid});')
        setup.append(f'memcpy(control_node_genesis.voters[{index}].incarnation, inc{node}, 16);')
    code = '''#include "postgres.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "lib/stringinfo.h"
#include "utils/timestamp.h"
#include "raft_node_identity.h"
#include "raft_cluster_identity.h"
#include <libpq-fe.h>
#include <sys/select.h>
PG_MODULE_MAGIC;
static int pg_raft_node_id;
static int control_local_identity_state = RNI_ACTIVE;
static RniNodeIdentity control_local_identity;
static RniGenesis control_node_genesis;
static unsigned char control_cluster_uuid[16];
''' + equal + '\n' + pq + '\n' + helper + '''
PG_FUNCTION_INFO_V1(test_self_genesis);
Datum test_self_genesis(PG_FUNCTION_ARGS)
{
    int variant = PG_GETARG_INT32(0);
    RniNodeEvent event = {0};
    memset(&control_node_genesis, 0, sizeof(control_node_genesis));
''' + '\n'.join(setup) + f'''
    pg_raft_node_id = {leader};
    control_local_identity = control_node_genesis.voters[{leader - 1}];
    event.identity = control_local_identity;
    strlcpy(event.hostname, "127.0.0.1", sizeof(event.hostname));
    event.port = {ports[leader]};
    if (variant == 1) event.port = {ports[other]};
    if (variant == 2) control_node_genesis.voters[0].system_identifier++;
    if (variant == 3) {{ event.identity.system_identifier++; control_local_identity.system_identifier++; }}
    if (variant == 4) event.identity.node_id = {other};
    PG_RETURN_BOOL(control_genesis_self_endpoint_verified(&event));
}}
'''
    c_path, so_path = work / 'probe.c', work / 'probe.so'
    c_path.write_text(code)
    command = ['gcc', '-shared', '-fPIC', '-O0', '-I' + str(src / 'include'),
               '-I' + str(runtime / 'include'), '-I' + str(runtime / 'include/postgresql/server'),
               '-I' + str(runtime / 'include/postgresql/internal'), str(c_path),
               str(src / 'src/raft_cluster_identity.c'), '-L' + str(runtime / 'lib'), '-lpq', '-o', str(so_path)]
    result['steps'].append({'label': 'compile', 'command': command, 'started': time.time()})
    save()
    proc = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True,
                          timeout=300, check=False, env=dict(os.environ, LC_ALL='C'))
    (out / 'compile.log').write_text(proc.stdout)
    result['steps'][-1].update({'returncode': proc.returncode, 'finished': time.time()})
    save()
    assert proc.returncode == 0
    conn = psycopg2.connect(host=str(fixture / 'socket'), port=ports[leader], user='postgres',
                            dbname='postgres', connect_timeout=30)
    conn.autocommit = True
    try:
        with conn.cursor() as q:
            q.execute('SET statement_timeout=120000')
            q.execute('CREATE TEMP TABLE self_genesis_probe_session_marker(n integer)')
            q.execute('CREATE FUNCTION pg_temp.test_self_genesis(integer) RETURNS boolean AS %s,%s LANGUAGE C',
                      (str(so_path), 'test_self_genesis'))
            for variant, expected in ((0, True), (1, False), (2, False), (3, False), (4, False)):
                q.execute('SELECT pg_temp.test_self_genesis(%s)', (variant,))
                actual = q.fetchone()[0]
                result['checks'][str(variant)] = actual
                save()
                assert actual is expected, (variant, actual, expected)
    finally:
        conn.close()
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out)}))
