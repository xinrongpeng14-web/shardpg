#!/usr/bin/env python3
"""Test a database-connected worker transaction; postgres is fixture-only."""
from pathlib import Path
import json
import shutil
import subprocess
import time

base = Path('/work/scale-e2e-v8/connected-worker-txn-r591')
source = Path('/work/scale-e2e-v8/partwal-capture-r580/pg-partdist-src')
runtime = Path('/work/scale-e2e-v8/worker-scope-r583/runtime')
base.mkdir(exist_ok=False)
tested = base / 'tested'
(tested / 'include').mkdir(parents=True)
(tested / 'src').mkdir()
shutil.copy2(source / 'include/shard_storage_guard.h', tested / 'include')
shutil.copy2(source / 'src/shard_storage_guard.c', tested / 'src')
data, sock, pg = base / 'data', base / 'socket', runtime / 'bin'
sock.mkdir()
log = base / 'commands.log'

def run(*args):
    p = subprocess.run(args, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    with log.open('a') as f:
        f.write(repr(args) + '\n' + p.stdout + '\nrc=' + str(p.returncode) + '\n')
    if p.returncode:
        raise RuntimeError('command failed: ' + repr(args))

wrapper = base / 'probe.c'
wrapper.write_text('''#include "postgres.h"\n#include "fmgr.h"\n#include "access/xact.h"\n#include "miscadmin.h"\n#include "postmaster/bgworker.h"\n#include "storage/ipc.h"\n#include "shard_storage_guard.h"\nPG_MODULE_MAGIC;\nPGDLLEXPORT void probe_worker(Datum);\nvoid _PG_init(void) { BackgroundWorker w; ShardStorageGuardInit(); if (!process_shared_preload_libraries_in_progress) return; memset(&w,0,sizeof(w)); w.bgw_flags=BGWORKER_SHMEM_ACCESS|BGWORKER_BACKEND_DATABASE_CONNECTION; w.bgw_start_time=BgWorkerStart_RecoveryFinished; w.bgw_restart_time=BGW_NEVER_RESTART; strlcpy(w.bgw_name,"isolated txn probe",BGW_MAXLEN);strlcpy(w.bgw_type,"isolated txn probe",BGW_MAXLEN);strlcpy(w.bgw_library_name,"''' + str(base / 'probe') + '''",BGW_MAXLEN);strlcpy(w.bgw_function_name,"probe_worker",BGW_MAXLEN);RegisterBackgroundWorker(&w);}\nvoid probe_worker(Datum d) { BackgroundWorkerUnblockSignals(); BackgroundWorkerInitializeConnection("postgres",NULL,0); elog(LOG,"R591_CONNECTED"); StartTransactionCommand(); elog(LOG,"R591_TRANSACTION_STARTED"); if (!IsTransactionState() || !ShardStorageTryTransactionWriteLock(12345) || !ShardStorageTransactionWriteHeld(12345)) elog(ERROR,"R591_PROBE_FAILED"); CommitTransactionCommand(); if (ShardStorageTransactionWriteHeld(12345)) elog(ERROR,"R591_STALE_FENCE"); elog(LOG,"R591_PROBE_SUCCESS");proc_exit(0);}\n''')
inc = Path('/work/pg-install-r506-legacy/include')
run('gcc', '-D_GNU_SOURCE', '-std=gnu99', '-fPIC', '-shared', '-O0',
    '-I' + str(tested / 'include'), '-I' + str(inc / 'postgresql/server'),
    '-I' + str(inc / 'postgresql/internal'), '-I' + str(inc),
    str(tested / 'src/shard_storage_guard.c'), str(wrapper), '-o', str(base / 'probe.so'))
run(str(pg / 'initdb'), '-D', str(data), '-A', 'trust', '--no-locale')
with (data / 'postgresql.conf').open('a') as f:
    f.write("\nlisten_addresses=''\nport=19107\nunix_socket_directories='" + str(sock) +
            "'\nshared_preload_libraries='" + str(base / 'probe') + "'\n")
try:
    run(str(pg / 'pg_ctl'), '-D', str(data), '-l', str(base / 'server.log'), '-w', 'start')
    for _ in range(300):
        text = (base / 'server.log').read_text()
        if ('R591_PROBE_SUCCESS' in text or 'R591_PROBE_FAILED' in text or
                'R591_STALE_FENCE' in text or
                ('isolated txn probe' in text and 'was terminated by signal' in text)):
            break
        time.sleep(0.1)
    ok = 'R591_PROBE_SUCCESS' in text
    (base / 'result.json').write_text(json.dumps({'connected_transaction_and_fence': ok,
        'scope': 'fixture database only, not managed identity or real demux recovery'}, indent=2))
    if not ok:
        raise AssertionError('worker transaction probe did not succeed; inspect server.log')
finally:
    if (data / 'postmaster.pid').exists():
        run(str(pg / 'pg_ctl'), '-D', str(data), '-m', 'fast', '-w', 'stop')
