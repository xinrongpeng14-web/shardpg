"""Check production fileset PG-XID observation in a disposable PG instance.

This exercises PostgreSQL's transaction state, not the control authority,
durable WAL, fileset publication, or a complete recovery protocol.
"""
from pathlib import Path
import os
import subprocess

import psycopg2
from psycopg2 import sql

root = Path(__file__).resolve().parents[1]
base = Path(os.environ['FILESET_XACT_TEST_DIR'])
base.mkdir(parents=True, exist_ok=True)
source = (root / 'src/wal/shard_fileset.c').read_text()
code = source[source.index('enum FileSetNativeXactState\n'):
              source.index('static bool\nfileset_intent_identity_valid')]
module = r'''
#include "postgres.h"
#include "fmgr.h"
#include "access/transam.h"
#include "access/xact.h"
#include "utils/builtins.h"
#include "utils/fmgroids.h"
#include "utils/fmgrprotos.h"
#include "utils/xid8.h"
PG_MODULE_MAGIC;
''' + code + r'''
PG_FUNCTION_INFO_V1(test_fileset_xact_state);
PG_FUNCTION_INFO_V1(test_fileset_current_xid);
Datum test_fileset_xact_state(PG_FUNCTION_ARGS)
{
    PG_RETURN_INT32(fileset_native_transaction_outcome(
        (uint64) PG_GETARG_INT64(0), (uint64) PG_GETARG_INT64(1)));
}
Datum test_fileset_current_xid(PG_FUNCTION_ARGS)
{
    PG_RETURN_INT64((int64) U64FromFullTransactionId(GetCurrentFullTransactionId()));
}
'''
(base / 'module.c').write_text(module)
config = os.environ['PG_CONFIG']
server = subprocess.check_output([config, '--includedir-server'], text=True).strip()
library = base / 'module.so'
subprocess.run(['cc', '-shared', '-fPIC', '-O0', '-Werror=implicit-function-declaration',
                '-I' + server, str(base / 'module.c'), '-o', str(library)], check=True)
params = dict(host=os.environ.get('PGHOST', '127.0.0.1'),
              port=int(os.environ['PGPORT']), user='postgres', dbname='postgres')
admin = psycopg2.connect(**params)
admin.autocommit = True
check = admin.cursor()
for name, args, result, sym in [('fs_xact_state', 'bigint,bigint', 'integer', 'test_fileset_xact_state'),
                                ('fs_current_xid', '', 'bigint', 'test_fileset_current_xid')]:
    check.execute(sql.SQL('CREATE OR REPLACE FUNCTION public.{}({}) RETURNS {} '
                          'LANGUAGE C STRICT AS {}, {}').format(sql.Identifier(name),
                          sql.SQL(args), sql.SQL(result), sql.Literal(str(library)), sql.Literal(sym)))
check.execute('SHOW max_prepared_transactions')
assert int(check.fetchone()[0]) > 0, 'test instance needs max_prepared_transactions > 0'

worker = psycopg2.connect(**params)
cur = worker.cursor()
def xid():
    cur.execute('SELECT public.fs_current_xid()')
    return cur.fetchone()[0]
def state(top, sub):
    check.execute('SELECT public.fs_xact_state(%s,%s)', (top, sub))
    return check.fetchone()[0]
def verify(label, top, sub, expected):
    actual = state(top, sub)
    assert actual == expected, (label, top, sub, actual, expected)
    print(label, top, sub, actual, flush=True)

top = xid()
verify('active', top, top, 1)
worker.commit()
verify('committed', top, top, 2)
top = xid()
cur.execute('SAVEPOINT fs_test')
sub = xid()
assert sub > top
verify('sub active', top, sub, 1)
cur.execute('RELEASE SAVEPOINT fs_test')
verify('sub committed parent active', top, sub, 1)
worker.commit()
verify('sub committed parent committed', top, sub, 2)
top = xid()
cur.execute('SAVEPOINT fs_test')
sub = xid()
cur.execute('ROLLBACK TO SAVEPOINT fs_test')
cur.execute('RELEASE SAVEPOINT fs_test')
verify('sub aborted parent active', top, sub, 1)
worker.commit()
verify('sub aborted parent committed', top, sub, 3)
top = xid()
cur.execute('SAVEPOINT fs_test')
sub = xid()
cur.execute('RELEASE SAVEPOINT fs_test')
worker.rollback()
verify('sub committed parent aborted', top, sub, 3)
verify('invalid order', sub, top, 0)

gids = []
try:
    for decision, expected in [('COMMIT', 2), ('ROLLBACK', 3)]:
        top = xid()
        gid = 'fileset_outcome_' + str(os.getpid()) + '_' + decision.lower()
        cur.execute(sql.SQL('PREPARE TRANSACTION {}').format(sql.Literal(gid)))
        check.execute('SELECT count(*) FROM pg_prepared_xacts WHERE gid = %s', (gid,))
        assert check.fetchone()[0] == 1, 'PREPARE did not create the expected GID'
        gids.append(gid)
        verify('prepared ' + decision, top, top, 1)
        check.execute(sql.SQL('{} PREPARED {}').format(sql.SQL(decision), sql.Literal(gid)))
        gids.remove(gid)
        verify(decision + ' PREPARED', top, top, expected)
        # An explicit SQL PREPARE ends the server transaction without updating
        # psycopg2's implicit-transaction bookkeeping. Start a fresh connection.
        worker.close()
        worker = psycopg2.connect(**params)
        cur = worker.cursor()
finally:
    worker.close()
    for gid in gids:
        check.execute(sql.SQL('ROLLBACK PREPARED {}').format(sql.Literal(gid)))
    admin.close()
print('PG logical XID observations passed; no control anchor or WAL durability was tested', flush=True)
