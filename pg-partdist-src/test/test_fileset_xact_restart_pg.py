"""Verify native PG outcome observations across an immediate PG stop.

Run after test_fileset_xact_outcome_pg.py against its dedicated test PGDATA.
Immediate stop simulates process failure; it is not a physical power cut.
"""
import os
import subprocess
import psycopg2
from psycopg2 import sql

params = dict(host='127.0.0.1', port=int(os.environ['PGPORT']),
              user='postgres', dbname='postgres')
pgctl = os.environ['PG_CTL']
data = os.environ['PGDATA']
server_log = os.environ['FILESET_XACT_SERVER_LOG']
admin = psycopg2.connect(**params)
admin.autocommit = True
check = admin.cursor()
prepared = psycopg2.connect(**params)
pcur = prepared.cursor()
pcur.execute('SELECT public.fs_current_xid()')
pxid = pcur.fetchone()[0]
gid = 'fileset_xact_crash_' + str(os.getpid())
pcur.execute(sql.SQL('PREPARE TRANSACTION {}').format(sql.Literal(gid)))
check.execute('SELECT count(*) FROM pg_prepared_xacts WHERE gid=%s', (gid,))
assert check.fetchone()[0] == 1
prepared.close()
active = psycopg2.connect(**params)
acur = active.cursor()
acur.execute('SELECT public.fs_current_xid()')
axid = acur.fetchone()[0]
check.execute('SELECT public.fs_xact_state(%s,%s), public.fs_xact_state(%s,%s)',
              (pxid, pxid, axid, axid))
assert check.fetchone() == (1, 1)
print('before immediate stop', pxid, axid, flush=True)
subprocess.run([pgctl, '-D', data, '-m', 'immediate', '-w', 'stop'], check=True)
for conn in (active, admin):
    try:
        conn.close()
    except psycopg2.Error:
        pass
subprocess.run([pgctl, '-D', data, '-l', server_log, '-o',
                '-p ' + str(params['port']) + ' -h 127.0.0.1 -c max_prepared_transactions=16',
                '-w', 'start'], check=True)
admin = psycopg2.connect(**params)
admin.autocommit = True
check = admin.cursor()
try:
    check.execute('SELECT public.fs_xact_state(%s,%s)', (pxid, pxid))
    result = check.fetchone()[0]
    print('prepared after immediate restart', result, flush=True)
    assert result == 1, result
    # An XID from an unfinished transaction can be in the future after
    # recovery because its allocation was never made durable. Treat PG's
    # error as unknown, not as proof of abort.
    try:
        check.execute('SELECT public.fs_xact_state(%s,%s)', (axid, axid))
        result = check.fetchone()[0]
        assert result in (0, 3), result
        print('unfinished transaction after restart', result, flush=True)
    except psycopg2.errors.InvalidParameterValue as exc:
        print('unfinished transaction unknown after restart:', exc.diag.message_primary,
              flush=True)
    # A different transaction can reuse an XID whose allocation was not
    # persisted. Demonstrate why an XID by itself is not an operation ID.
    replacement = psycopg2.connect(**params)
    rcur = replacement.cursor()
    rcur.execute('SELECT public.fs_current_xid()')
    rxid = rcur.fetchone()[0]
    replacement.commit()
    replacement.close()
    print('first new transaction after restart', rxid, 'original', axid, flush=True)
    if rxid == axid:
        check.execute('SELECT public.fs_xact_state(%s,%s)', (axid, axid))
        result = check.fetchone()[0]
        assert result == 2, result
        print('XID REUSED: committed belongs to the replacement, not the original', flush=True)
    check.execute(sql.SQL('ROLLBACK PREPARED {}').format(sql.Literal(gid)))
    check.execute('SELECT public.fs_xact_state(%s,%s)', (pxid, pxid))
    assert check.fetchone()[0] == 3
    print('prepared rollback after restart', pxid, flush=True)
finally:
    check.execute('SELECT gid FROM pg_prepared_xacts WHERE gid=%s', (gid,))
    if check.fetchone() is not None:
        check.execute(sql.SQL('ROLLBACK PREPARED {}').format(sql.Literal(gid)))
    admin.close()
