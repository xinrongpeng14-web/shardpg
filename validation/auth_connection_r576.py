"""Test actual PG16 connection auth observation, not Raft authorization.

Uses a new private runtime and PGDATA in the designated disposable container.
Temporary test credentials are generated in memory and are not logged.
"""
import json
import os
from pathlib import Path
import secrets
import socket
import subprocess
import time
import traceback

import psycopg2

root = Path('/work/scale-e2e-v8')
work = root / 'auth-context-r576'
out, runtime, data, sock = (work / x for x in ('evidence', 'runtime', 'data', 'socket'))
assert os.geteuid() != 0 and Path('/.dockerenv').exists()
assert socket.gethostname() == '118ac2a4668c'
assert (root / 'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert not os.path.lexists(work)
with socket.socket() as probe:
    probe.bind(('127.0.0.1', 19107))
work.mkdir()
out.mkdir()
sock.mkdir()
result = {'scope': __doc__, 'passed': False, 'steps': [], 'observations': {}}
started = False


def save():
    (out / 'result.json').write_text(json.dumps(result, ensure_ascii=False, indent=2, default=str))


def run(label, cmd, timeout=300):
    item = {'label': label, 'command': cmd, 'started': time.time()}
    result['steps'].append(item)
    save()
    with (out / (label + '.log')).open('x') as log:
        p = subprocess.run(cmd, stdout=log, stderr=subprocess.STDOUT, timeout=timeout,
                           env=dict(os.environ, TMPDIR=str(work)))
    item.update(returncode=p.returncode, finished=time.time())
    save()
    if p.returncode:
        raise RuntimeError(label + ' failed; inspect log')


def connect(**kwargs):
    c = psycopg2.connect(dbname='postgres', connect_timeout=20, **kwargs)
    c.autocommit = True
    return c


def statement(c, s, args=()):
    with c.cursor() as cur:
        cur.execute(s, args)
        return cur.fetchall() if cur.description else None


try:
    save()
    run('copy_runtime', ['cp', '-a', '--reflink=auto',
                         str(root / 'onboarding-r573/runtime'), str(runtime)])
    for link in runtime.rglob('*'):
        if link.is_symlink():
            assert link.resolve(strict=False).is_relative_to(runtime)
    pg = runtime / 'bin'
    (work / 'module_magic.c').write_text('#include "postgres.h"\n#include "fmgr.h"\nPG_MODULE_MAGIC;\n')
    inc = runtime / 'include/postgresql'
    run('compile_observer', ['gcc', '-shared', '-fPIC', '-Werror=implicit-function-declaration',
        '-I' + str(inc / 'server'), '-I' + str(inc / 'internal'),
        str(work / 'module_magic.c'), '/source/pg-raft-src/src/raft_auth_context.c',
        '-o', str(work / 'auth_observer.so')])
    run('make_ca', ['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-days', '1',
        '-subj', '/CN=r576-local-ca', '-keyout', str(work / 'ca.key'), '-out', str(work / 'ca.crt')])
    for name, subject in (('server', 'localhost'), ('client', 'node_cert_identity')):
        run('make_' + name, ['openssl', 'req', '-new', '-newkey', 'rsa:2048', '-nodes',
            '-subj', '/CN=' + subject, '-keyout', str(work / (name + '.key')),
            '-out', str(work / (name + '.csr'))])
        run('sign_' + name, ['openssl', 'x509', '-req', '-days', '1', '-in', str(work / (name + '.csr')),
            '-CA', str(work / 'ca.crt'), '-CAkey', str(work / 'ca.key'), '-CAcreateserial',
            '-out', str(work / (name + '.crt'))])
        os.chmod(work / (name + '.key'), 0o600)
    run('initdb', [str(pg / 'initdb'), '-D', str(data), '-U', 'postgres',
                   '--no-locale', '--encoding=UTF8', '--auth=trust'])
    with (data / 'postgresql.conf').open('a') as f:
        f.write(f"""
listen_addresses = '127.0.0.1'
port = 19107
unix_socket_directories = '{sock}'
ssl = on
ssl_cert_file = '{work / 'server.crt'}'
ssl_key_file = '{work / 'server.key'}'
ssl_ca_file = '{work / 'ca.crt'}'
""")
    (data / 'pg_hba.conf').write_text(
        'local all postgres peer\n'
        'local all all trust\n'
        'hostssl all node_cert 127.0.0.1/32 cert clientcert=verify-full map=r576_cert_map\n'
        'hostssl all cert_unmapped 127.0.0.1/32 cert clientcert=verify-full map=r576_cert_map\n'
        'host all node_scram 127.0.0.1/32 scram-sha-256\n'
        'host all all 127.0.0.1/32 trust\n')
    (data / 'pg_ident.conf').write_text('r576_cert_map node_cert_identity node_cert\n')
    run('start', [str(pg / 'pg_ctl'), '-D', str(data), '-l', str(out / 'server.log'),
                  '-w', '-t', '120', 'start'], 150)
    started = True
    password = 'local_r576_' + secrets.token_urlsafe(24)
    admin = connect(host=str(sock), port=19107, user='postgres')
    statement(admin, 'SET password_encryption=\'scram-sha-256\'')
    statement(admin, 'CREATE ROLE node_scram LOGIN PASSWORD %s', (password,))
    for role in ('node_alias', 'trust_probe', 'node_cert', 'cert_unmapped'):
        statement(admin, 'CREATE ROLE ' + role + (' NOLOGIN' if role == 'node_alias' else ' LOGIN'))
    statement(admin, 'GRANT node_alias TO node_scram')
    statement(admin, 'GRANT node_alias TO node_cert')
    statement(admin, "CREATE FUNCTION public.auth_observe() RETURNS jsonb AS %s,%s LANGUAGE C VOLATILE",
              (str(work / 'auth_observer.so'), 'pg_raft_connection_auth_observation'))
    statement(admin, 'REVOKE ALL ON FUNCTION public.auth_observe() FROM PUBLIC')
    for role in ('node_scram', 'node_alias', 'trust_probe', 'node_cert'):
        statement(admin, 'GRANT EXECUTE ON FUNCTION public.auth_observe() TO ' + role)
    result['observations']['peer'] = statement(admin, 'SELECT public.auth_observe()')[0][0]
    peer = result['observations']['peer']
    assert peer['authentication_method'] == 'peer' and peer['authenticated_identity'] == 'postgres'
    assert peer['authenticated'] and not peer['scram_hba'] and not peer['current_authorization_proven']
    trust = connect(host=str(sock), port=19107, user='trust_probe')
    result['observations']['trust'] = statement(trust, 'SELECT public.auth_observe()')[0][0]
    trust.close()
    o = result['observations']['trust']
    assert not o['authenticated'] and o['authentication_method'] is None and o['authenticated_identity'] is None
    assert not o['scram_hba'] and not o['current_authorization_proven']
    scram = connect(host='127.0.0.1', port=19107, user='node_scram', password=password, sslmode='disable')
    result['observations']['scram'] = statement(scram, 'SELECT public.auth_observe()')[0][0]
    o = result['observations']['scram']
    assert o['authentication_method'] == 'scram-sha-256' and o['authenticated_identity'] == 'node_scram'
    assert o['scram_hba'] and o['identity_matches_session_role'] and not o['tls']
    statement(scram, 'SET ROLE node_alias')
    result['observations']['scram_set_role'] = statement(scram, 'SELECT public.auth_observe()')[0][0]
    o = result['observations']['scram_set_role']
    assert o['session_role'] == 'node_scram' and o['current_role'] == 'node_alias'
    scram.close()
    tls = connect(host='127.0.0.1', port=19107, user='node_scram', password=password, sslmode='require')
    result['observations']['scram_tls'] = statement(tls, 'SELECT public.auth_observe()')[0][0]
    o = result['observations']['scram_tls']
    assert o['scram_hba'] and o['tls'] and not o['peer_certificate_verified']
    statement(tls, 'SET ROLE node_alias')
    result['observations']['scram_tls_set_role'] = statement(tls, 'SELECT public.auth_observe()')[0][0]
    o = result['observations']['scram_tls_set_role']
    assert o['authentication_method'] == 'scram-sha-256' and o['authenticated_identity'] == 'node_scram'
    assert o['session_role'] == 'node_scram' and o['current_role'] == 'node_alias' and o['tls']
    tls.close()
    cert = connect(host='127.0.0.1', port=19107, user='node_cert', sslmode='require',
                   sslcert=str(work / 'client.crt'), sslkey=str(work / 'client.key'))
    result['observations']['client_cert'] = statement(cert, 'SELECT public.auth_observe()')[0][0]
    o = result['observations']['client_cert']
    assert o['authentication_method'] == 'cert' and o['authenticated'] and o['tls']
    assert o['peer_certificate_verified'] and not o['scram_hba']
    assert 'node_cert_identity' in o['authenticated_identity'] and o['session_role'] == 'node_cert'
    assert not o['identity_matches_session_role']  # pg_ident intentionally maps CN to a different DB role
    statement(cert, 'SET ROLE node_alias')
    result['observations']['client_cert_set_role'] = statement(cert, 'SELECT public.auth_observe()')[0][0]
    o = result['observations']['client_cert_set_role']
    assert 'node_cert_identity' in o['authenticated_identity'] and o['session_role'] == 'node_cert'
    assert o['current_role'] == 'node_alias' and o['peer_certificate_verified']
    cert.close()
    try:
        denied = connect(host='127.0.0.1', port=19107, user='cert_unmapped', sslmode='require',
                         sslcert=str(work / 'client.crt'), sslkey=str(work / 'client.key'))
        denied.close()
        raise AssertionError('certificate identity without matching pg_ident role was accepted')
    except psycopg2.OperationalError as exc:
        result['observations']['unmapped_certificate_rejected'] = True
        result['observations']['unmapped_certificate_error'] = str(exc).splitlines()[0]
    admin.close()
    result['passed'] = True
except BaseException as exc:
    result['error'] = repr(exc)
    result['traceback'] = traceback.format_exc()
    raise
finally:
    if started:
        lines = (data / 'postmaster.pid').read_text().splitlines()
        assert lines[1] == str(data) and int(lines[3]) == 19107
        run('stop', [str(runtime / 'bin/pg_ctl'), '-D', str(data), '-m', 'fast',
                     '-w', '-t', '120', 'stop'], 150)
    result['finished'] = time.time()
    save()
print(json.dumps({'passed': result['passed'], 'evidence': str(out)}))
