#!/usr/bin/env python3
"""Execute the exact production formatter in a PostgreSQL test wrapper; parse with libpq."""
import json,pathlib,re,socket,subprocess
import psycopg2
from psycopg2.extensions import parse_dsn
root=pathlib.Path('/work/scale-e2e-v8');pg=pathlib.Path('/work/pg-install')
assert socket.gethostname()=='118ac2a4668c' and pathlib.Path('/.dockerenv').exists()
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text()=='SHARDPG DISPOSABLE SCALE TEST ONLY\n'
evidence=root/'evidence'/'node-address-format-r19';evidence.mkdir(exist_ok=False)
s=pathlib.Path('/source/pg-raft-src/src/pg_raft.c').read_text()
f=re.search(r'void\npg_raft_format_conninfo\([^;]+?\)\n\{.*?\n\}',s,re.S).group(0)
f=f.replace('pg_raft_format_conninfo','test_format_conninfo_impl')
program='''#include "postgres.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "utils/builtins.h"
#include "postmaster/postmaster.h"
PG_MODULE_MAGIC;
static int pg_raft_self_connect_timeout_s=10;
'''+f+'''
PG_FUNCTION_INFO_V1(test_node_conninfo);
Datum test_node_conninfo(PG_FUNCTION_ARGS) {
 char buf[512];int capacity=PG_GETARG_INT32(2);
 if(capacity<0 || capacity>sizeof(buf))elog(ERROR,"invalid test capacity");
 test_format_conninfo_impl(text_to_cstring(PG_GETARG_TEXT_PP(0)),PG_GETARG_INT32(1),buf,capacity);
 PG_RETURN_TEXT_P(cstring_to_text(buf));
}
'''
src=evidence/'wrapper.c';lib=evidence/'wrapper.so';src.write_text(program)
p=subprocess.run(['cc','-fPIC','-shared','-I'+str(pg/'include'/'postgresql'/'server'),'-I'+str(pg/'include'/'postgresql'/'internal'),str(src),'-o',str(lib)],capture_output=True,text=True)
(evidence/'build.log').write_text(p.stdout+p.stderr);assert p.returncode==0
c=psycopg2.connect(host='127.0.0.1',port=18757,user='postgres',dbname='postgres',passfile=str(root/'pgpass'));c.autocommit=True
report={'scope':'exact production formatter in PG wrapper and libpq parsing; not a multi-host networking test','cases':[]}
try:
    with c.cursor() as q:
        q.execute("CREATE FUNCTION pg_temp.node_conninfo(text,integer,integer) RETURNS text AS %s,'test_node_conninfo' LANGUAGE C STRICT",(str(lib),))
        for host,port in [('master',32436),('coordinator',15432),('worker1',5432),('worker2',5432),('worker3',19999),('worker4',23456),('edge57.example',18757),('127.0.0.1',18757),("host' user=wrong dbname=wrong \\",19999)]:
            q.execute('SELECT pg_temp.node_conninfo(%s,%s,512)',(host,port));parsed=parse_dsn(q.fetchone()[0])
            assert parsed['host']==host and parsed['port']==str(port) and parsed['user']=='postgres' and parsed['dbname']=='postgres'
            assert parsed['connect_timeout']==('10' if host=='127.0.0.1' and port==18757 else '1')
            report['cases'].append({'host':host,'port':port,'parsed':parsed})
        for host,port,capacity,code in [('edge57',0,512,'22023'),('edge57',65536,512,'22023'),('',18757,512,'22023'),('edge57',18757,8,'54000')]:
            try:q.execute('SELECT pg_temp.node_conninfo(%s,%s,%s)',(host,port,capacity))
            except psycopg2.Error as e:assert e.pgcode==code;report['cases'].append({'rejected':[host,port,capacity],'sqlstate':e.pgcode})
            else:raise AssertionError('bad endpoint or truncated conninfo accepted')
    report['passed']=True
finally:
    c.close();(evidence/'result.json').write_text(json.dumps(report,indent=2))
print(json.dumps({'passed':True,'evidence':str(evidence)}))
