#!/usr/bin/env python3
"""Exercise production RPC failure classification without a database cluster.

This checks diagnostics and preserves the existing return/connection handling;
it does not prove Raft durability or an actual admission succeeds.
"""
from pathlib import Path
import os
import re
import shutil
import subprocess
import tempfile
import unittest


SOURCE = Path(__file__).resolve().parents[1] / 'src/raft_consensus.c'


class AckRpcDiagnosticsTest(unittest.TestCase):
    def test_rpc_classification_preserves_return_and_connection_handling(self):
        compiler = shutil.which(os.environ.get('CC', 'cc'))
        if not compiler:
            self.skipTest('C compiler unavailable')
        source = SOURCE.read_text()
        match = re.search(r'static bool\s+send_sql_rpc_internal\(RaftPeer \*p, const char \*sql, '
                          r'bool honor_backoff,\s*bool strict_control_ack, int64 \*resp_term, '
                          r'int \*resp_flag\)\s*\{.*?\n\}', source, re.S)
        self.assertIsNotNone(match, 'production send_sql_rpc_internal missing')
        legacy_parser = re.search(r'static bool\s+parse_resp2\(const char \*val, int64 \*term, '
                                  r'int \*flag\)\s*\{.*?\n\}', source, re.S)
        strict_parser = re.search(r'static bool\s+parse_control_prefix_ack\(const char \*val, int64 \*term, '
                                  r'int \*flag\)\s*\{.*?\n\}', source, re.S)
        ascii_space = re.search(r'static bool\s+control_ack_ascii_space\(unsigned char c\)\s*\{.*?\n\}',
                                source, re.S)
        self.assertIsNotNone(legacy_parser, 'legacy production parser missing')
        self.assertIsNotNone(strict_parser, 'strict production parser missing')
        self.assertIsNotNone(ascii_space, 'strict whitespace check missing')
        self.assertIsNotNone(re.search(r'if\s*\(!send_append_entries_rpc_internal\(ctx,\s*&peers\[slot\],'
                            r'.*?NULL,\s*NULL,\s*NULL,\s*true,\s*&reply_term,\s*&flag\)\)', source, re.S),
                            'fixed-prefix admission must actually use the strict path')
        append_rpc = re.search(r'static bool\s+send_append_entries_rpc_internal\('
                               r'RaftGroupCtx \*ctx, RaftPeer \*p, int64 term, int leader_id,.*?\n\}',
                               source, re.S)
        self.assertIsNotNone(append_rpc, 'production append RPC missing')
        legacy_rpc = re.search(r'static bool\s+send_sql_rpc\(RaftPeer \*p, const char \*sql, '
                               r'bool honor_backoff,\s*int64 \*resp_term, int \*resp_flag\)\s*'
                               r'\{.*?\n\}', source, re.S)
        self.assertIsNotNone(legacy_rpc, 'legacy production RPC wrapper missing')
        legacy_append = re.search(r'static bool\s+send_append_entries_rpc\(RaftGroupCtx \*ctx, '
                                  r'RaftPeer \*p, int64 term, int leader_id,.*?\n\}', source, re.S)
        self.assertIsNotNone(legacy_append, 'legacy production append wrapper missing')
        failure = re.search(r'#define CONTROL_PREFIX_ACK_FAILURE\s*\\\s*\n\s*"[^"\n]+"\s*\n\s*'
                            r'static const char \*\s*control_prefix_ack_failure\(const char \*stage\)\s*'
                            r'\{.*?\n\}', source, re.S)
        self.assertIsNotNone(failure, 'fixed-prefix diagnostic formatter missing')
        problem = re.search(r'static const char \*\s*control_prefix_ack_problem\(int64 term, int64 reply_term, '
                            r'int flag, const char \*stage\)\s*\{.*?\n\}', source, re.S)
        self.assertIsNotNone(problem, 'fixed-prefix term/flag check missing')
        program = r'''
#include <assert.h>
#include <stdbool.h>
#include <ctype.h>
#include <stddef.h>
#include <stdint.h>
#include <stdlib.h>
#include <stdarg.h>
#include <stdio.h>
#include <string.h>
#define PG_INT64_MAX INT64_MAX
#define RAFT_CONTROL_GROUP 0
typedef int64_t int64;
typedef uint64_t uint64;
typedef struct { int unused; } RaftPeer;
typedef struct { int status; } PGconn;
typedef struct { int status, rows, fields, is_null, cleared; const char *value; } PGresult;
typedef struct { int64 group_id; } RaftGroupCtx;
typedef struct { char *data; size_t length; } StringInfoData;
enum { CONNECTION_OK, CONNECTION_BAD, PGRES_TUPLES_OK, PGRES_FATAL_ERROR };
static const char *peer_rpc_failure_stage;
static PGconn conn;
static PGresult result, result2;
static bool backoff, no_conn, no_result, reset_called, exchange_ok;
static int marks, last_reachable, conn_calls, fail_conn_at, rpc_calls, exchange_calls;
static bool peer_in_backoff(RaftPeer *p) { (void)p; return backoff; }
static PGconn *peer_conn_get(RaftPeer *p) {
    (void)p; conn_calls++; return no_conn || conn_calls == fail_conn_at ? NULL : &conn;
}
static PGresult *pq_exec_bounded(PGconn *c, const char *sql) {
    (void)c; (void)sql; rpc_calls++; return no_result ? NULL : rpc_calls==1 ? &result : &result2;
}
static int peer_slot_of(RaftPeer *p) { (void)p; return 4; }
static void peer_conn_reset(int slot) { assert(slot == 4); reset_called = true; }
static void peer_mark_result(RaftPeer *p, bool reachable) {
    (void)p; marks++; last_reachable = reachable;
}
static int PQresultStatus(const PGresult *r) { return r->status; }
static int PQntuples(const PGresult *r) { return r->rows; }
static int PQnfields(const PGresult *r) { return r->fields; }
static int PQgetisnull(const PGresult *r, int row, int col) {
    assert(row==0 && col==0); return r->is_null;
}
static char *PQgetvalue(const PGresult *r, int row, int col) {
    assert(row == 0 && col == 0); return (char *)r->value;
}
static int PQstatus(const PGconn *c) { return c->status; }
static void PQclear(PGresult *r) { r->cleared++; }
static void initStringInfo(StringInfoData *s) {
    s->data=calloc(2048,1); assert(s->data); s->length=0;
}
static void appendStringInfo(StringInfoData *s, const char *fmt, ...) {
    va_list ap; va_start(ap,fmt); int n=vsnprintf(s->data+s->length,2048-s->length,fmt,ap);
    va_end(ap); assert(n>=0 && (size_t)n<2048-s->length); s->length+=(size_t)n;
}
static void appendStringInfoString(StringInfoData *s, const char *v) {
    appendStringInfo(s,"%s",v);
}
static const char *quote_literal_cstr(const char *s) { return s; }
static void pfree(void *p) { free(p); }
static bool control_prefix_exchange(PGconn *c, RaftPeer *p) {
    (void)c; (void)p; exchange_calls++; return exchange_ok;
}
static char *psprintf(const char *fmt, ...) {
    static char buffer[512]; va_list ap; va_start(ap, fmt);
    vsnprintf(buffer, sizeof(buffer), fmt, ap); va_end(ap); return buffer;
}
''' + legacy_parser.group(0) + '\n' + ascii_space.group(0) + '\n' + strict_parser.group(0) + '\n' + match.group(0) + '\n' + \
            legacy_rpc.group(0) + '\n' + append_rpc.group(0) + '\n' + legacy_append.group(0) + '\n' + \
            failure.group(0) + '\n' + problem.group(0) + r'''
static void init(void) {
    backoff=no_conn=no_result=reset_called=exchange_ok=false;
    marks=last_reachable=conn_calls=fail_conn_at=rpc_calls=exchange_calls=0;
    conn.status=CONNECTION_OK;
    result=(PGresult){.status=PGRES_TUPLES_OK,.rows=1,.fields=1,.value="7 1"};
    result2=result;
    peer_rpc_failure_stage="stale";
}
int main(void) {
    RaftPeer p={0}; int64 term=0; int flag=0;
    init(); backoff=true;
    assert(!send_sql_rpc_internal(&p,"x",true,true,&term,&flag));
    assert(strstr(peer_rpc_failure_stage,"backoff") && marks==0 && !reset_called);
    init(); no_conn=true;
    assert(!send_sql_rpc_internal(&p,"x",true,true,&term,&flag));
    assert(strstr(peer_rpc_failure_stage,"handshake") && marks==1 && !last_reachable);
    init(); no_result=true;
    assert(!send_sql_rpc_internal(&p,"x",true,true,&term,&flag));
    assert(strstr(peer_rpc_failure_stage,"timeout") && reset_called && !last_reachable);
    init(); result.value="bad";
    assert(!send_sql_rpc_internal(&p,"x",true,true,&term,&flag));
    assert(strstr(peer_rpc_failure_stage,"invalid") && result.cleared==1 && last_reachable);
    init(); result.status=PGRES_FATAL_ERROR; conn.status=CONNECTION_BAD;
    assert(!send_sql_rpc_internal(&p,"x",true,true,&term,&flag));
    assert(strstr(peer_rpc_failure_stage,"connection failed") && reset_called && !last_reachable);
    init(); result.status=PGRES_FATAL_ERROR;
    assert(!send_sql_rpc_internal(&p,"x",true,true,&term,&flag));
    assert(strstr(peer_rpc_failure_stage,"database error") && !reset_called && last_reachable);
    init(); result.rows=2;
    assert(!send_sql_rpc_internal(&p,"x",true,true,&term,&flag));
    assert(strstr(peer_rpc_failure_stage,"unexpected result") && last_reachable);
    init();
    assert(send_sql_rpc_internal(&p,"x",true,true,&term,&flag));
    assert(peer_rpc_failure_stage==NULL && term==7 && flag==1 && last_reachable);
    assert(strcmp(control_prefix_ack_failure(NULL),
        "target has not durably acknowledged the fixed control prefix in the current leader term")==0);
    assert(strcmp(control_prefix_ack_failure("target RPC is temporarily in peer backoff"),
        "target has not durably acknowledged the fixed control prefix in the current leader term: "
        "target RPC is temporarily in peer backoff")==0);
    assert(control_prefix_ack_problem(7,7,1,NULL)==NULL);
    assert(strstr(control_prefix_ack_problem(7,7,0,NULL),"rejected"));
    assert(strstr(control_prefix_ack_problem(7,7,-1,NULL),"invalid"));
    assert(strstr(control_prefix_ack_problem(7,7,2,NULL),"invalid"));
    assert(strstr(control_prefix_ack_problem(7,8,1,NULL),"different term"));
    assert(strstr(control_prefix_ack_problem(7,6,1,NULL),"different term"));
    assert(strstr(control_prefix_ack_problem(7,0,0,"fallback connection unavailable"),"fallback connection"));
    assert(strstr(control_prefix_ack_failure(control_prefix_ack_problem(7,7,2,NULL)),
                  "fixed control prefix in the current leader term: target returned an invalid"));

    /* Exercise the actual production parser, including non-mutation on errors. */
    term=99; flag=99;
    assert(!parse_control_prefix_ack(NULL,&term,&flag) && term==99 && flag==99);
    assert(!parse_control_prefix_ack("",&term,&flag));
    assert(!parse_control_prefix_ack(" \t",&term,&flag));
    assert(!parse_control_prefix_ack("-1 1",&term,&flag));
    assert(!parse_control_prefix_ack("+1 1",&term,&flag));
    assert(!parse_control_prefix_ack("9223372036854775808 1",&term,&flag));
    assert(!parse_control_prefix_ack("7 -1",&term,&flag));
    assert(!parse_control_prefix_ack("7 2",&term,&flag));
    assert(!parse_control_prefix_ack("7 01",&term,&flag));
    assert(!parse_control_prefix_ack("7 1garbage",&term,&flag));
    assert(!parse_control_prefix_ack("7 1 more",&term,&flag));
    assert(!parse_control_prefix_ack("7 1\240",&term,&flag));
    assert(!parse_control_prefix_ack("7",&term,&flag));
    assert(!parse_control_prefix_ack("7 1",NULL,&flag));
    assert(!parse_control_prefix_ack("7 1",&term,NULL));
    assert(term==99 && flag==99);
    assert(parse_control_prefix_ack(" 9223372036854775807 1 \t",&term,&flag));
    assert(term==PG_INT64_MAX && flag==1);
    assert(parse_control_prefix_ack("0 0",&term,&flag) && term==0 && flag==0);

    /* Strict admission checks one field, non-NULL and complete valid text;
     * ordinary RPCs retain the existing parser's behaviour. */
    init(); result.value="7 1garbage";
    assert(!send_sql_rpc_internal(&p,"x",true,true,&term,&flag));
    assert(strstr(peer_rpc_failure_stage,"invalid"));
    init(); result.value="7 1garbage";
    assert(send_sql_rpc(&p,"x",true,&term,&flag) && term==7 && flag==1);
    init(); result.is_null=1;
    assert(!send_sql_rpc_internal(&p,"x",true,true,&term,&flag));
    init(); result.fields=2;
    assert(!send_sql_rpc_internal(&p,"x",true,true,&term,&flag));

    /* Execute the production 0/0 fallback. A failed fallback leaves the
     * original return and 0/0 intact; diagnostics describe only the stage. */
    RaftGroupCtx control={.group_id=RAFT_CONTROL_GROUP}, data={.group_id=5};
    init(); result.value="0 0"; fail_conn_at=2;
    assert(send_append_entries_rpc_internal(&control,&p,7,1,1,1,1,0,0,NULL,NULL,NULL,true,&term,&flag));
    assert(term==0 && flag==0 && rpc_calls==1 && exchange_calls==0);
    assert(strstr(peer_rpc_failure_stage,"before prefix exchange"));
    assert(control_prefix_ack_problem(7,term,flag,peer_rpc_failure_stage)!=NULL);
    init(); result.value="0 0";
    assert(send_append_entries_rpc_internal(&control,&p,7,1,1,1,1,0,0,NULL,NULL,NULL,true,&term,&flag));
    assert(term==0 && flag==0 && rpc_calls==1 && exchange_calls==1);
    assert(strstr(peer_rpc_failure_stage,"exchange did not complete"));
    assert(control_prefix_ack_problem(7,term,flag,peer_rpc_failure_stage)!=NULL);
    init(); result.value="0 0"; exchange_ok=true;
    assert(send_append_entries_rpc_internal(&control,&p,7,1,1,1,1,0,0,NULL,NULL,NULL,true,&term,&flag));
    assert(term==7 && flag==1 && rpc_calls==2 && exchange_calls==1 && peer_rpc_failure_stage==NULL);
    assert(control_prefix_ack_problem(7,term,flag,peer_rpc_failure_stage)==NULL);
    init(); result.value="0 0"; result2.value="7 1garbage"; exchange_ok=true;
    assert(!send_append_entries_rpc_internal(&control,&p,7,1,1,1,1,0,0,NULL,NULL,NULL,true,&term,&flag));
    assert(rpc_calls==2 && exchange_calls==1 && strstr(peer_rpc_failure_stage,"invalid"));
    init(); result.value="0 0";
    assert(send_append_entries_rpc_internal(&data,&p,7,1,1,1,1,0,0,NULL,NULL,NULL,true,&term,&flag));
    assert(term==0 && flag==0 && rpc_calls==1 && exchange_calls==0 && peer_rpc_failure_stage==NULL);
    init(); result.value="7 1garbage";
    assert(send_append_entries_rpc(&control,&p,7,1,1,1,1,0,0,NULL,NULL,NULL,&term,&flag));
    assert(term==7 && flag==1 && rpc_calls==1);
    return 0;
}
'''
        with tempfile.TemporaryDirectory(prefix='raft-ack-diagnostic-') as td:
            cfile = Path(td) / 'case.c'
            binary = Path(td) / 'case'
            cfile.write_text(program)
            build = subprocess.run([compiler, '-std=c11', '-Wall', '-Wextra', '-Werror',
                                    '-O0', str(cfile), '-o', str(binary)],
                                   text=True, capture_output=True, timeout=30)
            self.assertEqual(build.returncode, 0, build.stdout + build.stderr)
            run = subprocess.run([str(binary)], text=True, capture_output=True, timeout=10)
            self.assertEqual(run.returncode, 0, run.stdout + run.stderr)


if __name__ == '__main__':
    unittest.main(verbosity=2)
