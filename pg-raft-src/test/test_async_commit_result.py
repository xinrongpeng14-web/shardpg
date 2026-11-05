#!/usr/bin/env python3
"""Exercise the production async-result collector at the libpq boundary.
These instrumented libpq responses test late commit errors and ReadyForQuery;
they are not a server crash, fsync, or real network-loss experiment.
"""
from pathlib import Path
import re,subprocess,tempfile
source=(Path(__file__).resolve().parents[1]/'src/raft_consensus.c').read_text()
body=re.search(r'static RaftAconnPoll\naconn_poll\([^)]*\)\s*\{.*?\n\}',source,re.S)
assert body
code=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
enum { CONNECTION_OK, CONNECTION_BAD, PQTRANS_IDLE, PQTRANS_ACTIVE,
       PGRES_TUPLES_OK, PGRES_FATAL_ERROR, PGRES_BAD_RESPONSE,
       PGRES_NONFATAL_ERROR, RAFT_ACONN_READY, RAFT_ACONN_BUSY };
typedef enum { RAFT_ACONN_PENDING, RAFT_ACONN_BROKEN, RAFT_ACONN_DONE } RaftAconnPoll;
typedef struct { int status, cleared; } PGresult;
typedef struct { int status, transaction, busy_after, at, n, input_ok;
                 PGresult *items[4]; } PGconn;
typedef struct { PGconn *conn; PGresult *first_res;
                 int state; int64_t owner_group,owner_term;
                 uint64_t owner_slot_generation; } RaftAsyncConn;
static int PQconsumeInput(PGconn*c){return c->input_ok;}
static int PQisBusy(PGconn*c){return c->at==c->busy_after;}
static PGresult *PQgetResult(PGconn*c){return c->at<c->n?c->items[c->at++]:NULL;}
static int PQstatus(PGconn*c){return c->status;}
static int PQtransactionStatus(PGconn*c){return c->transaction;}
static int PQresultStatus(PGresult*r){return r->status;}
static void PQclear(PGresult*r){assert(!r->cleared);r->cleared++;}
'''+body.group()+r'''
static RaftAsyncConn init(PGconn*c){
 *c=(PGconn){.status=CONNECTION_OK,.transaction=PQTRANS_IDLE,
             .busy_after=-1,.input_ok=1};
 return (RaftAsyncConn){.conn=c,.state=RAFT_ACONN_BUSY,.owner_group=12,
                       .owner_term=7,.owner_slot_generation=4};
}
int main(void){
 PGconn c;RaftAsyncConn a;PGresult *out;
 PGresult row={PGRES_TUPLES_OK,0},error={PGRES_FATAL_ERROR,0};
 a=init(&c);c.items[0]=&row;c.n=1;
 assert(aconn_poll(&a,&out)==RAFT_ACONN_DONE&&out==&row);
 assert(a.state==RAFT_ACONN_READY&&!a.owner_group&&!a.owner_term&&!a.owner_slot_generation);
 a=init(&c);c.items[0]=&row;c.items[1]=&error;c.n=2;
 assert(aconn_poll(&a,&out)==RAFT_ACONN_DONE&&out==&error&&row.cleared);
 row.cleared=error.cleared=0;
 a=init(&c);c.items[0]=&row;c.n=1;c.busy_after=1;
 assert(aconn_poll(&a,&out)==RAFT_ACONN_PENDING&&!out&&a.first_res==&row);
 c.busy_after=-1;c.items[1]=&error;c.n=2;
 assert(aconn_poll(&a,&out)==RAFT_ACONN_DONE&&out==&error&&row.cleared);
 row.cleared=error.cleared=0;
 a=init(&c);c.items[0]=&row;c.n=1;c.transaction=PQTRANS_ACTIVE;
 assert(aconn_poll(&a,&out)==RAFT_ACONN_BROKEN&&!out&&a.state==RAFT_ACONN_BUSY);
 a=init(&c);c.input_ok=0;
 assert(aconn_poll(&a,&out)==RAFT_ACONN_BROKEN&&!out);
 puts("PASS production async collector: late failure retained; no ready publication before standalone transaction end. Instrumented libpq boundary only.");
}
'''
with tempfile.TemporaryDirectory() as directory:
 p=Path(directory);(p/'case.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
