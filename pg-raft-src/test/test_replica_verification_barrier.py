"""Exercise the production management barrier with libpq/PG boundaries stubbed.
This is request/error-policy coverage, not durable-ACK or cluster evidence.
"""
from pathlib import Path
import re
import subprocess
import tempfile

source = (Path(__file__).resolve().parents[1] / 'src/raft_consensus.c').read_text()
def extract(name, result='bool'):
    m = re.search(r'static '+result+r'\s+' + name + r'\([^)]*\)\s*\{.*?\n\}', source, re.S)
    assert m, name
    return m.group()

c = r'''
#define _GNU_SOURCE
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdarg.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
typedef int64_t int64;
typedef struct {int64 group_id;} RaftGroupCtx;
typedef struct {int node_id;} RaftPeer;
typedef struct {int unused;} PGconn;
typedef struct {int status,rows,fields,isnull;const char *value;} PGresult;
#define PGRES_TUPLES_OK 1
#define PG_DIAG_SQLSTATE 2
#define PG_DIAG_MESSAGE_PRIMARY 3
#define PG_DIAG_MESSAGE_DETAIL 4
#define pfree free
static int pg_raft_node_id=3,pg_raft_replica_verification_timeout_ms=180000;
static PGconn connection;
static PGresult reply;
static const char *peer_conn_failure_detail;
typedef void *MemoryContext;
static MemoryContext peer_conn_failure_context;
#define TopMemoryContext ((void*)1)
#define ALLOCSET_SMALL_SIZES 0
static MemoryContext AllocSetContextCreate(MemoryContext parent,const char *name,int size){assert(parent==TopMemoryContext&&name&&size==0);return (void*)2;}
static char *MemoryContextStrdup(MemoryContext context,const char *s){assert(context==(void*)2);return strdup(s);}
static const char *transport_error="connection refused";
static int mode,resets,clears,waits,demotions;
static int64 stepped;
static char *psprintf(const char *format,...){char *s;va_list ap;va_start(ap,format);assert(vasprintf(&s,format,ap)>=0);va_end(ap);return s;}
static PGconn *peer_conn_get(RaftPeer *p){assert(p->node_id==51);return mode==1?NULL:&connection;}
static int peer_slot_of(RaftPeer *p){assert(p->node_id==51);return 7;}
static void peer_conn_reset(int slot){assert(slot==7);resets++;}
static int PQsendQuery(PGconn *c,const char *sql){
 assert(c==&connection);
 assert(!strcmp(sql,"SELECT partdist.pg_raft_append_entries(78::bigint,3,923::bigint,78::bigint,923::bigint,NULL,NULL,NULL,NULL,102013::bigint,NULL)"));
 return mode!=2;
}
static int64 GetCurrentTimestamp(void){return 999;}
static PGresult *pq_result_bounded(PGconn *c,int64 start,int timeout){
 assert(c==&connection&&start==999&&timeout==180000);waits++;return mode==3?NULL:&reply;
}
static int PQresultStatus(PGresult*r){return r->status;}
static int PQntuples(PGresult*r){return r->rows;}
static int PQnfields(PGresult*r){return r->fields;}
static int PQgetisnull(PGresult*r,int row,int col){assert(row==0&&col==0);return r->isnull;}
static const char *PQgetvalue(PGresult*r,int row,int col){assert(row==0&&col==0);return r->value;}
static const char *PQresultErrorField(PGresult*r,int code){assert(r==&reply);return code==2?"58030":code==3?"file sync failed":"retained journal";}
static const char *PQerrorMessage(PGconn*c){assert(c==&connection);return transport_error;}
static void PQclear(PGresult*r){assert(r==&reply);clears++;}
static void step_down_if_higher(RaftGroupCtx*c,int64 t){assert(c->group_id==102013);stepped=t;demotions++;}
''' + extract('peer_conn_save_failure','void') + '\n' + extract('peer_conn_record_failure','void') + '\n' + extract('parse_resp2') + '\n' + extract('data_replica_verify_barrier') + r'''
int main(void){
 RaftGroupCtx c={102013};RaftPeer p={51};const char *why;
 peer_conn_record_failure("peer_hello",&connection,&reply,"no identity response");
 assert(strstr(peer_conn_failure_detail,"peer_hello")&&strstr(peer_conn_failure_detail,"58030")&&strstr(peer_conn_failure_detail,"retained journal"));
 transport_error="";
 peer_conn_record_failure("peer_hello",&connection,NULL,"bounded RPC did not finish");
 assert(strstr(peer_conn_failure_detail,"bounded RPC did not finish"));
 transport_error="connection refused";
 peer_conn_record_failure("database_connect",&connection,NULL,"no connection");
 assert(strstr(peer_conn_failure_detail,"database_connect")&&strstr(peer_conn_failure_detail,"connection refused"));
 for(mode=0;mode<=10;mode++){
  resets=clears=waits=demotions=0;stepped=0;
  reply=(PGresult){1,1,1,0,"78 1"};
  if(mode==4)reply.value="79 1";
  if(mode==5)reply.value="77 1";
  if(mode==6)reply.value="78 0";
  if(mode==7)reply.value="malformed";
  if(mode==8)reply.status=0;
  if(mode==9)reply.rows=2;
  if(mode==10)reply.isnull=1;
  bool ok=data_replica_verify_barrier(&c,&p,78,923,78,&why);
  assert(ok==(mode==0));
  assert(resets==((mode==2||mode==3)?1:0));
  assert(clears==((mode==1||mode==2||mode==3)?0:1));
  assert(demotions==(mode==4?1:0));assert(stepped==(mode==4?79:0));
  if(mode==1)assert(strstr(why,"target 51")&&strstr(why,"database_connect")&&strstr(why,"connection refused"));
  if(mode==8)assert(strstr(why,"58030")&&strstr(why,"file sync failed")&&strstr(why,"retained journal"));
  if(mode==2||mode==3)assert(strstr(why,"outcome unknown")&&strstr(why,"180000"));
 }
 return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p = Path(d)
    (p/'case.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
    subprocess.run([str(p/'case')],check=True)
print('PASS production verification barrier request, budget, errors, malformed/negative/old-term replies, higher-term step-down and connection disposal; libpq/PG stubs only')
