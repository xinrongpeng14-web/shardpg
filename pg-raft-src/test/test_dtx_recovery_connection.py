"""Production recovery connection selection; libpq and node identity stubbed.
Self SQL must not obtain a remote Raft peer grant. This is not a live RPC test.
"""
from pathlib import Path
import re,subprocess,tempfile
s=(Path(__file__).resolve().parents[1]/'src/raft_consensus.c').read_text()
f=re.search(r'static PGconn \*\s+dtx_recovery_connection\([^)]*\)\s*\{.*?\n\}',s,re.S)
assert f
code=r'''
#include <assert.h>
#include <stdbool.h>
#include <stddef.h>
#include <stdio.h>
#include <string.h>
typedef int PGconn,PGresult;
static int n_peers=2,pg_raft_node_id=3,PostPortNumber=18734;
static struct{int node_id;}peers[2]={{3},{51}};
static unsigned char control_cluster_uuid[16];
static struct{unsigned char incarnation[16];unsigned long long system_identifier;}control_local_identity={{0},123};
static int control_local_identity_state=1;
#define RNI_ACTIVE 1
#define CONNECTION_OK 1
#define PGRES_TUPLES_OK 1
static int self_conn,peer_conn,res,opens,closes,peer_calls,queries;
static bool identity_ok=true,connection_ok=true,reply_ok=true,local_ready=true;
static bool refresh_control_genesis(void){return local_ready;}
static void rci_format_uuid(const unsigned char*u,char*out){strcpy(out,u==control_cluster_uuid?"cluster":"incarnation");}
static void pg_raft_format_conninfo(const char*h,int p,char*out,size_t n){assert(!strcmp(h,"127.0.0.1")&&p==18734);snprintf(out,n,"fixture self");}
static PGconn*peer_conn_get(void*p){assert(p==&peers[1]);peer_calls++;return &peer_conn;}
static PGconn*PQconnectdb(const char*c){assert(!strcmp(c,"fixture self"));opens++;return &self_conn;}
static int PQstatus(PGconn*c){assert(c==&self_conn);return connection_ok?CONNECTION_OK:0;}
static void PQfinish(PGconn*c){assert(c==&self_conn);closes++;}
static PGresult*pq_exec_bounded(PGconn*c,const char*q){assert(c==&self_conn&&strstr(q,"pg_raft_node_identity_status")&&strstr(q,"state'='active"));queries++;return reply_ok?&res:NULL;}
static int PQresultStatus(PGresult*r){assert(r==&res);return PGRES_TUPLES_OK;}
static int PQntuples(PGresult*r){assert(r==&res);return 1;}
static bool PQgetisnull(PGresult*r,int a,int b){assert(r==&res&&!a&&!b);return false;}
static char*PQgetvalue(PGresult*r,int a,int b){assert(r==&res&&!a&&!b);return identity_ok?"cluster:3:123:incarnation":"cluster:3:999:wrong-incarnation";}
static void PQclear(PGresult*r){assert(r==&res);}
''' + f.group()+r'''
int main(void){bool owned=true;
 assert(dtx_recovery_connection(1,&owned)==&peer_conn&&!owned&&peer_calls==1&&!opens);
 assert(dtx_recovery_connection(0,&owned)==&self_conn&&owned&&opens==1&&queries==1&&peer_calls==1);
 PQfinish(&self_conn);
 identity_ok=false;assert(!dtx_recovery_connection(0,&owned)&&!owned&&closes==2);
 identity_ok=true;reply_ok=false;assert(!dtx_recovery_connection(0,&owned)&&!owned&&closes==3);
 reply_ok=true;connection_ok=false;assert(!dtx_recovery_connection(0,&owned)&&!owned&&closes==4);
 connection_ok=true;control_local_identity_state=2;assert(!dtx_recovery_connection(0,&owned)&&!owned&&opens==4);
 control_local_identity_state=1;local_ready=false;assert(!dtx_recovery_connection(0,&owned)&&!owned&&opens==4);
 assert(!dtx_recovery_connection(-1,&owned)&&!owned);
 assert(peer_calls==1);
 puts("PASS production native recovery separates authenticated remote peers from identity-bound autonomous self SQL; stubbed RPC boundary");
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
