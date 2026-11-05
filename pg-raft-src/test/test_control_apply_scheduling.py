"""Production scheduling under stale/missing hints and SQL failure.
Only scheduling is tested here: PG/libpq are boundary substitutes. Real SQL
recovery, durable cursors and replay after restart require the cluster tests.
"""
from pathlib import Path
import re,subprocess,tempfile
s=(Path(__file__).resolve().parents[1]/'src/topology_monitor.c').read_text()
body=re.search(r'static void\s+pg_raft_self_apply_control_committed\(void\)\s*\{.*?\n\}',s,re.S).group()
c=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>
typedef int64_t int64;
typedef int PGconn;
typedef int PGresult;
#define CONNECTION_OK 0
#define PGRES_COMMAND_OK 1
#define PGRES_TUPLES_OK 2
#define DEBUG1 0
#define elog(level,...) ((void)(level))
static int connection,result,PostPortNumber=18732;
static PGconn *control_apply_conn=&connection;
static int calls,closes,hints,mode;
static int64 committed,applied;
static void pg_raft_format_conninfo(const char *h,int p,char *b,size_t n)
{(void)h;(void)p;snprintf(b,n,"local-only");}
static PGconn *PQconnectdb(const char *s){assert(!strcmp(s,"local-only"));return &connection;}
static int PQstatus(PGconn *p){assert(p==&connection);return CONNECTION_OK;}
static void PQfinish(PGconn *p){assert(p==&connection);closes++;}
static PGresult *PQexec(PGconn *p,const char *s){
 assert(p==&connection);
 if(!strncmp(s,"SET lock_timeout",16)){result=PGRES_COMMAND_OK;return &result;}
 assert(!strcmp(s,"SELECT partdist.pg_raft_apply_committed()"));calls++;
 if(mode==4)return NULL;
 result=PGRES_TUPLES_OK;
 if(mode!=3 && applied<committed)applied++;
 return &result;
}
static int PQresultStatus(PGresult *r){return *r;}
static int PQntuples(PGresult *r){(void)r;return 1;}
static int PQgetisnull(PGresult *r,int a,int b){(void)r;(void)a;(void)b;return 0;}
static char *PQgetvalue(PGresult *r,int a,int b){(void)r;(void)a;(void)b;return mode==5?"f":"t";}
static void PQclear(PGresult *r){assert(r==&result);}
static bool pg_raft_control_apply_position_hint(int64 *c,int64 *a){
 hints++;*c=committed;*a=applied;
 if(mode==1)return false; /* missing hint, even though work really exists */
 if(mode==2)*a=*c;        /* stale/no-gap hint never suppresses the first pass */
 return true;
}
'''+body+r'''
static void init(int m,int64 c,int64 a){mode=m;committed=c;applied=a;
 calls=closes=hints=0;control_apply_conn=&connection;}
int main(void){
 init(0,80,0);pg_raft_self_apply_control_committed();assert(calls==32&&applied==32&&!closes);
 pg_raft_self_apply_control_committed();assert(calls==64&&applied==64);
 pg_raft_self_apply_control_committed();assert(calls==80&&applied==80);
 pg_raft_self_apply_control_committed();assert(calls==81&&applied==80); /* projection sweep */
 init(1,8,0);pg_raft_self_apply_control_committed();assert(calls==1&&applied==1&&!closes);
 init(2,8,0);pg_raft_self_apply_control_committed();assert(calls==1&&applied==1&&!closes);
 init(3,8,0);pg_raft_self_apply_control_committed();assert(calls==1&&!applied&&!closes); /* no spinning */
 for(int m=4;m<=5;m++){
  init(m,8,0);pg_raft_self_apply_control_committed();assert(calls==1&&closes==1&&!control_apply_conn);
  mode=0;pg_raft_self_apply_control_committed();assert(applied==8&&control_apply_conn==&connection);
 }
 puts("PASS real apply scheduler: missing/stale hints, 32-pass bound, no-progress yield, SQL failure and reconnect");
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
