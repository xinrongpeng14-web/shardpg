"""Exercise production heartbeat scheduling with slow authenticated connection setup.
Clock, PostgreSQL and libpq boundaries are shims. Tests cover deadline scope,
late reply draining and idle connection reuse.
"""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1]
source=(root/'src/raft_consensus.c').read_text()
def function(name):
    m=re.search(r'static (?:void|PGconn \*)\n'+name+r'\([^;]*?\)\n\{.*?\n\}',source,re.S)
    assert m,name
    return m.group()
code=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
typedef int64_t int64;typedef uint64_t uint64;typedef int64_t TimestampTz;
#define RAFT_MAX_PEERS 32
#define RAFT_MAX_GROUPS 1
#define RAFT_LEADER 2
#define RAFT_RPC_EXEC_TIMEOUT_MS 5000
#define PGRES_TUPLES_OK 1
#define PGRES_FATAL_ERROR 2
#define WARNING 1
#define Max(a,b) ((a)>(b)?(a):(b))
#define Min(a,b) ((a)<(b)?(a):(b))
#define SpinLockAcquire(p) ((void)(p))
#define SpinLockRelease(p) ((void)(p))
#define pfree free
typedef struct {int mutex,state;int64 current_term;} Cons;
typedef struct {int mutex;bool repl_inited;int64 commit_index;} Log;
typedef struct {int unused;} RaftGroupState;
typedef struct {RaftGroupState groups[1];} Groups;
typedef struct {Cons*cons;Log*log;int64 group_id;uint64 slot_generation;} RaftGroupCtx;
typedef struct {int node_id;} Peer;
typedef struct {int gidx;int64 group_id,term,prev_idx,prev_term,commit;uint64 slot_generation;} HbItem;
typedef struct {char*data;size_t len;} StringInfoData;
typedef struct {int slot;TimestampTz sent_at;} PGconn;
typedef struct {char text[100];} PGresult;
static bool hb_collecting;
static int n_peers=2,pg_raft_node_id=1,pg_raft_election_timeout_ms=4000;
static Peer peers[32]={{2},{3}};
static HbItem hb_items[32][1];static int hb_n[32];static TimestampTz hb_unsupported_until[32];
static Groups groups;static Groups*RaftGroups=&groups;
static Cons cons;static Log logs;static uint64 generation=10;
static PGconn conns[2], *peer_conn[2];
static TimestampTz peer_heartbeat_pending[2];
typedef int ExecStatusType;
enum { CONNECTION_OK, PQTRANS_IDLE, PQTRANS_ACTIVE };
static int active, busy, late_results;
static int PQstatus(PGconn*c){assert(c);return CONNECTION_OK;}
static int PQtransactionStatus(PGconn*c){assert(c);return active?PQTRANS_ACTIVE:PQTRANS_IDLE;}
static int PQconsumeInput(PGconn*c){assert(c);return 1;}
static int PQisBusy(PGconn*c){assert(c);return busy;}
static PGresult *PQgetResult(PGconn *c) {
    static PGresult old;
    assert(c && !busy);
    if (late_results > 0) {
        late_results--;
        return &old;
    }
    active = 0;
    return NULL;
}
static int64 now;
static int opened,sends,acks,resets,nacks,setup_fail,delay_ms,backoffs;static int64 reply_term;
static TimestampTz GetCurrentTimestamp(void){return now;}
static bool TimestampDifferenceExceeds(TimestampTz a,TimestampTz b,int ms){return b-a>(int64)ms*1000;}
static bool raft_group_ctx_slot(int s,RaftGroupCtx*c){assert(s==0);*c=(RaftGroupCtx){&cons,&logs,42,generation};return true;}
static void peer_stamp(RaftGroupCtx*c,int s,bool responded){assert(c->group_id==42&&s<2);(void)responded;}
static void step_down_if_higher(RaftGroupCtx*c,int64 t){if(t>c->cons->current_term){c->cons->current_term=t;c->cons->state=0;}}
static bool raft_record_peer_match(RaftGroupCtx*c,int s,int64 t,int64 i,bool n,bool heartbeat){assert(s<2&&!n&&heartbeat&&i==9);if(c->cons->current_term!=t||c->cons->state!=RAFT_LEADER)return false;acks++;return true;}
static void raft_record_peer_nack(RaftGroupCtx*c,int s,int64 t,int64 i,bool heartbeat){assert(c&&s<2&&t==7&&i==9&&heartbeat);nacks++;}
static bool peer_in_backoff(Peer*p){(void)p;return false;}
static PGconn*peer_conn_get(Peer*p){int s=p->node_id-2;opened++;now+=10000000;conns[s].slot=s;return peer_conn[s]=setup_fail==p->node_id?NULL:&conns[s];}
static void peer_mark_result(Peer*p,bool ok){(void)p;if(!ok)backoffs++;}
static void peer_conn_reset(int s){assert(s<2);peer_heartbeat_pending[s]=0;peer_conn[s]=NULL;resets++;}
static void initStringInfo(StringInfoData*s){s->data=calloc(1,2000);s->len=0;}
static void appendStringInfo(StringInfoData*s,const char*f,...){va_list a;va_start(a,f);s->len+=vsnprintf(s->data+s->len,2000-s->len,f,a);va_end(a);}
static void appendStringInfoString(StringInfoData*s,const char*p){appendStringInfo(s,"%s",p);}
static int PQsendQuery(PGconn*c,const char*s){
    assert(opened==c->slot+1);
    assert(!strcmp(s,"SELECT partdist.pg_raft_heartbeat_multi(1, '42 7 9 7 9')"));
    c->sent_at=now;
    sends++;
    return 1;
}
static PGresult*pq_result_bounded(PGconn*c,TimestampTz start,int ms){
    static PGresult r;
    TimestampTz ready=c->sent_at+(int64)delay_ms*1000;
    TimestampTz deadline=start+(int64)ms*1000;
    assert(start==c->sent_at&&ms==1000);
    /* The production reader consumes already buffered replies before waiting. */
    if(ready>now && ready>deadline){
        now=Max(now,deadline);
        return NULL;
    }
    now=Max(now,ready);
    snprintf(r.text,sizeof r.text,"42 %lld %d\n",(long long)reply_term,reply_term!=0);
    return &r;
}
static int PQresultStatus(PGresult*r){assert(r);return PGRES_TUPLES_OK;}
static int PQntuples(PGresult*r){assert(r);return 1;}
static bool PQgetisnull(PGresult*r,int a,int b){assert(r&&!a&&!b);return false;}
static char*PQgetvalue(PGresult*r,int a,int b){assert(!a&&!b);return r->text;}
static char*PQresultErrorMessage(PGresult*r){(void)r;return "error";}
static void PQclear(PGresult*r){assert(r);}
static size_t strlcpy(char*d,const char*s,size_t n){snprintf(d,n,"%s",s);return strlen(s);}
static void elog(int level,const char*f,...){(void)level;(void)f;}
static bool send_append_entries_rpc(RaftGroupCtx*c,Peer*p,int64 t,int leader,int64 prev,int64 pt,int64 commit,int64 i,int64 et,const char*op,const char*body,const char*hex,int64*out,int*ok){(void)c;(void)p;(void)t;(void)leader;(void)prev;(void)pt;(void)commit;(void)i;(void)et;(void)op;(void)body;(void)hex;(void)out;(void)ok;assert(!"unexpected fallback");return false;}
static int64 compute_new_commit_index(RaftGroupCtx*c,int64 t){assert(c&&t==7);return 9;}
static bool raft_journal_commit_as_leader(RaftGroupCtx*c,int64 n,int64 t,bool heartbeat){(void)c;(void)n;(void)t;(void)heartbeat;assert(!"heartbeat must not advance beyond its proven prefix");return false;}
''' + function('hb_apply_one') + '\n' + function('hb_peer_connection') + '\n' + function('hb_unconfirmed') + '\n' + function('hb_flush') + r'''
static void reset(void){memset(peer_heartbeat_pending,0,sizeof(peer_heartbeat_pending));memset(peer_conn,0,sizeof(peer_conn));active=busy=late_results=0;opened=sends=acks=resets=nacks=setup_fail=0;delay_ms=500;reply_term=7;now=0;generation=10;cons=(Cons){.state=RAFT_LEADER,.current_term=7};logs=(Log){.repl_inited=true,.commit_index=9};hb_collecting=true;for(int s=0;s<2;s++){hb_n[s]=1;hb_items[s][0]=(HbItem){.gidx=0,.group_id=42,.term=7,.prev_idx=9,.prev_term=7,.commit=9,.slot_generation=10};}}
int main(void){
 reset();hb_flush();assert(!hb_collecting&&opened==2&&sends==2&&acks==2&&!resets&&!nacks);
 reset();setup_fail=3;hb_flush();assert(opened==2&&sends==1&&acks==1&&!resets);
 reset();delay_ms=12000;hb_flush();assert(sends==2&&!acks&&resets==2&&now==21000000);
 reset();
 delay_ms=12000;
 backoffs=0;
 active=1;
 hb_flush();
 assert(!acks && !resets && !backoffs && peer_heartbeat_pending[0] && peer_heartbeat_pending[1]);
 busy=1;
 hb_flush();
 assert(opened==2 && !acks && !backoffs && sends==2);
 busy=0;
 late_results=1;
 assert(hb_peer_connection(0)==&conns[0]);
 assert(!peer_heartbeat_pending[0] && !late_results && !acks);
 assert(hb_peer_connection(1)==&conns[1]);
 assert(resets==1 && !peer_heartbeat_pending[1] && !acks);
 reset();reply_term=8;hb_flush();assert(!acks&&cons.current_term==8&&cons.state==0);
 reset();reply_term=0;hb_flush();assert(sends==2&&!acks&&!nacks&&!resets&&cons.current_term==7);
 reset();generation=11;hb_flush();assert(!acks&&!nacks);
 puts("PASS production heartbeat: slow setup separated from ACK deadline, failed setup/timeouts/higher term/stale group generation never count; transport/clock boundaries shimmed");return 0;
}
'''
with tempfile.TemporaryDirectory(prefix='heartbeat-ack-deadline-') as d:
    p=Path(d);(p/'test.c').write_text(code)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-Wno-unused-variable',str(p/'test.c'),'-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test')],check=True)
