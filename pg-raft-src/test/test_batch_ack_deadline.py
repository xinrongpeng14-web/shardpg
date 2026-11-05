"""Exercise the production sender's ACK clock with deliberately slow identity setup.
Libpq/clock/locks are test boundaries. This is a transport scheduling test,
not a durability, real quorum or cluster acceptance claim.
"""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_consensus.c').read_text()
body=re.search(r'static int\ngc_replicate_batch\([^;]*?\)\n\{.*?\n\}',s,re.S).group()
code=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <stdarg.h>
#include <sys/select.h>
typedef int64_t int64;typedef int64_t TimestampTz;typedef int LOCKTAG;
#define GC_MAX_PEERS 32
#define RAFT_MAX_PEERS 32
#define RAFT_LEADER 2
#define RAFT_RPC_EXEC_TIMEOUT_MS 5000
#define RAFT_STRAGGLER_GRACE_MS 200
#define PGRES_TUPLES_OK 1
#define CONNECTION_OK 1
#define WARNING 1
#define LOG 0
#define Min(a,b) ((a)<(b)?(a):(b))
#define SpinLockAcquire(p) ((void)(p))
#define SpinLockRelease(p) ((void)(p))
#define CHECK_FOR_INTERRUPTS() ((void)0)
#define PG_TRY() do {
#define PG_FINALLY() } while(0); do {
#define PG_END_TRY() } while(0)
typedef struct {int64 index,term;} RaftLogEntry;
typedef struct {int mutex;int state;int64 current_term;} Cons;
typedef struct {int mutex;int64 base_index,base_term,commit_index,last_log_index;bool repl_inited;int64 peer_next_index[32],peer_match_index[32];} Log;
typedef struct {bool hs_failed,physical_conflict_pending;} Group;
typedef struct {Cons *cons;Log *log;Group *g;int64 group_id;} RaftGroupCtx;
typedef struct {int node_id;} Peer;
typedef struct {char *data;int len;} StringInfoData;
typedef struct {int slot;bool sent;TimestampTz at;} PGconn;
typedef struct {int64 term;int ok;} PGresult;
static int pg_raft_node_id=1,n_peers=2,opened,sends,acks,resets,setup_fail,change_term,reply_ms=500;
static int64 response_term=7,clock_now;
static Peer peers[32]={{2},{3}};static PGconn connections[2];
static Cons cons;static Log logs;static Group group;static RaftLogEntry previous={9,7};
static int64 peer_straggle_until[32];
static TimestampTz GetCurrentTimestamp(void){return clock_now;}
static bool TimestampDifferenceExceeds(TimestampTz a,TimestampTz b,int ms){return b-a>(int64)ms*1000;}
static bool group_has_member(RaftGroupCtx*c,int n){(void)c;return n>=1&&n<=3;}
static int cluster_majority(RaftGroupCtx*c){(void)c;return 2;}
static bool raft_admission_healthy(RaftGroupCtx*c){return !c->g->hs_failed&&!c->g->physical_conflict_pending;}
static RaftLogEntry* log_slot(RaftGroupCtx*c,int64 idx){(void)c;assert(idx==9);return &previous;}
static void initStringInfo(StringInfoData*s){s->data=calloc(1,1000);s->len=0;}
static void gc_build_batch_sql(StringInfoData*s,RaftGroupCtx*c,int64 t,int64 p,int64 pt,int64 commit,int n,const int64*i,int64 et,const char*const*b,const char*const*h){(void)c;(void)b;(void)h;assert(t==7&&p==9&&pt==7&&commit==9&&n==2&&i[0]==10&&et==7);strcpy(s->data,"exact batch");}
static bool peer_replication_target(RaftGroupCtx*c,int i){(void)c;return i<2;}
static bool peer_in_backoff(Peer*p){(void)p;return false;}
static PGconn*peer_conn_get(Peer*p){int i=p->node_id-2;opened++;clock_now+=10000000;connections[i].slot=i;if(change_term&&opened==2)cons.current_term=8;return setup_fail==p->node_id?NULL:&connections[i];}
static void peer_mark_result(Peer*p,bool ok){(void)p;(void)ok;}
static void peer_stamp(RaftGroupCtx*c,int i,bool ok){(void)c;(void)i;(void)ok;}
static LOCKTAG raft_transition_lock(RaftGroupCtx*c){(void)c;return 1;}
static void raft_transition_acquire(LOCKTAG*t){assert(*t==1);}
static void raft_transition_release(LOCKTAG*t){assert(*t==1);}
static int PQsendQuery(PGconn*c,const char*s){assert(opened==2&&!c->sent&&!strcmp(s,"exact batch"));c->sent=true;c->at=clock_now;sends++;return 1;}
static void peer_conn_reset(int i){assert(i<2);resets++;}
static int PQconsumeInput(PGconn*c){assert(c->sent);return 1;}
static int PQisBusy(PGconn*c){return clock_now<c->at+(int64)reply_ms*1000;}
static PGresult*pq_result_bounded(PGconn*c,TimestampTz start,int ms){static PGresult r;assert(start>=20000000&&clock_now-start<=(int64)ms*1000);(void)c;r.term=response_term;r.ok=1;return &r;}
static int PQresultStatus(PGresult*r){(void)r;return PGRES_TUPLES_OK;}
static int PQntuples(PGresult*r){(void)r;return 1;}
static char*PQgetvalue(PGresult*r,int a,int b){static char text[32];(void)a;(void)b;snprintf(text,sizeof(text),"%lld %d",(long long)r->term,r->ok);return text;}
static bool parse_resp2(char*s,int64*t,int*ok){long long n;int k=sscanf(s,"%lld %d",&n,ok);*t=n;return k==2;}
static int PQstatus(PGconn*c){(void)c;return CONNECTION_OK;}
static void PQclear(PGresult*r){(void)r;}
static char*PQresultErrorMessage(PGresult*r){(void)r;return "error";}
static void elog(int l,const char*f,...){(void)l;(void)f;}
static void step_down_if_higher(RaftGroupCtx*c,int64 t){if(t>c->cons->current_term){c->cons->current_term=t;c->cons->state=0;}}
static bool raft_record_peer_match(RaftGroupCtx*c,int i,int64 t,int64 last,bool next){assert(t==c->cons->current_term&&last==11&&next);c->log->peer_match_index[i]=last;acks++;return true;}
static bool batch_reached_quorum(RaftGroupCtx*c,int64 l,int64 t,int a,int m){(void)c;assert(l==11&&t==7&&m==2);return a>=m;}
static int PQsocket(PGconn*c){(void)c;return -1;}
static int fake_select(int n,fd_set*r,fd_set*w,fd_set*x,struct timeval*t){(void)n;(void)r;(void)w;(void)x;(void)t;clock_now+=100000;return 0;}
#define select fake_select
static void appendStringInfo(StringInfoData*s,const char*f,...){va_list a;va_start(a,f);s->len+=vsnprintf(s->data+s->len,1000-s->len,f,a);va_end(a);}
static char*psprintf(const char*f,...){static char b[100];va_list a;va_start(a,f);vsnprintf(b,sizeof(b),f,a);va_end(a);return b;}
#define pfree free
''' + body + r'''
static void reset(void){opened=sends=acks=resets=setup_fail=change_term=0;clock_now=0;reply_ms=500;response_term=7;memset(connections,0,sizeof(connections));memset(&logs,0,sizeof(logs));memset(&group,0,sizeof(group));cons=(Cons){.state=RAFT_LEADER,.current_term=7};logs.commit_index=9;logs.last_log_index=11;}
int main(void){RaftGroupCtx c={&cons,&logs,&group,102012};int64 idx[]={10,11};const char*p[]={"a","b"};
 reset();assert(gc_replicate_batch(&c,7,10,2,idx,p,p)==3);assert(opened==2&&sends==2&&acks==2&&!resets);
 reset();setup_fail=3;assert(gc_replicate_batch(&c,7,10,2,idx,p,p)==2&&acks==1&&sends==1);
 reset();reply_ms=10000;assert(gc_replicate_batch(&c,7,10,2,idx,p,p)==1&&acks==0&&resets==2);assert(clock_now<27000000);
 reset();change_term=1;assert(gc_replicate_batch(&c,7,10,2,idx,p,p)==1&&sends==0&&acks==0);
 reset();response_term=8;assert(gc_replicate_batch(&c,7,10,2,idx,p,p)==1&&cons.state==0&&acks==0);
 puts("PASS production sender: slow setup separate from bounded ACK; timeout, failed authentication and term loss never count");return 0;}
'''
with tempfile.TemporaryDirectory(prefix='batch-ack-deadline-') as d:
 p=Path(d);(p/'test.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'test.c'),'-o',str(p/'test')],check=True)
 subprocess.run([str(p/'test')],check=True)
