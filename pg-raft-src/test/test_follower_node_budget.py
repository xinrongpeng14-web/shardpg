"""Exercise the actual admission loop with independent clocks and mocked native workers."""
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory

source = Path(sys.argv[1]) if len(sys.argv) > 1 else Path(__file__).resolve().parents[1] / 'src/topology_monitor.c'
contents = source.read_text()
core = contents[contents.index('static bool\nfollower_schedule('):contents.index('\nvoid\npg_raft_maintenance_main(')]
shim='''
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <assert.h>
typedef int64_t int64,TimestampTz,Datum;
#define Min(a,b) ((a)<(b)?(a):(b))
#define Max(a,b) ((a)>(b)?(a):(b))
#define lengthof(a) ((int)(sizeof(a)/sizeof((a)[0])))
#define TimestampTzPlusMilliseconds(t,m) ((t)+(m))
#define TimestampDifferenceExceeds(a,b,m) ((b)-(a)>=(m))
#define before_shmem_exit(fn,arg) ((void)0)
#define STATE_IDLE 0
#define RAFT_FOLLOWER_AWAITING_COMMIT (-7)
typedef struct { int64 group; } RaftFollowerWork;
typedef struct { RaftFollowerWork work; void *conn; } FollowerLane;
static FollowerLane follower_lanes[2];
static long follower_wait_ms;
static int pool, debt_mask, deferred, pressure, pressure_checks, dispatches, last_limit;
static const char *activity="";
static const char *GetConfigOption(const char *name,bool missing,bool raw){return pool==1?"1":"3";}
static void pgstat_report_activity(int state,const char *text){activity=text;}
static void follower_poll_lane(FollowerLane *l){}
static void follower_disconnect(FollowerLane *l){l->conn=NULL;}
static bool follower_foreground_busy(void){pressure_checks++;return pressure;}
static int64 pg_raft_follower_work_hint(bool adaptive,int64 a,int64 b,RaftFollowerWork *work,int *blocked){
    if (blocked) *blocked=deferred;
    for (int g=1;g<4;g++) if((debt_mask & (1<<g)) && a!=g && b!=g) { if (work) work->group=g; return g; }
    return 0;
}
static bool follower_send_lane(FollowerLane *l,const RaftFollowerWork *work,int limit){
    int64 g=work->group;
    assert(!l->work.group && g!=follower_lanes[0].work.group && g!=follower_lanes[1].work.group);
    l->work.group=g;l->conn=l;dispatches++;last_limit=limit;return true;
}
'''
cases='''
int main(int argc,char **argv){
 pool=atoi(argv[1]);
 assert(!follower_schedule(false,1000));
 assert(!dispatches && !pressure_checks);
 pressure=1;
 assert(follower_schedule(true,2000));
 assert(follower_wait_ms==1000 && !dispatches && !pressure_checks && strstr(activity,"no due work"));
 deferred=RAFT_FOLLOWER_AWAITING_COMMIT;
 assert(follower_schedule(true,3000));
 assert(!dispatches && !pressure_checks && strstr(activity,"local Raft commit"));
 deferred=-5;
 assert(follower_schedule(true,4000));
 assert(!dispatches && !pressure_checks && strstr(activity,"deferred"));
 deferred=0;
 debt_mask=14;
 assert(follower_schedule(true,5000));
 assert(dispatches==1 && last_limit==12 && follower_lanes[0].work.group==1 && follower_wait_ms==250);
 debt_mask=12;follower_lanes[0].work.group=0;
 assert(follower_schedule(true,5250));
 assert(dispatches==1 && strstr(activity,"yielding"));
 assert(follower_schedule(true,24750));
 assert(dispatches==1);
 assert(follower_schedule(true,25000));
 assert(dispatches==2 && follower_lanes[0].work.group==2 && last_limit==12);
 debt_mask=10;follower_lanes[0].work.group=0;pressure=0;
 assert(follower_schedule(true,25250));assert(dispatches==2);
 assert(follower_schedule(true,26500));
 assert(dispatches==2+(pool==1?1:2) && last_limit==32);
 assert(follower_lanes[0].work.group==1);
 if(pool>1)assert(follower_lanes[1].work.group==3);
 int prev=pressure_checks;assert(follower_schedule(true,27000));assert(pressure_checks==prev);
 assert(follower_schedule(false,27250));
 follower_lanes[0].work.group=follower_lanes[1].work.group=0;
 assert(!follower_schedule(false,28000));
 assert(!follower_lanes[0].conn && !follower_lanes[1].conn);
 printf("%d workers: idle, fenced, pressure floor, quiet recovery, separate groups and disabled tested\\n",pool);
}
'''
with TemporaryDirectory() as temp:
    path = Path(temp)
    (path / 'test.c').write_text(shim + core + cases)
    subprocess.run(['cc', '-std=c99', '-o', path / 'test', path / 'test.c'], check=True)
    for workers in (1, 3):
        subprocess.run([path / 'test', str(workers)], check=True)
