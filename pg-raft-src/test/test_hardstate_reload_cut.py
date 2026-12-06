#!/usr/bin/env python3
"""Check that a reload refuses every RPC and preserves only an already-durable cut."""
from pathlib import Path
import subprocess
import tempfile

repo = Path(__file__).resolve().parents[1]
source = (repo / 'src/raft_consensus.c').read_text()
start = source.index('static bool\nhardstate_reload_matches_memory(')
end = source.index('static bool\npersist_hard_state_cut(', start)
core = source[start:end]
shim=r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <errno.h>
typedef int64_t int64;
typedef int LWLock;
typedef struct {int mutex;int64 current_term,voted_for;} Consensus;
typedef struct {int mutex;int64 commit_index,last_applied,base_index,base_term;} Log;
typedef struct {int64 group_id,slot_generation;bool in_use,hs_loaded,hs_failed,hs_saved_valid,hs_disk_expected;
 int64 hs_saved_term,hs_saved_vote,hs_saved_commit,hs_saved_applied,hs_saved_base_index,hs_saved_base_term;char hs_disk_raw[64];int hs_disk_len;} Group;
typedef struct {int64 group_id,slot_generation;Group*g;Consensus*cons;Log*log;} RaftGroupCtx;
static bool enableFsync=true,history=true,marker=true,disk=true,change=false;
static int fenced,reads,locked;static struct {int mutex;} all,*RaftGroups=&all;
static LWLock lw;
#define RAFT_CONTROL_GROUP 0
#define LW_EXCLUSIVE 1
#define SpinLockAcquire(a) ((void)(a))
#define SpinLockRelease(a) ((void)(a))
static LWLock *raft_hardstate_lock(int64 g){return &lw;}
#define LWLockAcquire(l,m) assert(!locked++)
#define LWLockRelease(l) assert(locked--==1)
#define PG_TRY() do {
#define PG_CATCH() }while(0); if(0) {
#define PG_END_TRY() }
#define PG_RE_THROW() assert(0)
static void raft_hardstate_fail(RaftGroupCtx*c){fenced++;c->g->hs_failed=true;}
static bool pg_raft_history_check(int64 group,bool new_group,bool known){assert(locked && !new_group && known);return history;}
static bool raft_seen_marker(RaftGroupCtx*c,bool create,bool*seen){assert(!create);*seen=marker;return marker;}
static bool cached_hardstate_matches(RaftGroupCtx*c,const char*expected,int len){
 assert(locked);reads++;if(change)c->cons->current_term++;return disk;
}
'''
cases=r'''
int main(){
 Group g;Consensus c;Log l;RaftGroupCtx ctx;
 for(int n=0;n<=18;n++){
 g=(Group){.group_id=102009,.slot_generation=3,.in_use=true,.hs_loaded=true,.hs_saved_valid=true,.hs_disk_expected=true,
 .hs_saved_term=7,.hs_saved_vote=3,.hs_saved_commit=34,.hs_saved_applied=31,.hs_saved_base_index=8,.hs_saved_base_term=2};
 c=(Consensus){0,7,3};l=(Log){0,34,31,8,2};ctx=(RaftGroupCtx){102009,3,&g,&c,&l};
 enableFsync=history=marker=disk=true;change=false;fenced=reads=0;int cut=0;
 switch(n){case 1:c.current_term++;break;case 2:c.voted_for++;break;case 3:l.commit_index++;break;
 case 4:l.last_applied++;break;case 5:l.base_index++;break;case 6:l.base_term++;break;
 case 7:ctx.slot_generation++;break;case 8:g.hs_failed=true;break;case 9:g.hs_loaded=false;break;
 case 10:g.hs_saved_valid=false;break;case 11:g.hs_disk_expected=false;break;case 12:history=false;break;
 case 13:marker=false;break;case 14:disk=false;break;case 15:enableFsync=false;break;case 16:cut=18;break;
 case 17:ctx.group_id=0;break;case 18:change=true;break;}
 assert(!hardstate_refuse_reload(&ctx,cut));assert(!locked && fenced==(n!=0));assert(errno==(n==15?EPERM:EAGAIN));
 if(n==0 || n==14 || n==18)assert(reads==1);
 }
 puts("19 cases: preexisting exact cut remains healthy with no ACK; six mutable fields, group slot, prior failures, witnesses, fsync, snapshot activation, control group and a simultaneous term change all refuse.");
}
'''

with tempfile.TemporaryDirectory(prefix='hardstate-reload-') as directory:
    path = Path(directory)
    (path / 'reload.c').write_text(shim + core + cases)
    subprocess.run(['cc', '-std=c11', '-O2', str(path / 'reload.c'),
                    '-o', str(path / 'reload')], check=True)
    subprocess.run([str(path / 'reload')], check=True)
