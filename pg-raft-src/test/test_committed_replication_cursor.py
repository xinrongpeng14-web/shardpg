#!/usr/bin/env python3
"""Execute production cursor recovery with committed/uncommitted ring histories."""
from pathlib import Path
import subprocess,tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_consensus.c').read_text();a=s.index('static void\ndata_group_refresh_last_plsn(');b=s.index('/* Rate-limited diagnosis',a)
code=r'''
#include <assert.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
typedef int64_t int64;
#define RAFT_LOG_CAPACITY 8
#define RAFT_OP_PARWAL "OP_PARWAL"
typedef struct {int64 index;char op_type[32];char payload[32];} RaftLogEntry;
typedef struct {int mutex;int64 last_log_index,commit_index;RaftLogEntry ring[8];} Log;
typedef struct {int64 last_data_plsn;} Group;
typedef struct {Log*log;Group*g;} RaftGroupCtx;
#define SpinLockAcquire(p) assert(++*(p)==1)
#define SpinLockRelease(p) assert(--*(p)==0)
static int log_get_entry_locked(RaftGroupCtx*c,int64 i,RaftLogEntry*e){*e=c->log->ring[(i-1)%8];return e->index==i;}
static int64 entry_partition_lsn(const char*p){return strtoll(p,0,10);}
'''+s[a:b]+r'''
int main(void){Log l={0};Group g={0};RaftGroupCtx c={&l,&g};
 for(int i=1;i<=8;i++){l.ring[i-1].index=i;strcpy(l.ring[i-1].op_type,RAFT_OP_PARWAL);snprintf(l.ring[i-1].payload,32,"%d",100+i);}
 l.last_log_index=8;l.commit_index=3;data_group_refresh_last_plsn(&c);assert(g.last_data_plsn==103);
 l.commit_index=5;strcpy(l.ring[4].op_type,"OP_NOOP");data_group_refresh_last_plsn(&c);assert(g.last_data_plsn==104);
 l.commit_index=8;data_group_refresh_last_plsn(&c);assert(g.last_data_plsn==108);
 /* Commit below retained ring gives no new evidence, never the newer tail. */
 g.last_data_plsn=0;l.last_log_index=20;l.commit_index=10;data_group_refresh_last_plsn(&c);assert(g.last_data_plsn==0);
 puts("PASS production replication cursor: only committed ParWAL advances the lower bound; NOOP skipped; uncommitted and overwritten tails never suppress quorum replication.");return 0;}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case')],check=True)
