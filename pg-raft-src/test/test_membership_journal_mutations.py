#!/usr/bin/env python3
"""Actual journal mutation functions with standalone RDL and mocked PG locks.

Does not model PostgreSQL transactions, network, baseline, or permit voting.
"""
from pathlib import Path
import re, subprocess, tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_consensus.c').read_text()
def extract(name, rettype):
    m=re.search(r'static '+rettype+r'\s+'+name+r'\([^)]*\)\s*\{.*?\n\}',s,re.S)
    assert m,name
    return m.group(0)
c=r'''
#include "raft_membership_replay.h"
#include "raft_replica_delivery.h"
#include "raft_durable_log.h"
#include <assert.h>
#include <stdbool.h>
#include <errno.h>
#include <stdio.h>
#include <sys/stat.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
typedef int64_t int64;typedef uint64_t uint64;typedef uint32_t uint32;
#define RAFT_LOG_CAPACITY 128
#define RAFT_CONTROL_GROUP 0
#define PG_INT64_MAX INT64_MAX
#define RAFT_OP_PARWAL "OP_PARWAL"
#define RAFT_OP_CONFIG "OP_CONFIG"
#define WARNING 1
#define elog(...) ((void)0)
#define pfree(x) free(x)
#define SpinLockAcquire(x) ((void)(x))
#define SpinLockRelease(x) ((void)(x))
typedef struct {int mutex;int64 last_log_index,last_applied,commit_index,base_index;uint64 mutation_epoch;} Log;
typedef struct {bool membership_replayed,hs_failed;uint64 membership_replayed_epoch;RaftMembershipMachine recovered_membership;unsigned char replica_delivery[RAFT_REPLICA_DELIVERY_BYTES];} Group;
typedef struct {int64 group_id;Log *log;Group *g;} RaftGroupCtx;
typedef struct {RaftDurableLog *journal;} RaftJournalGuard;
static RdlIdentity ident;static const char *path;static bool enabled=true;
static int sync_count, sync_fail_at;
int __real_fdatasync(int fd);
int __wrap_fdatasync(int fd) {
    sync_count++;
    if(sync_fail_at && sync_count==sync_fail_at) {errno=EIO;return -1;}
    return __real_fdatasync(fd);
}
/* This journal mutation test does not propose node-identity events. */
static int control_node_genesis;
static int rni_management_validate_append(RaftDurableLog *j,const int *g,uint64 i,uint64 t,const char *p) {(void)j;(void)g;(void)i;(void)t;(void)p;assert(0);return -1;}
static bool raft_membership_protocol_active(int64 gid) {(void)gid;return enabled;}
static void raft_hardstate_fail(RaftGroupCtx *ctx) {ctx->g->hs_failed=true;}
static bool raft_journal_open(RaftGroupCtx *ctx,RaftJournalGuard *g) {(void)ctx;g->journal=rdl_open(path,&ident,0);return g->journal!=NULL;}
static void raft_journal_close(RaftJournalGuard *g) {rdl_close(g->journal);}
static unsigned char *raft_journal_encode(const char *op,const char *payload,const char *hex,size_t *len) {
    (void)op;(void)hex;*len=strlen(payload)+1;unsigned char *p=malloc(*len);if(p)memcpy(p,payload,*len);return p;
}
static bool data_entry_size_matches_hex(const char *p,const char *h) {(void)p;(void)h;return true;}
/* This config-mutation fixture never fills the ring. Full-window barriers
 * exercise the production capacity predicate in test_full_window_barrier.py. */
static bool log_append_has_room_locked(RaftGroupCtx *ctx,int64 term,const char *op) {
    (void)term;(void)op;return ctx->log->last_log_index-ctx->log->commit_index<RAFT_LOG_CAPACITY-1;
}
static int64 log_append_locked(RaftGroupCtx *ctx,int64 term,const char *op,const char *payload) {
    (void)term;(void)op;(void)payload;ctx->log->last_log_index++;ctx->log->mutation_epoch++;return ctx->log->last_log_index;
}
static bool log_truncate_after_locked(RaftGroupCtx *ctx,int64 index) {
    if(index<ctx->log->commit_index || index>ctx->log->last_log_index)return false;
    if(index<ctx->log->last_log_index) {ctx->log->last_log_index=index;ctx->log->mutation_epoch++;}return true;
}
'''
for name,typ in [('membership_preview_locked','bool'),('membership_publish_locked','void'),
                 ('raft_journal_config_snapshot','bool'),
                 ('raft_journal_append_new','int64'),('raft_journal_truncate','bool'),('raft_journal_commit','bool')]:
    c+='\n'+extract(name,typ)+'\n'
c+=r'''
int main(int argc,char **argv) {
    Log l={0};Group g={0};RaftGroupCtx ctx={.group_id=14,.log=&l,.g=&g};
    RaftMembershipConfig initial={0}, learner, joint, invalid;
    RaftDurableLog *journal;char a[768],b[768],bad[768],fault[1024],dir[1024];uint64_t n;
    assert(argc==2);path=argv[1];ident.cluster_uuid[0]=9;ident.group=14;ident.generation=15;ident.node_id=1;ident.local_incarnation=1;
    memcpy(initial.identity.cluster_uuid,ident.cluster_uuid,16);initial.identity.group_id=14;initial.identity.group_generation=15;
    initial.phase=RAFT_MEMBERSHIP_STABLE;initial.old_count=1;initial.old_voters[0]=1;
    assert(!raft_membership_machine_init(&g.recovered_membership,&initial,0));g.membership_replayed=true;
    learner=initial;learner.config_index=1;learner.config_term=1;learner.change_id[0]=1;learner.learner_count=1;learner.learners[0]=2;
    joint=learner;joint.config_index=2;joint.change_id[0]=2;joint.phase=RAFT_MEMBERSHIP_JOINT;joint.learner_count=0;
    joint.new_count=2;joint.new_voters[0]=1;joint.new_voters[1]=2;
    assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,2,&learner,a,sizeof a));
    assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,2,&joint,b,sizeof b));
    journal=rdl_create(path,&ident);assert(journal);rdl_close(journal);
    assert(raft_journal_append_new(&ctx,1,1,RAFT_OP_CONFIG,a,NULL)==1);
    assert(g.recovered_membership.has_pending && g.membership_replayed_epoch==l.mutation_epoch);
    assert(raft_journal_append_new(&ctx,2,1,RAFT_OP_CONFIG,b,NULL)==0); /* prior config uncommitted */
    assert(l.last_log_index==1 && !g.hs_failed);
    assert(raft_journal_commit(&ctx,1));assert(!g.recovered_membership.has_pending && g.recovered_membership.committed.learner_count==1);
    invalid=joint;invalid.identity.group_generation++;
    assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,2,&invalid,bad,sizeof bad));
    assert(raft_journal_append_new(&ctx,2,1,RAFT_OP_CONFIG,bad,NULL)==0);
    assert(raft_journal_append_new(&ctx,2,1,RAFT_OP_CONFIG,b,NULL)==2);
    assert(g.recovered_membership.has_pending && g.recovered_membership.effective.phase==RAFT_MEMBERSHIP_JOINT);
    assert(raft_journal_truncate(&ctx,1));assert(!g.recovered_membership.has_pending && g.recovered_membership.effective.phase==RAFT_MEMBERSHIP_STABLE);
    journal=rdl_open(path,&ident,1);assert(journal);assert(!rdl_last_index(journal,&n) && n==1);rdl_close(journal);
    l.mutation_epoch++;assert(raft_journal_append_new(&ctx,2,1,RAFT_OP_CONFIG,b,NULL)==0); /* stale epoch */
    journal=rdl_open(path,&ident,1);assert(journal);assert(!rdl_last_index(journal,&n) && n==1);rdl_close(journal);
    /* Each open syncs the manifest and journal; fail the following event
     * sync. Unknown durable outcome must not publish shmem membership. */
    assert(snprintf(dir,sizeof dir,"%s-fault",argv[1])>0);assert(!mkdir(dir,0700));
    assert(snprintf(fault,sizeof fault,"%s/journal",dir)>0);path=fault;
    memset(&l,0,sizeof l);memset(&g,0,sizeof g);
    assert(!raft_membership_machine_init(&g.recovered_membership,&initial,0));g.membership_replayed=true;
    journal=rdl_create(path,&ident);assert(journal);rdl_close(journal);
    sync_fail_at=sync_count+3;
    assert(raft_journal_append_new(&ctx,1,1,RAFT_OP_CONFIG,a,NULL)==0);
    assert(g.hs_failed && !g.recovered_membership.has_pending && l.last_log_index==0);
    sync_fail_at=0;
    /* Complete append/commit sync failures remain uncertain; recovery will
     * re-sync and derive the final committed state from the journal. */
    assert(snprintf(dir,sizeof dir,"%s-commit",argv[1])>0);assert(!mkdir(dir,0700));
    assert(snprintf(fault,sizeof fault,"%s/journal",dir)>0);path=fault;
    memset(&l,0,sizeof l);memset(&g,0,sizeof g);
    assert(!raft_membership_machine_init(&g.recovered_membership,&initial,0));g.membership_replayed=true;
    journal=rdl_create(path,&ident);assert(journal);rdl_close(journal);
    assert(raft_journal_append_new(&ctx,1,1,RAFT_OP_CONFIG,a,NULL)==1);
    sync_fail_at=sync_count+3;
    assert(!raft_journal_commit(&ctx,1));
    assert(g.hs_failed && g.recovered_membership.has_pending && l.commit_index==0);
    sync_fail_at=0;
    journal=rdl_open(path,&ident,0);assert(journal);
    assert(!rdl_commit_index(journal,&n) && n==1); /* bytes reached cache before failed sync */
    rdl_close(journal);
    return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'test.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),
                    str(p/'test.c'),str(root/'src/raft_membership.c'),str(root/'src/raft_membership_replay.c'),
                    str(root/'src/raft_durable_log.c'),'-Wl,--wrap=fdatasync','-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test'),str(p/'journal')],check=True)
    print('RDL append/commit/truncate atomically update membership or reject stale/invalid config')
