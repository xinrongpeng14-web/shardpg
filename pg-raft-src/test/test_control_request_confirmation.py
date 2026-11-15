#!/usr/bin/env python3
"""Exercise the production request lookup/confirmation against real durable files.

Only PostgreSQL context/locks are stubbed. This is not a multi-node membership
test and does not enable the public capability.
"""
from pathlib import Path
import re
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = (root / "src/raft_consensus.c").read_text()


def extract(name, result):
    match = re.search(r"static " + result + r"\s+" + name + r"\([^)]*\)\s*\{.*?\n\}", source, re.S)
    assert match, name
    return match.group(0)


from descriptor_fixture import include_descriptor_parser
extract = include_descriptor_parser(extract, source)
c = r'''
#include "raft_membership_replay.h"
#include "raft_control_membership.h"
#include "raft_durable_log.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <ctype.h>
#include <errno.h>
typedef uint32_t uint32;typedef uint64_t uint64;typedef int64_t int64;
#define PG_INT64_MAX INT64_MAX
#define RAFT_JOURNAL_ENTRY_HEADER 16
#define RAFT_OP_LEN 32
#define RAFT_PAYLOAD_MAX 768
#define RAFT_OP_PARWAL "OP_PARWAL"
#define RAFT_OP_CONFIG "OP_CONFIG"
#define RAFT_CONTROL_GROUP 0
#define palloc(n) malloc(n)
#define PG_TRY() ((void)0)
#define PG_FINALLY() ((void)0)
#define PG_END_TRY() ((void)0)
typedef struct {int64 index,term;char op_type[32],payload[768];} RaftLogEntry;
typedef struct {RaftDurableLog *journal;bool healthy;int locks;int64 group_id;} RaftGroupCtx;
typedef struct {RaftDurableLog *journal;} RaftJournalGuard;
typedef RaftGroupCtx *LOCKTAG;
static unsigned char control_cluster_uuid[16]={9};
/* This pure deterministic mapping is also used by the production identity
 * code; allocation/genesis verification is outside this extracted unit. */
static bool pg_raft_group_generation(int64 gid,uint64 *generation) {
    if(gid<0 || gid==INT64_MAX)return false;
    *generation=(uint64)gid+1;return true;
}
static bool raft_journal_open(RaftGroupCtx *ctx,RaftJournalGuard *guard) {
    assert(ctx->locks==1);guard->journal=ctx->journal;return ctx->healthy;
}
static void raft_journal_close(RaftJournalGuard *guard) {(void)guard;}
static void raft_hardstate_fail(RaftGroupCtx *ctx) {ctx->healthy=false;}
static bool raft_hardstate_healthy(RaftGroupCtx *ctx) {return ctx->healthy;}
static LOCKTAG raft_transition_lock(RaftGroupCtx *ctx) {return ctx;}
static void raft_transition_acquire(LOCKTAG *tag) {assert(!(*tag)->locks);(*tag)->locks=1;}
static void raft_transition_release(LOCKTAG *tag) {assert((*tag)->locks==1);(*tag)->locks=0;}
''' + extract("data_entry_size_matches_hex", "bool") + "\n" + extract("raft_journal_get32", "uint32") + "\n" + extract("raft_journal_decode", "bool") + "\n" + re.search(r"typedef struct MembershipRequestLookup\s*\{.*?\} MembershipRequestLookup;", source, re.S).group(0) + "\n" + extract("control_membership_request_entry", "int") + "\n" + extract("control_find_membership_request", "int") + "\n" + extract("control_confirm_membership_request", "int64") + r'''
static void put32(unsigned char *p,uint32 x){for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
static RaftMembershipConfig append(RaftGroupCtx *ctx,RaftMembershipMachine *m,
        RaftMembershipEvent event,uint32 target,const unsigned char request[16],uint64 index,uint64 term) {
    unsigned char r[1024]={0};char payload[768];size_t n;RaftMembershipConfig cfg;
    assert(!raft_control_build_change(m,event,target,request,index,term,&cfg));
    assert(!raft_membership_record_encode(event,target,&cfg,payload,sizeof payload));n=strlen(payload);
    memcpy(r,"RLE1",4);put32(r+4,9);put32(r+8,(uint32)n);
    memcpy(r+16,"OP_CONFIG",9);memcpy(r+25,payload,n);
    assert(!rdl_append(ctx->journal,index,term,r,25+n));
    assert(!raft_membership_machine_append(m,event,target,&cfg));return cfg;
}
static void commit(RaftGroupCtx *ctx,RaftMembershipMachine *m,uint64 index) {
    assert(!rdl_commit(ctx->journal,index));assert(!raft_membership_machine_commit(m,index,index));
}
int main(int argc,char **argv) {
    RdlIdentity id={0};RaftGroupCtx ctx={0};RaftMembershipConfig g={0};
    RaftMembershipMachine m,saved;RaftMembershipConfig joint;
    unsigned char a[16]={1},b[16]={2},removed[16]={3},replacement[16]={4};
    int64 found;bool committed;assert(argc==3);
    ctx.group_id=strtoll(argv[2],NULL,10);id.group=(uint64)ctx.group_id;
    if (id.group) { id.node_id=1; id.local_incarnation=1; }
    id.cluster_uuid[0]=9;id.generation=(uint64)ctx.group_id+1;memcpy(g.identity.cluster_uuid,id.cluster_uuid,16);
    g.identity.group_id=id.group;g.identity.group_generation=id.generation;g.phase=RAFT_MEMBERSHIP_STABLE;g.old_count=3;
    g.old_voters[0]=1;g.old_voters[1]=2;g.old_voters[2]=3;
    assert(!raft_membership_machine_init(&m,&g,0));
    ctx.journal=rdl_create(argv[1],&id);assert(ctx.journal);ctx.healthy=true;
    append(&ctx,&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,4,a,1,1);commit(&ctx,&m,1);
    append(&ctx,&m,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,4,b,2,1);commit(&ctx,&m,2);
    append(&ctx,&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,b,3,1);
    assert(!control_confirm_membership_request(&ctx,b,RAFT_MEMBERSHIP_EVENT_FINAL,0,3));
    rdl_close(ctx.journal);ctx.journal=rdl_open(argv[1],&id,2);assert(ctx.journal);
    assert(!control_confirm_membership_request(&ctx,b,RAFT_MEMBERSHIP_EVENT_FINAL,0,3));
    commit(&ctx,&m,3);
    assert(control_confirm_membership_request(&ctx,b,RAFT_MEMBERSHIP_EVENT_FINAL,0,3)==3);
    assert(control_confirm_membership_request(&ctx,b,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,4,2)==2);
    /* An index observed before a network wait is overwritten in another term. */
    saved=m;append(&ctx,&m,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,1,removed,4,1);
    assert(!rdl_truncate(ctx.journal,3));m=saved;
    joint=append(&ctx,&m,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,2,replacement,4,2);commit(&ctx,&m,4);
    assert(!control_confirm_membership_request(&ctx,removed,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,1,4));
    assert(control_confirm_membership_request(&ctx,replacement,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,2,4)==4);
    ctx.locks=1;
    assert(control_find_membership_request(&ctx,replacement,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,1,&found,&committed)==2);
    ctx.locks=0;
    append(&ctx,&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,replacement,5,2);
    assert(raft_control_outgoing_leader_pending(&m,2,2)==1);
    assert(!raft_control_outgoing_leader_pending(&m,2,3));
    assert(!control_confirm_membership_request(&ctx,replacement,RAFT_MEMBERSHIP_EVENT_FINAL,0,5));
    commit(&ctx,&m,5);
    assert(!raft_control_outgoing_leader_pending(&m,2,2));
    /* Historical success needs no new vote/barrier, including after removal. */
    assert(control_confirm_membership_request(&ctx,replacement,RAFT_MEMBERSHIP_EVENT_FINAL,0,5)==5);
    assert(!control_confirm_membership_request(&ctx,replacement,RAFT_MEMBERSHIP_EVENT_FINAL,0,4));
    ctx.group_id++;
    assert(!control_confirm_membership_request(&ctx,replacement,RAFT_MEMBERSHIP_EVENT_FINAL,0,5));
    assert(!ctx.healthy);ctx.group_id--;ctx.healthy=true;
    ctx.healthy=false;
    assert(!control_confirm_membership_request(&ctx,replacement,RAFT_MEMBERSHIP_EVENT_FINAL,0,5));
    assert(!ctx.locks);rdl_close(ctx.journal);(void)joint;return 0;
}
'''

with tempfile.TemporaryDirectory() as directory:
    p = Path(directory)
    (p / "case.c").write_text(c)
    subprocess.run(["cc", "-std=c11", "-Wall", "-Wextra", "-Werror", "-I" + str(root / "include"),
                    str(p / "case.c"), *[str(root / "src" / name) for name in
                    ("raft_membership.c", "raft_membership_replay.c", "raft_control_membership.c", "raft_durable_log.c")],
                    "-o", str(p / "case")], check=True)
    for gid in (0, 102012):
        subprocess.run([str(p / "case"), str(p / f"journal-{gid}"), str(gid)], check=True)
    print("PASS production request confirmation with real RDL: restart, uncommitted FINAL, suffix replacement, UUID conflict, historical success; PG locks stubbed")
