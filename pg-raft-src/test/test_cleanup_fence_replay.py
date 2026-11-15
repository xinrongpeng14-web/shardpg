#!/usr/bin/env python3
"""RDL cleanup-fence replay, commit and truncation; no live RPC claim."""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
c = r'''
#include "raft_membership_replay.h"
#include "raft_control_membership.h"
#include "raft_durable_log.h"
#include <assert.h>
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <string.h>

static RaftMembershipConfig genesis(void) {
 RaftMembershipConfig g={0};g.identity.cluster_uuid[0]=9;g.identity.group_id=1;g.identity.group_generation=2;
 g.phase=RAFT_MEMBERSHIP_STABLE;g.old_count=1;g.old_voters[0]=1;return g;
}
static RaftMembershipMachine replay(RaftDurableLog *l,int checkpoint) {
 RaftMembershipReplay r;RaftMembershipMachine m;RaftMembershipConfig g=genesis();
 uint64_t last,commit,index,t,caps;const void *raw;size_t n;char body[RAFT_CLEANUP_RECORD_MAX];
 assert(!rdl_last_index(l,&last));assert(!rdl_commit_index(l,&commit));
 assert(!raft_membership_replay_begin(&r,&g,last,commit));
 assert(!rdl_get_capabilities(l,&caps));r.allow_cleanup_fence=(caps&RDL_CAP_CLEANUP_FENCE)!=0;
 for(index=1;index<=last;index++) {
  assert(!rdl_get(l,index,&t,&raw,&n));assert(n>1 && n<sizeof body);
  memcpy(body,(const char *)raw+1,n-1);body[n-1]=0;
  assert(!raft_membership_replay_entry_fenced(&r,index,t,
   *(const char *)raw=='B'?RAFT_OP_CLEANUP_BEGIN:(*(const char *)raw=='R'?RAFT_OP_CLEANUP_RELEASE:"OP_NOOP"),body));
  if(checkpoint && index==2 && index<=commit)assert(!raft_membership_replay_checkpoint(&r,&g,index,t));
 }
 assert(!raft_membership_replay_finish(&r,&m));return m;
}
static void append(RaftDurableLog *l,uint64_t index,char kind,int release,RaftCleanupFence *f) {
 char body[RAFT_CLEANUP_RECORD_MAX],raw[RAFT_CLEANUP_RECORD_MAX];int n;
 if(kind=='N')strcpy(body,"{}");else assert(!raft_cleanup_fence_encode(release,f,body,sizeof body));
 n=snprintf(raw,sizeof raw,"%c%s",kind,body);assert(n>0 && (size_t)n<sizeof raw);
 assert(!rdl_append(l,index,1,raw,(size_t)n));
}
static void blocked(RaftMembershipMachine *m) {
 RaftMembershipConfig next;unsigned char request[16]={4};
 assert(raft_control_build_change(m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,3,request,4,1,&next)<0);
}
int main(int argc,char **argv) {
 RdlIdentity id={0};RaftCleanupFence f={0},decoded,other;RaftDurableLog *l;RaftMembershipMachine m;
 RaftCleanupRequestScan scan;const void *raw;size_t rawlen;uint64_t term;
 RaftMembershipReplay unmarked;RaftMembershipConfig g=genesis();
 char encoded[RAFT_CLEANUP_RECORD_MAX],bad[RAFT_CLEANUP_RECORD_MAX];int release=-1;
 assert(argc==2);id.cluster_uuid[0]=9;id.group=1;id.generation=2;id.node_id=1;id.local_incarnation=1;
 f.request[0]=1;f.source_incarnation[0]=2;f.target_incarnation[0]=3;f.source_node=2;f.target_node=1;
 f.group_generation=2;f.route_index=10;f.route_term=2;
 assert(!raft_cleanup_fence_encode(0,&f,encoded,sizeof encoded));
 assert(!raft_cleanup_fence_decode(encoded,&release,&decoded) && release==0 && decoded.target_node==1);
 strcpy(bad,encoded);bad[strlen(bad)-1]='0';assert(raft_cleanup_fence_decode(bad,&release,&decoded)<0 || decoded.route_term==0);
 snprintf(bad,sizeof bad,"\"F1:B:%032d:%032d:%032d:18446744073709551616:1:2:0:0:10:2\"",1,2,3);
 assert(raft_cleanup_fence_decode(bad,&release,&decoded)<0);
 l=rdl_create(argv[1],&id);assert(l);assert(!rdl_initial_context(l,"genesis",7));
 append(l,1,'N',0,&f);assert(!rdl_commit(l,1));append(l,2,'B',0,&f);
 assert(!raft_membership_replay_begin(&unmarked,&g,2,1));
 assert(!raft_membership_replay_entry_fenced(&unmarked,1,1,"OP_NOOP","{}"));
 assert(raft_membership_replay_entry_fenced(&unmarked,2,1,RAFT_OP_CLEANUP_BEGIN,encoded)<0);
 assert(!rdl_truncate(l,1));assert(!rdl_enable_capabilities(l,RDL_CAP_CLEANUP_FENCE));
 append(l,2,'B',0,&f);rdl_close(l);
 l=rdl_open(argv[1],&id,1);assert(l);m=replay(l,0);assert(!m.cleanup_active && m.cleanup_pending==1);blocked(&m);
 assert(!rdl_truncate(l,1));m=replay(l,0);assert(!m.cleanup_active && !m.cleanup_pending);
 append(l,2,'B',0,&f);assert(!rdl_commit(l,2));rdl_close(l);
 l=rdl_open(argv[1],&id,2);assert(l);m=replay(l,1);assert(m.cleanup_active && !m.cleanup_pending);blocked(&m);
 other=f;other.source_incarnation[0]++;assert(raft_membership_cleanup_append(&m,1,3,&other)<0);
 assert(raft_membership_cleanup_append(&m,0,3,&f)<0);
 append(l,3,'R',1,&f);rdl_close(l);
 l=rdl_open(argv[1],&id,2);assert(l);m=replay(l,1);assert(m.cleanup_active && m.cleanup_pending==2);blocked(&m);
 assert(!rdl_truncate(l,2));m=replay(l,1);assert(m.cleanup_active && !m.cleanup_pending);
 append(l,3,'R',1,&f);assert(!rdl_commit(l,3));rdl_close(l);
 l=rdl_open(argv[1],&id,3);assert(l);m=replay(l,1);assert(!m.cleanup_active && !m.cleanup_pending);
 assert(!raft_cleanup_request_scan_begin(&scan,&f));
 assert(!rdl_get(l,2,&term,&raw,&rawlen));memcpy(bad,(const char *)raw+1,rawlen-1);bad[rawlen-1]=0;
 assert(!raft_cleanup_request_scan_entry(&scan,2,RAFT_OP_CLEANUP_BEGIN,bad));
 assert(!rdl_get(l,3,&term,&raw,&rawlen));memcpy(bad,(const char *)raw+1,rawlen-1);bad[rawlen-1]=0;
 assert(!raft_cleanup_request_scan_entry(&scan,3,RAFT_OP_CLEANUP_RELEASE,bad));
 assert(scan.begin_index==2 && scan.release_index==3);
 assert(raft_cleanup_request_scan_entry(&scan,4,RAFT_OP_CLEANUP_RELEASE,bad)<0);
 other=f;other.target_incarnation[0]++;assert(!raft_cleanup_request_scan_begin(&scan,&other));
 assert(raft_cleanup_request_scan_entry(&scan,3,RAFT_OP_CLEANUP_RELEASE,bad)==1);
 rdl_close(l);
 puts("PASS cleanup fence real-RDL replay, pending/commit/truncation and config checkpoint; not live Raft or cross-group proof");
}
'''
with tempfile.TemporaryDirectory() as directory:
    p=Path(directory)
    (p/'case.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),
                    *[str(root/'src'/name) for name in ('raft_membership.c','raft_membership_replay.c',
                      'raft_control_membership.c','raft_durable_log.c')],'-o',str(p/'case')],check=True)
    subprocess.run([str(p/'case'),str(p/'log')],check=True)
