"""Production primary-history visitor over real RDL and membership replay.
Local epoch formatting is stubbed; no network, physical replay or power-loss
claim. Cases retain the exact term/configuration/physical-checkpoint boundary.
"""
from pathlib import Path
import re, subprocess, tempfile
root=Path(__file__).resolve().parents[1]
source=(root/'src/raft_consensus.c').read_text()
def extract(name,ret):
    m=re.search(r'static '+ret+r'\s+'+name+r'\([^)]*\)\s*\{.*?\n\}',source,re.S)
    assert m,name
    return m.group()
from descriptor_fixture import include_descriptor_parser
extract = include_descriptor_parser(extract, source)
c=r'''
#include "raft_durable_log.h"
#include "raft_membership_replay.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <ctype.h>
typedef uint32_t uint32; typedef uint64_t uint64; typedef int64_t int64;
#define PG_INT64_MAX INT64_MAX
#define RAFT_JOURNAL_ENTRY_HEADER 16
#define RAFT_OP_LEN 32
#define RAFT_PAYLOAD_MAX 768
#define RAFT_OP_PARWAL "OP_PARWAL"
#define RAFT_OP_CONFIG "OP_CONFIG"
#define palloc malloc
#define pfree free
#define CHECK_FOR_INTERRUPTS() ((void)0)
static int pg_raft_node_id=3;
typedef struct {int64 index,term;char op_type[32],payload[768];} RaftLogEntry;
static bool data_local_epoch_payload(int64 term,char*out,size_t size) {
    return snprintf(out,size,"local:%lld",(long long)term)>0;
}
'''
c+='\n'+re.search(r'typedef struct RaftLocalEpochScan\s*\{.*?\} RaftLocalEpochScan;',source,re.S).group()
for name,ret in [('data_entry_size_matches_hex','bool'),('raft_journal_get32','uint32'),
                 ('raft_journal_decode','bool'),('entry_partition_lsn','int64'),('data_local_epoch_visit','int')]:
    c+='\n'+extract(name,ret)
c+=r'''
static void put32(unsigned char*p,uint32 x){for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
static void append(RaftDurableLog*l,uint64 i,uint64 t,const char*op,const char*body){
 unsigned char b[2048]={0};size_t a=strlen(op),n=strlen(body);
 memcpy(b,"RLE1",4);put32(b+4,a);put32(b+8,n);put32(b+12,0);
 memcpy(b+16,op,a);memcpy(b+16+a,body,n);
 assert(!rdl_append(l,i,t,b,16+a+n)&&!rdl_commit(l,i));
}
static void data(RaftDurableLog*l,uint64 i,uint64 t,int p){
 char b[128];snprintf(b,sizeof(b),"{\"partition_lsn\":%d,\"orig_lsn\":\"0/1\",\"rmid\":1,\"info\":0,\"flags\":1,\"gxid\":0,\"nbytes\":0}",p);append(l,i,t,RAFT_OP_PARWAL,b);
}
static void config(RaftDurableLog*l,RaftMembershipConfig*c,RaftMembershipEvent e,uint32 target){
 char b[768];assert(!raft_membership_record_encode(e,target,c,b,sizeof(b)));
 append(l,c->config_index,c->config_term,RAFT_OP_CONFIG,b);
}
static bool scan_history(RaftDurableLog*l,const RaftMembershipConfig*g,int64 checkpoint,int64 *first_foreign){
 uint64 last,commit,visited=0;RaftLocalEpochScan scan={0};RaftMembershipMachine final;
 assert(!rdl_last_index(l,&last)&&!rdl_commit_index(l,&commit));
 scan.checkpoint=checkpoint;scan.locate_handover=first_foreign!=NULL;
 assert(!raft_membership_replay_begin(&scan.replay,g,last,commit));
 bool ok=!rdl_visit_entries(l,1,SIZE_MAX,data_local_epoch_visit,&scan,&visited)&&visited==last&&
        !raft_membership_replay_finish(&scan.replay,&final);
 if(ok && first_foreign && scan.saw_local_data) *first_foreign=scan.first_foreign_data;
 return ok;
}
static bool verify(RaftDurableLog*l,const RaftMembershipConfig*g,int64 checkpoint){
 return scan_history(l,g,checkpoint,NULL);
}
int main(int argc,char**argv){
 int64 first_foreign=0;
 assert(argc==2);char path[4096];snprintf(path,sizeof(path),"%s/foreign",argv[1]);
 RdlIdentity id={.group=42,.generation=43,.node_id=3,.local_incarnation=1};id.cluster_uuid[0]=9;
 RaftMembershipConfig g={0},c;
 g.identity.group_id=42;g.identity.group_generation=43;g.identity.cluster_uuid[0]=9;
 g.phase=RAFT_MEMBERSHIP_STABLE;g.old_count=1;g.old_voters[0]=1;
 RaftDurableLog*l=rdl_create(path,&id);assert(l);
 append(l,1,1,"OP_NOOP","foreign");data(l,2,1,1);
 assert(!verify(l,&g,0)&&verify(l,&g,1));
 c=g;c.config_index=3;c.config_term=1;c.change_id[0]=1;c.learner_count=1;c.learners[0]=3;
 config(l,&c,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,3);
 c.config_index=4;c.change_id[0]=2;c.phase=RAFT_MEMBERSHIP_JOINT;
 c.learner_count=0;c.new_count=2;c.new_voters[0]=1;c.new_voters[1]=3;
 config(l,&c,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,3);
 c.config_index=5;c.phase=RAFT_MEMBERSHIP_STABLE;c.old_count=2;c.old_voters[1]=3;c.new_count=0;
 config(l,&c,RAFT_MEMBERSHIP_EVENT_FINAL,0);
 assert(!verify(l,&g,0)); /* Later votes do not authorize older foreign data. */
 append(l,6,2,"OP_NOOP","local:2");data(l,7,2,2);assert(verify(l,&g,1));
 data(l,8,3,3);assert(!verify(l,&g,1)&&verify(l,&g,3));
 append(l,9,3,"OP_NOOP","foreign");data(l,10,3,4);assert(!verify(l,&g,3));
 assert(scan_history(l,&g,1,&first_foreign)&&first_foreign==3);
 append(l,11,4,"OP_NOOP","local:4");data(l,12,4,5);assert(verify(l,&g,4));
 assert(!scan_history(l,&g,1,&first_foreign)); /* later local data precludes a single handover cut */
 c.config_index=13;c.config_term=4;c.change_id[0]=3;c.phase=RAFT_MEMBERSHIP_JOINT;
 c.new_count=1;c.new_voters[0]=1;config(l,&c,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,3);
 c.config_index=14;c.phase=RAFT_MEMBERSHIP_STABLE;c.old_count=1;c.new_count=0;
 config(l,&c,RAFT_MEMBERSHIP_EVENT_FINAL,0);
 data(l,15,4,6);assert(!verify(l,&g,5)); /* Epoch alone is not a vote. */
 assert(verify(l,&g,6));
 assert(!rdl_checkpoint(l));rdl_close(l);l=rdl_open(path,&id,15);assert(l&&verify(l,&g,6));
 assert(!rdl_append(l,16,4,"bad-descriptor",14)&&!rdl_commit(l,16));assert(!verify(l,&g,INT64_MAX));
 rdl_close(l);
 snprintf(path,sizeof(path),"%s/singleton",argv[1]);id.group=43;id.generation=44;
 g.identity.group_id=43;g.identity.group_generation=44;g.old_voters[0]=3;
 l=rdl_create(path,&id);assert(l);append(l,1,1,"OP_NOOP","legacy-singleton");data(l,2,1,1);
 assert(verify(l,&g,0));rdl_close(l);
 puts("PASS primary-history visitor: actual RDL/config replay, term rollover, later promotion, removal, checkpoint/reopen, malformed descriptor and legacy singleton");
 return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'case.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),
                    *[str(root/'src'/n) for n in ('raft_durable_log.c','raft_membership.c','raft_membership_replay.c')],
                    '-o',str(p/'case')],check=True)
    subprocess.run([str(p/'case'),str(p)],check=True)
