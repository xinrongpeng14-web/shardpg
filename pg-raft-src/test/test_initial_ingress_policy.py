"""Production ingress admission proof: excludes any delegated authority.
Pure state-machine regression, not a physical-recovery or cluster test.
"""
from pathlib import Path
import re,subprocess,tempfile
root=Path(__file__).resolve().parents[1]
s=(root/'src/raft_consensus.c').read_text()
fn=re.search(r'static bool\s+data_initial_ingress_allowed\([^)]*\)\s*\{.*?\n\}',s,re.S).group(0)
c=r'''
#include "raft_membership.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <string.h>
typedef uint32_t uint32;typedef uint64_t uint64;
#define PG_INT64_MAX INT64_MAX
'''+fn+r'''
int main(void) {
 RaftMembershipConfig g={0},v;RaftMembershipMachine m,b;
 g.identity.cluster_uuid[0]=7;g.identity.group_id=102010;g.identity.group_generation=102011;
 g.phase=RAFT_MEMBERSHIP_STABLE;g.old_count=1;g.old_voters[0]=2;
 assert(!raft_membership_machine_init(&m,&g,0));
 assert(data_initial_ingress_allowed(&m,2,3,2,2,true));
 assert(!data_initial_ingress_allowed(&m,3,3,3,2,true));
 assert(!data_initial_ingress_allowed(&m,2,3,0,2,true));
 assert(!data_initial_ingress_allowed(&m,2,0,2,0,true));
 assert(!data_initial_ingress_allowed(&m,2,1,2,2,true));
 assert(!data_initial_ingress_allowed(&m,2,UINT64_MAX,2,2,true));
 v=g;v.config_index=1;v.config_term=3;v.change_id[0]=1;
 v.learner_count=1;v.learners[0]=3;
 assert(!raft_membership_machine_append(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,3,&v));
 assert(!data_initial_ingress_allowed(&m,2,3,2,3,true));
 assert(!raft_membership_machine_commit(&m,1,1));
 assert(data_initial_ingress_allowed(&m,2,3,2,3,true));
 assert(!data_initial_ingress_allowed(&m,2,3,2,3,false));
 /* Ending as a singleton after prior configuration is NOT initial authority. */
 v.learner_count=0;v.learners[0]=0;v.config_index=8;v.config_term=4;
 assert(!raft_membership_machine_init(&b,&v,8));
 assert(!data_initial_ingress_allowed(&b,2,4,2,4,false));
 /* Control group, invalid generation/configuration and multiple voters. */
 v=g;v.identity.group_id=0;v.identity.group_generation=1;
 assert(!raft_membership_machine_init(&b,&v,0));
 assert(!data_initial_ingress_allowed(&b,2,3,2,2,true));
 v=g;v.old_count=2;v.old_voters[1]=3;
 assert(!raft_membership_machine_init(&b,&v,0));
 assert(!data_initial_ingress_allowed(&b,2,3,2,2,true));
 return 0;
}
'''
with tempfile.TemporaryDirectory(prefix='initial-ingress-policy-') as d:
 p=Path(d);(p/'test.c').write_text(c)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'test.c'),str(root/'src/raft_membership.c'),'-o',str(p/'test')],check=True)
 subprocess.run([str(p/'test')],check=True)
print('PASS: only full-history-proven original nondelegated data authority can retain uncommitted local ingress')
