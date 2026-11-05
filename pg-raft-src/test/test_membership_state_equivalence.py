"""Compare the production state validator to canonical snapshot equality.

This exercises the actual membership machine and codec, including padding,
every persistent field, malformed counts, stable/joint configurations and
pending transitions. It is not a cluster quorum or power-loss test.
"""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = r'''
#include "raft_membership.h"
#include <assert.h>
#include <stddef.h>
#include <stdio.h>
#include <string.h>

static void check(const RaftMembershipConfig *left,
                  const RaftMembershipConfig *right) {
    unsigned char a[RAFT_MEMBERSHIP_MAX_BLOB], b[RAFT_MEMBERSHIP_MAX_BLOB];
    size_t na = 0, nb = 0;
    int same = !raft_membership_encode_snapshot(left, a, sizeof(a), &na) &&
               !raft_membership_encode_snapshot(right, b, sizeof(b), &nb) &&
               na == nb && !memcmp(a, b, na);
    RaftMembershipMachine m = {0};
    m.committed = *left; m.effective = *right; m.log_commit_index = 10000;
    RaftMembershipMachine before = m;
    int valid = !raft_membership_machine_commit(&m, 10001, 10001);
    assert(valid == same);
    if (!valid) assert(!memcmp(&m, &before, sizeof(m)));
}

int main(void) {
    for (unsigned n = 1; n <= 12; n++) {
        for (unsigned joint = 0; joint <= 1; joint++) {
            RaftMembershipConfig a = {0}, b;
            a.identity.cluster_uuid[0] = 9;
            a.identity.group_id = 42; a.identity.group_generation = 43;
            a.config_index = 100 + n; a.config_term = 9;
            a.phase = joint ? RAFT_MEMBERSHIP_JOINT : RAFT_MEMBERSHIP_STABLE;
            a.change_id[0] = 7; a.old_count = n;
            for (unsigned i = 0; i < n; i++) a.old_voters[i] = i + 1;
            a.learner_count = 2; a.learners[0] = 100; a.learners[1] = 101;
            if (joint) {
                a.new_count = n + 1;
                for (unsigned i = 0; i <= n; i++) a.new_voters[i] = i + 1;
            }
            assert(!raft_membership_config_validate(&a));
            check(&a, &a);
            /* Flip each byte, including each field and all unused capacity.
             * The old canonical encoding determines whether it is material. */
            for (size_t byte = 0; byte < sizeof(a); byte++) {
                b = a; ((unsigned char *)&b)[byte] ^= 1; check(&a, &b);
            }
            b = a; b.old_count = UINT16_MAX; check(&a, &b);
            b = a; b.new_count = UINT16_MAX; check(&a, &b);
            b = a; b.learner_count = UINT16_MAX; check(&a, &b);
            b = a; b.reserved = 1; check(&a, &b);
            /* Pending flags are independently checked even when the
             * committed and effective encodings are identical. */
            RaftMembershipMachine m = {0};
            m.committed = a; m.effective = a; m.log_commit_index = 10000;
            m.pending_target = 1;
            assert(raft_membership_machine_commit(&m, 10001, 10001) < 0);
        }
    }
    puts("PASS production config state equality matches canonical snapshots; every byte/invalid count tested, failures preserve the machine");
    return 0;
}
'''
with tempfile.TemporaryDirectory() as directory:
    d = Path(directory)
    (d / 'case.c').write_text(source)
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror',
                    '-I' + str(root / 'include'), str(d / 'case.c'),
                    str(root / 'src/raft_membership.c'), '-o', str(d / 'case')],
                   check=True)
    subprocess.run([str(d / 'case')], check=True)
