"""Measure complete production identity replay on a copied real control log.
Only stopped disposable node 51 is copied. The profile has no election or
business authority; compare all resulting ledger bytes before reporting time.
"""
import hashlib
import json
import pathlib
import shutil
import socket
import subprocess
import time

root = pathlib.Path('/work/scale-e2e-v8')
assert socket.gethostname() == '118ac2a4668c'
assert (root/'DISPOSABLE-SCALE-FIXTURE').read_text() == 'SHARDPG DISPOSABLE SCALE TEST ONLY\n'
assert json.loads((root/'evidence/quiesce-r145/result.json').read_text())['passed']
assert not (root/'node51/postmaster.pid').exists()
out = root/'evidence/profile-identity-r145'
out.mkdir(exist_ok=False)
work = root/'profile-identity-r145'
work.mkdir(exist_ok=False)
result = {'scope': __doc__, 'files': {}, 'runs': []}
def save():
    (out/'result.json').write_text(json.dumps(result, indent=2))

source = r'''
#include "raft_node_identity_rdl.h"
#include <assert.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
int main(int argc, char **argv) {
    assert(argc == 3);
    RniGenesis genesis;
    RdlIdentity id = {0};
    uint32_t voters[RNI_MAX_NODES];
    RniNodeLedger *ledger = malloc(sizeof(*ledger)), *previous = malloc(sizeof(*previous));
    uint64_t commit = 0, last = 0;
    char path[4096];
    assert(ledger && previous && !rni_genesis_read_file(argv[1], &genesis));
    memcpy(id.cluster_uuid, genesis.cluster_uuid, 16); id.generation = 1;
    for (unsigned i = 0; i < genesis.count; i++) voters[i] = genesis.voters[i].node_id;
    snprintf(path, sizeof(path), "%s/pg_raft_durable_log.0", argv[1]);
    for (unsigned i = 0; i < 10; i++) {
        assert(!rni_ledger_recover_all(path, &id, &genesis, voters, genesis.count,
                                      commit, ledger, &commit, &last));
        if (i) assert(!memcmp(previous, ledger, sizeof(*ledger)));
        *previous = *ledger;
    }
    FILE *file = fopen(argv[2], "wb"); assert(file);
    assert(fwrite(ledger, sizeof(*ledger), 1, file) == 1 && !fclose(file));
    printf("commit=%llu last=%llu iterations=10\n", (unsigned long long)commit,
           (unsigned long long)last);
    free(ledger); free(previous); return 0;
}
'''
try:
    (work/'profile.c').write_text(source)
    for name in ('pg_raft_durable_log.0', '.raft-group-0000000000000000.lock',
                 'pg_raft_node_genesis', 'pg_raft_node_genesis.guard'):
        p = root/'node51'/name
        data = p.read_bytes()
        (work/name).write_bytes(data)
        result['files'][name] = {'size': len(data), 'sha256': hashlib.sha256(data).hexdigest()}
    for label, project in [('before', pathlib.Path('/work/pg-raft-src-r144-self-recovery')),
                           ('after', pathlib.Path('/source/pg-raft-src'))]:
        executable = work/label
        command = ['cc', '-O2', '-std=c11', '-I'+str(project/'include'), str(work/'profile.c')]
        command += [str(project/'src'/name) for name in
                    ('raft_node_identity.c', 'raft_node_identity_rdl.c', 'raft_durable_log.c',
                     'raft_membership.c', 'raft_membership_replay.c', 'raft_control_membership.c')]
        command += ['-o', str(executable)]
        subprocess.run(command, check=True, capture_output=True, timeout=120)
        started = time.monotonic()
        p = subprocess.run([str(executable), str(work), str(work/(label+'.ledger'))],
                           check=True, capture_output=True, text=True, timeout=180)
        result['runs'].append({'label': label, 'seconds': time.monotonic()-started,
                               'output': p.stdout, 'code': p.returncode})
        save()
    assert (work/'before.ledger').read_bytes() == (work/'after.ledger').read_bytes()
    result['same_ledger_bytes'] = True
    result['passed'] = True
except BaseException as e:
    result['error'] = repr(e)
    raise
finally:
    save()
print(json.dumps(result['runs']))
