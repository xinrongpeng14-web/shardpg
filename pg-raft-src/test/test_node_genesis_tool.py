#!/usr/bin/env python3
"""Exercise offline bootstrap tooling in temporary directories only."""
from pathlib import Path
import subprocess,tempfile
root=Path(__file__).resolve().parents[1]
helper=r'''
#include "raft_cluster_identity.h"
#include <stdlib.h>
int main(int argc,char **argv) {
    unsigned char uuid[16];uint32_t voters[RCI_MAX_BOOTSTRAP_VOTERS],n;
    if(argc!=6 || rci_parse_uuid(argv[4],uuid)<0 || rci_parse_voters(argv[5],voters,&n)<0)return 2;
    return rci_create(argv[1],strtoull(argv[2],0,10),(uint32_t)strtoul(argv[3],0,10),uuid,voters,n)<0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);bundle=p/'bundle';bundle.mkdir();pg=p/'pgdata';pg.mkdir();other=p/'learner';other.mkdir()
    binary=p/'tool';h=p/'helper.c';h.write_text(helper);helper_bin=p/'helper'
    flags=['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include')]
    subprocess.run(flags+[str(root/'tools/raft_node_genesis.c'),str(root/'src/raft_node_identity.c'),
                          str(root/'src/raft_cluster_identity.c'),'-o',str(binary)],check=True)
    subprocess.run(flags+[str(h),str(root/'src/raft_cluster_identity.c'),'-o',str(helper_bin)],check=True)
    cluster='55555555-5555-4555-8555-555555555555'
    i1='11111111-1111-4111-8111-111111111111';i2='22222222-2222-4222-8222-222222222222'
    i3='33333333-3333-4333-8333-333333333333';i4='44444444-4444-4444-8444-444444444444'
    members=f'1:1001:{i1},2:1002:{i2},3:1003:{i3}'
    def run(*args,ok=True):
        r=subprocess.run([str(binary),*map(str,args)],capture_output=True,text=True)
        assert (r.returncode==0)==ok,(args,r.stdout,r.stderr)
        return r.stdout
    run('create',bundle,cluster,members);run('create',bundle,cluster,members)
    assert 'system_identifier=1001' in run('inspect',bundle)
    run('create',bundle,cluster,members.replace('1001','1999'),ok=False)
    run('create',bundle,cluster,','+members,ok=False)
    subprocess.run([str(helper_bin),str(pg),'1001','1',cluster,'1,2,3'],check=True)
    run('install',pg,bundle,'1','1001',i2,ok=False)
    assert 'matches genesis' in run('install',pg,bundle,'1','1001',i1)
    run('install',pg,bundle,'1','1001',i1)
    (pg/'postmaster.pid').write_text('test')
    run('install',pg,bundle,'1','1001',i1,ok=False)
    (pg/'postmaster.pid').unlink()
    subprocess.run([str(helper_bin),str(other),'1004','4',cluster,'1,2,3'],check=True)
    assert 'not an initial voter' in run('install',other,bundle,'4','1004',i4)
    # Even a learner has a fixed local incarnation before admission. An exact
    # offline retry is allowed; a different incarnation cannot replace it.
    local_files=('pg_raft_node_identity','pg_raft_node_identity.guard')
    before={n:(other/n).read_bytes() for n in local_files}
    run('install',other,bundle,'4','1004',i4)
    run('install',other,bundle,'4','1004',i3,ok=False)
    assert all((other/n).read_bytes()==b for n,b in before.items())
    # Damaged local evidence is retained and cannot be "fixed" by reinstall.
    damaged=other/local_files[0]
    damaged.write_bytes(before[local_files[0]][:-1])
    run('install',other,bundle,'4','1004',i4,ok=False)
    assert damaged.read_bytes()==before[local_files[0]][:-1]

    print('offline certificate create/install, mismatch, stopped-PGDATA and nonvoter tests passed')
