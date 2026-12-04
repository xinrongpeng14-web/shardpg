#!/usr/bin/env python3
"""Distinguish a reload-interrupted baseline sync from a bad immutable identity."""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = (root / "src/raft_consensus.c").read_text()
start = source.index("        if (admitted != relation) return false;",
                     source.index('native_origin_stage = "verified_record_immutable_baseline"'))
end = source.index('\n    }\n    native_origin_stage = "original_physical_baseline"', start)
branch = source[start:end]
fixture = r'''
#include <assert.h>
#include <errno.h>
#include <stdbool.h>
#include <setjmp.h>
#include <string.h>
typedef unsigned long long uint64;
typedef unsigned Oid;
typedef long TimestampTz;
static bool ConfigReloadPending, changed_during_read;
static TimestampTz PgReloadTime;
static int io_error;
static jmp_buf refusal;
#define ERROR 1
#define ereport(severity, arguments) longjmp(refusal, 1)
typedef struct { Oid local_oid, relfilenode; unsigned char allocation_request[16]; } Initial;
typedef struct { struct { Oid local_oid, relfilenode; int source_node; unsigned char request[16]; } origin; } Learner;
typedef struct { Oid relfilenumber; int source_node; struct { unsigned char data[16]; } request; } Origin;
static bool read_proof(void)
{
    if (changed_during_read) ++PgReloadTime;
    errno = io_error;
    return io_error == 0;
}
#define data_initial_baseline_read(...) read_proof()
#define data_learner_baseline_read(...) read_proof()
static bool verify(Oid admitted, Oid relation, Oid recorded, unsigned auth_group)
{
    int gid = 42;
    struct { uint64 authorization_group_id; } replica = {auth_group};
    Origin found, *origin = &found;
    Initial initial = {.local_oid=recorded, .relfilenode=1};
    Learner learner = {.origin={.local_oid=recorded, .relfilenode=2}};
    bool read_baseline = false;
    TimestampTz reload = PgReloadTime;
''' + branch + r'''
}
static int outcome(unsigned admitted, unsigned relation, unsigned recorded, unsigned auth)
{
    if (setjmp(refusal)) return 2;
    return verify(admitted, relation, recorded, auth);
}
int main(void)
{
    for (unsigned auth=0; auth<=42; auth+=42)
    {
        io_error=0; ConfigReloadPending=false; changed_during_read=false;
        assert(outcome(3,3,3,auth)==1);
        assert(outcome(3,3,4,auth)==0);
        assert(outcome(4,3,3,auth)==0);
        io_error=EAGAIN;
        assert(outcome(3,3,3,auth)==0);
        ConfigReloadPending=true;
        assert(outcome(3,3,3,auth)==2);
        assert(outcome(4,3,3,auth)==0);
        ConfigReloadPending=false; changed_during_read=true;
        assert(outcome(3,3,3,auth)==2);
        ConfigReloadPending=true;
        io_error=EILSEQ; assert(outcome(3,3,3,auth)==0);
        io_error=EIO; assert(outcome(3,3,3,auth)==0);
        io_error=ENOENT; assert(outcome(3,3,3,auth)==0);
        io_error=0; assert(outcome(3,3,4,auth)==0);
        io_error=EAGAIN; assert(outcome(3,3,3,99)==0);
    }
    return 0;
}
'''
with tempfile.TemporaryDirectory() as tmp:
    path = Path(tmp)
    (path / "case.c").write_text(fixture)
    subprocess.run(["cc", "-std=c11", "-Wall", "-Werror", str(path / "case.c"),
                    "-o", str(path / "case")], check=True)
    subprocess.run([str(path / "case")], check=True)
print("PASS immutable initial and learner baseline reload, mismatched identities, CRC and I/O errors")
