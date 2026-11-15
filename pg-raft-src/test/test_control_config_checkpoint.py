#!/usr/bin/env python3
"""Configuration-only checkpoints: actual commit helper, RDL and replay code.

Faults are process exit and simulated I/O errors, not real power loss. These
tests cannot authorize log-prefix deletion or replace InstallSnapshot testing.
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
#define _GNU_SOURCE
#define _FILE_OFFSET_BITS 64
#include "raft_durable_log.h"
#include "raft_membership_replay.h"
#include "raft_control_membership.h"
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <errno.h>
#include <unistd.h>
#include <sys/wait.h>
#include <sys/stat.h>
typedef uint32_t uint32;typedef uint64_t uint64;typedef int64_t int64;
#define PG_INT64_MAX INT64_MAX
#define RAFT_JOURNAL_ENTRY_HEADER 16
#define RAFT_OP_LEN 32
#define RAFT_PAYLOAD_MAX 768
#define RAFT_OP_PARWAL "OP_PARWAL"
#define palloc(n) malloc(n)
typedef struct {int64 index,term;char op_type[32],payload[768];} RaftLogEntry;
/* This fixture exercises CONFIG envelopes only. The decoder's data-payload
 * dependency was added for zero-length CTRL records; never silently accept
 * a data record in a control-checkpoint test. */
static bool __attribute__((unused)) data_entry_size_matches_hex(const char *payload,const char *hex) {
    (void)payload;(void)hex;assert(!"unexpected ParWAL in control fixture");return false;
}
static int sync_fault,dir_fault;
int __real_fdatasync(int);
int __real_fsync(int);
int __wrap_fdatasync(int fd) {
    int r;
    if(sync_fault==1) {errno=EIO;return -1;}
    r=__real_fdatasync(fd);if(!r && sync_fault==2)_exit(73);return r;
}
int __wrap_fsync(int fd) {
    struct stat st;assert(!fstat(fd,&st));
    if(dir_fault && S_ISDIR(st.st_mode)) {errno=EIO;return -1;}
    return __real_fsync(fd);
}
''' + extract("raft_journal_get32", "uint32") + "\n" + extract("raft_journal_decode", "bool") + "\n" + extract("raft_journal_config_snapshot", "bool") + r'''
static void put32(unsigned char *p,uint32 x){for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
static void append(RaftDurableLog *log,RaftMembershipMachine *m,RaftMembershipEvent event,
        uint32 target,const unsigned char request[16],uint64 index,uint64 term) {
    unsigned char r[1024]={0};char payload[768];size_t n;RaftMembershipConfig cfg;
    assert(!raft_control_build_change(m,event,target,request,index,term,&cfg));
    assert(!raft_membership_record_encode(event,target,&cfg,payload,sizeof payload));n=strlen(payload);
    memcpy(r,"RLE1",4);put32(r+4,9);put32(r+8,(uint32)n);
    memcpy(r+16,"OP_CONFIG",9);memcpy(r+25,payload,n);
    assert(!rdl_append(log,index,term,r,25+n));
    assert(!raft_membership_machine_append(m,event,target,&cfg));
}
static void commit(RaftDurableLog *log,RaftMembershipMachine *m,uint64 index) {
    assert(!rdl_commit(log,index));assert(!raft_membership_machine_commit(m,index,index));
}
static RaftMembershipMachine recover_config(RaftDurableLog *log,const RaftMembershipConfig *genesis,
                                            uint64 expect_snapshot,uint32 expect_phase,int expect_pending) {
    RaftMembershipReplay replay,saved;RaftMembershipMachine out;RaftMembershipConfig cfg,bad;
    uint64 index,term,ci,ct,last,commit;const void *bytes;size_t len;RaftLogEntry e;
    assert(!rdl_last_index(log,&last) && !rdl_commit_index(log,&commit));
    assert(!rdl_get_config_snapshot(log,&ci,&ct,&bytes,&len) && ci==expect_snapshot);
    assert(!raft_membership_decode_snapshot(bytes,len,&cfg));
    assert(!raft_membership_replay_begin_control(&replay,genesis,last,commit));
    for(index=1;index<=last;index++) {
        assert(!rdl_get(log,index,&term,&bytes,&len));
        assert(raft_journal_decode(index,term,bytes,len,&e,NULL));
        assert(!raft_membership_replay_entry(&replay,index,term,e.payload));
        if(index==ci) {
            saved=replay;bad=cfg;bad.change_id[0]^=16;
            assert(raft_membership_replay_checkpoint(&replay,&bad,ci,ct)<0 && !memcmp(&replay,&saved,sizeof replay));
            assert(raft_membership_replay_checkpoint(&replay,&cfg,ci,ct+1)<0 && !memcmp(&replay,&saved,sizeof replay));
            assert(!raft_membership_replay_checkpoint(&replay,&cfg,ci,ct));
        }
    }
    assert(!raft_membership_replay_finish(&replay,&out));
    assert(out.committed.phase==expect_phase && out.has_pending==(uint32_t)expect_pending);
    return out;
}
int main(int argc,char **argv) {
    RdlIdentity id={0};RaftDurableLog *log;RaftMembershipConfig genesis={0};
    RaftMembershipMachine m,out;unsigned char a[16]={1},b[16]={2},c[16]={3};
    unsigned char encoded[RAFT_MEMBERSHIP_MAX_BLOB];size_t len,n;const void *bytes;
    uint64 i,t;pid_t child;int status;assert(argc==2);
    id.cluster_uuid[0]=9;id.generation=1;memcpy(genesis.identity.cluster_uuid,id.cluster_uuid,16);
    genesis.identity.group_generation=1;genesis.phase=RAFT_MEMBERSHIP_STABLE;
    genesis.old_count=1;genesis.old_voters[0]=1;
    assert(!raft_membership_machine_init(&m,&genesis,0));
    log=rdl_create(argv[1],&id);assert(log);
    assert(raft_journal_config_snapshot(log,&m));
    assert(!rdl_get_config_snapshot(log,&i,&t,&bytes,&n) && !i && !t && !n && !bytes);
    append(log,&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,2,a,1,1);
    assert(!raft_membership_encode_snapshot(&m.effective,encoded,sizeof encoded,&len));
    assert(rdl_config_snapshot(log,1,1,encoded,len)<0); /* never checkpoint an uncommitted config */
    commit(log,&m,1);assert(raft_journal_config_snapshot(log,&m));
    assert(raft_journal_config_snapshot(log,&m)); /* identical retry */
    append(log,&m,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,2,b,2,1);commit(log,&m,2);
    assert(raft_journal_config_snapshot(log,&m));
    append(log,&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,b,3,1);
    assert(!rdl_checkpoint(log));rdl_close(log);
    log=rdl_open(argv[1],&id,2);assert(log);
    out=recover_config(log,&genesis,2,RAFT_MEMBERSHIP_JOINT,1);
    assert(!rdl_truncate(log,2));assert(!raft_membership_machine_truncate(&m,2));
    out=recover_config(log,&genesis,2,RAFT_MEMBERSHIP_JOINT,0);
    append(log,&m,RAFT_MEMBERSHIP_EVENT_FINAL,0,b,3,2);commit(log,&m,3);
    /* COMMIT is durable, but checkpoint write has not run at crash time. */
    rdl_close(log);log=rdl_open(argv[1],&id,3);assert(log);
    out=recover_config(log,&genesis,2,RAFT_MEMBERSHIP_STABLE,0);
    sync_fault=1;
    assert(!raft_journal_config_snapshot(log,&out)); /* file write landed but sync failed */
    assert(rdl_get_config_snapshot(log,&i,&t,&bytes,&n)<0);rdl_close(log);sync_fault=0;
    log=rdl_open(argv[1],&id,3);assert(log);
    out=recover_config(log,&genesis,3,RAFT_MEMBERSHIP_STABLE,0);
    assert(raft_journal_config_snapshot(log,&out));
    /* A completed durable checkpoint whose reply is lost survives process exit. */
    append(log,&m,RAFT_MEMBERSHIP_EVENT_REMOVE_JOINT,1,c,4,2);commit(log,&m,4);rdl_close(log);
    child=fork();assert(child>=0);
    if(!child) {log=rdl_open(argv[1],&id,4);assert(log);sync_fault=2;
        (void)raft_journal_config_snapshot(log,&m);_exit(90);}
    assert(waitpid(child,&status,0)==child && WIFEXITED(status) && WEXITSTATUS(status)==73);
    log=rdl_open(argv[1],&id,4);assert(log);
    out=recover_config(log,&genesis,4,RAFT_MEMBERSHIP_JOINT,0);
    assert(raft_journal_config_snapshot(log,&out));
    dir_fault=1;assert(rdl_checkpoint(log)<0);assert(rdl_last_index(log,&i)<0);rdl_close(log);dir_fault=0;
    log=rdl_open(argv[1],&id,4);assert(log);
    out=recover_config(log,&genesis,4,RAFT_MEMBERSHIP_JOINT,0);
    assert(raft_journal_config_snapshot(log,&out));
    assert(!rdl_base_index(log,&i,&t) && i==0 && t==0); /* no discarded identity/request history */
    rdl_close(log);return 0;
}
'''

with tempfile.TemporaryDirectory() as directory:
    p = Path(directory)
    (p / "case.c").write_text(c)
    subprocess.run(["cc", "-std=c11", "-Wall", "-Wextra", "-Werror", "-I" + str(root / "include"),
                    str(p / "case.c"), *[str(root / "src" / name) for name in
                    ("raft_membership.c", "raft_membership_replay.c", "raft_control_membership.c", "raft_durable_log.c")],
                    "-Wl,--wrap=fdatasync", "-Wl,--wrap=fsync", "-o", str(p / "case")], check=True)
    subprocess.run([str(p / "case"), str(p / "journal")], check=True)
    print("PASS production configuration checkpoint helper + real RDL: JOINT recovery, FINAL truncation/recommit, provenance rejection, sync error, process exit after sync, directory-sync error after rotation; no power-loss claim")
