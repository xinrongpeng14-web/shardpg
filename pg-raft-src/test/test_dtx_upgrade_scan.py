#!/usr/bin/env python3
"""Test the production pre-upgrade DTX kind scanner, not a cluster upgrade."""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = (root / "src/raft_consensus.c").read_text()
start = source.index("static bool\ndata_driver_upgrade_int_field(")
end = source.index("\n/* Installs only the local format marker", start)
scanner = source[start:end]
harness = r'''
#include <assert.h>
#include <ctype.h>
#include <errno.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include "raft_durable_log.h"
typedef uint64_t uint64;
#define PARTWAL_FLAG_DATA 1
#define PARTWAL_FLAG_CTRL 4
#define PARTWAL_FLAG_DTX 8
#define RAFT_OP_PARWAL "OP_PARWAL"
typedef struct { char op_type[32]; char payload[512]; } RaftLogEntry;
/* The fixture provides predecoded entries; production validates real RLE1. */
static bool raft_journal_decode(uint64 i,uint64 t,const void *b,size_t n,RaftLogEntry *e,void *unused) {
  (void)i;(void)t;(void)unused;
  if(n!=sizeof(*e)) return false;
  memcpy(e,b,n);return true;
}
''' + scanner + r'''
static void test(const char *op,const char *json,bool accepted) {
  RaftLogEntry e={0};
  strcpy(e.op_type,op);strcpy(e.payload,json);
  assert((data_driver_upgrade_reserved_entry(NULL,1,1,&e,sizeof(e))==0)==accepted);
}
int main(int argc,char **argv) {
  RdlIdentity id={0};RaftDurableLog *log;RaftLogEntry e={0};uint64 visited,caps;
  char path[1024];
  assert(argc==2);id.cluster_uuid[0]=1;id.group=3;id.generation=4;id.node_id=1;id.local_incarnation=1;
  test("OP_PARWAL","{\"flags\":8,\"info\":1}",true);
  test("OP_PARWAL","{\"flags\":8,\"info\":6}",true);
  test("OP_PARWAL","{\"flags\":8,\"info\":7}",false);
  test("OP_PARWAL","{\"flags\":8,\"info\":10}",false);
  test("OP_PARWAL","{\"flags\":8,\"info\":255}",false);
  test("OP_PARWAL","{\"flags\":9,\"info\":1}",false);
  test("OP_PARWAL","{\"flags\":128,\"info\":1}",false);
  test("OP_PARWAL","{\"flags\":8,\"info\":1,\"info\":7}",false);
  test("OP_PARWAL","{\"flags\":8,\"info\":999999999999999999999999999999}",false);
  test("OP_PARWAL","{\"flags\":8,\"info\":1e2}",false);
  test("OP_PARWAL","{\"flags\":1,\"info\":7}",true);
  test("OP_NOOP","{}",true);
  /* Real journal frames/fsync/reopen; descriptor decoding remains a stub. */
  snprintf(path,sizeof path,"%s/clean",argv[1]);log=rdl_create(path,&id);assert(log);
  assert(!rdl_initial_context(log,"genesis",7));
  strcpy(e.op_type,"OP_PARWAL");strcpy(e.payload,"{\"flags\":8,\"info\":6}");
  assert(!rdl_append(log,1,1,&e,sizeof(e)) && !rdl_commit(log,1));
  assert(!rdl_visit_entries(log,1,SIZE_MAX,data_driver_upgrade_reserved_entry,NULL,&visited) && visited==1);
  assert(!rdl_enable_capabilities(log,RDL_CAP_DTX_DRIVER));rdl_close(log);
  log=rdl_open(path,&id,1);assert(log && !rdl_get_capabilities(log,&caps) && (caps&RDL_CAP_DTX_DRIVER));rdl_close(log);
  id.group=5;id.generation=6;
  snprintf(path,sizeof path,"%s/old-unknown",argv[1]);log=rdl_create(path,&id);assert(log);
  assert(!rdl_initial_context(log,"genesis",7));
  strcpy(e.payload,"{\"flags\":8,\"info\":7}");assert(!rdl_append(log,1,1,&e,sizeof(e)) && !rdl_commit(log,1));
  assert(rdl_visit_entries(log,1,SIZE_MAX,data_driver_upgrade_reserved_entry,NULL,&visited)<0);
  assert(!rdl_get_capabilities(log,&caps) && !(caps&RDL_CAP_DTX_DRIVER));rdl_close(log);
  return 0;
}
'''
with tempfile.TemporaryDirectory(prefix="dtx-upgrade-scan-") as tmp:
    p = Path(tmp)
    (p / "test.c").write_text(harness)
    subprocess.run(["cc", "-std=c11", "-Wall", "-Wextra", "-Werror",
                    "-I" + str(root / "include"), str(p / "test.c"),
                    str(root / "src/raft_durable_log.c"), "-o", str(p / "test")], check=True)
    subprocess.run([str(p / "test"),str(p)], check=True)
print("DTX scanner and real journal persistence passed; descriptor decoder is a fixture, no physical ParWAL or live Raft")
