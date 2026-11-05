#!/usr/bin/env python3
"""Committed fileset mapping history with a real durable journal; no physical replay claim."""
from pathlib import Path
import subprocess,tempfile
root=Path(__file__).resolve().parents[1]
source=(root/'src/raft_consensus.c').read_text()
a=source.index('static bool\ndata_learner_mapping_plan(');b=source.index('\nstatic unsigned char *\nraft_journal_encode(',a)
production_helper=source[a:b]
c=r'''
#include "raft_data_prefix.h"
#include "raft_control_membership.h"
#include <assert.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <stdio.h>
#include <sys/stat.h>
#include <stdbool.h>
typedef uint64_t uint64;
#define MAXPGPATH 8192
#define LW_EXCLUSIVE 1
#define PG_TRY() do {
#define PG_FINALLY()
#define PG_END_TRY() } while(0)
typedef struct TestLog {int mutex;int64_t commit_index;} TestLog;
typedef struct RaftGroupCtx {int64_t group_id;TestLog *log;} RaftGroupCtx;
typedef struct RaftLearnerBaselineFile {uint64_t import_commit;RdpBaseline baseline;} RaftLearnerBaselineFile;
typedef struct RaftJournalGuard {RaftDurableLog *journal;int *lock;} RaftJournalGuard;
static RdlIdentity test_identity;static char test_path[MAXPGPATH];static int test_lock,pg_raft_node_id=3;
static bool raft_journal_identity(RaftGroupCtx *c,RdlIdentity *i){*i=test_identity;return c->group_id==(int64_t)i->group;}
static void raft_journal_path(RaftGroupCtx *c,char *p,size_t n){assert(c);snprintf(p,n,"%s",test_path);}
static int *raft_journal_lock(RaftGroupCtx *c){assert(c);return &test_lock;}
static void LWLockAcquire(int *p,int mode){assert(p&&mode==1&&!*p);*p=1;}
static void SpinLockAcquire(int *p){assert(p);}
static void SpinLockRelease(int *p){assert(p);}
static void raft_journal_close(RaftJournalGuard *g){if(g->journal)rdl_close(g->journal);if(g->lock){assert(*g->lock);*g->lock=0;}g->journal=NULL;g->lock=NULL;}
/*PRODUCTION_HELPER*/
static void put32(unsigned char *p,uint32_t x){for(int i=0;i<4;i++)p[i]=(x>>(8*i))&255;}
static void append(RaftDurableLog *l,uint64_t i,uint64_t t,const char *op,const char *body,const char *hex){
 unsigned char r[2048]={0};size_t a=strlen(op),b=strlen(body),h=hex?strlen(hex):0;
 memcpy(r,"RLE1",4);put32(r+4,a);put32(r+8,b);put32(r+12,h);memcpy(r+16,op,a);memcpy(r+16+a,body,b);if(h)memcpy(r+16+a+b,hex,h);
 assert(!rdl_append(l,i,t,r,16+a+b+h));
}
int main(int argc,char **argv){
 RdlIdentity id={0};RaftDurableLog *l;RaftMembershipConfig g={0},next;
 RaftMembershipMachine m;unsigned char request[16]={3},*bytes=NULL;
 char payload[768];size_t n=0;RdpProof proof={0};
 assert(argc==2);id.cluster_uuid[0]=9;id.group=102012;id.generation=102013;id.node_id=2;id.local_incarnation=1;
 memcpy(g.identity.cluster_uuid,id.cluster_uuid,16);g.identity.group_id=id.group;g.identity.group_generation=id.generation;
 g.phase=RAFT_MEMBERSHIP_STABLE;g.old_count=1;g.old_voters[0]=2;
 assert(!raft_membership_machine_init(&m,&g,0));l=rdl_create(argv[1],&id);assert(l);
 append(l,1,1,"OP_NOOP","{}",NULL);assert(!raft_membership_machine_commit(&m,1,1));
 assert(!raft_control_build_change(&m,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,3,request,2,1,&next));
 assert(!raft_membership_record_encode(RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,3,&next,payload,sizeof(payload)));
 append(l,2,1,"OP_CONFIG",payload,NULL);assert(!rdl_commit(l,1));
 assert(rdp_build(l,&g,2,3,1,request,&bytes,&n)<0&&!bytes&&!n); /* uncommitted invitation */
 assert(!rdl_commit(l,2));
 append(l,3,1,"OP_PARWAL","{\"partition_lsn\":1,\"nbytes\":4,\"flags\":1,\"rmid\":0,\"info\":0}","deadbeef");assert(!rdl_commit(l,3));
 assert(!rdp_build(l,&g,2,3,1,request,&bytes,&n));
 assert(!rdp_decode(bytes,n,&g,2,3,1,request,&proof));
 assert(proof.committed==3&&proof.invitation_index==2&&proof.target==3&&proof.config.old_voters[0]==2&&proof.config.learners[0]==3);
 assert(proof.entries[2].term==1&&proof.entries[2].length>16);rdp_release(&proof);

 {RdpBaseline plan;unsigned char raw[24]={0};char hex[49];uint32_t nr=1,spc=1663,db=5,rel=26200;uint16_t full=2,target=3;uint64_t base=2;
 assert(!rdp_decode(bytes,n,&g,2,3,1,request,&proof));assert(rdp_find_baseline(&proof,&plan)==0);rdp_release(&proof);free(bytes);bytes=NULL;
 memcpy(raw,&nr,4);memcpy(raw+4,&full,2);memcpy(raw+6,&target,2);memcpy(raw+8,&spc,4);memcpy(raw+12,&db,4);memcpy(raw+16,&rel,4);
 for(int j=0;j<24;j++)sprintf(hex+j*2,"%02x",raw[j]);
 append(l,4,1,"OP_PARWAL","{\"partition_lsn\":2,\"nbytes\":24,\"flags\":4,\"rmid\":255,\"info\":1}",hex);assert(!rdl_commit(l,4));
 assert(!rdp_build(l,&g,2,3,1,request,&bytes,&n));assert(!rdp_decode(bytes,n,&g,2,3,1,request,&proof));assert(rdp_find_baseline(&proof,&plan)==0);rdp_release(&proof);free(bytes);bytes=NULL;
 append(l,5,1,"OP_PARWAL","{\"partition_lsn\":3,\"nbytes\":4,\"flags\":1,\"rmid\":0,\"info\":0}","deadbeef");
 memcpy(raw,&base,8);for(int j=0;j<8;j++)sprintf(hex+j*2,"%02x",raw[j]);
 append(l,6,1,"OP_PARWAL","{\"partition_lsn\":4,\"nbytes\":8,\"flags\":4,\"rmid\":255,\"info\":7}",hex);assert(!rdl_commit(l,6));
 assert(!rdp_build(l,&g,2,3,1,request,&bytes,&n));assert(!rdp_decode(bytes,n,&g,2,3,1,request,&proof));assert(rdp_find_baseline(&proof,&plan)==1);
 assert(plan.base_index==4&&plan.end_index==6&&plan.base_plsn==2&&plan.end_plsn==4&&plan.nrels==1&&plan.rels[0].relnum==rel);
 {
 RdpBaseline mapped,invalid=plan;unsigned char hand[24];char hx[49];uint16_t mode=4,zero=0;uint32_t newrel=70000;
 assert(!rdp_mapping_at(l,&plan,3,4,&mapped)&&mapped.rels[0].relnum==rel);
 assert(rdp_mapping_at(l,&plan,4,4,&mapped)<0);
 invalid.rels[0].relnum++;assert(rdp_mapping_at(l,&invalid,3,4,&mapped)<0);
 memcpy(hand,raw,24); /* raw currently contains END, reconstruct header below */
 memset(hand,0,24);memcpy(hand,&nr,4);memcpy(hand+4,&mode,2);memcpy(hand+6,&zero,2);memcpy(hand+8,&spc,4);memcpy(hand+12,&db,4);memcpy(hand+16,&newrel,4);
 for(int j=0;j<24;j++)sprintf(hx+j*2,"%02x",hand[j]);
 append(l,7,2,"OP_PARWAL","{\"partition_lsn\":5,\"nbytes\":24,\"flags\":4,\"rmid\":255,\"info\":1}",hx);
 assert(!rdp_mapping_at(l,&plan,3,4,&mapped)&&mapped.rels[0].relnum==rel); /* pending cannot redefine mapping */
 assert(rdp_mapping_at(l,&plan,3,5,&mapped)<0);
 assert(!rdl_truncate(l,6)); /* preserve the original test's indices */
 }

 proof.target=4;assert(rdp_find_baseline(&proof,&plan)==0);proof.target=3;
 /* A different later FULL cannot replace the first complete baseline for
  * an exact invitation during retry. */
 rdp_release(&proof);free(bytes);bytes=NULL;
 memset(raw,0,sizeof(raw));memcpy(raw,&nr,4);memcpy(raw+4,&full,2);memcpy(raw+6,&target,2);memcpy(raw+8,&spc,4);memcpy(raw+12,&db,4);memcpy(raw+16,&rel,4);
 for(int j=0;j<24;j++)sprintf(hex+j*2,"%02x",raw[j]);
 append(l,7,1,"OP_PARWAL","{\"partition_lsn\":5,\"nbytes\":24,\"flags\":4,\"rmid\":255,\"info\":1}",hex);
 base=5;memcpy(raw,&base,8);for(int j=0;j<8;j++)sprintf(hex+j*2,"%02x",raw[j]);
 append(l,8,1,"OP_PARWAL","{\"partition_lsn\":6,\"nbytes\":8,\"flags\":4,\"rmid\":255,\"info\":7}",hex);assert(!rdl_commit(l,8));
 rdl_close(l);l=rdl_open(argv[1],&id,8);assert(l);
 assert(!rdp_build(l,&g,2,3,1,request,&bytes,&n));assert(!rdp_decode(bytes,n,&g,2,3,1,request,&proof));assert(rdp_find_baseline(&proof,&plan)==1&&plan.base_plsn==2);rdp_release(&proof);free(bytes);
 {
 RdpBaseline map,first=plan;unsigned char hraw[24]={0};char hh[49];uint16_t handover=4,target49=49;uint32_t newrel=70000;
 /* A second FULL targeted at ourselves invalidates the OLD receipt. */
 assert(rdp_mapping_at(l,&first,3,6,&map)<0);
 /* Use a distinct journal branch before committing the incompatible FULL. */
 char directory[4096],path[8192];snprintf(directory,sizeof(directory),"%s-dir",argv[1]);assert(!mkdir(directory,0700));snprintf(path,sizeof(path),"%s/journal",directory);RaftDurableLog *ml=rdl_create(path,&id);assert(ml);
 for(uint64_t j=1;j<=6;j++){uint64_t t;const void *bb;size_t nn;assert(!rdl_get(l,j,&t,&bb,&nn));assert(!rdl_append(ml,j,t,bb,nn));}assert(!rdl_commit(ml,6));
 memcpy(hraw,&nr,4);memcpy(hraw+4,&handover,2);memcpy(hraw+8,&spc,4);memcpy(hraw+12,&db,4);memcpy(hraw+16,&newrel,4);
 for(int j=0;j<24;j++)sprintf(hh+j*2,"%02x",hraw[j]);
 append(ml,7,2,"OP_PARWAL","{\"partition_lsn\":5,\"nbytes\":24,\"flags\":4,\"rmid\":255,\"info\":1}",hh);assert(!rdl_commit(ml,7));
 assert(!rdp_mapping_at(ml,&first,3,4,&map)&&map.rels[0].relnum==rel);
 assert(!rdp_mapping_at(ml,&first,3,5,&map)&&map.rels[0].relnum==newrel&&map.base_plsn==first.base_plsn);
 rdl_close(ml);ml=rdl_open(path,&id,7);assert(ml);assert(!rdp_mapping_at(ml,&first,3,5,&map)&&map.rels[0].relnum==newrel);
 /* A targeted FULL for another node updates the mapping, not our baseline. */
 memcpy(hraw+4,&full,2);memcpy(hraw+6,&target49,2);newrel++;memcpy(hraw+16,&newrel,4);for(int j=0;j<24;j++)sprintf(hh+j*2,"%02x",hraw[j]);
 append(ml,8,2,"OP_PARWAL","{\"partition_lsn\":6,\"nbytes\":24,\"flags\":4,\"rmid\":255,\"info\":1}",hh);assert(!rdl_commit(ml,8));
 assert(!rdp_mapping_at(ml,&first,3,6,&map)&&map.rels[0].relnum==newrel&&map.base_plsn==first.base_plsn);
 assert(rdp_mapping_at(ml,&first,3,7,&map)<0);rdl_close(ml);
 {
 RaftGroupCtx ctx={.group_id=(int64_t)id.group,.log=NULL};
 RaftLearnerBaselineFile receipt={.import_commit=6,.baseline=first};TestLog published={.commit_index=8};
 test_identity=id;snprintf(test_path,sizeof(test_path),"%s",path);
 assert(data_learner_mapping_plan(&ctx,&receipt,6,&map)&&map.rels[0].relnum==newrel&&!test_lock);
 ctx.log=&published;assert(data_learner_mapping_plan(&ctx,&receipt,6,&map)&&!test_lock);
 published.commit_index=9;assert(!data_learner_mapping_plan(&ctx,&receipt,6,&map)&&!test_lock);
 ctx.log=NULL;receipt.import_commit=9;assert(!data_learner_mapping_plan(&ctx,&receipt,6,&map)&&!test_lock);
 receipt.import_commit=6;test_identity.node_id=49;assert(!data_learner_mapping_plan(&ctx,&receipt,6,&map)&&!test_lock);
 }

 }

 }
 rdl_close(l);return 0;
}

'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(c.replace('/*PRODUCTION_HELPER*/',production_helper))
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),str(p/'case.c'),*[str(root/'src'/f) for f in ('raft_data_prefix.c','raft_durable_log.c','raft_membership.c','raft_membership_replay.c','raft_control_membership.c')],'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case'),str(p/'journal')],check=True)
 print('PASS production pre-slot mapping (NULL/live context, original import/live commit floors, identity, lock release) and committed mapping history; PostgreSQL locks stubbed: actual RDL committed invitation, incomplete and complete FULL/END, distinct Raft/ParWAL coordinates, target filtering, immutable first completed baseline across later emissions and reopen; no runtime replay claim')
