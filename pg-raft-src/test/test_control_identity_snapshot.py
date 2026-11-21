#!/usr/bin/env python3
"""Recover the native control reducer after prefix removal and a pending FINAL."""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
case = r'''
#include "raft_node_identity_rdl.h"
#include "raft_control_membership.h"
#include "raft_membership_replay.h"
#include <assert.h>
#include <errno.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

static void propose(RaftDurableLog *log, const RniGenesis *genesis, uint64_t index,
                    RaftMembershipEvent event, uint32_t target, unsigned char request[16])
{
    RaftMembershipMachine current;
    RaftMembershipConfig next;
    char body[768];
    unsigned char wire[1024] = {'R','L','E','1',9};
    size_t len;
    assert(!rni_control_membership_at(log,genesis,index-1,&current));
    assert(!raft_control_build_change(&current,event,target,request,index,1,&next));
    assert(!raft_membership_record_encode(event,target,&next,body,sizeof(body)));
    len=strlen(body);
    wire[8]=(unsigned char)len; wire[9]=(unsigned char)(len>>8);
    memcpy(wire+16,"OP_CONFIG",9); memcpy(wire+25,body,len);
    assert(!rdl_append(log,index,1,wire,25+len));
}

int main(int argc,char **argv)
{
    RniGenesis genesis={0};
    RdlIdentity id={0};
    RaftDurableLog *log;
    RaftMembershipMachine m;
    unsigned char add[16]={1},promote[16]={2},*image;
    size_t length;
    uint64_t found,epoch;
    struct stat before, published, repeated;
    char op[32],body[768];
    assert(argc==2);
    genesis.count=3;
    genesis.cluster_uuid[0]=id.cluster_uuid[0]=5; id.generation=1;
    for (uint32_t i=0;i<3;i++) {
        genesis.voters[i].node_id=i+1;
        genesis.voters[i].system_identifier=900+i;
        genesis.voters[i].incarnation[0]=(unsigned char)(i+1);
    }
    log=rdl_create(argv[1],&id);assert(log);
    propose(log,&genesis,1,RAFT_MEMBERSHIP_EVENT_LEARNER_ADD,4,add);
    assert(!rdl_commit(log,1));
    propose(log,&genesis,2,RAFT_MEMBERSHIP_EVENT_PROMOTE_JOINT,4,promote);
    assert(!rdl_commit(log,2));
    propose(log,&genesis,3,RAFT_MEMBERSHIP_EVENT_FINAL,0,promote);
    assert(!rni_control_image_build(log,&genesis,2,1,"state",5,&image,&length));
    assert(rni_control_image_install_matching(log,&genesis,2,1,"other",5,image,length)<0);
    assert(!rdl_base_index(log,&found,NULL) && found==0);
    assert(!rni_control_image_install_matching(log,&genesis,2,1,"state",5,image,length));
    /* Reopen after only the image event reached disk. It still needs its
     * first physical checkpoint. Further retries must reuse that inode. */
    assert(!stat(argv[1],&before));rdl_close(log);
    log=rdl_open(argv[1],&id,2);assert(log);
    assert(!rdl_checkpoint_control_image(log));
    assert(!stat(argv[1],&published) && published.st_ino!=before.st_ino);
    rdl_close(log);
    log=rdl_open(argv[1],&id,2);assert(log);
    assert(!rdl_checkpoint_control_image(log));
    assert(!stat(argv[1],&repeated) && repeated.st_ino==published.st_ino);
    assert(rdl_get(log,1,NULL,NULL,NULL)<0 && errno==ENOENT);
    {
        uint64_t terms[2] = {0,0}, observed;
        RniGenesis wrong = genesis;
        wrong.voters[0].system_identifier++;
        assert(!rdl_term_at(log,2,&observed) && observed==1);
        assert(rdl_term_at(log,1,&observed)<0 && errno==ENOENT);
        assert(!rdl_term_at(log,3,&observed) && observed==1);
        assert(rni_control_image_terms(log,&wrong,2,1,terms)<0);
        assert(rni_control_image_terms(log,&genesis,2,2,terms)<0);
        assert(!rni_control_image_terms(log,&genesis,2,1,terms));
        assert(terms[0]==1 && terms[1]==1);
    }
    assert(!rni_committed_identity_entry(log,&genesis,1,&epoch,op,body));
    assert(epoch==1 && !strcmp(op,"OP_CONFIG") && strlen(body)>0);
    assert(rni_committed_identity_entry(log,&genesis,3,&epoch,op,body)<0 && errno==ENOENT);
    {
        RniGenesis wrong=genesis;
        wrong.voters[0].system_identifier++;
        assert(rni_committed_identity_entry(log,&wrong,1,&epoch,op,body)<0);
    }
    assert(!rni_control_membership_at(log,&genesis,3,&m));
    assert(m.has_pending && m.committed.phase==RAFT_MEMBERSHIP_JOINT);
    assert(!rdl_truncate(log,2));
    assert(!rni_control_membership_at(log,&genesis,2,&m));
    assert(!m.has_pending && m.committed.phase==RAFT_MEMBERSHIP_JOINT);
    assert(!rni_control_image_install_matching(log,&genesis,2,1,"state",5,image,length));
    free(image);
    propose(log,&genesis,3,RAFT_MEMBERSHIP_EVENT_FINAL,0,promote);
    assert(!rdl_commit(log,3));
    assert(!rni_control_image_build(log,&genesis,3,1,"next",4,&image,&length));
    assert(!rni_control_image_install_matching(log,&genesis,3,1,"next",4,image,length));
    free(image);
    assert(!rdl_checkpoint_control_image(log));rdl_close(log);
    log=rdl_open(argv[1],&id,3);assert(log);
    assert(!rni_control_membership_at(log,&genesis,3,&m));
    assert(!m.has_pending && m.committed.phase==RAFT_MEMBERSHIP_STABLE &&
           raft_membership_is_voter(&m.committed,4)==1);
    rdl_close(log);return 0;
}
'''

with tempfile.TemporaryDirectory() as tmp:
    p = Path(tmp)
    (p / 'case.c').write_text(case)
    modules = ['raft_node_identity_rdl', 'raft_node_identity', 'raft_membership',
               'raft_control_membership', 'raft_membership_replay', 'raft_durable_log']
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror',
                    '-I'+str(root/'include'), str(p/'case.c'),
                    *(str(root/'src'/(name+'.c')) for name in modules),
                    '-o', str(p/'case')], check=True)
    subprocess.run([str(p/'case'), str(p/'journal')], check=True)
print('PASS native control-image JOINT recovery, pending FINAL truncation and second compacted cut')
