#!/usr/bin/env python3
"""Genesis identity certificate and committed-event reducer, local files only.

Does not prove a certificate was distributed consistently, any event was
committed by Raft, or membership/peer authentication is integrated.
"""
from pathlib import Path
import subprocess,tempfile
root=Path(__file__).resolve().parents[1]
c=r'''
#define _GNU_SOURCE
#include "raft_node_identity.h"
#include <assert.h>
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <fcntl.h>
#include <sys/stat.h>
#include <sys/file.h>
#include <sys/wait.h>
#include <unistd.h>
static int fail_sync,sync_count,fail_at,fail_write;
int __real_fdatasync(int);
int __wrap_fdatasync(int fd) {sync_count++;if(fail_sync || (fail_at && sync_count==fail_at)){fail_sync=0;errno=EIO;return -1;}return __real_fdatasync(fd);}
ssize_t __real_write(int,const void *,size_t);
ssize_t __wrap_write(int fd,const void *data,size_t len) {
    if(fail_write==1){fail_write=2;return __real_write(fd,data,len>7?7:len);}
    if(fail_write==2){fail_write=0;errno=EIO;return -1;}
    return __real_write(fd,data,len);
}
int main(int argc,char **argv) {
    RniGenesis g={0},out,bad;unsigned char buf[RNI_CERT_MAX_BYTES],corrupt[RNI_CERT_MAX_BYTES];
    size_t len;uint32_t voters[3]={1,2,3};int fd;char path[1024],fault[1024],parallel[1024],disagree[1024];
    RniNodeLedger *l=calloc(1,sizeof *l),*copy=malloc(sizeof *l),*replayed=calloc(1,sizeof *l);
    RniNodeEvent ev={0},decoded;RniLedgerReplay replay;char payload[RNI_EVENT_MAX_BYTES],noncanonical[RNI_EVENT_MAX_BYTES];
    RniNodeIdentity old,replacement,other;
    assert(argc==2 && l && copy && replayed);g.cluster_uuid[0]=9;g.count=3;
    for(unsigned i=0;i<3;i++){g.voters[i].node_id=i+1;g.voters[i].system_identifier=1001+i;g.voters[i].incarnation[0]=i+1;}
    assert(!rni_genesis_encode(&g,buf,sizeof buf,&len));assert(len==120);
    assert(!rni_genesis_decode(buf,len,&out));assert(!rni_genesis_check_bootstrap(&out,g.cluster_uuid,voters,3));
    assert(rni_genesis_check_local(&out,1,1001,g.voters[0].incarnation)==1);
    assert(rni_genesis_check_local(&out,4,1004,g.voters[0].incarnation)==0);
    assert(rni_genesis_check_local(&out,1,7777,g.voters[0].incarnation)<0);
    memcpy(corrupt,buf,len);corrupt[40]^=1;assert(rni_genesis_decode(corrupt,len,&out)<0);
    bad=g;bad.voters[1].system_identifier=bad.voters[0].system_identifier;
    assert(rni_genesis_encode(&bad,buf,sizeof buf,&len)<0);
    bad=g;memcpy(bad.voters[1].incarnation,bad.voters[0].incarnation,16);
    assert(rni_genesis_encode(&bad,buf,sizeof buf,&len)<0);
    assert(!rni_genesis_create_file(argv[1],&g));assert(!rni_genesis_create_file(argv[1],&g));
    bad=g;bad.voters[0].system_identifier=5555;
    assert(rni_genesis_create_file(argv[1],&bad)<0 && errno==EEXIST);
    assert(!rni_genesis_read_file(argv[1],&out));
    assert(snprintf(path,sizeof path,"%s/%s",argv[1],RNI_GENESIS_GUARD)>0);
    fd=open(path,O_RDWR);assert(fd>=0 && !flock(fd,LOCK_EX));
    assert(rni_genesis_read_file(argv[1],&out)<0 && (errno==EAGAIN || errno==EWOULDBLOCK));
    assert(!flock(fd,LOCK_UN) && !close(fd));assert(!rni_genesis_read_file(argv[1],&out));
    assert(snprintf(path,sizeof path,"%s/%s",argv[1],RNI_GENESIS_FILE)>0);
    fd=open(path,O_RDWR);assert(fd>=0);assert(lseek(fd,40,SEEK_SET)==40);assert(write(fd,"X",1)==1);assert(!close(fd));
    memset(&out,0x5a,sizeof out);bad=out;assert(rni_genesis_read_file(argv[1],&out)<0 && !memcmp(&out,&bad,sizeof out));
    assert(snprintf(fault,sizeof fault,"%s/fault",argv[1])>0);assert(!mkdir(fault,0700));
    fail_sync=1;assert(rni_genesis_create_file(fault,&g)<0 && errno==EIO);
    bad=g;bad.voters[0].system_identifier=5555;
    assert(rni_genesis_create_file(fault,&bad)<0 && errno==EEXIST);
    assert(!rni_genesis_create_file(fault,&g));assert(!rni_genesis_read_file(fault,&out));
    assert(snprintf(fault,sizeof fault,"%s/fault-file",argv[1])>0);assert(!mkdir(fault,0700));
    fail_at=sync_count+2;assert(rni_genesis_create_file(fault,&g)<0 && errno==EIO);fail_at=0;
    assert(!rni_genesis_create_file(fault,&g) && !rni_genesis_read_file(fault,&out));
    assert(snprintf(parallel,sizeof parallel,"%s/parallel",argv[1])>0);assert(!mkdir(parallel,0700));
    for(int i=0;i<4;i++) {
        pid_t child=fork();assert(child>=0);
        if(!child) {
            for(int j=0;j<100;j++) {
                if(!rni_genesis_create_file(parallel,&g))_exit(0);
                if(errno!=EAGAIN)_exit(1);
                usleep(10000);
            }
            _exit(2);
        }
    }
    for(int i=0;i<4;i++){int status;assert(wait(&status)>0 && WIFEXITED(status) && WEXITSTATUS(status)==0);}
    assert(!rni_genesis_read_file(parallel,&out));
    assert(snprintf(disagree,sizeof disagree,"%s/disagree",argv[1])>0);assert(!mkdir(disagree,0700));
    for(int i=0;i<2;i++) {
        pid_t child=fork();assert(child>=0);
        if(!child) {
            RniGenesis proposal=g;if(i)proposal.voters[0].system_identifier=5555;
            for(int j=0;j<100;j++) {
                if(!rni_genesis_create_file(disagree,&proposal))_exit(0);
                if(errno==EEXIST)_exit(1);
                if(errno!=EAGAIN)_exit(2);
                usleep(10000);
            }
            _exit(3);
        }
    }
    { int status,a,b;assert(wait(&status)>0 && WIFEXITED(status));a=WEXITSTATUS(status);
      assert(wait(&status)>0 && WIFEXITED(status));b=WEXITSTATUS(status);assert((a==0&&b==1)||(a==1&&b==0)); }
    assert(!rni_genesis_read_file(disagree,&out));
    assert(out.voters[0].system_identifier==1001 || out.voters[0].system_identifier==5555);
    assert(snprintf(fault,sizeof fault,"%s/partial",argv[1])>0);assert(!mkdir(fault,0700));
    fail_write=1;assert(rni_genesis_create_file(fault,&g)<0 && errno==EIO);
    assert(rni_genesis_create_file(fault,&g)<0 && errno==EILSEQ); /* preserve partial guard */
    assert(snprintf(fault,sizeof fault,"%s/lost-guard",argv[1])>0);assert(!mkdir(fault,0700));
    assert(!rni_genesis_create_file(fault,&g));
    assert(snprintf(path,sizeof path,"%s/%s",fault,RNI_GENESIS_GUARD)>0);assert(!unlink(path));
    assert(rni_genesis_read_file(fault,&out)<0 && errno==ENOENT);
    assert(rni_genesis_create_file(fault,&g)<0 && errno==EILSEQ);
    assert(rni_genesis_create_file(fault,&g)<0 && errno==EAGAIN); /* no implicit repair */
    assert(!rni_ledger_init(l,&g));old=g.voters[0];replacement=old;replacement.system_identifier=9001;replacement.incarnation[0]=11;
    memcpy(ev.cluster_uuid,g.cluster_uuid,16);ev.identity=replacement;ev.kind=RNI_STAGE;ev.log_index=1;ev.log_term=1;ev.request_id[0]=1;
    *copy=*l;assert(rni_ledger_apply(l,&ev,1)<0 && !memcmp(copy,l,sizeof *l)); /* original still active */
    ev.identity=old;ev.kind=RNI_RETIRE;assert(!rni_ledger_apply(l,&ev,1));assert(rni_ledger_active(l,&old)==0);
    ev.identity=replacement;ev.kind=RNI_STAGE;ev.log_index=2;ev.request_id[0]=2;
    *copy=*l;assert(rni_ledger_apply(l,&ev,1)<0 && !memcmp(copy,l,sizeof *l)); /* not committed */
    assert(!rni_ledger_apply(l,&ev,2));assert(rni_ledger_active(l,&replacement)==0);
    assert(rni_ledger_active(l,&old)<0);ev.kind=RNI_ACTIVATE;ev.log_index=3;ev.request_id[0]=3;
    assert(!rni_ledger_apply(l,&ev,3));assert(rni_ledger_active(l,&replacement)==1);
    ev.kind=RNI_RETIRE;ev.log_index=4; /* duplicate request UUID */
    *copy=*l;assert(rni_ledger_apply(l,&ev,4)<0 && !memcmp(copy,l,sizeof *l));
    ev.request_id[0]=4;assert(!rni_ledger_apply(l,&ev,4));
    ev.kind=RNI_STAGE;ev.log_index=5;ev.request_id[0]=5;ev.identity=old;
    assert(rni_ledger_apply(l,&ev,5)<0); /* incarnation/system ID cannot be recycled */
    other=old;other.node_id=4;other.system_identifier=9004;other.incarnation[0]=14;ev.identity=other;
    assert(!rni_ledger_apply(l,&ev,5));assert(rni_ledger_active(l,&other)==0);
    ev.kind=RNI_ACTIVATE;ev.log_index=6;ev.request_id[0]=6;ev.log_term=0;
    assert(rni_ledger_apply(l,&ev,6)<0); /* no term regression */
    memset(&ev,0,sizeof ev);memcpy(ev.cluster_uuid,g.cluster_uuid,16);ev.identity=other;
    ev.kind=RNI_STAGE;ev.log_index=2;ev.log_term=2;ev.request_id[0]=8;
    assert(!rni_event_encode(&ev,payload,sizeof payload));
    assert(!rni_event_decode(payload,2,2,&decoded) && decoded.identity.node_id==other.node_id && decoded.log_term==2);
    assert(rni_event_decode(payload,0,2,&decoded)<0);
    assert(snprintf(noncanonical,sizeof noncanonical," %s",payload)>0);
    assert(rni_event_decode(noncanonical,2,2,&decoded)<0);
    assert(rni_event_decode("{\"kind\":\"stage\",\"cluster_uuid\":\"00000000-0000-0000-0000-000000000001\",\"node_id\":999999999999999999999999999999999999999}",2,2,&decoded)<0);
    assert(rni_replay_begin(&replay,replayed,&g,1,3)<0); /* snapshots not supported */
    assert(!rni_replay_begin(&replay,replayed,&g,0,3));
    assert(!rni_replay_entry(&replay,1,1,"OP_NOOP","{}"));assert(!rni_replay_entry(&replay,2,2,"OP_NODE_IDENTITY",payload));
    assert(rni_replay_finish(&replay)<0); /* cannot publish an incomplete prefix */
    ev.kind=RNI_ACTIVATE;ev.log_index=3;ev.request_id[0]=9;
    assert(!rni_event_encode(&ev,payload,sizeof payload));assert(!rni_replay_entry(&replay,3,2,"OP_NODE_IDENTITY",payload));
    assert(!rni_replay_finish(&replay) && rni_ledger_active(replayed,&other)==1);
    assert(!rni_replay_begin(&replay,replayed,&g,0,3));
    assert(rni_replay_entry(&replay,2,2,"OP_NOOP","{}")<0 && rni_replay_finish(&replay)<0); /* gap */
    /* Address claims are exact-identity-bound and do not confer a vote. */
    assert(!rni_ledger_init(l,&g));memset(&ev,0,sizeof ev);
    memcpy(ev.cluster_uuid,g.cluster_uuid,16);ev.identity=other;
    ev.kind=RNI_STAGE;ev.log_index=1;ev.log_term=1;ev.request_id[0]=1;
    assert(!rni_ledger_apply(l,&ev,1));
    ev.kind=RNI_ADDRESS;ev.log_index=2;ev.request_id[0]=2;
    strcpy(ev.hostname,"edge51-lab");ev.port=18751;
    assert(!rni_event_encode(&ev,payload,sizeof payload));
    assert(!rni_event_decode(payload,2,1,&decoded));
    assert(decoded.port==18751 && !strcmp(decoded.hostname,"edge51-lab"));
    *copy=*l;ev.identity.system_identifier++;
    assert(rni_ledger_apply(l,&ev,2)<0 && !memcmp(copy,l,sizeof *l));
    ev.identity=other;assert(!rni_ledger_apply(l,&ev,2));
    assert(rni_ledger_state(l,&other)==RNI_STAGING);
    ev.log_index=3;ev.request_id[0]=3;*copy=*l;
    assert(rni_ledger_apply(l,&ev,3)<0 && !memcmp(copy,l,sizeof *l));
    ev.identity=g.voters[0];assert(rni_ledger_apply(l,&ev,3)<0);
    ev.kind=RNI_STAGE;ev.identity.node_id=7;ev.identity.system_identifier=7000;ev.identity.incarnation[0]=7;
    assert(!rni_ledger_apply(l,&ev,3));
    ev.kind=RNI_ADDRESS;ev.log_index=4;ev.request_id[0]=4;*copy=*l;
    assert(rni_ledger_apply(l,&ev,4)<0 && !memcmp(copy,l,sizeof *l)); /* endpoint already reserved */
    const char *invalid[]={"", "-invalid", "x y", "a'", "host:port", "a/b", "[::1]", "x\\y"};
    for(unsigned i=0;i<sizeof invalid/sizeof invalid[0];i++) {
        strcpy(ev.hostname,invalid[i]);assert(!rni_hostname_valid(ev.hostname));
        assert(rni_event_encode(&ev,payload,sizeof payload)<0);
    }
    memset(ev.hostname,'a',sizeof ev.hostname);assert(!rni_hostname_valid(ev.hostname));
    ev.hostname[RNI_HOST_MAX]=0;assert(rni_hostname_valid(ev.hostname));
    ev.port=65536;assert(rni_event_encode(&ev,payload,sizeof payload)<0);
    ev.port=0;assert(rni_event_encode(&ev,payload,sizeof payload)<0);
    ev.port=65535;assert(!rni_event_encode(&ev,payload,sizeof payload));
    assert(!rni_event_decode(payload,4,1,&decoded));
    assert(!rni_ledger_apply(l,&ev,4));assert(rni_ledger_state(l,&ev.identity)==RNI_STAGING);
    free(replayed);free(copy);free(l);return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p=Path(d);(p/'test.c').write_text(c)
    subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-I'+str(root/'include'),
                    str(p/'test.c'),str(root/'src/raft_node_identity.c'),'-Wl,--wrap=fdatasync','-Wl,--wrap=write','-o',str(p/'test')],check=True)
    subprocess.run([str(p/'test'),str(p)],check=True)
    print('genesis identity certificate and committed incarnation reducer tests passed')
