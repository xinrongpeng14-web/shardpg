/* Fresh singleton genesis only. This program owns mkdir and initdb; it never
 * accepts an existing PGDATA, an existing cluster UUID, or a learner.
 * NOT YET A PRODUCTION ENTRY POINT: an independently verifiable PostgreSQL
 * bootstrap-pending/ready guard and safe interrupted resume are still absent.
 * Do not install or expose this tool until those paths are implemented and
 * validated against old binaries and partial history rollback. */
#define _GNU_SOURCE
#include "raft_bootstrap_format.h"
#include "raft_cluster_identity.h"
#include "raft_durable_log.h"
#include "raft_local_incarnation.h"
#include "raft_node_identity.h"
#include "raft_seen_index.h"
#include <errno.h>
#include <fcntl.h>
#include <inttypes.h>
#include <linux/fs.h>
#include <limits.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/random.h>
#include <sys/syscall.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <sys/wait.h>
#include <time.h>
#include <unistd.h>

static int syncfd(int fd) { int r; do { r=fsync(fd); } while(r<0 && errno==EINTR); return r; }
static int write_all(int fd,const void *buf,size_t len) {
    const unsigned char *p=buf;size_t n=0;
    while(n<len) { ssize_t z=write(fd,p+n,len-n);if(z<0&&errno==EINTR)continue;
        if(z<=0){if(!z)errno=EIO;return -1;}n+=(size_t)z; } return 0;
}
static int random_uuid(unsigned char out[16]) {
    size_t n=0;while(n<16){ssize_t z=getrandom(out+n,16-n,0);if(z<0&&errno==EINTR)continue;
        if(z<=0){if(!z)errno=EIO;return -1;}n+=(size_t)z;}
    out[6]=(out[6]&15)|64;out[8]=(out[8]&63)|128;return 0;
}
static uint32_t crc32c(const void *buf,size_t len) {
    const unsigned char *p=buf;uint32_t c=UINT32_MAX;size_t i;unsigned j;
    for(i=0;i<len;i++){c^=p[i];for(j=0;j<8;j++)c=(c>>1)^(UINT32_C(0x82f63b78)&(uint32_t)-(int32_t)(c&1));}
    return ~c;
}
static int run_child(char *const argv[]) {
    pid_t p=fork();int st;if(p<0)return -1;
    if(!p){execv(argv[0],argv);_exit(127);}while(waitpid(p,&st,0)<0)if(errno!=EINTR)return -1;
    if(!WIFEXITED(st)||WEXITSTATUS(st)!=0){errno=ECHILD;return -1;}return 0;
}
static int read_system_id(const char *bin,const char *data,uint64_t *out) {
    char executable[PATH_MAX],line[512],*end;int fd[2],st;pid_t p;FILE *f;unsigned long long n=0;
    if(snprintf(executable,sizeof executable,"%s/pg_controldata",bin)>=(int)sizeof executable){errno=ENAMETOOLONG;return -1;}
    if(pipe(fd)<0)return -1;
    p=fork();
    if(p<0){close(fd[0]);close(fd[1]);return -1;}
    if(!p){dup2(fd[1],STDOUT_FILENO);close(fd[0]);close(fd[1]);setenv("LC_ALL","C",1);execl(executable,executable,data,(char*)NULL);_exit(127);}
    close(fd[1]);f=fdopen(fd[0],"r");if(!f){close(fd[0]);return -1;}
    while(fgets(line,sizeof line,f))if(!strncmp(line,"Database system identifier:",27)){
        char *s=line+27;while(*s==' '||*s=='\t')s++;errno=0;n=strtoull(s,&end,10);
        if(errno||end==s||(*end!='\n'&&*end!='\0'))n=0;
    }
    fclose(f);while(waitpid(p,&st,0)<0)if(errno!=EINTR)return -1;
    if(!WIFEXITED(st)||WEXITSTATUS(st)||!n){errno=EINVAL;return -1;}*out=(uint64_t)n;return 0;
}
static int create_file(int dir,const char *name,const void *buf,size_t len) {
    int fd=openat(dir,name,O_WRONLY|O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC,0600),saved;
    if(fd<0)return -1;
    if(write_all(fd,buf,len)<0||syncfd(fd)<0){saved=errno;close(fd);errno=saved;return -1;}
    if(close(fd)<0||syncfd(dir)<0)return -1;
    return 0;
}
static int option_forbidden(const char *s) {
    size_t n=strcspn(s,"=");const char *p1="--pgdata",*p2="--no-sync",*p3="--waldir";
    return !strncmp(s,"-D",2)||!strncmp(s,"-N",2)||!strncmp(s,"-X",2)||
           (n>2 && !strncmp(s,"--",2) &&
            ((n<=strlen(p1)&&!strncmp(s,p1,n))||(n<=strlen(p2)&&!strncmp(s,p2,n))||
             (n<=strlen(p3)&&!strncmp(s,p3,n))));
}

int main(int argc,char **argv) {
    char parent[PATH_MAX],data[PATH_MAX]={0},target[PATH_MAX],stage_name[96],initdb[PATH_MAX],journal_path[PATH_MAX],
         marker[1024],pidbuf[PATH_MAX+128],cluster_text[37],inc_text[37],request_text[37]={0},*slash,*end;
    unsigned char cluster[16],incarnation[16],request[16],rsi_id[16];
    uint64_t sid,node64;uint32_t voter;int parentfd=-1,dirfd=-1,pidfd=-1,busy=0,i,rc=1;
    char **child=NULL;struct stat opened,named;RaftSeenIndex *history=NULL;
    RdlIdentity rdlid={0};RdlInitReservation *reservation=NULL;RaftDurableLog *journal=NULL;
    RliIdentity local={0};RniGenesis genesis={0};RniNodeIdentity node={0};
    RaftSeenFile seen={0};RaftHardStateFile hard={0};
    if(argc<5 || strcmp(argv[3],"--") || argv[2][0]!='/' || !*argv[1]){
        fprintf(stderr,"usage: pg_raft_init_new_cluster PG_BIN ABS_PGDATA -- NODE_ID [initdb options...]\n");return 2;}
    errno=0;node64=strtoull(argv[4],&end,10);
    if(errno||*end||!node64||node64>32767||argv[4][0]<'1'||argv[4][0]>'9'){
        fprintf(stderr,"node ID must be 1..32767: VACU high-bit GXID recovery is not yet supported\n");return 2;
    }
    for(i=5;i<argc;i++)if(option_forbidden(argv[i])){fprintf(stderr,"initdb options cannot override PGDATA, place WAL externally, or disable synchronization\n");return 2;}
    if(strlen(argv[2])>=sizeof target || strlen(argv[2])>=sizeof parent){errno=ENAMETOOLONG;goto done;}
    strcpy(target,argv[2]);strcpy(parent,target);slash=strrchr(parent,'/');
    if(!slash||!slash[1]||!strcmp(slash+1,".")||!strcmp(slash+1,"..")){errno=EINVAL;goto done;}
    if(slash==parent)slash[1]=0;else *slash=0;
    parentfd=open(parent,O_RDONLY|O_DIRECTORY|O_CLOEXEC);if(parentfd<0)goto done;
    if(lstat(target,&named)==0){errno=EEXIST;goto done;}
    if(errno!=ENOENT)goto done;
    if(random_uuid(cluster)<0||random_uuid(incarnation)<0||random_uuid(request)<0)goto done;
    rci_format_uuid(cluster,cluster_text);rci_format_uuid(incarnation,inc_text);rci_format_uuid(request,request_text);
    if(snprintf(stage_name,sizeof stage_name,".shardpg-new-%s",request_text)>=(int)sizeof stage_name ||
       snprintf(data,sizeof data,"%s/%s",parent,stage_name)>=(int)sizeof data){errno=ENAMETOOLONG;goto done;}
    /* The requested path is never created until the complete private
     * directory is synchronized; a racing target cannot be overwritten. */
    if(mkdirat(parentfd,stage_name,0700)<0||syncfd(parentfd)<0)goto done;
    dirfd=open(data,O_RDONLY|O_DIRECTORY|O_NOFOLLOW|O_CLOEXEC);if(dirfd<0||fstat(dirfd,&opened)<0)goto done;
    if(snprintf(initdb,sizeof initdb,"%s/initdb",argv[1])>=(int)sizeof initdb){errno=ENAMETOOLONG;goto done;}
    child=calloc((size_t)argc+2,sizeof(*child));if(!child)goto done;
    child[0]=initdb;child[1]="-D";child[2]=data;for(i=5;i<argc;i++)child[i-2]=argv[i];
    if(run_child(child)<0||lstat(data,&named)<0||!S_ISDIR(named.st_mode)||
       named.st_dev!=opened.st_dev||named.st_ino!=opened.st_ino||read_system_id(argv[1],data,&sid)<0)goto done;
    voter=(uint32_t)node64;for(i=0;i<8;i++){rsi_id[i]=(unsigned char)(sid>>(8*i));rsi_id[8+i]=(unsigned char)(node64>>(8*i));}
    i=snprintf(marker,sizeof marker,"version=1\nrequest=%s\ncluster=%s\nnode=%u\nsystem=%" PRIu64 "\nincarnation=%s\ndev=%" PRIuMAX "\nino=%" PRIuMAX "\n",
               request_text,cluster_text,voter,sid,inc_text,(uintmax_t)opened.st_dev,(uintmax_t)opened.st_ino);
    if(i<=0||(size_t)i>=sizeof marker||create_file(dirfd,"pg_raft_fresh_request",marker,(size_t)i)<0)goto done;
    history=rsi_create(data,sid,rsi_id);if(!history)goto done;
    local.system_identifier=sid;local.node_id=voter;memcpy(local.cluster_uuid,cluster,16);
    /* rli_create currently requires no postmaster.pid; this window remains
     * private but needs a kernel-level pending/ready guard before release. */
    if(rli_create(data,&local)<0)goto done;
    pidfd=openat(dirfd,"postmaster.pid",O_WRONLY|O_CREAT|O_EXCL|O_NOFOLLOW|O_CLOEXEC,0600);if(pidfd<0)goto done;
    i=snprintf(pidbuf,sizeof pidbuf,"%ld\n%s\n%ld\n5432\n",(long)getpid(),data,(long)time(NULL));
    if(i<=0||(size_t)i>=sizeof pidbuf||write_all(pidfd,pidbuf,(size_t)i)<0||syncfd(pidfd)<0||syncfd(dirfd)<0)goto done;
    if(rci_create(data,sid,voter,cluster,&voter,1)<0)goto done;
    node.node_id=voter;node.system_identifier=sid;memcpy(node.incarnation,incarnation,16);
    memcpy(genesis.cluster_uuid,cluster,16);genesis.count=1;genesis.voters[0]=node;
    if(rni_genesis_create_file(data,&genesis)<0||rni_local_create_file(data,cluster,&node)<0)goto done;
    memcpy(rdlid.cluster_uuid,cluster,16);rdlid.group=0;rdlid.generation=1;
    if(snprintf(journal_path,sizeof journal_path,"%s/pg_raft_durable_log.0",data)>=(int)sizeof journal_path){errno=ENAMETOOLONG;goto done;}
    reservation=rdl_reserve_initial(journal_path,&rdlid,0,&busy);if(!reservation)goto done;
    if(rsi_record(history,0)<0)goto done;
    seen.magic=UINT32_C(0x5253454e);seen.version=1;seen.system_identifier=sid;seen.group_id=0;
    seen.checksum=crc32c(&seen,offsetof(RaftSeenFile,checksum));
    if(create_file(dirfd,"pg_raft_seen",&seen,sizeof seen)<0)goto done;
    journal=rdl_finish_initial(reservation);if(!journal)goto done;reservation=NULL;rdl_close(journal);journal=NULL;
    hard.magic=UINT32_C(0x52484654);hard.version=3;
    if(create_file(dirfd,"pg_raft_hardstate",&hard,sizeof hard)<0||lstat(data,&named)<0||
       named.st_dev!=opened.st_dev||named.st_ino!=opened.st_ino||syncfd(dirfd)<0)goto done;
    if(close(pidfd)<0){pidfd=-1;goto done;}pidfd=-1;
    if(unlinkat(dirfd,"postmaster.pid",0)<0||syncfd(dirfd)<0)goto done;
    slash=strrchr(target,'/');
    if(!slash||!slash[1]||syscall(SYS_renameat2,parentfd,stage_name,parentfd,slash+1,RENAME_NOREPLACE)<0||syncfd(parentfd)<0)goto done;
    if(lstat(target,&named)<0||!S_ISDIR(named.st_mode)||named.st_dev!=opened.st_dev||named.st_ino!=opened.st_ino){errno=EILSEQ;goto done;}
    printf("created fresh singleton cluster=%s node=%u system=%" PRIu64 " incarnation=%s request=%s\n",
           cluster_text,voter,sid,inc_text,request_text);rc=0;
done:
    if(rc){
        perror("fresh cluster initialization failed; retain the directory and original request");
        if(request_text[0])fprintf(stderr,"request=%s private_directory=%s target=%s\n",request_text,data,target);
    }
    if(journal)rdl_close(journal);
    if(reservation)rdl_release_initial(reservation);
    if(history)rsi_close(history);
    if(pidfd>=0)close(pidfd);
    if(dirfd>=0)close(dirfd);
    if(parentfd>=0)close(parentfd);
    free(child);
    return rc;
}
