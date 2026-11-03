/* Offline common node-incarnation certificate bootstrap.
 * This tool does not authenticate copies, establish a Raft quorum, revoke an
 * old node, or authorize a replacement; those remain separate protocols. */
#define _GNU_SOURCE
#include "raft_node_identity.h"
#include "raft_cluster_identity.h"
#include <errno.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>

static int parse_u64(const char *s,uint64_t *out) {
    char *end;const char *p;unsigned long long n;
    if(!s || !*s || (*s=='0' && s[1]))return -1;
    for(p=s;*p;p++)if(*p<'0' || *p>'9')return -1;
    errno=0;n=strtoull(s,&end,10);if(errno || *end || !n)return -1;
    *out=(uint64_t)n;return 0;
}
static int parse_members(char *text,RniGenesis *g) {
    char *save=NULL,*part;uint32_t count=0;
    size_t len=text?strlen(text):0;
    if(!len || text[0]==',' || text[len-1]==',' || strstr(text,",,"))return -1;
    for(part=strtok_r(text,",",&save);part;part=strtok_r(NULL,",",&save)) {
        char *first=strchr(part,':'),*second;uint64_t node,sid;
        if(!first || count>=RNI_MAX_NODES)return -1;
        *first++=0;second=strchr(first,':');if(!second)return -1;*second++=0;
        if(strchr(second,':') || parse_u64(part,&node)<0 || node>=UINT16_MAX ||
           parse_u64(first,&sid)<0 || rci_parse_uuid(second,g->voters[count].incarnation)<0)return -1;
        g->voters[count].node_id=(uint32_t)node;g->voters[count].system_identifier=sid;count++;
    }
    g->count=count;return count?0:-1;
}
static int pgdata_stopped(const char *directory) {
    char path[4096];struct stat st;
    if(snprintf(path,sizeof path,"%s/postmaster.pid",directory)>=(int)sizeof path){errno=ENAMETOOLONG;return -1;}
    if(lstat(path,&st)==0){errno=EBUSY;return -1;}
    return errno==ENOENT?0:-1;
}
static void usage(void) {
    fprintf(stderr,"usage:\n  pg_raft_node_genesis create BUNDLE_DIR CLUSTER_UUID ID:SYSID:INCARNATION[,..]\n"
                   "  pg_raft_node_genesis install PGDATA BUNDLE_DIR LOCAL_NODE_ID LOCAL_SYSID LOCAL_INCARNATION\n"
                   "  pg_raft_node_genesis inspect BUNDLE_DIR\n");
}
int main(int argc,char **argv) {
    RniGenesis g;unsigned char uuid[16],incarnation[16];uint32_t voters[RCI_MAX_BOOTSTRAP_VOTERS],n_voters,i;
    RniNodeIdentity local_identity;
    uint64_t sid,node;int local;char *members;char text[37];
    if(argc<3){usage();return 2;}
    if(!strcmp(argv[1],"create")) {
        if(argc!=5 || rci_parse_uuid(argv[3],uuid)<0){usage();return 2;}
        memset(&g,0,sizeof g);memcpy(g.cluster_uuid,uuid,16);members=strdup(argv[4]);
        if(!members){perror("copy members");return 1;}
        if(parse_members(members,&g)<0){free(members);fprintf(stderr,"invalid member list\n");return 2;}
        free(members);
        if(rni_genesis_create_file(argv[2],&g)<0){perror("create certificate");return 1;}
        puts("certificate persisted; distribute identical bytes to every cluster node");return 0;
    }
    if(!strcmp(argv[1],"inspect")) {
        if(argc!=3){usage();return 2;}
        if(rni_genesis_read_file(argv[2],&g)<0){perror("read certificate");return 1;}
        rci_format_uuid(g.cluster_uuid,text);printf("cluster_uuid=%s\n",text);
        for(i=0;i<g.count;i++){rci_format_uuid(g.voters[i].incarnation,text);
            printf("node=%u system_identifier=%llu incarnation=%s\n",g.voters[i].node_id,
                   (unsigned long long)g.voters[i].system_identifier,text);}
        return 0;
    }
    if(!strcmp(argv[1],"install")) {
        if(argc!=7 || parse_u64(argv[4],&node)<0 || node>=UINT16_MAX ||
           parse_u64(argv[5],&sid)<0 || rci_parse_uuid(argv[6],incarnation)<0){usage();return 2;}
        if(pgdata_stopped(argv[2])<0){perror("PGDATA must be stopped");return 1;}
        if(rci_read(argv[2],sid,(uint32_t)node,uuid,voters,&n_voters)<0){perror("local cluster identity");return 1;}
        if(rni_genesis_read_file(argv[3],&g)<0 || rni_genesis_check_bootstrap(&g,uuid,voters,n_voters)<0){
            perror("genesis certificate/bootstrap mismatch");return 1;}
        local=rni_genesis_check_local(&g,(uint32_t)node,sid,incarnation);
        if(local<0){perror("genesis node identity mismatch");return 1;}
        if(rni_genesis_create_file(argv[2],&g)<0){perror("install certificate");return 1;}
        memset(&local_identity,0,sizeof local_identity);local_identity.node_id=(uint32_t)node;
        local_identity.system_identifier=sid;memcpy(local_identity.incarnation,incarnation,16);
        if(rni_local_create_file(argv[2],uuid,&local_identity)<0){perror("install local incarnation");return 1;}

        puts(local ? "certificate installed; local identity matches genesis (voting still requires runtime authorization)" :
                     "certificate installed; node is not an initial voter and has not been authorized");
        return 0;
    }
    usage();return 2;
}
