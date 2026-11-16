#!/usr/bin/env python3
"""Real durable RLI history/prefix readers under the publication OFD pin."""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = r'''
#define _GNU_SOURCE
#include "raft_local_incarnation.h"
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
int main(int argc,char **argv) {
 RliIdentity id={.system_identifier=100,.node_id=1,.cluster_uuid={2}};
 RliRecord row,untouched;unsigned char a[16]={9},b[16]={10},c[16]={11},missing[16]={99};
 unsigned char *one=NULL,*prefix=NULL;size_t one_len=0,n=0;uint64_t seq=0;
 char path[1024],backup[1024];int fd;struct flock lock={0};
 assert(argc==2);assert(!rli_create(argv[1],&id));
 assert(!rli_transition(argv[1],&id,42,1,0,RLI_STATE_STAGING,0,1,1,a,&row));
 assert(!rli_export_history_shared(argv[1],&id,&one,&one_len,&seq) && seq==1);
 assert(!rli_transition(argv[1],&id,42,1,1,RLI_STATE_ACTIVE,0,1,1,b,&row));
 assert(!rli_transition(argv[1],&id,99,1,0,RLI_STATE_STAGING,0,2,1,c,&row));
 assert(rli_find_request(argv[1],&id,a,&row)==1 && row.sequence==1 && row.state==RLI_STATE_STAGING);
 assert(rli_find_request(argv[1],&id,b,&row)==1 && row.sequence==2 && row.state==RLI_STATE_ACTIVE);
 assert(rli_find_request(argv[1],&id,c,&row)==1 && row.sequence==3 && row.group_id==99);
 assert(!rli_export_history_prefix_shared(argv[1],&id,1,&prefix,&n) && n==one_len && !memcmp(prefix,one,n));
 free(prefix);prefix=NULL;
 memset(&row,0xa5,sizeof row);untouched=row;
 assert(!rli_find_request(argv[1],&id,missing,&row) && !memcmp(&row,&untouched,sizeof row));
 assert(rli_export_history_prefix_shared(argv[1],&id,4,&prefix,&n)<0 && errno==ESTALE && prefix==NULL && n==0);
 snprintf(path,sizeof path,"%s/pg_raft_local_incarnation.lock",argv[1]);fd=open(path,O_RDONLY);assert(fd>=0);
 lock.l_type=F_RDLCK;lock.l_whence=SEEK_SET;assert(!fcntl(fd,F_OFD_SETLK,&lock));
 assert(!rli_export_history_prefix_shared(argv[1],&id,1,&prefix,&n) && n==one_len && !memcmp(prefix,one,n));
 free(prefix);prefix=NULL;
 assert(rli_find_request(argv[1],&id,a,&row)==1);
 assert(rli_export_history_prefix(argv[1],&id,1,&prefix,&n)<0 && errno==EAGAIN);
 assert(rli_try_transition(argv[1],&id,99,1,1,RLI_STATE_ACTIVE,0,2,1,missing,&row)<0 && errno==EAGAIN);
 assert(!close(fd));
 snprintf(path,sizeof path,"%s/pg_raft_local_incarnation.witness",argv[1]);
 snprintf(backup,sizeof backup,"%s/witness.original",argv[1]);assert(!rename(path,backup));
 memset(&row,0xa5,sizeof row);
 assert(rli_find_request(argv[1],&id,a,&row)<0 && !memcmp(&row,&untouched,sizeof row));
 assert(rli_export_history_prefix_shared(argv[1],&id,1,&prefix,&n)<0 && prefix==NULL && n==0);
 assert(!rename(backup,path));
 assert(!rli_export_history_prefix_shared(argv[1],&id,1,&prefix,&n) && n==one_len && !memcmp(prefix,one,n));
 free(prefix);free(one);return 0;
}
'''
with tempfile.TemporaryDirectory(prefix='rli-shared-prefix-') as temporary:
    directory = Path(temporary)
    (directory / 'test.c').write_text(source)
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror', '-I' + str(root / 'include'),
                    str(directory / 'test.c'), str(root / 'src/raft_local_incarnation.c'),
                    '-o', str(directory / 'test')], check=True)
    subprocess.run([str(directory / 'test'), str(directory)], check=True)
print('historical requests and canonical prefixes preserve actual durable RLI bytes under OFD pins; missing witness refuses')
