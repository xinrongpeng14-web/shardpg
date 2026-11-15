"""Run the actual marker writer against short and long UTF-8 reasons.

PostgreSQL error/file wrappers and encoding selection are shims. The real C
writer is extracted unchanged; sanitizers check its stack-buffer extent.
This is a diagnostic memory-safety test, not marker persistence acceptance.
"""
from pathlib import Path
import re
import subprocess
import tempfile

source = (Path(__file__).resolve().parents[1]/'src/wal/shard_fileset.c').read_text()
writer = re.search(r'static void\nShardMarkDivergedUnlocked\([^)]*\)\n\{.*?\n\}', source, re.S).group()
code = r'''
#define _GNU_SOURCE
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <locale.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
#include <wchar.h>
typedef unsigned Oid;
#define MAXPGPATH 1024
#define PG_BINARY 0
#define OidIsValid(x) ((x)!=0)
#define ereport(level,args) abort()
static const char *path;
static int notified;
static void shard_diverged_path(char *p,size_t n,Oid oid){assert(oid==42);snprintf(p,n,"%s",path);}
/* This test covers only the bounded formatter; real durability is exercised separately. */
static void shard_marker_write(const char *p,const char *buf,size_t n){
 int fd=open(p,O_CREAT|O_WRONLY|O_TRUNC,0600);assert(fd>=0);
 assert(write(fd,buf,n)==(ssize_t)n);assert(close(fd)==0);
}
static long GetCurrentTimestamp(void){return 0;}
static const char *timestamptz_to_str(long x){(void)x;return "2026-11-05 00:00:00+00";}
static void PartWALNoteDivergedPending(void){notified++;}
/* libc's UTF-8 decoder is an independent character-boundary oracle here.
 * The installed PostgreSQL build must separately validate pg_mbcliplen. */
static int pg_mbcliplen(const char *s,int len,int limit){
 mbstate_t st={0};int at=0;
 while(at<len && at<limit){
  size_t n=mbrlen(s+at,(size_t)(len-at),&st);
  if(n==(size_t)-1 || n==(size_t)-2 || n==0 || n>(size_t)(limit-at))break;
  at+=(int)n;
 }
 return at;
}
''' + writer + r'''
static size_t check(const char *reason){
 char result[1024];int fd;ssize_t n;mbstate_t st={0};size_t at=0;
 ShardMarkDivergedUnlocked(42,reason);
 fd=open(path,O_RDONLY);assert(fd>=0);n=read(fd,result,sizeof(result));assert(close(fd)==0);
 assert(n>0 && n<512 && result[n-1]=='\n');
 assert(!memcmp(result,"2026-11-05 00:00:00+00|",strlen("2026-11-05 00:00:00+00|")));
 while(at<(size_t)n){size_t used=mbrlen(result+at,(size_t)n-at,&st);assert(used>0 && used!=(size_t)-1 && used!=(size_t)-2);at+=used;}
 return (size_t)n;
}
int main(int argc,char **argv){
 assert(argc==2 && setlocale(LC_CTYPE,"C.UTF-8"));path=argv[1];
 assert(check("short")==strlen("2026-11-05 00:00:00+00|short\n"));
 check(NULL);
 for(int length=470;length<530;length++){
  char reason[2048];memset(reason,'a',(size_t)length);reason[length]=0;check(reason);
  int used=0;while(used<length){memcpy(reason+used,"\xe5\x88\x86",3);used+=3;}reason[used]=0;check(reason);
 }
 char *large=malloc(100001);assert(large);memset(large,'z',100000);large[100000]=0;assert(check(large)==511);free(large);
 assert(notified==123);
 puts("PASS actual bounded marker writer: short, null, ASCII/UTF-8 boundary and 100KB reason; PG wrappers are shims; no durability claim");
 return 0;
}
'''
with tempfile.TemporaryDirectory() as directory:
    p = Path(directory)
    (p/'case.c').write_text(code)
    subprocess.run(['cc', '-std=c11', '-g', '-Wall', '-Wextra', '-Werror',
                    '-fsanitize=address,undefined', '-fno-omit-frame-pointer',
                    str(p/'case.c'), '-o', str(p/'case')], check=True)
    subprocess.run([str(p/'case'), str(p/'marker')], check=True)
