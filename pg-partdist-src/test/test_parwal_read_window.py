"""Production bounded ParWAL read windows over real files, with exact I/O fault checks.
PG error/cancellation primitives are shims. This is not an ACK or power-loss test.
"""
from pathlib import Path
import re,subprocess,tempfile
source=(Path(__file__).resolve().parents[1]/'src/raft_boundary.c').read_text()
read=re.search(r'static void\npartwal_read_exact_at\([^)]*\)\n\{.*?\n\}',source,re.S).group()
window=source[source.index('#define PARTWAL_VERIFY_READ_WINDOW'):source.index('/*\n * Verify the RDL copy against physical ParWAL')]
code=r'''
#define _GNU_SOURCE
#include <assert.h>
#include <errno.h>
#include <fcntl.h>
#include <setjmp.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>
typedef uint64_t uint64;
#define Min(a,b) ((a)<(b)?(a):(b))
#define CHECK_FOR_INTERRUPTS() ((void)0)
#define ERROR 1
static jmp_buf fail;
#define ereport(level, args) longjmp(fail,1)
static int calls,mode;
static ssize_t test_pread(int fd,void *p,size_t n,off_t off){
 calls++;
 if(mode==1){mode=0;errno=EINTR;return -1;}
 if(mode==2){mode=0;n=Min(n,7);}
 if(mode==3){errno=EIO;return -1;}
 if(mode==4)return 0;
 return pread(fd,p,n,off);
}
#define pread test_pread
''' + read + '\n' + window + r'''
#undef pread
int main(int argc,char**argv){
 const size_t total=262173;unsigned char *bytes=malloc(total),*got=malloc(total);
 assert(argc==2&&bytes&&got);for(size_t i=0;i<total;i++)bytes[i]=(i*17+i/251)%256;
 int fd=open(argv[1],O_RDWR|O_CREAT|O_EXCL,0600);assert(fd>=0);
 assert(write(fd,bytes,total)==(ssize_t)total&&!fsync(fd));
 PartWALReadWindow w={.fd=fd,.path=argv[1],.size=total};
 /* Thousands of small headers/bodies still visit all bytes. Window edges
  * bisect requests, and the final window is deliberately short. */
 for(size_t off=0;off<total;){size_t n=Min((size_t)71,total-off);partwal_window_read(&w,got+off,n,off);off+=n;}
 assert(!memcmp(bytes,got,total)&&calls==5);
 for(int m=1;m<=2;m++){mode=m;w.used=0;partwal_window_read(&w,got,total,0);assert(!memcmp(bytes,got,total));}
 /* Seeking backwards must invalidate only this request's buffered window. */
 partwal_window_read(&w,got,129,17);assert(!memcmp(bytes+17,got,129));
 for(int m=3;m<=4;m++){mode=m;w.used=0;if(!setjmp(fail)){partwal_window_read(&w,got,99,0);assert(!"I/O error accepted");}}
 mode=0;w.used=0;partwal_window_read(&w,got,257,65500);assert(!memcmp(bytes+65500,got,257));
 if(!setjmp(fail)){partwal_window_read(&w,got,1,-1);assert(!"negative offset");}
 if(!setjmp(fail)){partwal_window_read(&w,got,2,total-1);assert(!"range overflow");}
 if(!setjmp(fail)){partwal_window_read(&w,got,SIZE_MAX,0);assert(!"size overflow");}
 assert(!ftruncate(fd,total-1)&&!fsync(fd));w.used=0;
 if(!setjmp(fail)){partwal_window_read(&w,got,1,total-1);assert(!"torn extent accepted");}
 close(fd);free(bytes);free(got);
 puts("PASS production ParWAL window: 3693 small reads -> 5 pread calls, exact bytes across windows, backwards reads, EINTR/short read/EIO/EOF/extent failures; all persistence remains in caller");return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
 p=Path(d);(p/'case.c').write_text(code)
 subprocess.run(['cc','-std=c11','-Wall','-Wextra','-Werror','-Wno-unused-parameter',str(p/'case.c'),'-o',str(p/'case')],check=True)
 subprocess.run([str(p/'case'),str(p/'segment')],check=True)
