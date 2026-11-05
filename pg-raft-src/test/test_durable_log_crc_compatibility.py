"""Every-byte CRC equivalence against the original implementation; no I/O claim."""
from pathlib import Path
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
code = r'''
#define _GNU_SOURCE
#include "raft_durable_log.c"
#include <assert.h>
#include <stdio.h>
#include <time.h>
static uint32_t reference(uint32_t c,const unsigned char *p,size_t n) {
    for(size_t i=0;i<n;i++) {
        c^=p[i];
        for(int b=0;b<8;b++)c=(c>>1)^(UINT32_C(0xedb88320)&(uint32_t)-(int32_t)(c&1));
    }
    return c;
}
int main(void) {
    unsigned char *p=malloc(1048590);assert(p);
    uint32_t seed=17;
    for(size_t i=0;i<1048590;i++){seed=seed*1664525+1013904223;p[i]=seed>>24;}
    assert(checksum((const unsigned char *)"123456789",9,NULL,0)==UINT32_C(0xcbf43926));
    for(size_t n=0;n<1048579;n=n<1024?n+1:n*2+1)
        for(size_t off=0;off<8;off++) {
            uint32_t state=seed^(uint32_t)n;
            assert(crc_step(state,p+off,n)==reference(state,p+off,n));
            assert(crc_step(crc_step(state,p+off,n/2),p+off+n/2,n-n/2)==reference(state,p+off,n));
        }
    clock_t a=clock();volatile uint32_t fast=0,slow=0;
    for(int i=0;i<16;i++)fast^=crc_step((uint32_t)i,p,1048576);
    clock_t b=clock();
    for(int i=0;i<16;i++)slow^=reference((uint32_t)i,p,1048576);
    clock_t c=clock();assert(fast==slow);
    printf("PASS identical IEEE CRC across seeds, offsets, split buffers and lengths; CPU slicing-eight %.4fs bit-loop %.4fs (diagnostic, no timing assertion)\n",(double)(b-a)/CLOCKS_PER_SEC,(double)(c-b)/CLOCKS_PER_SEC);
    free(p);return 0;
}
'''
with tempfile.TemporaryDirectory() as d:
    p = Path(d)
    (p / 'case.c').write_text(code)
    subprocess.run(['cc', '-std=c11', '-O2', '-Wall', '-Wextra', '-Werror',
                    '-I' + str(root / 'src'), '-I' + str(root / 'include'),
                    str(p / 'case.c'), '-o', str(p / 'case')], check=True)
    subprocess.run([str(p / 'case')], check=True)
