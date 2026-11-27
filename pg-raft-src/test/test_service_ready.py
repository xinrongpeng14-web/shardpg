"""The public service observation uses the same physical gate as business I/O."""
from pathlib import Path
import re
import subprocess
import tempfile

source = (Path(__file__).resolve().parents[1] / 'src/raft_consensus.c').read_text()
function = re.search(r'Datum\npg_raft_group_service_ready\(PG_FUNCTION_ARGS\)\n\{.*?\n\}', source, re.S)
assert function
code = r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
#include <stddef.h>
typedef int64_t int64;
typedef unsigned Oid;
typedef int Datum;
typedef int RaftGroupCtx;
#define PG_FUNCTION_ARGS int64 gid_arg
#define PG_GETARG_INT64(n) gid_arg
#define PG_RETURN_BOOL(b) return (b)
#define PG_TRY() do {} while (0)
#define PG_FINALLY() do {} while (0)
#define PG_END_TRY() ((void)0)
#define OidIsValid(o) ((o)!=0)
static bool certified, shell;
static int64 epoch[2];
static unsigned calls, oid;
static int pins;
static bool shell_gate(Oid o){assert(o==oid && pins==1);return shell;}
static void *hook;
static void **find_rendezvous_variable(const char *name){(void)name;return &hook;}
static bool pg_raft_data_group_service_ready(int64 g,int64 *term){
 assert(g==42 && calls<2); *term=epoch[calls++]; return certified;
}
static bool raft_group_ctx(int64 g,RaftGroupCtx *ctx){*ctx=(int)g;return true;}
static Oid group_local_partition(RaftGroupCtx *ctx){assert(*ctx==42 && pins==1);return oid;}
static void raft_pins_scope_begin(void){++pins;}
static void raft_pins_scope_end(void){--pins;}
''' + function.group() + r'''
static void expect(bool ready){calls=0;assert(pg_raft_group_service_ready(42)==ready && pins==0);}
int main(void){
 certified=true; epoch[0]=epoch[1]=4; oid=86;
 expect(false); /* No data-plane hook. */
 hook=(void *)shell_gate;shell=true;expect(false); /* Current certificate, unpromoted shell. */
 shell=false;expect(true);
 epoch[1]=5;expect(false); /* The term changed during the physical check. */
 epoch[1]=4;oid=0;expect(false);
 oid=86;certified=false;expect(false);
 return 0;
}
'''
with tempfile.TemporaryDirectory() as directory:
    case = Path(directory) / 'case'
    case.with_suffix('.c').write_text(code)
    subprocess.run(['cc', '-std=c11', '-Wall', '-Wextra', '-Werror', str(case.with_suffix('.c')),
                    '-o', str(case)], check=True)
    subprocess.run([str(case)], check=True)
print('PASS service readiness requires a current term, identified physical relation and open business gate')
