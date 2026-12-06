"""Exercise the formerly unlogged VM fork case in the actual image verifier."""
from pathlib import Path
import subprocess
import tempfile

source = (Path(__file__).resolve().parents[1] / 'src/replay/replica_log_image.c').read_text()
start = source.index('            if (proof->own && proof->local.rels[i].role == SHARD_REL_MAIN')
end = source.index('            if(proof->actual[i][fork]!=proof->historical[i][fork]', start)
branch = source[start:end]
setup = r"""
#include <assert.h>
#include <stdbool.h>
#include <string.h>
enum { SHARD_REL_MAIN, SHARD_REL_INDEX };
enum { MAIN_FORKNUM, FSM_FORKNUM, VISIBILITYMAP_FORKNUM, INIT_FORKNUM };
#define BLCKSZ 8192
typedef struct {int slot, fork, block;} ImageKey;
typedef struct {char data[BLCKSZ];} PGAlignedBlock;
typedef struct {
    void *own, *pages;
    struct {struct {int role;} rels[1];} local;
    int actual[1][4], historical[1][4], zero_holes;
} ImageProof;
static char disk[BLCKSZ];
static int reads;
#define HASH_FIND 0
static void *hash_search(void *pages, ImageKey *key, int action, void *found) {
    assert(key->slot==0 && key->fork==VISIBILITYMAP_FORKNUM && key->block==0);
    return pages;
}
static void smgrread(void *smgr, int fork, int block, char *out) {
    assert(fork==VISIBILITYMAP_FORKNUM && block==0);
    memcpy(out,disk,BLCKSZ); reads++;
}
static bool admitted(ImageProof *proof, int fork) {
    int i=0; void *smgr=NULL;
    for (int once=0; once<1; once++) {
"""
cases = """
        return false;
    }
    return true;
}
int main(void) {
    ImageProof proof={0};
    proof.own=&proof;
    proof.actual[0][VISIBILITYMAP_FORKNUM]=1;
    assert(admitted(&proof,VISIBILITYMAP_FORKNUM) && proof.zero_holes==1 && reads==1);
    for (int i=0;i<BLCKSZ;i++) {
        disk[i]=1;
        assert(!admitted(&proof,VISIBILITYMAP_FORKNUM));
        disk[i]=0;
    }
    int prior=reads;
    proof.pages=&proof;
    assert(!admitted(&proof,VISIBILITYMAP_FORKNUM));
    proof.pages=NULL;proof.own=NULL;
    assert(!admitted(&proof,VISIBILITYMAP_FORKNUM));
    proof.own=&proof; proof.local.rels[0].role=SHARD_REL_INDEX;
    assert(!admitted(&proof,VISIBILITYMAP_FORKNUM));
    proof.local.rels[0].role=SHARD_REL_MAIN;
    for (int fork=0;fork<=INIT_FORKNUM;fork++) {
        proof.actual[0][fork]=1;
        if (fork!=VISIBILITYMAP_FORKNUM) assert(!admitted(&proof,fork));
    }
    proof.actual[0][VISIBILITYMAP_FORKNUM]=2;
    assert(!admitted(&proof,VISIBILITYMAP_FORKNUM));
    proof.historical[0][VISIBILITYMAP_FORKNUM]=1;
    assert(!admitted(&proof,VISIBILITYMAP_FORKNUM));
    assert(reads==prior && proof.zero_holes==1);
}
"""
with tempfile.TemporaryDirectory() as work:
    folder = Path(work)
    (folder / 'case.c').write_text(setup + branch + cases)
    subprocess.run(['cc', '-std=c99', '-O2', str(folder / 'case.c'), '-o', str(folder / 'case')], check=True)
    subprocess.run([str(folder / 'case')], check=True)
print('PASS exact unlogged empty VM, every nonzero byte, fork, role, length, history and former-writer scope')
