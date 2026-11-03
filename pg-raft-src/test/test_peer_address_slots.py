#!/usr/bin/env python3
"""Exercise runtime slot merge against stale/disordered backend observations.

This tests the actual merge function, not process synchronization or Raft.
"""
from pathlib import Path
import re
import subprocess
import tempfile

root = Path(__file__).resolve().parents[1]
source = (root / 'src/raft_consensus.c').read_text()
merge = re.search(r'static bool\s+raft_peer_book_merge\([^)]*\)\s*\{.*?\n\}', source, re.S)
assert merge
code = r'''
#include <assert.h>
#include <stdbool.h>
#include <string.h>
#define RAFT_MAX_PEERS 5
typedef struct { int node_id; char host[256]; int port; } RaftPeer;
''' + merge.group(0) + r'''
int main(void) {
    RaftPeer book[5] = {0}, saved[5], first[] = {{1,"localhost",1001},{2,"localhost",1002}};
    RaftPeer next[] = {{51,"localhost",1051},{1,"localhost",1001}};
    RaftPeer stale[] = {{2,"localhost",1002},{49,"localhost",1049},{51,"localhost",1051}};
    RaftPeer collision[] = {{47,"localhost",1047},{1,"localhost",6666}};
    int n=0;
    assert(raft_peer_book_merge(book,&n,first,2) && n==2);
    assert(raft_peer_book_merge(book,&n,next,2) && n==3);
    assert(raft_peer_book_merge(book,&n,stale,3) && n==4);
    assert(book[0].node_id==1 && book[1].node_id==2 && book[2].node_id==51 && book[3].node_id==49);
    memcpy(saved,book,sizeof book);
    assert(raft_peer_book_merge(book,&n,first,2) && n==4 && !memcmp(book,saved,sizeof book));
    assert(!raft_peer_book_merge(book,&n,collision,2) && n==4 && !memcmp(book,saved,sizeof book));
    collision[1].node_id=50;collision[1].port=1001;
    assert(!raft_peer_book_merge(book,&n,collision,2) && n==4 && !memcmp(book,saved,sizeof book));
    collision[1].port=1050;
    assert(!raft_peer_book_merge(book,&n,collision,2) && n==4 && !memcmp(book,saved,sizeof book));
    assert(raft_peer_book_merge(book,&n,collision,1) && n==5 && book[4].node_id==47);
    return 0;
}
'''
with tempfile.TemporaryDirectory() as directory:
    path = Path(directory)
    (path / 'test.c').write_text(code)
    subprocess.run(['cc', '-Wall', '-Wextra', '-Werror', str(path / 'test.c'), '-o', str(path / 'test')], check=True)
    subprocess.run([str(path / 'test')], check=True)
print('shared address slot merge preserves ACK bindings; conflict/capacity failures are atomic')
