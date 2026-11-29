"""Compile the replay planner and check read boundaries independently of I/O."""
from pathlib import Path
import re
import subprocess
import tempfile

src = (Path(__file__).resolve().parents[1] / "src/replay/shard_replay.c").read_text()
planner = re.search(r"static size_t\nReplayContiguousBytes\(.*?\n\}", src, re.S).group()
program = r"""
#include <assert.h>
#include <stdint.h>
#include <stddef.h>
#include <sys/types.h>
#define PARTWAL_FLAG_DTX 8
typedef struct { uint32_t data_len; unsigned char flags; char pad[35]; } PartWALRecord;
typedef struct { PartWALRecord hdr; off_t off; int file_idx; } ParwalIndexEnt;
typedef struct { ParwalIndexEnt *ents; int nents; } ParwalIndex;
_Static_assert(sizeof(PartWALRecord) == 40, "wire header");
""" + planner + r"""
int main(void)
{
    ParwalIndexEnt entries[] = {
        {{1, 8, {0}}, 20, 1}, {{2, 8, {0}}, 61, 1}, {{0, 8, {0}}, 103, 1}
    };
    ParwalIndex idx = {entries, 3};
    assert(ReplayContiguousBytes(&idx, 0, 123) == 123);
    assert(ReplayContiguousBytes(&idx, 0, 122) == 83);
    assert(ReplayContiguousBytes(&idx, 1, 82) == 82);
    assert(ReplayContiguousBytes(&idx, 2, 39) == 0);
    entries[1].hdr.flags = 4;
    assert(ReplayContiguousBytes(&idx, 0, 8192) == 41);
    assert(ReplayContiguousBytes(&idx, 1, 8192) == 0);
    entries[1].hdr.flags = 8;
    entries[1].file_idx = 2;
    assert(ReplayContiguousBytes(&idx, 0, 8192) == 41);
    entries[1].file_idx = 1;
    entries[1].off++;
    assert(ReplayContiguousBytes(&idx, 0, 8192) == 41);
    entries[1].off--;
    entries[1].hdr.data_len = UINT32_MAX;
    assert(ReplayContiguousBytes(&idx, 0, 8192) == 41);
    assert(ReplayContiguousBytes(&idx, 1, 8192) == 0);
    return 0;
}
"""
with tempfile.TemporaryDirectory() as name:
    tmp = Path(name)
    (tmp / "test.c").write_text(program)
    subprocess.run(["cc", "-std=c11", "-Wall", "-Wextra", "-Werror", str(tmp / "test.c"),
                    "-o", str(tmp / "test")], check=True)
    subprocess.run([str(tmp / "test")], check=True)
