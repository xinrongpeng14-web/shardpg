"""Round-trip physical HOT endpoints across the PostgreSQL WAL page and segment headers."""
import os
import re
import subprocess
import tempfile
from pathlib import Path

root = Path(__file__).resolve().parents[1]
source = (root / "src/wal/partwal_sync.c").read_text()
function = re.search(r"static XLogRecPtr\noriginal_hot_start\(.*?\n\}", source, re.S)
assert function

program = r"""
#include "postgres.h"
#include "access/xlog_internal.h"

int wal_segment_size = 16 * 1024 * 1024;
""" + function.group() + r"""

/* Write forward over the header that PG inserts on every continuation page. */
static XLogRecPtr
end_of_record(XLogRecPtr position, uint32 bytes)
{
    while (bytes > 0)
    {
        if (position % XLOG_BLCKSZ == 0)
            position += position % wal_segment_size ? SizeOfXLogShortPHD : SizeOfXLogLongPHD;
        uint32 copied = Min(bytes, XLOG_BLCKSZ - position % XLOG_BLCKSZ);
        position += copied;
        bytes -= copied;
    }
    return MAXALIGN(position);
}

int
main(void)
{
    for (int p = -1; p <= 1; p++)
    {
        XLogRecPtr page = wal_segment_size + p * XLOG_BLCKSZ;
        uint32 header = page % wal_segment_size ? SizeOfXLogShortPHD : SizeOfXLogLongPHD;
        for (unsigned offset = header; offset < XLOG_BLCKSZ; offset += MAXIMUM_ALIGNOF)
        {
            for (unsigned len = SizeOfXLogRecord; len <= XLOG_BLCKSZ; len += 7)
            {
                XLogRecPtr start = page + offset;
                if (original_hot_start(end_of_record(start, len), len) != start)
                    return 1;
            }
        }
    }
    /* Source 2, xid 1295, original HOT with a full page image. */
    if (original_hot_start(0x05056258,3837) != 0x05055340)
        return 2;
    return original_hot_start(wal_segment_size + MAXIMUM_ALIGNOF,64) != InvalidXLogRecPtr;
}
"""
headers = subprocess.check_output([os.environ.get("PG_CONFIG", "pg_config"), "--includedir-server"],
                                  text=True).strip()
with tempfile.TemporaryDirectory() as tmp:
    cfile = Path(tmp) / "origin.c"
    binary = Path(tmp) / "origin"
    cfile.write_text(program)
    subprocess.run(["cc", "-std=gnu11", "-O2", "-I"+headers, str(cfile), "-o", str(binary)], check=True)
    subprocess.run([str(binary)], check=True)
print("PASS original HOT endpoints across aligned page ends, short headers and long segment headers")
