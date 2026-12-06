"""Check the former writer's native abort identity using the production GXID types."""
import os
import re
import subprocess
import tempfile
from pathlib import Path

root = Path(__file__).resolve().parents[1]
source = (root / "src/wal/partwal_sync.c").read_text()
function = re.search(r"static bool\noriginal_abort_transaction_id\(.*?\n\}", source, re.S)
assert function

program = r"""
#include "postgres.h"
#include "access/transam.h"
#include "global_mvcc.h"
""" + function.group() + r"""
int main(void)
{
    FullTransactionId next = FullTransactionIdFromEpochAndXid(0, 1100);
    GlobalTransactionId writer = MakeGlobalXid(4, 972);
    TransactionId xid = 0;

    if (!original_abort_transaction_id(writer, 4, next, &xid) || xid != 972)
        return 1;
    for (int bit = 32; bit < GXID_XID_BITS; bit++)
    {
        xid = InvalidTransactionId;
        if (original_abort_transaction_id(writer | (UINT64CONST(1) << bit), 4, next, &xid) ||
            xid != InvalidTransactionId)
            return 2;
    }
    if (original_abort_transaction_id(writer, 3, next, &xid) ||
        original_abort_transaction_id(writer, 4, FullTransactionIdFromEpochAndXid(1, 1100), &xid) ||
        original_abort_transaction_id(writer, 4, FullTransactionIdFromEpochAndXid(0, 972), &xid) ||
        original_abort_transaction_id(MakeGlobalXid(4, FrozenTransactionId), 4, next, &xid))
        return 3;
    return 0;
}
"""
config = os.environ.get("PG_CONFIG", "pg_config")
headers = subprocess.check_output([config, "--includedir-server"], text=True).strip()
with tempfile.TemporaryDirectory() as tmp:
    directory = Path(tmp)
    cfile = directory / "identity.c"
    binary = directory / "identity"
    cfile.write_text(program)
    subprocess.run(["cc", "-std=gnu11", "-I" + headers, "-I" + str(root / "include"),
                    str(cfile), "-o", str(binary)], check=True)
    subprocess.run([str(binary)], check=True)
print("PASS exact transport writer, source, full-xid epoch, allocation and special-xid checks")
