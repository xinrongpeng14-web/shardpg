#!/usr/bin/env python3
"""Exercise the production driver's numeric GID parser at integer boundaries."""
from pathlib import Path
import subprocess
import tempfile

source = (Path(__file__).resolve().parents[1] / "src/dtx/dtx_coordinator.c").read_text()
start = source.index("static bool\ndriver_gid_number(")
end = source.index("\nbool\nDtxDriverSealEnter(", start)
helper = source[start:end]
harness = r'''
#include <assert.h>
#include <stdbool.h>
#include <stdint.h>
typedef uint64_t uint64;
''' + helper + r'''
static void check(const char *s, uint64 limit, bool expected, uint64 number, char suffix) {
    const char *p = s;
    uint64 value = 0;
    bool ok = driver_gid_number(&p, limit, &value);
    assert(ok == expected);
    if (ok) { assert(value == number); assert(*p == suffix); }
}
int main(void) {
    check("0_", INT64_MAX, true, 0, '_');
    check("9223372036854775807_", INT64_MAX, true, INT64_MAX, '_');
    check("9223372036854775808_", INT64_MAX, false, 0, 0);
    check("18446744073709551615", UINT64_MAX, true, UINT64_MAX, '\0');
    check("18446744073709551616", UINT64_MAX, false, 0, 0);
    check("9999999999999999999999999999999999999999", UINT64_MAX, false, 0, 0);
    check("01_", INT64_MAX, false, 0, 0);
    check("-1_", INT64_MAX, false, 0, 0);
    check("+1_", INT64_MAX, false, 0, 0);
    check("_", INT64_MAX, false, 0, 0);
    return 0;
}
'''
with tempfile.TemporaryDirectory(prefix="driver-gid-") as tmp:
    path = Path(tmp)
    (path / "test.c").write_text(harness)
    subprocess.run(["cc", "-std=c11", "-Wall", "-Wextra", "-Werror",
                    str(path / "test.c"), "-o", str(path / "test")], check=True)
    subprocess.run([str(path / "test")], check=True)
print("driver GID numeric bounds passed")
