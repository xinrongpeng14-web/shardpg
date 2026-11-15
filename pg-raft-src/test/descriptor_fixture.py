"""Dependencies for fixtures extracting the production RLE1 codec."""

def include_descriptor_parser(extract, source):
    emitted = False

    def wrapped(name, result):
        nonlocal emitted
        body = extract(name, result)
        if name == 'data_entry_size_matches_hex':
            # The stricter decoder checks descriptor length directly; some
            # legacy fixtures still extract this helper for other test paths.
            body = body.replace('static bool', 'static bool __attribute__((unused))', 1)
        if name not in ('raft_journal_encode', 'raft_journal_decode') or emitted:
            return body
        emitted = True
        start = source.index('typedef struct DataPhysicalDescriptor\n')
        end = source.index('\n/* An existing descriptor is never ACK proof', start)
        prefix = r'''
#include <stdint.h>
#include <stdbool.h>
#include <string.h>
#include <ctype.h>
typedef uint8_t uint8;
#ifndef PG_INT64_MAX
#define PG_INT64_MAX INT64_MAX
#endif
#ifndef PARTWAL_FLAG_DATA
#define PARTWAL_FLAG_DATA 1
#endif
#ifndef PARTWAL_FLAG_CTRL
#define PARTWAL_FLAG_CTRL 4
#endif
#ifndef PARTWAL_FLAG_DTX
#define PARTWAL_FLAG_DTX 8
#endif
'''
        return prefix + source[start:end] + '\n' + body
    return wrapped
