/* Physical event log for Raft descriptors, commits, truncation, and snapshots. */
#define _GNU_SOURCE
#define _FILE_OFFSET_BITS 64
#include "raft_durable_log.h"

#include <errno.h>
#include <fcntl.h>
#include <limits.h>
#include <stdbool.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/file.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <unistd.h>

#define RDL_V3_HEADER 52U
#define RDL_V4_HEADER 64U
#define RDL_REC_HEADER 44U
#define RDL_MAGIC UINT32_C(0x314c4452)
#define RDL_CONTROL_VERSION UINT32_C(3)
#define RDL_DATA_VERSION UINT32_C(4)
#define RDL_MAX_PAYLOAD (16U * 1024U * 1024U)
#define RDL_APPEND UINT32_C(1)
#define RDL_TRUNCATE UINT32_C(2)
#define RDL_COMMIT UINT32_C(3)
#define RDL_SNAPSHOT UINT32_C(4)
#define RDL_CHECKPOINT UINT32_C(5)
#define RDL_CONFIG_SNAPSHOT UINT32_C(6)
#define RDL_INITIAL_CONTEXT UINT32_C(7)
#define RDL_LOCAL_INGRESS UINT32_C(8)
#define RDL_RESOLVE_INGRESS UINT32_C(9)
#define RDL_FOLLOWER_APPEND UINT32_C(10)
#define RDL_FOLLOWER_RESOLVE UINT32_C(11)
#define RDL_FOLLOWER_IMAGE UINT32_C(12)
#define RDL_FOLLOWER_ABANDON UINT32_C(13)
#define RDL_FOLLOWER_CONFLICT_COMPLETE UINT32_C(14)
#define RDL_CAPABILITIES UINT32_C(15)
#define RDL_CONTROL_STATE_IMAGE UINT32_C(16)
#define RDL_FOLLOWER_PROOF_BYTES 108U
#define RDL_FOLLOWER_INGRESS_HEADER 20U
#define RDL_CONFIG_MAX 4096U
#define RDL_CHECKPOINT_EVENTS UINT64_C(256)

typedef struct RdlEntry
{
    uint64_t term;
    size_t len;
    unsigned char *payload;
} RdlEntry;

typedef struct RdlIngress
{
    uint64_t plsn;
    uint64_t term;
    size_t len;
    unsigned char *payload;
} RdlIngress;

typedef struct RdlFollowerConflict
{
    uint64_t plsn;
    uint64_t term;
    unsigned char proof[RDL_FOLLOWER_PROOF_BYTES];
} RdlFollowerConflict;

struct RaftDurableLog
{
    int fd;
    int lock_fd;
    int dir_fd;
    bool poisoned;
    bool reuse_ready, reuse_invalidated;
    pid_t reuse_pid;
    struct stat reuse_data, reuse_manifest;
    char *dir_path;
    char *filename;
    char lock_name[64];
    RdlIdentity identity;
    uint32_t version;
    size_t header_size;
    uint64_t next_seq;
    uint64_t capabilities;
    uint64_t events_since_checkpoint;
    uint64_t checkpoint_base;
    uint64_t base;
    uint64_t base_term;
    uint64_t last;
    uint64_t committed;
    unsigned char *snapshot;
    size_t snapshot_len;
    bool control_state_image;
    uint64_t config_index;
    uint64_t config_term;
    unsigned char *config_snapshot;
    size_t config_len;
    unsigned char *initial_context;
    size_t initial_context_len;
    off_t offset;
    size_t capacity;
    RdlEntry *entries;
    RdlIngress *ingress;
    size_t ingress_count;
    size_t ingress_capacity;
    RdlFollowerConflict *follower_conflicts;
    size_t follower_conflict_count;
    size_t follower_conflict_capacity;
};

static void
put32(unsigned char *p, uint32_t v)
{
    unsigned i;
    for (i = 0; i < 4; i++) p[i] = (unsigned char) (v >> (8 * i));
}

static void
put64(unsigned char *p, uint64_t v)
{
    unsigned i;
    for (i = 0; i < 8; i++) p[i] = (unsigned char) (v >> (8 * i));
}

static uint32_t
get32(const unsigned char *p)
{
    uint32_t v = 0;
    unsigned i;
    for (i = 0; i < 4; i++) v |= (uint32_t) p[i] << (8 * i);
    return v;
}

static uint64_t
get64(const unsigned char *p)
{
    uint64_t v = 0;
    unsigned i;
    for (i = 0; i < 8; i++) v |= (uint64_t) p[i] << (8 * i);
    return v;
}

/* FGI1 is reserved for a follower descriptor atomically persisted with its
 * physical recovery obligation. The full descriptor survives truncation. */
static bool
follower_ingress(const RdlIngress *ingress)
{
    return ingress->len >= RDL_FOLLOWER_INGRESS_HEADER &&
           memcmp(ingress->payload, "FGI1", 4) == 0;
}

static size_t
rdl_event_limit(uint32_t type)
{
    if (type == RDL_FOLLOWER_APPEND)
        return (size_t) RDL_MAX_PAYLOAD + 8;
    if (type == RDL_FOLLOWER_IMAGE)
        return (size_t) RDL_MAX_PAYLOAD + RDL_FOLLOWER_INGRESS_HEADER;
    return RDL_MAX_PAYLOAD;
}

static unsigned char *
follower_ingress_copy(uint64_t index, uint64_t term,
                      const void *descriptor, size_t len)
{
    unsigned char *copy = malloc(RDL_FOLLOWER_INGRESS_HEADER + len);
    if (!copy) return NULL;
    memcpy(copy, "FGI1", 4);
    put64(copy + 4, index);
    put64(copy + 12, term);
    if (len) memcpy(copy + RDL_FOLLOWER_INGRESS_HEADER, descriptor, len);
    return copy;
}

/* CRC-32/IEEE over every retained byte. Slicing by eight preserves the
 * original polynomial, arbitrary initial state and final complement. It only
 * shortens the dependent CPU chain; full recovery and all syncs remain. */
#include "raft_crc32_tables.h"

static uint32_t
crc_step(uint32_t crc, const unsigned char *p, size_t n)
{
    while (n >= 8)
    {
        /* get32 is byte-wise little-endian, valid for unaligned buffers and
         * on big-endian hosts too. Never read beyond the supplied extent. */
        uint32_t first = crc ^ get32(p);
        crc = crc_tables[7][first & 255] ^ crc_tables[6][(first >> 8) & 255] ^
              crc_tables[5][(first >> 16) & 255] ^ crc_tables[4][first >> 24] ^
              crc_tables[3][p[4]] ^ crc_tables[2][p[5]] ^
              crc_tables[1][p[6]] ^ crc_tables[0][p[7]];
        p += 8;
        n -= 8;
    }
    while (n--)
        crc = (crc >> 8) ^ crc_tables[0][(crc ^ *p++) & 255];
    return crc;
}

static uint32_t
checksum(const unsigned char *header, size_t hlen, const unsigned char *payload, size_t len)
{
    uint32_t crc = crc_step(UINT32_MAX, header, hlen);
    if (len) crc = crc_step(crc, payload, len);
    return ~crc;
}

/* Bind every record to the file's expected logical group and incarnation.
 * CRC detects accidental cross-file substitution, not malicious alteration. */
static uint32_t
record_checksum(const RaftDurableLog *log, const unsigned char *header,
                const unsigned char *payload, size_t len)
{
    unsigned char identity[44] = {0};
    size_t identity_len = log->version == RDL_DATA_VERSION ? 44 : 32;
    uint32_t crc;
    memcpy(identity, log->identity.cluster_uuid, 16);
    put64(identity + 16, log->identity.group);
    put64(identity + 24, log->identity.generation);
    if (log->version == RDL_DATA_VERSION)
    {
        put32(identity + 32, log->identity.node_id);
        put64(identity + 36, log->identity.local_incarnation);
    }
    crc = crc_step(UINT32_MAX, identity, identity_len);
    crc = crc_step(crc, header, 40);
    if (len) crc = crc_step(crc, payload, len);
    return ~crc;
}

/* Rewriting a large live suffix after every 256 appends would amplify I/O
 * without reducing recovery work. Rotate only when superseded events have
 * accumulated, and make the threshold proportional to retained history. */
static bool
checkpoint_due(const RaftDurableLog *log)
{
    uint64_t live = log->last - log->base;
    uint64_t minimal, events, obsolete;

    if (log->events_since_checkpoint < RDL_CHECKPOINT_EVENTS ||
        live > UINT64_MAX - 6 || log->ingress_count > UINT64_MAX - live - 6)
        return false;
    minimal = live + (log->base > 0 ? 1 : 0) +
              (log->committed > log->base ? 1 : 0) +
              (log->config_index > 0 ? 1 : 0) + 1;
    minimal += log->initial_context_len > 0 ? 1 : 0;
    minimal += log->capabilities != 0 ? 1 : 0;
    minimal += log->ingress_count;
    events = log->next_seq - 1;
    obsolete = events > minimal ? events - minimal : 0;
    return obsolete >= RDL_CHECKPOINT_EVENTS && obsolete >= live / 2;
}

static int
read_full(int fd, void *buf, size_t len, off_t off)
{
    unsigned char *p = buf;
    while (len)
    {
        ssize_t n = pread(fd, p, len, off);
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) return -1;
        if (n == 0) { errno = EILSEQ; return -1; }
        p += n; len -= (size_t)n; off += n;
    }
    return 0;
}

static int
write_full(int fd, const void *buf, size_t len, off_t off)
{
    const unsigned char *p = buf;
    while (len)
    {
        ssize_t n = pwrite(fd, p, len, off);
        if (n < 0 && errno == EINTR) continue;
        if (n < 0) return -1;
        if (n == 0) { errno = EIO; return -1; }
        p += n; len -= (size_t)n; off += n;
    }
    return 0;
}

static int
ensure_capacity(RaftDurableLog *log, uint64_t index)
{
    size_t cap;
    RdlEntry *p;
    uint64_t slot;
    if (index <= log->base) { errno = EINVAL; return -1; }
    slot = index - log->base;
    if (slot > SIZE_MAX / sizeof(RdlEntry)) { errno = EOVERFLOW; return -1; }
    if (slot <= log->capacity) return 0;
    cap = log->capacity ? log->capacity : 16;
    while (cap < slot)
    {
        if (cap > SIZE_MAX / 2) { errno = EOVERFLOW; return -1; }
        cap *= 2;
    }
    if (cap > SIZE_MAX / sizeof(RdlEntry)) { errno = EOVERFLOW; return -1; }
    p = realloc(log->entries, cap * sizeof(*p));
    if (!p) return -1;
    memset(p + log->capacity, 0, (cap - log->capacity) * sizeof(*p));
    log->entries = p;
    log->capacity = cap;
    return 0;
}

static void
free_entries_after(RaftDurableLog *log, uint64_t index)
{
    while (log->last > index)
    {
        RdlEntry *e = &log->entries[log->last - log->base - 1];
        free(e->payload);
        memset(e, 0, sizeof(*e));
        log->last--;
    }
}

static size_t
ingress_position(const RaftDurableLog *log, uint64_t plsn)
{
    size_t lo = 0, hi = log->ingress_count;
    while (lo < hi)
    {
        size_t mid = lo + (hi - lo) / 2;
        if (log->ingress[mid].plsn < plsn) lo = mid + 1;
        else hi = mid;
    }
    return lo;
}

static int
ingress_reserve(RaftDurableLog *log)
{
    size_t cap;
    RdlIngress *p;
    if (log->ingress_count < log->ingress_capacity) return 0;
    if (log->ingress_capacity > SIZE_MAX / 2 / sizeof(*p))
    { errno = EOVERFLOW; return -1; }
    cap = log->ingress_capacity ? log->ingress_capacity * 2 : 16;
    p = realloc(log->ingress, cap * sizeof(*p));
    if (!p) return -1;
    log->ingress = p;
    log->ingress_capacity = cap;
    return 0;
}

static void
ingress_insert_owned(RaftDurableLog *log, size_t at, uint64_t plsn,
                       uint64_t term, unsigned char *payload, size_t len)
{
    memmove(log->ingress + at + 1, log->ingress + at,
            (log->ingress_count - at) * sizeof(*log->ingress));
    log->ingress[at] = (RdlIngress){plsn, term, len, payload};
    log->ingress_count++;
}

static void
ingress_remove(RaftDurableLog *log, size_t at)
{
    free(log->ingress[at].payload);
    memmove(log->ingress + at, log->ingress + at + 1,
            (log->ingress_count - at - 1) * sizeof(*log->ingress));
    log->ingress_count--;
}

void
rdl_close(RaftDurableLog *log)
{
    size_t i;
    if (!log) return;
    free_entries_after(log, log->base);
    free(log->entries);
    free(log->snapshot);
    free(log->config_snapshot);
    free(log->initial_context);
    for (i = 0; i < log->ingress_count; i++) free(log->ingress[i].payload);
    free(log->ingress);
    free(log->follower_conflicts);
    if (log->fd >= 0) close(log->fd);
    if (log->lock_fd >= 0) close(log->lock_fd);
    if (log->dir_fd >= 0) close(log->dir_fd);
    free(log->dir_path);
    free(log->filename);
    free(log);
}

static int
follower_conflict_reserve(RaftDurableLog *log)
{
    size_t cap;
    RdlFollowerConflict *p;
    if (log->follower_conflict_count < log->follower_conflict_capacity) return 0;
    if (log->follower_conflict_capacity > SIZE_MAX / 2 / sizeof(*p))
    { errno = EOVERFLOW; return -1; }
    cap = log->follower_conflict_capacity ? log->follower_conflict_capacity * 2 : 8;
    p = realloc(log->follower_conflicts, cap * sizeof(*p));
    if (!p) return -1;
    log->follower_conflicts = p; log->follower_conflict_capacity = cap;
    return 0;
}

static void
follower_conflict_add(RaftDurableLog *log, uint64_t plsn, uint64_t term,
                      const unsigned char *proof)
{
    RdlFollowerConflict *p = &log->follower_conflicts[log->follower_conflict_count++];
    p->plsn = plsn; p->term = term; memcpy(p->proof, proof, sizeof(p->proof));
}

static size_t
follower_conflict_find(const RaftDurableLog *log, uint64_t plsn,
                       const unsigned char *proof)
{
    size_t i;
    for (i=0; i<log->follower_conflict_count; i++)
        if (log->follower_conflicts[i].plsn == plsn &&
            !memcmp(log->follower_conflicts[i].proof, proof, RDL_FOLLOWER_PROOF_BYTES))
            return i;
    return log->follower_conflict_count;
}

static void
follower_conflict_remove(RaftDurableLog *log, size_t at)
{
    memmove(log->follower_conflicts + at, log->follower_conflicts + at + 1,
            (log->follower_conflict_count - at - 1) * sizeof(*log->follower_conflicts));
    log->follower_conflict_count--;
}

static bool
follower_barrier_covers(const RaftDurableLog *log, uint64_t index)
{
    size_t i;
    for (i=0; i<log->ingress_count; i++)
        if (follower_ingress(&log->ingress[i]) &&
            get64(log->ingress[i].payload+4) <= index)
            return true;
    for (i=0; i<log->follower_conflict_count; i++)
        if (get64(log->follower_conflicts[i].proof+56) <= index)
            return true;
    return false;
}

/* The external caller must prove the persisted PENDING PartWAL stage and
 * physical truncate before entering this storage-only identity check. */
static void
encode_follower_proof(unsigned char out[RDL_FOLLOWER_PROOF_BYTES],
                      const RdlFollowerConflictProof *p)
{
    memcpy(out, p->cluster_uuid, 16);
    put64(out+16,p->group); put64(out+24,p->generation);
    put64(out+32,p->local_incarnation); put64(out+40,p->system_identifier);
    put32(out+48,p->node_id); put32(out+52,p->partition_oid);
    put64(out+56,p->conflict_index); put64(out+64,p->keep_plsn);
    put64(out+72,p->old_term); put64(out+80,p->replacement_term);
    put64(out+88,p->entry_index); put64(out+96,p->entry_term);
    put32(out+104,p->stage);
}

static void
decode_follower_proof(const unsigned char in[RDL_FOLLOWER_PROOF_BYTES],
                      RdlFollowerConflictProof *p)
{
    memset(p,0,sizeof(*p)); memcpy(p->cluster_uuid,in,16);
    p->group=get64(in+16); p->generation=get64(in+24);
    p->local_incarnation=get64(in+32); p->system_identifier=get64(in+40);
    p->node_id=get32(in+48); p->partition_oid=get32(in+52);
    p->conflict_index=get64(in+56); p->keep_plsn=get64(in+64);
    p->old_term=get64(in+72); p->replacement_term=get64(in+80);
    p->entry_index=get64(in+88); p->entry_term=get64(in+96);
    p->stage=get32(in+104);
}

static bool
follower_abandon_valid(RaftDurableLog *log, const RdlIngress *intent,
                       const unsigned char *proof, size_t proof_len)
{
    uint64_t conflict, keep, old_term, replacement, index, term;
    RdlEntry *current;
    if (!proof || proof_len != RDL_FOLLOWER_PROOF_BYTES || !follower_ingress(intent) ||
        memcmp(proof, log->identity.cluster_uuid, 16) ||
        get64(proof+16) != log->identity.group ||
        get64(proof+24) != log->identity.generation ||
        get64(proof+32) != log->identity.local_incarnation ||
        !get64(proof+40) || get32(proof+48) != log->identity.node_id ||
        !get32(proof+52) || get32(proof+104) != 1)
        return false;
    conflict=get64(proof+56); keep=get64(proof+64);
    old_term=get64(proof+72); replacement=get64(proof+80);
    index=get64(proof+88); term=get64(proof+96);
    if (!conflict || !old_term || !replacement || replacement == old_term ||
        conflict > index || keep >= intent->plsn ||
        index != get64(intent->payload+4) || term != intent->term ||
        term != get64(intent->payload+12) || log->committed >= conflict ||
        (index == conflict && term != old_term))
        return false;
    /* Old descriptor must no longer be the current RDL entry. A same-term
     * mismatch is corruption, not authority to discard it. */
    if (index <= log->base) return false;
    if (index <= log->last)
    {
        current=&log->entries[index-log->base-1];
        if (current->term < replacement || current->term == term)
            return false;
        if (index == conflict && current->term != replacement)
            return false;
    }
    return true;
}

/* Discarding an uncommitted suffix cannot change the term of a committed
 * entry or move the term below the committed frontier. For a local prefix
 * compaction below that frontier, the keep-tail check matches its own term. */
static bool
snapshot_preserves_committed_term(const RaftDurableLog *log, uint64_t index,
                                  uint64_t term)
{
    uint64_t committed_term;

    if (!log->committed || index < log->committed)
        return true;
    committed_term = log->committed == log->base ? log->base_term :
        log->entries[log->committed - log->base - 1].term;
    return index == log->committed ? term == committed_term : term >= committed_term;
}

static int
apply_recovered(RaftDurableLog *log, uint32_t type, uint64_t index,
                uint64_t term, unsigned char *payload, size_t len, uint32_t flags)
{
    if (type == RDL_LOCAL_INGRESS || type == RDL_RESOLVE_INGRESS)
    {
        size_t at = ingress_position(log, index);
        bool found = at < log->ingress_count && log->ingress[at].plsn == index;
        if (!log->identity.group || !index || !term || flags)
            goto corrupt;
        if (type == RDL_LOCAL_INGRESS)
        {
            if (found || !payload || !len ||
                (len >= 4 && memcmp(payload, "FGI1", 4) == 0)) goto corrupt;
            if (ingress_reserve(log) < 0) return -1;
            ingress_insert_owned(log, at, index, term, payload, len);
        }
        else
        {
            if (!found || len || log->ingress[at].term != term ||
                follower_ingress(&log->ingress[at])) goto corrupt;
            ingress_remove(log, at);
            free(payload);
        }
        return 0;
    }
    if (type == RDL_FOLLOWER_IMAGE)
    {
        size_t at = ingress_position(log, index);
        if (log->version != RDL_DATA_VERSION || !log->identity.group ||
            !index || !term || flags || !payload ||
            len <= RDL_FOLLOWER_INGRESS_HEADER ||
            len > (size_t) RDL_MAX_PAYLOAD + RDL_FOLLOWER_INGRESS_HEADER ||
            memcmp(payload, "FGI1", 4) != 0 || get64(payload + 4) == 0 ||
            get64(payload + 12) != term ||
            (at < log->ingress_count && log->ingress[at].plsn == index))
            goto corrupt;
        if (ingress_reserve(log) < 0) return -1;
        ingress_insert_owned(log, at, index, term, payload, len);
        return 0;
    }
    if (type == RDL_FOLLOWER_APPEND)
    {
        uint64_t plsn;
        size_t at, desc_len;
        unsigned char *desc, *intent;
        RdlEntry *entry;
        if (log->version != RDL_DATA_VERSION || !log->identity.group || flags ||
            len <= 8 || len - 8 > RDL_MAX_PAYLOAD || !payload ||
            log->last == UINT64_MAX || index != log->last + 1 || !term ||
            (log->last && term < (log->last == log->base ? log->base_term :
                                  log->entries[log->last - log->base - 1].term)))
            goto corrupt;
        plsn = get64(payload);
        at = ingress_position(log, plsn);
        if (!plsn || (at < log->ingress_count && log->ingress[at].plsn == plsn))
            goto corrupt;
        desc_len = len - 8;
        desc = malloc(desc_len);
        intent = follower_ingress_copy(index, term, payload + 8, desc_len);
        if (!desc || !intent) { free(desc); free(intent); return -1; }
        memcpy(desc, payload + 8, desc_len);
        if (ensure_capacity(log, index) < 0 || ingress_reserve(log) < 0)
        { free(desc); free(intent); return -1; }
        entry = &log->entries[index - log->base - 1];
        entry->term = term; entry->len = desc_len; entry->payload = desc;
        log->last = index;
        ingress_insert_owned(log, at, plsn, term, intent,
                             RDL_FOLLOWER_INGRESS_HEADER + desc_len);
        free(payload);
        return 0;
    }
    if (type == RDL_FOLLOWER_ABANDON)
    {
        size_t at = ingress_position(log, index);
        if (flags || !index || !term || at == log->ingress_count ||
            log->ingress[at].plsn != index || log->ingress[at].term != term ||
            !follower_abandon_valid(log, &log->ingress[at], payload, len))
            goto corrupt;
        if (follower_conflict_reserve(log) < 0) return -1;
        follower_conflict_add(log, index, term, payload);
        ingress_remove(log, at);
        free(payload);
        return 0;
    }
    if (type == RDL_FOLLOWER_CONFLICT_COMPLETE)
    {
        size_t at;
        uint64_t final_plsn, conflict_index, replacement;
        RdlEntry *entry;
        if (flags || !index || !term || !payload ||
            len != RDL_FOLLOWER_PROOF_BYTES + 8)
            goto corrupt;
        at = follower_conflict_find(log, index, payload);
        conflict_index = get64(payload + 56); replacement = get64(payload + 80);
        final_plsn = get64(payload + RDL_FOLLOWER_PROOF_BYTES);
        if (at == log->follower_conflict_count ||
            log->follower_conflicts[at].term != term ||
            final_plsn < get64(payload + 64) || conflict_index <= log->base)
            goto corrupt;
        if (conflict_index > log->last)
        {
            /* A durable cut with no replacement can finish at keep; this
             * lets recovery proceed even if the original leader vanished. */
            if (log->last != conflict_index - 1 || final_plsn != get64(payload + 64))
                goto corrupt;
        }
        else
        {
            entry = &log->entries[conflict_index - log->base - 1];
            if (entry->term != replacement) goto corrupt;
        }
        follower_conflict_remove(log, at);
        free(payload);
        return 0;
    }
    if (type == RDL_FOLLOWER_RESOLVE)
    {
        size_t at = ingress_position(log, index);
        uint64_t entry_index;
        RdlIngress *intent;
        RdlEntry *entry;
        if (flags || len != 8 || !payload || !index || !term ||
            at == log->ingress_count || log->ingress[at].plsn != index)
            goto corrupt;
        intent = &log->ingress[at];
        entry_index = get64(payload);
        if (!follower_ingress(intent) || intent->term != term ||
            get64(intent->payload + 4) != entry_index ||
            get64(intent->payload + 12) != term ||
            entry_index <= log->base || entry_index > log->last)
            goto corrupt;
        entry = &log->entries[entry_index - log->base - 1];
        if (entry->term != term || entry->len != intent->len - RDL_FOLLOWER_INGRESS_HEADER ||
            memcmp(entry->payload, intent->payload + RDL_FOLLOWER_INGRESS_HEADER, entry->len))
            goto corrupt;
        ingress_remove(log, at);
        free(payload);
        return 0;
    }
    if (type == RDL_CAPABILITIES)
    {
        uint64_t caps;
        if (index || term || flags || len != 8 || !payload ||
            log->capabilities || log->base || log->last || log->committed)
            goto corrupt;
        caps = get64(payload);
        if ((log->identity.group == 0 &&
             (log->version != RDL_CONTROL_VERSION || !caps ||
              (caps & ~(RDL_CAP_CONTROL_ANCHOR | RDL_CAP_CONTROL_DB_BIND |
                         RDL_CAP_CONTROL_AUTH)))) ||
            (log->identity.group != 0 &&
             (log->version != RDL_DATA_VERSION || !caps ||
              (caps & ~(RDL_CAP_CLEANUP_FENCE | RDL_CAP_DTX_DRIVER)))))
            goto corrupt;
        log->capabilities = caps;
        free(payload);
        return 0;
    }
    if (type == RDL_INITIAL_CONTEXT)
    {
        if (log->identity.group == 0 || index || term || flags || !len ||
            len > RDL_CONFIG_MAX || log->base || log->last || log->committed ||
            log->initial_context_len)
            goto corrupt;
        log->initial_context = payload;
        log->initial_context_len = len;
        return 0;
    }
    if (type == RDL_APPEND)
    {
        RdlEntry *e;
        if (log->last == UINT64_MAX || index != log->last + 1 || term == 0 ||
            (log->last && term < (log->last == log->base ? log->base_term :
                                  log->entries[log->last - log->base - 1].term)))
            goto corrupt;
        if (ensure_capacity(log, index) < 0) return -1;
        e = &log->entries[index - log->base - 1];
        e->term = term; e->len = len; e->payload = payload;
        log->last = index;
        return 0;
    }
    if (type == RDL_CONFIG_SNAPSHOT)
    {
        if (!index || index < log->base || index > log->committed ||
            index < log->config_index || !term || flags || !len ||
            len > RDL_CONFIG_MAX ||
            (index == log->base ? log->base_term :
             log->entries[index - log->base - 1].term) != term ||
            (index == log->config_index &&
             (term != log->config_term || len != log->config_len ||
              memcmp(payload, log->config_snapshot, len))))
            goto corrupt;
        free(log->config_snapshot);
        log->config_snapshot = payload;
        log->config_len = len;
        log->config_index = index;
        log->config_term = term;
        return 0;
    }
    if (type == RDL_SNAPSHOT || type == RDL_CONTROL_STATE_IMAGE)
    {
        size_t nretain;

        if ((type == RDL_CONTROL_STATE_IMAGE &&
             (log->identity.group || log->identity.generation != 1 || len < 40 ||
              !payload || memcmp(payload, "CIS1", 4) != 0)) ||
            (log->control_state_image && type != RDL_CONTROL_STATE_IMAGE))
            goto corrupt;
        if (log->ingress_count || log->follower_conflict_count || index == 0 || term == 0 || index < log->base ||
            (!flags && index < log->committed) || flags > 1 ||
            !snapshot_preserves_committed_term(log,index,term) ||
            (flags && (index > log->last ||
                       (index == log->base ? log->base_term :
                        log->entries[index - log->base - 1].term) != term)))
            goto corrupt;
        if (!flags)
            free_entries_after(log, log->base);
        if (index > log->base)
        {
            nretain = flags ? (size_t)(log->last - index) : 0;
            if (flags)
            {
                uint64_t i;
                for (i = log->base + 1; i <= index; i++)
                    free(log->entries[i - log->base - 1].payload);
                memmove(log->entries, log->entries + index - log->base,
                        nretain * sizeof(*log->entries));
                memset(log->entries + nretain, 0,
                       (log->capacity - nretain) * sizeof(*log->entries));
            }
            log->last = index + nretain;
            log->base = index;
            log->base_term = term;
            if (log->committed < index)
                log->committed = index;
        }
        else if (term != log->base_term)
            goto corrupt;
        free(log->snapshot);
        log->snapshot = payload;
        log->snapshot_len = len;
        log->control_state_image = type == RDL_CONTROL_STATE_IMAGE;
        free(log->config_snapshot);
        log->config_snapshot = NULL;
        log->config_len = 0;
        log->config_index = log->config_term = 0;
        return 0;
    }
    if (type == RDL_CHECKPOINT && len == 0 && flags == 0 &&
        !log->follower_conflict_count && index == log->last && term == log->committed)
        return 0;
    if (len || term || flags) goto corrupt;
    if (type == RDL_TRUNCATE && !log->follower_conflict_count &&
        index >= log->committed && index < log->last)
    {
        free_entries_after(log, index);
        return 0;
    }
    if (type == RDL_COMMIT && index > log->committed && index <= log->last &&
        !follower_barrier_covers(log, index))
    {
        log->committed = index;
        return 0;
    }
corrupt:
    errno = EILSEQ;
    return -1;
}

/* Recovery reads a bounded window from the locked file, never a persistent
 * memory cache. Every event still passes the same sequence, CRC, identity and
 * transition checks, and open_impl still syncs the complete recovered image
 * before exposing it. Batching reads avoids two syscalls per small descriptor
 * on every identity/ACK validation of the retained prefix. */
#define RDL_READ_WINDOW (64U * 1024U)
typedef struct RdlReadWindow
{
    off_t offset;
    size_t length;
    unsigned char bytes[RDL_READ_WINDOW];
} RdlReadWindow;

static int
read_window(int fd, off_t size, RdlReadWindow *window,
             void *buffer, size_t length, off_t offset)
{
    unsigned char *out = buffer;

    if (offset < 0 || offset > size || (uint64_t)length > (uint64_t)(size - offset))
    { errno = EILSEQ; return -1; }
    while (length)
    {
        size_t available, take;

        if (offset < window->offset ||
            (uint64_t)(offset - window->offset) >= window->length)
        {
            available = (uint64_t)(size - offset) < RDL_READ_WINDOW ?
                        (size_t)(size - offset) : RDL_READ_WINDOW;
            if (!available || read_full(fd, window->bytes, available, offset) < 0)
                return -1;
            window->offset = offset;
            window->length = available;
        }
        available = window->length - (size_t)(offset - window->offset);
        take = length < available ? length : available;
        memcpy(out, window->bytes + (offset - window->offset), take);
        out += take;
        length -= take;
        offset += (off_t)take;
    }
    return 0;
}

static int
recover_window(RaftDurableLog *log, off_t size, RdlReadWindow *window)
{
    unsigned char h[RDL_REC_HEADER];
    off_t off = (off_t) log->header_size;
    uint64_t seq = 1;
    while (off < size)
    {
        uint32_t len, type;
        unsigned char *payload = NULL;
        uint64_t index, term;
        if (size - off < (off_t)sizeof(h) || read_window(log->fd, size, window, h, sizeof(h), off) < 0)
        { errno = EILSEQ; return -1; }
        type = get32(h + 4); index = get64(h + 16); term = get64(h + 24);
        len = get32(h + 32);
        if (get32(h) != RDL_MAGIC || get64(h + 8) != seq || seq == UINT64_MAX ||
            (type == RDL_INITIAL_CONTEXT && seq != 1) ||
            (type != RDL_SNAPSHOT && type != RDL_CONTROL_STATE_IMAGE && get32(h + 36) != 0) || len > rdl_event_limit(type) ||
            size - off - (off_t)sizeof(h) < (off_t)len)
        { errno = EILSEQ; return -1; }
        if (len)
        {
            payload = malloc(len);
            if (!payload) return -1;
            if (read_window(log->fd, size, window, payload, len, off + (off_t)sizeof(h)) < 0)
            { free(payload); return -1; }
        }
        if (get32(h + 40) != record_checksum(log, h, payload, len))
        { free(payload); errno = EILSEQ; return -1; }
        if (apply_recovered(log, type, index, term, payload, len, get32(h + 36)) < 0)
        { int saved = errno; free(payload); errno = saved; return -1; }
        if (type == RDL_CHECKPOINT)
        {
            log->events_since_checkpoint = 0;
            log->checkpoint_base = log->base;
        }
        else if (log->events_since_checkpoint < UINT64_MAX)
            log->events_since_checkpoint++;
        /* APPEND, SNAPSHOT, CONFIG_SNAPSHOT and INITIAL_CONTEXT take ownership. */
        off += (off_t)sizeof(h) + (off_t)len;
        seq++;
    }
    log->next_seq = seq;
    log->offset = off;
    return 0;
}

static int
recover(RaftDurableLog *log, off_t size)
{
    RdlReadWindow *window = calloc(1, sizeof(*window));
    int result, saved;

    if (!window) return -1;
    result = recover_window(log, size, window);
    saved = errno;
    free(window);
    errno = saved;
    return result;
}

static int
same_named_inode(int dirfd, const char *name, int fd)
{
    struct stat named, held;
    if (fstat(fd, &held) < 0 || fstatat(dirfd, name, &named, AT_SYMLINK_NOFOLLOW) < 0)
        return -1;
    if (!S_ISREG(held.st_mode) || !S_ISREG(named.st_mode) ||
        held.st_nlink != 1 || named.st_nlink != 1 ||
        held.st_dev != named.st_dev || held.st_ino != named.st_ino)
    { errno = ESTALE; return -1; }
    return 0;
}

/* Called before exposing state and before and after every synced event. The
 * fixed parent directory and permanent lock manifest must not be replaced by
 * uncooperative actors; see the header's explicit threat model. */
static int
check_ownership(RaftDurableLog *log)
{
    struct stat named, held;
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (fstat(log->dir_fd, &held) < 0 || stat(log->dir_path, &named) < 0 ||
        !S_ISDIR(held.st_mode) || !S_ISDIR(named.st_mode) ||
        held.st_dev != named.st_dev || held.st_ino != named.st_ino ||
        same_named_inode(log->dir_fd, log->lock_name, log->lock_fd) < 0 ||
        same_named_inode(log->dir_fd, log->filename, log->fd) < 0)
    {
        log->poisoned = true;
        errno = ESTALE;
        return -1;
    }
    return 0;
}

/* The group-scoped manifest is permanent; its name does not depend on the
 * data-file basename or group generation. It binds one group to exactly one
 * filename/incarnation. No implicit recreate, migration or delete exists. */
static int
manifest_write(RaftDurableLog *log)
{
    unsigned char h[RDL_V4_HEADER] = {0};
    size_t len = strlen(log->filename);
    memcpy(h, log->version == RDL_DATA_VERSION ? "SRLCK004" : "SRLCK003", 8);
    put32(h + 8, log->version); put32(h + 12, (uint32_t)len);
    put64(h + 16, log->identity.group); put64(h + 24, log->identity.generation);
    memcpy(h + 32, log->identity.cluster_uuid, 16);
    if (log->version == RDL_DATA_VERSION)
    {
        put32(h + 48, log->identity.node_id);
        put64(h + 52, log->identity.local_incarnation);
    }
    put32(h + log->header_size - 4,
          checksum(h, log->header_size - 4,
                   (const unsigned char *)log->filename, len));
    if (write_full(log->lock_fd, h, log->header_size, 0) < 0 ||
        write_full(log->lock_fd, log->filename, len,
                   (off_t)log->header_size) < 0 ||
        fdatasync(log->lock_fd) < 0 || fsync(log->dir_fd) < 0)
        return -1;
    return 0;
}

static int
manifest_check(RaftDurableLog *log)
{
    unsigned char h[RDL_V4_HEADER];
    unsigned char name[NAME_MAX + 1];
    struct stat st;
    uint32_t len;
    if (fstat(log->lock_fd, &st) < 0) return -1;
    if (!S_ISREG(st.st_mode) || st.st_nlink != 1 ||
        st.st_size < (off_t)log->header_size ||
        read_full(log->lock_fd, h, log->header_size, 0) < 0)
    { errno = EILSEQ; return -1; }
    len = get32(h + 12);
    if (memcmp(h, log->version == RDL_DATA_VERSION ? "SRLCK004" : "SRLCK003", 8) ||
        get32(h + 8) != log->version ||
        len == 0 || len > NAME_MAX ||
        st.st_size != (off_t)log->header_size + (off_t)len ||
        get64(h + 16) != log->identity.group ||
        get64(h + 24) != log->identity.generation ||
        memcmp(h + 32, log->identity.cluster_uuid, 16) != 0 ||
        (log->version == RDL_DATA_VERSION &&
         (get32(h + 48) != log->identity.node_id ||
          get64(h + 52) != log->identity.local_incarnation)) ||
        strlen(log->filename) != len ||
        read_full(log->lock_fd, name, len, (off_t)log->header_size) < 0 ||
        memcmp(name, log->filename, len) ||
        get32(h + log->header_size - 4) !=
            checksum(h, log->header_size - 4, name, len))
    { errno = EILSEQ; return -1; }
    return 0;
}

static RaftDurableLog *
open_impl(const char *path, const RdlIdentity *identity,
          uint64_t required_commit_floor, bool create_new,
          bool staged_resume, bool reserve_only, int *lock_busy)
{
    unsigned char h[RDL_V4_HEADER] = {0};
    RaftDurableLog *log;
    struct stat st;
    char *path_copy = NULL, *slash, *dir;
    int saved;
    bool fresh_lock = false;
    bool short_data = false;
    bool nonzero_uuid = false;
    unsigned i;
    if (lock_busy) *lock_busy = 0;
    if (!path || !*path || !identity || identity->generation == 0 ||
        (staged_resume && (!create_new || identity->group == 0)) ||
        (identity->group == 0 &&
         (identity->node_id != 0 || identity->local_incarnation != 0)) ||
        (identity->group != 0 &&
         (identity->node_id == 0 || identity->local_incarnation == 0)))
    { errno = EINVAL; return NULL; }
    for (i = 0; i < sizeof(identity->cluster_uuid); i++)
        nonzero_uuid |= identity->cluster_uuid[i] != 0;
    if (!nonzero_uuid) { errno = EINVAL; return NULL; }
    log = calloc(1, sizeof(*log));
    if (!log) return NULL;
    log->fd = log->lock_fd = log->dir_fd = -1;
    log->identity = *identity;
    log->version = identity->group == 0 ? RDL_CONTROL_VERSION : RDL_DATA_VERSION;
    log->header_size = log->version == RDL_DATA_VERSION ?
                       RDL_V4_HEADER : RDL_V3_HEADER;
    path_copy = strdup(path);
    if (!path_copy) goto fail;
    slash = strrchr(path_copy, '/');
    log->filename = strdup(slash ? slash + 1 : path_copy);
    if (!log->filename) goto fail;
    if (!*log->filename || strlen(log->filename) > NAME_MAX ||
        !strcmp(log->filename, ".") || !strcmp(log->filename, ".."))
    { errno = EINVAL; goto fail; }
    if (!slash) dir = ".";
    else if (slash == path_copy) { slash[1] = '\0'; dir = path_copy; }
    else { *slash = '\0'; dir = path_copy; }
    log->dir_path = realpath(dir, NULL);
    if (!log->dir_path) goto fail;
    free(path_copy); path_copy = NULL;
    log->dir_fd = open(log->dir_path, O_RDONLY | O_DIRECTORY | O_CLOEXEC);
    if (log->dir_fd < 0) goto fail;
    if (snprintf(log->lock_name, sizeof(log->lock_name), ".raft-group-%016llx.lock",
                 (unsigned long long)identity->group) >= (int)sizeof(log->lock_name) ||
        !strcmp(log->filename, log->lock_name))
    { errno = EINVAL; goto fail; }

    if (reserve_only && !staged_resume)
    {
        struct stat existing_data, existing_manifest;
        /* Never create a fresh manifest around an already present data file
         * with no manifest. This is historical state, not initial evidence.
         * When both names exist we still attempt the lock below to report an
         * active reservation as busy instead of misreporting it as stale. */
        if (fstatat(log->dir_fd, log->filename, &existing_data,
                    AT_SYMLINK_NOFOLLOW) == 0)
        {
            if (fstatat(log->dir_fd, log->lock_name, &existing_manifest,
                        AT_SYMLINK_NOFOLLOW) < 0)
            {
                if (errno == ENOENT) errno = EEXIST;
                goto fail;
            }
        }
        else if (errno != ENOENT)
            goto fail;
    }

    if (staged_resume)
    {
        /* A complete file is authoritative: open and validate it. Only an
         * absent or strictly shorter-than-header file can be finished under
         * the caller's never-voted STAGING proof. */
        if (fstatat(log->dir_fd, log->filename, &st,
                    AT_SYMLINK_NOFOLLOW) == 0)
        {
            if (!S_ISREG(st.st_mode) || st.st_nlink != 1)
            { errno = EILSEQ; goto fail; }
            if (st.st_size >= (off_t) log->header_size)
                create_new = false;
            else
                short_data = true;
        }
        else if (errno != ENOENT)
            goto fail;
    }

    if (create_new)
    {
        log->lock_fd = openat(log->dir_fd, log->lock_name,
                              O_RDWR | O_CREAT | O_EXCL | O_CLOEXEC | O_NOFOLLOW, 0600);
        if (log->lock_fd >= 0) fresh_lock = true;
        else if (errno == EEXIST)
            log->lock_fd = openat(log->dir_fd, log->lock_name, O_RDWR | O_CLOEXEC | O_NOFOLLOW);
    }
    else
        log->lock_fd = openat(log->dir_fd, log->lock_name, O_RDWR | O_CLOEXEC | O_NOFOLLOW);
    if (log->lock_fd < 0) goto fail;
    if (flock(log->lock_fd, LOCK_EX | LOCK_NB) < 0)
    {
        if (lock_busy && (errno == EAGAIN || errno == EWOULDBLOCK))
            *lock_busy = 1;
        goto fail;
    }
    if (same_named_inode(log->dir_fd, log->lock_name, log->lock_fd) < 0)
        goto fail;
    if (create_new && !fresh_lock && !staged_resume)
    { errno = EEXIST; goto fail; }
    if (fresh_lock)
    {
        if (manifest_write(log) < 0) goto fail;
    }
    else if (create_new && staged_resume)
    {
        if (manifest_check(log) == 0)
        {
            if (fdatasync(log->lock_fd) < 0 || fsync(log->dir_fd) < 0)
                goto fail;
        }
        else
        {
            /* A full invalid manifest may be foreign or historically used;
             * preserve it. Only an interrupted short initial write may be
             * recreated, and only by the explicit STAGING entry point. */
            if (fstat(log->lock_fd, &st) < 0)
                goto fail;
            if (st.st_size >= (off_t)(log->header_size +
                                      strlen(log->filename)))
            { errno = EILSEQ; goto fail; }
            if (ftruncate(log->lock_fd, 0) < 0 || manifest_write(log) < 0)
                goto fail;
        }
    }
    else if (manifest_check(log) < 0 || fdatasync(log->lock_fd) < 0 || fsync(log->dir_fd) < 0)
        goto fail;

    log->fd = create_new ? openat(log->dir_fd, log->filename,
                                 O_RDWR | O_CREAT | (short_data ? 0 : O_EXCL) |
                                 O_CLOEXEC | O_NOFOLLOW, 0600)
                         : openat(log->dir_fd, log->filename, O_RDWR | O_CLOEXEC | O_NOFOLLOW);
    if (log->fd < 0) goto fail;
    if (flock(log->fd, LOCK_EX | LOCK_NB) < 0)
    {
        if (lock_busy && (errno == EAGAIN || errno == EWOULDBLOCK))
            *lock_busy = 1;
        goto fail;
    }
    if (check_ownership(log) < 0 || fstat(log->fd, &st) < 0) goto fail;
    if (reserve_only)
    {
        /* A complete journal cannot be mistaken for an initial reservation.
         * Recovery of a short inode requires separate exact STAGING proof. */
        if (!create_new || st.st_size >= (off_t)log->header_size)
        { errno = EEXIST; goto fail; }
        if (fdatasync(log->fd) < 0 || fsync(log->dir_fd) < 0 ||
            check_ownership(log) < 0)
            goto fail;
        return log;
    }
    if (create_new)
    {
        if (short_data)
        {
            if (st.st_size >= (off_t) log->header_size)
            { errno = ESTALE; goto fail; }
            if (ftruncate(log->fd, 0) < 0)
                goto fail;
        }
        memcpy(h, log->version == RDL_DATA_VERSION ? "SRLOG004" : "SRLOG003", 8);
        put32(h + 8, log->version);
        put64(h + 16, identity->group); put64(h + 24, identity->generation);
        memcpy(h + 32, identity->cluster_uuid, 16);
        if (log->version == RDL_DATA_VERSION)
        {
            put32(h + 48, identity->node_id);
            put64(h + 52, identity->local_incarnation);
        }
        put32(h + log->header_size - 4,
              checksum(h, log->header_size - 4, NULL, 0));
        if (write_full(log->fd, h, log->header_size, 0) < 0 ||
            fdatasync(log->fd) < 0 ||
            fsync(log->dir_fd) < 0) goto fail;
        st.st_size = (off_t)log->header_size;
    }
    if (st.st_size < (off_t)log->header_size ||
        read_full(log->fd, h, log->header_size, 0) < 0)
    { errno = EILSEQ; goto fail; }
    if (memcmp(h, log->version == RDL_DATA_VERSION ? "SRLOG004" : "SRLOG003", 8) ||
        get32(h + 8) != log->version ||
        get32(h + 12) != 0 || get64(h + 16) != identity->group ||
        get64(h + 24) != identity->generation ||
        memcmp(h + 32, identity->cluster_uuid, 16) != 0 ||
        (log->version == RDL_DATA_VERSION &&
         (get32(h + 48) != identity->node_id ||
          get64(h + 52) != identity->local_incarnation)) ||
        get32(h + log->header_size - 4) !=
            checksum(h, log->header_size - 4, NULL, 0))
    { errno = EILSEQ; goto fail; }
    if (recover(log, st.st_size) < 0) goto fail;
    if (log->committed < required_commit_floor) { errno = EILSEQ; goto fail; }
    /* A prior process may have written a complete event but failed fsync.
     * Its bytes can still be in page cache. Re-sync before exposing recovered
     * state or allowing an idempotent operation to report success. */
    if (fdatasync(log->fd) < 0 || fsync(log->dir_fd) < 0 || check_ownership(log) < 0)
        goto fail;
    /* A journal left idle after many events still needs bounded obsolete
     * replay on its next open. A pre-rename checkpoint failure leaves the
     * validated old file usable; a post-rename unknown outcome poisons it. */
    if (checkpoint_due(log) &&
        rdl_checkpoint(log) < 0 && log->poisoned)
        goto fail;
    return log;
fail:
    saved = errno;
    free(path_copy);
    rdl_close(log);
    errno = saved;
    return NULL;
}

struct RdlInitReservation
{
    RaftDurableLog *journal;
};

RdlInitReservation *
rdl_reserve_initial(const char *path, const RdlIdentity *identity,
                    int resume_short, int *lock_busy)
{
    RdlInitReservation *reservation;
    RaftDurableLog *journal;
    int saved;

    if (lock_busy) *lock_busy = 0;
    if ((resume_short != 0 && resume_short != 1) ||
        (resume_short && identity && identity->group == 0))
    { errno = EINVAL; return NULL; }
    reservation = calloc(1, sizeof(*reservation));
    if (!reservation) return NULL;
    journal = open_impl(path, identity, 0, true, resume_short != 0, true, lock_busy);
    if (!journal)
    {
        saved = errno;
        free(reservation);
        errno = saved;
        return NULL;
    }
    reservation->journal = journal;
    return reservation;
}

RaftDurableLog *
rdl_finish_initial(RdlInitReservation *reservation)
{
    unsigned char h[RDL_V4_HEADER] = {0};
    RaftDurableLog *log;
    struct stat st;

    if (!reservation || !(log = reservation->journal) || log->poisoned)
    { errno = EINVAL; return NULL; }
    if (check_ownership(log) < 0 || fstat(log->fd, &st) < 0)
        goto fail;
    if (st.st_size >= (off_t)log->header_size)
    { errno = EEXIST; goto fail; }
    /* Truncating an interrupted short prefix is permitted only because the
     * caller supplied independently verified exact STAGING authority. */
    if (st.st_size != 0 && ftruncate(log->fd, 0) < 0)
        goto fail;
    memcpy(h, log->version == RDL_DATA_VERSION ? "SRLOG004" : "SRLOG003", 8);
    put32(h + 8, log->version);
    put64(h + 16, log->identity.group);
    put64(h + 24, log->identity.generation);
    memcpy(h + 32, log->identity.cluster_uuid, 16);
    if (log->version == RDL_DATA_VERSION)
    {
        put32(h + 48, log->identity.node_id);
        put64(h + 52, log->identity.local_incarnation);
    }
    put32(h + log->header_size - 4,
          checksum(h, log->header_size - 4, NULL, 0));
    if (write_full(log->fd, h, log->header_size, 0) < 0 ||
        fdatasync(log->fd) < 0 || fsync(log->dir_fd) < 0 ||
        check_ownership(log) < 0 || recover(log, (off_t)log->header_size) < 0)
        goto fail;
    reservation->journal = NULL;
    free(reservation);
    return log;
fail:
    log->poisoned = true; /* outcome may be unknown; release and revalidate */
    return NULL;
}

void
rdl_release_initial(RdlInitReservation *reservation)
{
    if (!reservation) return;
    rdl_close(reservation->journal);
    free(reservation);
}

RaftDurableLog *
rdl_create(const char *path, const RdlIdentity *identity)
{
    return open_impl(path, identity, 0, true, false, false, NULL);
}

RaftDurableLog *
rdl_create_staged_resume(const char *path, const RdlIdentity *identity)
{
    return open_impl(path, identity, 0, true, true, false, NULL);
}

RaftDurableLog *
rdl_open(const char *path, const RdlIdentity *identity,
         uint64_t required_commit_floor)
{
    return open_impl(path, identity, required_commit_floor, false, false, false, NULL);
}

RaftDurableLog *
rdl_open_status(const char *path, const RdlIdentity *identity,
                uint64_t required_commit_floor, int *lock_busy)
{
    return open_impl(path, identity, required_commit_floor, false, false, false, lock_busy);
}

static bool
reuse_stat_equal(const struct stat *a, const struct stat *b)
{
    return a->st_dev == b->st_dev && a->st_ino == b->st_ino &&
        a->st_mode == b->st_mode && a->st_nlink == b->st_nlink &&
        a->st_size == b->st_size && a->st_mtim.tv_sec == b->st_mtim.tv_sec &&
        a->st_mtim.tv_nsec == b->st_mtim.tv_nsec &&
        a->st_ctim.tv_sec == b->st_ctim.tv_sec && a->st_ctim.tv_nsec == b->st_ctim.tv_nsec;
}

static bool
reuse_identity_equal(const RdlIdentity *a, const RdlIdentity *b)
{
    return a->group == b->group && a->generation == b->generation &&
        a->node_id == b->node_id && a->local_incarnation == b->local_incarnation &&
        !memcmp(a->cluster_uuid, b->cluster_uuid, sizeof(a->cluster_uuid));
}

RaftDurableLog *
rdl_reuse_open(RaftDurableLog **parked, const char *path,
               const RdlIdentity *identity, uint64_t floor, int *lock_busy)
{
    return rdl_reuse_open_checked(parked, path, identity, floor, lock_busy, NULL);
}

RaftDurableLog *
rdl_reuse_open_checked(RaftDurableLog **parked, const char *path,
                       const RdlIdentity *identity, uint64_t floor, int *lock_busy,
                       int *unchanged)
{
    RaftDurableLog *log = parked ? *parked : NULL;
    struct stat data, manifest;
    size_t dirlen = log ? strlen(log->dir_path) : 0;

    if (lock_busy) *lock_busy = 0;
    if (unchanged) *unchanged = 0;
    if (log && path && identity && log->reuse_ready && !log->poisoned &&
        log->reuse_pid == getpid() && reuse_identity_equal(&log->identity, identity) &&
        strlen(path) == dirlen + 1 + strlen(log->filename) &&
        !strncmp(path, log->dir_path, dirlen) && path[dirlen] == '/' &&
        !strcmp(path + dirlen + 1, log->filename))
    {
        /* Another backend may have changed, replaced, truncated, or failed
         * while writing this journal. Never reuse based on shared counters
         * or a SQL projection. The permanent OS lock excludes that writer
         * while every named inode/change stamp is compared with this exact
         * previously synchronized view. */
        if (flock(log->lock_fd, LOCK_EX | LOCK_NB) < 0)
        {
            int saved = errno;
            if (lock_busy && (errno == EAGAIN || errno == EWOULDBLOCK))
                *lock_busy = 1;
            if (saved != EAGAIN && saved != EWOULDBLOCK)
            {
                *parked = NULL;
                rdl_close(log);
            }
            errno = saved;
            return NULL;
        }
        if (flock(log->fd, LOCK_EX | LOCK_NB) < 0)
        {
            int saved = errno;
            if (lock_busy && (saved == EAGAIN || saved == EWOULDBLOCK))
                *lock_busy = 1;
            (void)flock(log->lock_fd, LOCK_UN);
            if (saved != EAGAIN && saved != EWOULDBLOCK)
            {
                *parked = NULL;
                rdl_close(log);
            }
            errno = saved;
            return NULL;
        }
        if (check_ownership(log) == 0 && fstat(log->fd, &data) == 0 &&
            fstat(log->lock_fd, &manifest) == 0 &&
            reuse_stat_equal(&data, &log->reuse_data) &&
            reuse_stat_equal(&manifest, &log->reuse_manifest) && log->committed >= floor)
        {
            *parked = NULL;
            log->reuse_ready = false;
            if (unchanged) *unchanged = 1;
            return log;
        }
    }
    if (parked) *parked = NULL;
    rdl_close(log);
    return rdl_open_status(path, identity, floor, lock_busy);
}

void
rdl_reuse_park(RaftDurableLog **parked, RaftDurableLog *log)
{
    rdl_reuse_park_bounded(parked, log, 1024 * 1024);
}

uint64_t
rdl_reuse_charge(const RaftDurableLog *log)
{
    uint64_t charge;
    size_t i;

    if (!log) return 0;
    if (log->poisoned || log->reuse_invalidated) return UINT64_MAX;
    charge = sizeof(*log) + strlen(log->dir_path) + 1 + strlen(log->filename) + 1 +
        log->snapshot_len + log->config_len + log->initial_context_len +
        log->capacity * sizeof(*log->entries) +
        log->ingress_capacity * sizeof(*log->ingress) +
        log->follower_conflict_capacity * sizeof(*log->follower_conflicts);
    for (i = 0; i < log->last - log->base; i++) charge += log->entries[i].len;
    for (i = 0; i < log->ingress_count; i++) charge += log->ingress[i].len;
    return charge;
}

void
rdl_reuse_park_bounded(RaftDurableLog **parked, RaftDurableLog *log,
                       uint64_t max_retained_bytes)
{
    int saved = errno;

    if (!parked || !log || log->poisoned || log->reuse_invalidated ||
        rdl_reuse_charge(log) > max_retained_bytes || check_ownership(log) < 0 ||
        fstat(log->fd, &log->reuse_data) < 0 ||
        fstat(log->lock_fd, &log->reuse_manifest) < 0 ||
        flock(log->fd, LOCK_UN) < 0 ||
        flock(log->lock_fd, LOCK_UN) < 0)
    {
        rdl_close(log);
        errno = saved;
        return;
    }
    rdl_close(*parked);
    log->reuse_pid = getpid();
    log->reuse_ready = true;
    *parked = log;
    errno = saved;
}

/* Emit an event into a private replacement image without publishing any
 * state. The caller syncs the whole image once before an atomic rename. */
static int
image_event(RaftDurableLog *log, int fd, off_t *offset, uint64_t *seq,
            uint32_t type, uint64_t index, uint64_t term,
            const unsigned char *payload, size_t len, uint32_t flags)
{
    unsigned char h[RDL_REC_HEADER] = {0};

    if (*seq == UINT64_MAX || len > rdl_event_limit(type) ||
        (uint64_t)*offset > (uint64_t)INT64_MAX - sizeof(h) - len)
    { errno = EOVERFLOW; return -1; }
    put32(h, RDL_MAGIC); put32(h + 4, type); put64(h + 8, *seq);
    put64(h + 16, index); put64(h + 24, term); put32(h + 32, (uint32_t)len);
    put32(h + 36, flags);
    put32(h + 40, record_checksum(log, h, payload, len));
    if (write_full(fd, h, sizeof(h), *offset) < 0 ||
        (len && write_full(fd, payload, len, *offset + (off_t)sizeof(h)) < 0))
        return -1;
    *offset += (off_t)sizeof(h) + (off_t)len;
    (*seq)++;
    return 0;
}

int
rdl_checkpoint(RaftDurableLog *log)
{
    unsigned char header[RDL_V4_HEADER] = {0};
    char *tmp_path = NULL;
    char *tmp_name;
    size_t path_len;
    off_t offset;
    uint64_t seq = 1;
    uint64_t i;
    int tmpfd = -1;
    int oldfd;
    int saved;
    bool renamed = false;

    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (log->follower_conflict_count) { errno = EBUSY; return -1; }
    offset = (off_t)log->header_size;
    path_len = strlen(log->dir_path) + sizeof("/.rdl-rotate-XXXXXX");
    tmp_path = malloc(path_len);
    if (!tmp_path) return -1;
    snprintf(tmp_path, path_len, "%s/.rdl-rotate-XXXXXX", log->dir_path);
    tmp_name = strrchr(tmp_path, '/') + 1;
    tmpfd = mkostemp(tmp_path, O_CLOEXEC);
    if (tmpfd < 0)
        goto fail;
    if (flock(tmpfd, LOCK_EX | LOCK_NB) < 0)
        goto fail;

    memcpy(header, log->version == RDL_DATA_VERSION ? "SRLOG004" : "SRLOG003", 8);
    put32(header + 8, log->version);
    put64(header + 16, log->identity.group);
    put64(header + 24, log->identity.generation);
    memcpy(header + 32, log->identity.cluster_uuid, 16);
    if (log->version == RDL_DATA_VERSION)
    {
        put32(header + 48, log->identity.node_id);
        put64(header + 52, log->identity.local_incarnation);
    }
    put32(header + log->header_size - 4,
          checksum(header, log->header_size - 4, NULL, 0));
    if (write_full(tmpfd, header, log->header_size, 0) < 0)
        goto fail;
    if (log->initial_context_len &&
        image_event(log, tmpfd, &offset, &seq, RDL_INITIAL_CONTEXT,
                    0, 0, log->initial_context, log->initial_context_len, 0) < 0)
        goto fail;
    if (log->capabilities)
    {
        unsigned char caps[8];
        put64(caps, log->capabilities);
        if (image_event(log, tmpfd, &offset, &seq, RDL_CAPABILITIES,
                        0, 0, caps, sizeof(caps), 0) < 0)
            goto fail;
    }
    if (log->base > 0 &&
        image_event(log, tmpfd, &offset, &seq,
                    log->control_state_image ? RDL_CONTROL_STATE_IMAGE : RDL_SNAPSHOT,
                    log->base, log->base_term, log->snapshot,
                    log->snapshot_len, 0) < 0)
        goto fail;
    for (i = log->base; i < log->last;)
    {
        const RdlEntry *e;
        i++;
        e = &log->entries[i - log->base - 1];
        if (image_event(log, tmpfd, &offset, &seq, RDL_APPEND,
                        i, e->term, e->payload, e->len, 0) < 0)
            goto fail;
    }
    if (log->committed > log->base &&
        image_event(log, tmpfd, &offset, &seq, RDL_COMMIT,
                    log->committed, 0, NULL, 0, 0) < 0)
        goto fail;
    if (log->config_index &&
        image_event(log, tmpfd, &offset, &seq, RDL_CONFIG_SNAPSHOT,
                    log->config_index, log->config_term, log->config_snapshot,
                    log->config_len, 0) < 0)
        goto fail;
    for (i = 0; i < log->ingress_count; i++)
    {
        const RdlIngress *capture = &log->ingress[i];
        /* Preserve the distinct follower event through compaction. An older
         * reader must not silently accept unresolved FGI1 as local capture. */
        if (image_event(log, tmpfd, &offset, &seq,
                        follower_ingress(capture) ? RDL_FOLLOWER_IMAGE : RDL_LOCAL_INGRESS,
                        capture->plsn, capture->term, capture->payload,
                        capture->len, 0) < 0)
            goto fail;
    }
    if (image_event(log, tmpfd, &offset, &seq, RDL_CHECKPOINT,
                    log->last, log->committed, NULL, 0, 0) < 0 ||
        fsync(tmpfd) < 0 || check_ownership(log) < 0)
        goto fail;

    if (renameat(log->dir_fd, tmp_name, log->dir_fd, log->filename) < 0)
    {
        int rename_error = errno;

        /* An interrupted/ambiguous rename cannot be classified just from
         * its return code. Compare the held inodes while the group manifest
         * is locked: either the replacement is already named, the original
         * is still named, or identity is unknown and the handle must fence. */
        if (same_named_inode(log->dir_fd, log->filename, tmpfd) == 0)
            renamed = true;
        else if (same_named_inode(log->dir_fd, log->filename, log->fd) == 0)
        {
            errno = rename_error;
            goto fail;
        }
        else
        {
            log->poisoned = true;
            errno = rename_error;
            goto fail;
        }
    }
    else
        renamed = true;
    if (fsync(log->dir_fd) < 0 ||
        same_named_inode(log->dir_fd, log->filename, tmpfd) < 0)
    {
        log->poisoned = true;
        goto fail;
    }
    oldfd = log->fd;
    log->fd = tmpfd;
    tmpfd = -1;
    log->next_seq = seq;
    log->offset = offset;
    log->events_since_checkpoint = 0;
    log->checkpoint_base = log->base;
    free(tmp_path);
    if (close(oldfd) < 0)
    {
        log->poisoned = true;
        return -1;
    }
    return 0;

fail:
    saved = errno;
    if (tmpfd >= 0)
        (void) close(tmpfd);
    if (!renamed && tmp_path != NULL && tmpfd >= 0)
        (void) unlinkat(log->dir_fd, tmp_name, 0);
    free(tmp_path);
    errno = saved;
    return -1;
}

int
rdl_checkpoint_control_image(RaftDurableLog *log)
{
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (!log->base || !log->control_state_image) { errno = EINVAL; return -1; }
    if (log->checkpoint_base == log->base) return 0;
    return rdl_checkpoint(log);
}

int
rdl_get_capabilities(RaftDurableLog *log, uint64_t *out)
{
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (!out) { errno = EINVAL; return -1; }
    *out = log->capabilities;
    return 0;
}

int
rdl_enable_capabilities(RaftDurableLog *log, uint64_t required)
{
    uint64_t old;
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if ((log->identity.group == 0 &&
         (log->version != RDL_CONTROL_VERSION || !required ||
          (required & ~(RDL_CAP_CONTROL_ANCHOR | RDL_CAP_CONTROL_DB_BIND |
                        RDL_CAP_CONTROL_AUTH)))) ||
        (log->identity.group != 0 &&
         (log->version != RDL_DATA_VERSION || !required ||
          (required & ~(RDL_CAP_CLEANUP_FENCE | RDL_CAP_DTX_DRIVER)))))
    { errno = EINVAL; return -1; }
    /* Do not consume data admission's seq=1 initial-context slot. An empty
     * control replica has no physical initial context: its authenticated
     * nonvoting seed protocol must persist known ANCHOR/DB_BIND reader formats
     * before receiving those records. AUTH bootstrap remains separate and
     * cannot use this metadata-only exception. Runtime identity, prefix and
     * nonvoter proof remain mandatory; a marker never grants membership. */
    if (!log->initial_context_len && !log->base && !log->last && !log->committed &&
        (log->identity.group != 0 || (required & RDL_CAP_CONTROL_AUTH)))
    { errno = EPERM; return -1; }
    if ((log->capabilities & required) == required)
        return 0; /* rdl_open re-synced the identity-bound image */
    old = log->capabilities;
    log->capabilities |= required;
    if (rdl_checkpoint(log) < 0)
    {
        int saved = errno;
        log->capabilities = old; /* poisoned handle still requires reopen */
        errno = saved;
        return -1;
    }
    return 0;
}

/* Append one complete event and sync it before publishing the in-memory
 * state. A failure may have written all or part of the event: poison the
 * handle, leave the file untouched for inspection, and report uncertainty. */
static int
write_event(RaftDurableLog *log, uint32_t type, uint64_t index, uint64_t term,
            const unsigned char *payload, size_t len, uint32_t flags)
{
    unsigned char h[RDL_REC_HEADER] = {0};
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (checkpoint_due(log) &&
        rdl_checkpoint(log) < 0 && log->poisoned)
        return -1;
    if (log->next_seq == UINT64_MAX || len > rdl_event_limit(type) ||
        (uint64_t)log->offset > (uint64_t)INT64_MAX - sizeof(h) - len)
    { errno = EOVERFLOW; return -1; }
    put32(h, RDL_MAGIC); put32(h + 4, type); put64(h + 8, log->next_seq);
    put64(h + 16, index); put64(h + 24, term); put32(h + 32, (uint32_t)len);
    put32(h + 36, flags);
    put32(h + 40, record_checksum(log, h, payload, len));
    if (write_full(log->fd, h, sizeof(h), log->offset) < 0 ||
        (len && write_full(log->fd, payload, len, log->offset + (off_t)sizeof(h)) < 0) ||
        fdatasync(log->fd) < 0 || check_ownership(log) < 0)
    { log->poisoned = true; return -1; }
    log->offset += (off_t)sizeof(h) + (off_t)len;
    log->next_seq++;
    log->events_since_checkpoint++;
    return 0;
}

int
rdl_append(RaftDurableLog *log, uint64_t index, uint64_t term,
           const void *payload, size_t payload_len)
{
    unsigned char *copy = NULL;
    RdlEntry *e;
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (log->last == UINT64_MAX || index != log->last + 1 || !term ||
        (log->last && term < (log->last == log->base ? log->base_term :
                              log->entries[log->last - log->base - 1].term)) ||
        payload_len > RDL_MAX_PAYLOAD || (payload_len && !payload))
    { errno = EINVAL; return -1; }
    if (payload_len)
    {
        copy = malloc(payload_len);
        if (!copy) return -1;
        memcpy(copy, payload, payload_len);
    }
    if (ensure_capacity(log, index) < 0 ||
        write_event(log, RDL_APPEND, index, term, copy, payload_len, 0) < 0)
    { int saved = errno; free(copy); errno = saved; return -1; }
    e = &log->entries[index - log->base - 1];
    e->term = term; e->len = payload_len; e->payload = copy;
    log->last = index;
    return 0;
}

int
rdl_commit(RaftDurableLog *log, uint64_t index)
{
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (follower_barrier_covers(log, index)) { errno = EBUSY; return -1; }
    if (index < log->committed || index > log->last) { errno = EINVAL; return -1; }
    if (index == log->committed) return 0;
    if (write_event(log, RDL_COMMIT, index, 0, NULL, 0, 0) < 0) return -1;
    log->committed = index;
    return 0;
}

int
rdl_stage_ingress(RaftDurableLog *log, uint64_t plsn, uint64_t origin_term,
                   const void *payload, size_t len)
{
    size_t at;
    unsigned char *copy;
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (!log->identity.group || !plsn || !origin_term || !payload || !len || len > RDL_MAX_PAYLOAD ||
        (len >= 4 && memcmp(payload, "FGI1", 4) == 0))
    { errno = EINVAL; return -1; }
    at = ingress_position(log, plsn);
    if (at < log->ingress_count && log->ingress[at].plsn == plsn)
    {
        const RdlIngress *prior = &log->ingress[at];
        if (prior->term == origin_term && prior->len == len && !memcmp(prior->payload, payload, len))
            return 0;
        errno = EEXIST;
        return -1;
    }
    if (ingress_reserve(log) < 0) return -1;
    copy = malloc(len);
    if (!copy) return -1;
    memcpy(copy, payload, len);
    if (write_event(log, RDL_LOCAL_INGRESS, plsn, origin_term, copy, len, 0) < 0)
    { int saved = errno; free(copy); errno = saved; return -1; }
    ingress_insert_owned(log, at, plsn, origin_term, copy, len);
    return 0;
}

int
rdl_get_ingress(RaftDurableLog *log, uint64_t plsn, uint64_t *origin_term,
                 const void **payload, size_t *len)
{
    size_t at;
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    at = ingress_position(log, plsn);
    if (!plsn || at == log->ingress_count || log->ingress[at].plsn != plsn)
    { errno = ENOENT; return -1; }
    if (origin_term) *origin_term = log->ingress[at].term;
    if (payload) *payload = log->ingress[at].payload;
    if (len) *len = log->ingress[at].len;
    return 0;
}

int
rdl_first_ingress(RaftDurableLog *log, uint64_t *plsn)
{
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (!plsn) { errno = EINVAL; return -1; }
    if (check_ownership(log) < 0) return -1;
    *plsn = log->ingress_count ? log->ingress[0].plsn : 0;
    return 0;
}

int
rdl_ingress_count(RaftDurableLog *log, size_t *count)
{
    if (log == NULL || count == NULL) { errno = EINVAL; return -1; }
    if (log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    *count = log->ingress_count;
    return 0;
}

int
rdl_resolve_ingress(RaftDurableLog *log, uint64_t plsn, uint64_t origin_term)
{
    size_t at;
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (!plsn || !origin_term) { errno = EINVAL; return -1; }
    at = ingress_position(log, plsn);
    if (at == log->ingress_count || log->ingress[at].plsn != plsn) return 0;
    if (log->ingress[at].term != origin_term) { errno = EINVAL; return -1; }
    if (follower_ingress(&log->ingress[at])) { errno = EPERM; return -1; }
    if (write_event(log, RDL_RESOLVE_INGRESS, plsn, origin_term, NULL, 0, 0) < 0) return -1;
    ingress_remove(log, at);
    return 0;
}

int
rdl_append_follower_ingress(RaftDurableLog *log, uint64_t index, uint64_t term,
                            uint64_t plsn, const void *descriptor, size_t len)
{
    size_t at;
    unsigned char *entry_copy, *intent, *event;
    RdlEntry *entry;
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (log->version != RDL_DATA_VERSION || !log->identity.group || !plsn ||
        !index || !term || !descriptor || !len || len > RDL_MAX_PAYLOAD)
    { errno = EINVAL; return -1; }
    at = ingress_position(log, plsn);
    if (at < log->ingress_count && log->ingress[at].plsn == plsn)
    {
        const RdlIngress *prior = &log->ingress[at];
        if (follower_ingress(prior) && prior->term == term &&
            get64(prior->payload + 4) == index && get64(prior->payload + 12) == term &&
            prior->len == RDL_FOLLOWER_INGRESS_HEADER + len &&
            !memcmp(prior->payload + RDL_FOLLOWER_INGRESS_HEADER, descriptor, len) &&
            index > log->base && index <= log->last &&
            log->entries[index - log->base - 1].term == term &&
            log->entries[index - log->base - 1].len == len &&
            !memcmp(log->entries[index - log->base - 1].payload, descriptor, len))
            return 0;
        errno = EEXIST; return -1;
    }
    if (log->last == UINT64_MAX || index != log->last + 1 ||
        (log->last && term < (log->last == log->base ? log->base_term :
                              log->entries[log->last - log->base - 1].term)))
    { errno = EINVAL; return -1; }
    entry_copy = malloc(len);
    intent = follower_ingress_copy(index, term, descriptor, len);
    event = malloc(len + 8);
    if (!entry_copy || !intent || !event)
    { free(entry_copy); free(intent); free(event); return -1; }
    memcpy(entry_copy, descriptor, len);
    put64(event, plsn); memcpy(event + 8, descriptor, len);
    if (ensure_capacity(log, index) < 0 || ingress_reserve(log) < 0 ||
        write_event(log, RDL_FOLLOWER_APPEND, index, term, event, len + 8, 0) < 0)
    { int saved = errno; free(entry_copy); free(intent); free(event); errno = saved; return -1; }
    free(event);
    entry = &log->entries[index - log->base - 1];
    entry->term = term; entry->len = len; entry->payload = entry_copy;
    log->last = index;
    ingress_insert_owned(log, at, plsn, term, intent, RDL_FOLLOWER_INGRESS_HEADER + len);
    return 0;
}

int
rdl_get_follower_ingress(RaftDurableLog *log, uint64_t plsn, uint64_t *index,
                         uint64_t *term, const void **descriptor, size_t *len)
{
    size_t at;
    RdlIngress *intent;
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    at = ingress_position(log, plsn);
    if (!plsn || at == log->ingress_count || log->ingress[at].plsn != plsn)
    { errno = ENOENT; return -1; }
    intent = &log->ingress[at];
    if (!follower_ingress(intent) || get64(intent->payload + 12) != intent->term)
    { errno = EILSEQ; return -1; }
    if (index) *index = get64(intent->payload + 4);
    if (term) *term = intent->term;
    if (descriptor) *descriptor = intent->payload + RDL_FOLLOWER_INGRESS_HEADER;
    if (len) *len = intent->len - RDL_FOLLOWER_INGRESS_HEADER;
    return 0;
}

int
rdl_resolve_follower_ingress(RaftDurableLog *log, uint64_t plsn, uint64_t index,
                             uint64_t term, const void *descriptor, size_t len)
{
    const void *captured, *entry;
    size_t captured_len, entry_len;
    uint64_t captured_index, captured_term, entry_term;
    unsigned char payload[8];
    size_t at;
    if (!descriptor || !len || !index || !term) { errno = EINVAL; return -1; }
    /* A missing intent alone cannot distinguish an already-resolved request
     * from one that was never staged. Return ENOENT so the caller can
     * revalidate its durable RDL and physical outcome rather than guessing. */
    if (rdl_get_follower_ingress(log, plsn, &captured_index, &captured_term,
                                 &captured, &captured_len) < 0)
        return -1;
    if (captured_index != index || captured_term != term || captured_len != len ||
        memcmp(captured, descriptor, len) ||
        rdl_get(log, index, &entry_term, &entry, &entry_len) < 0 ||
        entry_term != term || entry_len != len || memcmp(entry, descriptor, len))
    { errno = EINVAL; return -1; }
    put64(payload, index);
    if (write_event(log, RDL_FOLLOWER_RESOLVE, plsn, term, payload, sizeof(payload), 0) < 0)
        return -1;
    at = ingress_position(log, plsn);
    ingress_remove(log, at);
    return 0;
}

int
rdl_abandon_follower_ingress(RaftDurableLog *log, uint64_t plsn,
                             const void *descriptor, size_t len,
                             const RdlFollowerConflictProof *proof)
{
    size_t at;
    unsigned char encoded[RDL_FOLLOWER_PROOF_BYTES];
    RdlIngress *intent;
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (!plsn || !descriptor || !len || !proof) { errno = EINVAL; return -1; }
    at = ingress_position(log, plsn);
    if (at == log->ingress_count || log->ingress[at].plsn != plsn)
    { errno = ENOENT; return -1; }
    intent = &log->ingress[at];
    if (!follower_ingress(intent) || intent->len != RDL_FOLLOWER_INGRESS_HEADER + len ||
        memcmp(intent->payload + RDL_FOLLOWER_INGRESS_HEADER, descriptor, len))
    { errno = EINVAL; return -1; }
    encode_follower_proof(encoded, proof);
    if (!follower_abandon_valid(log, intent, encoded, sizeof(encoded)))
    { errno = EINVAL; return -1; }
    if (follower_conflict_reserve(log) < 0)
        return -1;
    if (write_event(log, RDL_FOLLOWER_ABANDON, plsn, intent->term,
                    encoded, sizeof(encoded), 0) < 0)
        return -1;
    follower_conflict_add(log, plsn, intent->term, encoded);
    ingress_remove(log, at);
    return 0;
}

int
rdl_first_follower_conflict(RaftDurableLog *log, uint64_t *plsn,
                            RdlFollowerConflictProof *proof)
{
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (!plsn || !proof) { errno = EINVAL; return -1; }
    if (!log->follower_conflict_count) { errno = ENOENT; return -1; }
    *plsn=log->follower_conflicts[0].plsn;
    decode_follower_proof(log->follower_conflicts[0].proof, proof);
    return 0;
}

int
rdl_complete_follower_conflict(RaftDurableLog *log, uint64_t plsn,
                               const RdlFollowerConflictProof *proof,
                               uint64_t final_plsn)
{
    unsigned char encoded[RDL_FOLLOWER_PROOF_BYTES + 8];
    size_t at;
    RdlEntry *entry;
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (!plsn || !proof) { errno = EINVAL; return -1; }
    encode_follower_proof(encoded, proof);
    at=follower_conflict_find(log, plsn, encoded);
    if (at == log->follower_conflict_count) { errno = ENOENT; return -1; }
    if (final_plsn < proof->keep_plsn || proof->conflict_index <= log->base)
    { errno = EINVAL; return -1; }
    if (proof->conflict_index > log->last)
    {
        if (log->last != proof->conflict_index - 1 || final_plsn != proof->keep_plsn)
        { errno = EINVAL; return -1; }
    }
    else
    {
        entry=&log->entries[proof->conflict_index-log->base-1];
        if (entry->term != proof->replacement_term) { errno = EINVAL; return -1; }
    }
    put64(encoded + RDL_FOLLOWER_PROOF_BYTES, final_plsn);
    if (write_event(log, RDL_FOLLOWER_CONFLICT_COMPLETE, plsn,
                    log->follower_conflicts[at].term, encoded, sizeof(encoded), 0) < 0)
        return -1;
    follower_conflict_remove(log, at);
    return 0;
}

int
rdl_truncate(RaftDurableLog *log, uint64_t last_index)
{
    uint64_t removed;
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (last_index < log->committed || last_index > log->last) { errno = EINVAL; return -1; }
    if (last_index == log->last) return 0;
    if (log->follower_conflict_count) { errno = EBUSY; return -1; }
    log->reuse_invalidated = true;
    removed = log->last - last_index;
    if (write_event(log, RDL_TRUNCATE, last_index, 0, NULL, 0, 0) < 0) return -1;
    free_entries_after(log, last_index);
    if (removed >= RDL_CHECKPOINT_EVENTS &&
        rdl_checkpoint(log) < 0 && log->poisoned)
        return -1;
    return 0;
}

static int
store_snapshot(RaftDurableLog *log, uint64_t index, uint64_t term,
               const void *payload, size_t payload_len, int keep_tail, bool control_image)
{
    unsigned char *copy = NULL;
    size_t nretain;
    uint64_t i;
    uint64_t old_base, old_last;

    if (!log || log->poisoned) { errno = EIO; return -1; }
    log->reuse_invalidated = true;
    if (check_ownership(log) < 0) return -1;
    if (log->ingress_count || log->follower_conflict_count) { errno = EBUSY; return -1; }
    if ((log->control_state_image && !control_image) ||
        !index || !term || index < log->base ||
        (index == log->base && term != log->base_term) ||
        (!keep_tail && index < log->committed) ||
        !snapshot_preserves_committed_term(log,index,term) ||
        (keep_tail != 0 && keep_tail != 1) || payload_len > RDL_MAX_PAYLOAD ||
        (payload_len && !payload) ||
        (keep_tail && (index > log->last ||
                       (index == log->base ? log->base_term :
                        log->entries[index - log->base - 1].term) != term)))
    { errno = EINVAL; return -1; }
    /* A boundary identifies one state. Never let a retry replace it with
     * different bytes. Recovery still understands older event streams that
     * predate this rule; this check applies to newly requested writes. */
    if (index == log->base)
    {
        if (log->control_state_image != control_image || payload_len != log->snapshot_len ||
            (payload_len && memcmp(payload, log->snapshot, payload_len)))
        { errno = EEXIST; return -1; }
        /* This snapshot was already installed. Preserve any newer config
         * checkpoint; it is not part of the retry. If the caller explicitly
         * requests suffix removal, persist a TRUNCATE, not another SNAPSHOT,
         * so replay preserves that checkpoint too. The validation above
         * guarantees the entire removed suffix is uncommitted. */
        if (keep_tail || log->last == log->base)
            return 0;
        return rdl_truncate(log, log->base);
    }
    if (payload_len)
    {
        copy = malloc(payload_len);
        if (!copy) return -1;
        memcpy(copy, payload, payload_len);
    }
    old_base = log->base;
    old_last = log->last;
    if (write_event(log, control_image ? RDL_CONTROL_STATE_IMAGE : RDL_SNAPSHOT,
                    index, term, copy, payload_len,
                    (uint32_t)keep_tail) < 0)
    { int saved = errno; free(copy); errno = saved; return -1; }
    if (!keep_tail)
        free_entries_after(log, log->base);
    if (index > log->base)
    {
        nretain = keep_tail ? (size_t)(log->last - index) : 0;
        if (keep_tail)
        {
            for (i = log->base + 1; i <= index; i++)
                free(log->entries[i - log->base - 1].payload);
            memmove(log->entries, log->entries + index - log->base,
                    nretain * sizeof(*log->entries));
            memset(log->entries + nretain, 0,
                   (log->capacity - nretain) * sizeof(*log->entries));
        }
        log->last = index + nretain;
        log->base = index;
        log->base_term = term;
        if (log->committed < index)
            log->committed = index;
    }
    else if (!keep_tail)
        log->last = log->base;
    free(log->snapshot);
    log->snapshot = copy;
    log->snapshot_len = payload_len;
    log->control_state_image = control_image;
    free(log->config_snapshot);
    log->config_snapshot = NULL;
    log->config_len = 0;
    log->config_index = log->config_term = 0;
    if ((index > old_base && index - old_base >= RDL_CHECKPOINT_EVENTS) ||
        (!keep_tail && old_last > index &&
         old_last - index >= RDL_CHECKPOINT_EVENTS))
    {
        if (rdl_checkpoint(log) < 0 && log->poisoned)
            return -1;
    }
    return 0;
}

int
rdl_snapshot(RaftDurableLog *log, uint64_t index, uint64_t term,
             const void *payload, size_t payload_len, int keep_tail)
{
    return store_snapshot(log,index,term,payload,payload_len,keep_tail,false);
}

/* The state-machine writer has compared the candidate with the independently
 * reduced LOCAL history and projection. It holds this same journal handle.
 * Never accept a peer's bytes directly here, even if it presents the same
 * index and term. Preserve the commit cursor and the entire existing suffix. */
int
rdl_store_local_control_image(RaftDurableLog *log, const unsigned char cluster[16],
                              uint64_t index, uint64_t term, const void *payload, size_t length)
{
    if (!log || !cluster || log->identity.group || log->identity.generation!=1 ||
        memcmp(log->identity.cluster_uuid,cluster,16) || !index || index>log->committed ||
        !payload || length<40 || memcmp(payload,"CIS1",4)) {
        errno=EINVAL;
        return -1;
    }
    return store_snapshot(log,index,term,payload,length,1,true);
}

int
rdl_get_local_control_image(RaftDurableLog *log,uint64_t *index,uint64_t *term,
                            const void **payload,size_t *length)
{
    if (!log || !log->control_state_image) { errno=ENODATA; return -1; }
    return rdl_get_snapshot(log,index,term,payload,length);
}

int
rdl_get_snapshot(RaftDurableLog *log, uint64_t *index, uint64_t *term,
                 const void **payload, size_t *payload_len)
{
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (index) *index = log->base;
    if (term) *term = log->base_term;
    if (payload) *payload = log->snapshot;
    if (payload_len) *payload_len = log->snapshot_len;
    return 0;
}

static int
install_initial_context(RaftDurableLog *log, const void *payload, size_t len, bool original_voter)
{
    unsigned char *copy;
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (!log->identity.group || !payload || !len || len > RDL_CONFIG_MAX)
    { errno = EINVAL; return -1; }
    if (log->initial_context_len)
    {
        if (len != log->initial_context_len || memcmp(payload, log->initial_context, len) ||
            (original_voter && !(log->capabilities & RDL_CAP_CLEANUP_FENCE)))
        { errno = EEXIST; return -1; }
        return 0;
    }
    /* Even a truncated journal had history: it cannot be newly admitted. */
    if (log->base || log->last || log->committed || log->next_seq != 1)
    { errno = EINVAL; return -1; }
    copy = malloc(len);
    if (!copy) return -1;
    memcpy(copy, payload, len);
    if (original_voter)
    {
        uint64_t old_caps = log->capabilities;

        /* A crash must expose either the pristine journal or BOTH the receipt
         * and the format. The receipt authorizes admission on cold restart. */
        log->initial_context = copy;
        log->initial_context_len = len;
        log->capabilities |= RDL_CAP_CLEANUP_FENCE | RDL_CAP_DTX_DRIVER;
        if (rdl_checkpoint(log) < 0)
        {
            int saved = errno;
            log->initial_context = NULL;
            log->initial_context_len = 0;
            log->capabilities = old_caps;
            free(copy);
            errno = saved;
            return -1;
        }
        return 0;
    }
    if (write_event(log, RDL_INITIAL_CONTEXT, 0, 0, copy, len, 0) < 0)
    { int saved = errno; free(copy); errno = saved; return -1; }
    log->initial_context = copy;
    log->initial_context_len = len;
    return 0;
}

int
rdl_initial_context(RaftDurableLog *log, const void *payload, size_t len)
{
    return install_initial_context(log, payload, len, false);
}

int
rdl_initial_voter_context(RaftDurableLog *log, const void *payload, size_t len)
{
    return install_initial_context(log, payload, len, true);
}

int
rdl_get_initial_context(RaftDurableLog *log, const void **payload, size_t *len)
{
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (payload) *payload = log->initial_context;
    if (len) *len = log->initial_context_len;
    return 0;
}

int
rdl_config_snapshot(RaftDurableLog *log, uint64_t index, uint64_t term,
                     const void *payload, size_t payload_len)
{
    unsigned char *copy;

    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (!index || index < log->base || index > log->committed ||
        index < log->config_index || !term || !payload || !payload_len ||
        payload_len > RDL_CONFIG_MAX ||
        (index == log->base ? log->base_term :
         log->entries[index - log->base - 1].term) != term)
    { errno = EINVAL; return -1; }
    if (index == log->config_index)
    {
        if (term != log->config_term || payload_len != log->config_len ||
            memcmp(payload, log->config_snapshot, payload_len))
        { errno = EEXIST; return -1; }
        return 0;
    }
    copy = malloc(payload_len);
    if (!copy) return -1;
    memcpy(copy, payload, payload_len);
    if (write_event(log, RDL_CONFIG_SNAPSHOT, index, term, copy, payload_len, 0) < 0)
    { int saved = errno; free(copy); errno = saved; return -1; }
    free(log->config_snapshot);
    log->config_snapshot = copy;
    log->config_len = payload_len;
    log->config_index = index;
    log->config_term = term;
    return 0;
}

int
rdl_get_config_snapshot(RaftDurableLog *log, uint64_t *index, uint64_t *term,
                         const void **payload, size_t *payload_len)
{
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (index) *index = log->config_index;
    if (term) *term = log->config_term;
    if (payload) *payload = log->config_snapshot;
    if (payload_len) *payload_len = log->config_len;
    return 0;
}

int
rdl_base_index(RaftDurableLog *log, uint64_t *index, uint64_t *term)
{
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (index) *index = log->base;
    if (term) *term = log->base_term;
    return 0;
}

int
rdl_last_index(RaftDurableLog *log, uint64_t *index)
{
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (!index) { errno = EINVAL; return -1; }
    *index = log->last;
    return 0;
}

int
rdl_commit_index(RaftDurableLog *log, uint64_t *index)
{
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (!index) { errno = EINVAL; return -1; }
    *index = log->committed;
    return 0;
}

int
rdl_get(RaftDurableLog *log, uint64_t index, uint64_t *term,
        const void **payload, size_t *payload_len)
{
    const RdlEntry *e;
    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (index <= log->base || index > log->last) { errno = ENOENT; return -1; }
    e = &log->entries[index - log->base - 1];
    if (term) *term = e->term;
    if (payload) *payload = e->payload;
    if (payload_len) *payload_len = e->len;
    return 0;
}

int
rdl_term_at(RaftDurableLog *log, uint64_t index, uint64_t *term)
{
    uint64_t base, epoch;
    if (!term) { errno = EINVAL; return -1; }
    if (rdl_base_index(log, &base, &epoch) < 0) return -1;
    if (index == base) {
        *term = epoch;
        return 0;
    }
    return rdl_get(log, index, term, NULL, NULL);
}

static int
visit_range(RaftDurableLog *log, uint64_t first, uint64_t limit,
            size_t max_entries, RdlCommittedVisitor visit,
            void *arg, uint64_t *last_visited)
{
    uint64_t end, index;

    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (!visit || !last_visited || max_entries == 0 || first == 0 ||
        first <= log->base ||
        (first > limit && (limit == UINT64_MAX || first != limit + 1)))
    { errno = EINVAL; return -1; }
    if (check_ownership(log) < 0) return -1;
    *last_visited = first - 1;
    if (first > limit) return 0;
    end = (uint64_t)(max_entries - 1) > UINT64_MAX - first ?
          limit : first + (uint64_t)(max_entries - 1);
    if (end > limit) end = limit;
    for (index = first;; index++)
    {
        const RdlEntry *entry = &log->entries[index - log->base - 1];
        int rc;

        errno = 0;
        rc = visit(arg, index, entry->term, entry->payload, entry->len);
        if (rc < 0)
        {
            if (errno == 0) errno = ECANCELED;
            return -1;
        }
        *last_visited = index;
        if (rc > 0 || index == end) break;
    }
    return check_ownership(log);
}

int
rdl_visit_committed(RaftDurableLog *log, uint64_t first,
                    size_t max_entries, RdlCommittedVisitor visit,
                    void *arg, uint64_t *last_visited)
{
    return visit_range(log, first, log ? log->committed : 0,
                       max_entries, visit, arg, last_visited);
}

int
rdl_visit_entries(RaftDurableLog *log, uint64_t first,
                  size_t max_entries, RdlCommittedVisitor visit,
                  void *arg, uint64_t *last_visited)
{
    return visit_range(log, first, log ? log->last : 0,
                       max_entries, visit, arg, last_visited);
}
