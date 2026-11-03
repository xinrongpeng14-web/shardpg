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
#define RDL_CHECKPOINT_EVENTS UINT64_C(256)

typedef struct RdlEntry
{
    uint64_t term;
    size_t len;
    unsigned char *payload;
} RdlEntry;

struct RaftDurableLog
{
    int fd;
    int lock_fd;
    int dir_fd;
    bool poisoned;
    char *dir_path;
    char *filename;
    char lock_name[64];
    RdlIdentity identity;
    uint32_t version;
    size_t header_size;
    uint64_t next_seq;
    uint64_t events_since_checkpoint;
    uint64_t base;
    uint64_t base_term;
    uint64_t last;
    uint64_t committed;
    unsigned char *snapshot;
    size_t snapshot_len;
    off_t offset;
    size_t capacity;
    RdlEntry *entries;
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

/* CRC-32/IEEE over the fixed header prefix, then the payload. */
static uint32_t
crc_step(uint32_t crc, const unsigned char *p, size_t n)
{
    size_t i;
    for (i = 0; i < n; i++)
    {
        int bit;
        crc ^= p[i];
        for (bit = 0; bit < 8; bit++)
            crc = (crc >> 1) ^ (UINT32_C(0xedb88320) & (uint32_t) -(int32_t)(crc & 1));
    }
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
        live > UINT64_MAX - 3)
        return false;
    minimal = live + (log->base > 0 ? 1 : 0) +
              (log->committed > log->base ? 1 : 0) + 1;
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

void
rdl_close(RaftDurableLog *log)
{
    if (!log) return;
    free_entries_after(log, log->base);
    free(log->entries);
    free(log->snapshot);
    if (log->fd >= 0) close(log->fd);
    if (log->lock_fd >= 0) close(log->lock_fd);
    if (log->dir_fd >= 0) close(log->dir_fd);
    free(log->dir_path);
    free(log->filename);
    free(log);
}

static int
apply_recovered(RaftDurableLog *log, uint32_t type, uint64_t index,
                uint64_t term, unsigned char *payload, size_t len, uint32_t flags)
{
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
    if (type == RDL_SNAPSHOT)
    {
        size_t nretain;

        if (index == 0 || term == 0 || index < log->base ||
            (!flags && index < log->committed) || flags > 1 ||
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
        return 0;
    }
    if (type == RDL_CHECKPOINT && len == 0 && flags == 0 &&
        index == log->last && term == log->committed)
        return 0;
    if (len || term || flags) goto corrupt;
    if (type == RDL_TRUNCATE && index >= log->committed && index < log->last)
    {
        free_entries_after(log, index);
        return 0;
    }
    if (type == RDL_COMMIT && index > log->committed && index <= log->last)
    {
        log->committed = index;
        return 0;
    }
corrupt:
    errno = EILSEQ;
    return -1;
}

static int
recover(RaftDurableLog *log, off_t size)
{
    unsigned char h[RDL_REC_HEADER];
    off_t off = (off_t) log->header_size;
    uint64_t seq = 1;
    while (off < size)
    {
        uint32_t len, type;
        unsigned char *payload = NULL;
        uint64_t index, term;
        if (size - off < (off_t)sizeof(h) || read_full(log->fd, h, sizeof(h), off) < 0)
        { errno = EILSEQ; return -1; }
        type = get32(h + 4); index = get64(h + 16); term = get64(h + 24);
        len = get32(h + 32);
        if (get32(h) != RDL_MAGIC || get64(h + 8) != seq || seq == UINT64_MAX ||
            (type != RDL_SNAPSHOT && get32(h + 36) != 0) || len > RDL_MAX_PAYLOAD ||
            size - off - (off_t)sizeof(h) < (off_t)len)
        { errno = EILSEQ; return -1; }
        if (len)
        {
            payload = malloc(len);
            if (!payload) return -1;
            if (read_full(log->fd, payload, len, off + (off_t)sizeof(h)) < 0)
            { free(payload); return -1; }
        }
        if (get32(h + 40) != record_checksum(log, h, payload, len))
        { free(payload); errno = EILSEQ; return -1; }
        if (apply_recovered(log, type, index, term, payload, len, get32(h + 36)) < 0)
        { int saved = errno; free(payload); errno = saved; return -1; }
        if (type == RDL_CHECKPOINT)
            log->events_since_checkpoint = 0;
        else if (log->events_since_checkpoint < UINT64_MAX)
            log->events_since_checkpoint++;
        /* APPEND and SNAPSHOT take ownership; other events are empty. */
        off += (off_t)sizeof(h) + (off_t)len;
        seq++;
    }
    log->next_seq = seq;
    log->offset = off;
    return 0;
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
          bool staged_resume)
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
    if (log->lock_fd < 0 || flock(log->lock_fd, LOCK_EX | LOCK_NB) < 0 ||
        same_named_inode(log->dir_fd, log->lock_name, log->lock_fd) < 0)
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
    if (log->fd < 0 || flock(log->fd, LOCK_EX | LOCK_NB) < 0 ||
        check_ownership(log) < 0 || fstat(log->fd, &st) < 0) goto fail;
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

RaftDurableLog *
rdl_create(const char *path, const RdlIdentity *identity)
{
    return open_impl(path, identity, 0, true, false);
}

RaftDurableLog *
rdl_create_staged_resume(const char *path, const RdlIdentity *identity)
{
    return open_impl(path, identity, 0, true, true);
}

RaftDurableLog *
rdl_open(const char *path, const RdlIdentity *identity,
         uint64_t required_commit_floor)
{
    return open_impl(path, identity, required_commit_floor, false, false);
}

/* Emit an event into a private replacement image without publishing any
 * state. The caller syncs the whole image once before an atomic rename. */
static int
image_event(RaftDurableLog *log, int fd, off_t *offset, uint64_t *seq,
            uint32_t type, uint64_t index, uint64_t term,
            const unsigned char *payload, size_t len, uint32_t flags)
{
    unsigned char h[RDL_REC_HEADER] = {0};

    if (*seq == UINT64_MAX || len > RDL_MAX_PAYLOAD ||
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
    if (log->base > 0 &&
        image_event(log, tmpfd, &offset, &seq, RDL_SNAPSHOT,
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
    if (log->next_seq == UINT64_MAX || len > RDL_MAX_PAYLOAD ||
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
    if (index < log->committed || index > log->last) { errno = EINVAL; return -1; }
    if (index == log->committed) return 0;
    if (write_event(log, RDL_COMMIT, index, 0, NULL, 0, 0) < 0) return -1;
    log->committed = index;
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
    removed = log->last - last_index;
    if (write_event(log, RDL_TRUNCATE, last_index, 0, NULL, 0, 0) < 0) return -1;
    free_entries_after(log, last_index);
    if (removed >= RDL_CHECKPOINT_EVENTS &&
        rdl_checkpoint(log) < 0 && log->poisoned)
        return -1;
    return 0;
}

int
rdl_snapshot(RaftDurableLog *log, uint64_t index, uint64_t term,
             const void *payload, size_t payload_len, int keep_tail)
{
    unsigned char *copy = NULL;
    size_t nretain;
    uint64_t i;
    uint64_t old_base, old_last;

    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (check_ownership(log) < 0) return -1;
    if (!index || !term || index < log->base ||
        (index == log->base && term != log->base_term) ||
        (!keep_tail && index < log->committed) ||
        (keep_tail != 0 && keep_tail != 1) || payload_len > RDL_MAX_PAYLOAD ||
        (payload_len && !payload) ||
        (keep_tail && (index > log->last ||
                       (index == log->base ? log->base_term :
                        log->entries[index - log->base - 1].term) != term)))
    { errno = EINVAL; return -1; }
    if (payload_len)
    {
        copy = malloc(payload_len);
        if (!copy) return -1;
        memcpy(copy, payload, payload_len);
    }
    old_base = log->base;
    old_last = log->last;
    if (write_event(log, RDL_SNAPSHOT, index, term, copy, payload_len,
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
rdl_visit_committed(RaftDurableLog *log, uint64_t first,
                    size_t max_entries, RdlCommittedVisitor visit,
                    void *arg, uint64_t *last_visited)
{
    uint64_t end, index;

    if (!log || log->poisoned) { errno = EIO; return -1; }
    if (!visit || !last_visited || max_entries == 0 || first == 0 ||
        first <= log->base ||
        (first > log->committed &&
         (log->committed == UINT64_MAX || first != log->committed + 1)))
    { errno = EINVAL; return -1; }
    if (check_ownership(log) < 0) return -1;
    *last_visited = first - 1;
    if (first > log->committed) return 0;
    end = (uint64_t)(max_entries - 1) > UINT64_MAX - first ?
          log->committed : first + (uint64_t)(max_entries - 1);
    if (end > log->committed) end = log->committed;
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
