/* Durable local replica incarnation history; no PostgreSQL dependencies. */
#define _POSIX_C_SOURCE 200809L
#include "raft_local_incarnation.h"

#include <errno.h>
#include <dirent.h>
#include <fcntl.h>
#include <limits.h>
#include <stdbool.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <sys/stat.h>
#include <sys/types.h>
#include <time.h>
#include <unistd.h>

#ifndef O_CLOEXEC
#define O_CLOEXEC 0
#endif
#ifndef O_NOFOLLOW
#define O_NOFOLLOW 0
#endif

#define RLI_LOCK "pg_raft_local_incarnation.lock"
#define RLI_HISTORY "pg_raft_local_incarnation.history"
#define RLI_WITNESS "pg_raft_local_incarnation.witness"
#define RLI_PENDING "pg_raft_local_incarnation.pending"
#define RLI_PENDING_HEADER 88U
#define RLI_VERSION 2U
#define RLI_HEADER 64U
#define RLI_RECORD 88U
#define RLI_TRAILER 4U
#define RLI_WITNESS_LEN 64U
#define RLI_MAX_RECORDS 65536U

static const unsigned char lock_magic[8] = {'R','L','I','L','0','0','0','1'};
static const unsigned char history_magic[8] = {'R','L','I','H','0','0','0','1'};
static const unsigned char witness_magic[8] = {'R','L','I','W','0','0','0','1'};
static const unsigned char pending_magic[8] = {'R','L','I','P','0','0','0','1'};
static unsigned temp_counter;

#ifdef RLI_TESTING
static int rli_test_exit_stage;
static int rli_test_pause_after_load_ms;
static int rli_test_pause_notify_fd = -1;
void rli_test_set_exit_stage(int stage) { rli_test_exit_stage = stage; }
void rli_test_set_pause_after_load_ms(int ms) { rli_test_pause_after_load_ms = ms; }
void rli_test_set_pause_notify_fd(int fd) { rli_test_pause_notify_fd = fd; }
static void rli_test_exit_at(int stage)
{
    if (rli_test_exit_stage == stage)
        _exit(80 + stage);
}
static void rli_test_pause_after_load(void)
{
    struct timespec delay;
    if (rli_test_pause_after_load_ms <= 0) return;
    if (rli_test_pause_notify_fd >= 0)
        (void) write(rli_test_pause_notify_fd, "R", 1);
    delay.tv_sec = rli_test_pause_after_load_ms / 1000;
    delay.tv_nsec = (rli_test_pause_after_load_ms % 1000) * 1000000L;
    while (nanosleep(&delay, &delay) < 0 && errno == EINTR) {}
}
#else
#define rli_test_exit_at(stage) ((void) 0)
#define rli_test_pause_after_load() ((void) 0)
#endif

static void put32(unsigned char *p, uint32_t v)
{
    unsigned i;
    for (i = 0; i < 4; i++) p[i] = (unsigned char) (v >> (8 * i));
}

static void put64(unsigned char *p, uint64_t v)
{
    unsigned i;
    for (i = 0; i < 8; i++) p[i] = (unsigned char) (v >> (8 * i));
}

static uint32_t get32(const unsigned char *p)
{
    uint32_t v = 0;
    unsigned i;
    for (i = 0; i < 4; i++) v |= (uint32_t) p[i] << (8 * i);
    return v;
}

static uint64_t get64(const unsigned char *p)
{
    uint64_t v = 0;
    unsigned i;
    for (i = 0; i < 8; i++) v |= (uint64_t) p[i] << (8 * i);
    return v;
}

static uint32_t crc32(const unsigned char *data, size_t size)
{
    uint32_t crc = UINT32_MAX;
    size_t i;
    for (i = 0; i < size; i++)
    {
        unsigned b;
        crc ^= data[i];
        for (b = 0; b < 8; b++)
            crc = (crc >> 1) ^ (UINT32_C(0xedb88320) &
                   (uint32_t) -(int32_t) (crc & 1));
    }
    return ~crc;
}

static bool nonzero_uuid(const unsigned char value[16])
{
    unsigned i;
    for (i = 0; i < 16; i++) if (value[i]) return true;
    return false;
}

static bool valid_identity(const RliIdentity *id)
{
    return id != NULL && id->system_identifier != 0 &&
           id->node_id > 0 && id->node_id < 65535 &&
           nonzero_uuid(id->cluster_uuid);
}

static int open_directory(const char *directory)
{
    int fd;
    struct stat st;
    if (!directory || !*directory) { errno = EINVAL; return -1; }
    fd = open(directory, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) return -1;
    if (fstat(fd, &st) < 0 || !S_ISDIR(st.st_mode))
    {
        int e = errno ? errno : ENOTDIR;
        close(fd); errno = e; return -1;
    }
    return fd;
}

static int write_all(int fd, const void *buf, size_t size)
{
    const unsigned char *p = buf;
    while (size)
    {
        ssize_t n = write(fd, p, size);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) { if (n == 0) errno = EIO; return -1; }
        p += n;
        size -= (size_t) n;
    }
    return 0;
}

static int read_all(int fd, void *buf, size_t size)
{
    unsigned char *p = buf;
    while (size)
    {
        ssize_t n = read(fd, p, size);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0) { errno = EILSEQ; return -1; }
        p += n;
        size -= (size_t) n;
    }
    return 0;
}

static bool same_inode_state(const struct stat *a, const struct stat *b)
{
    return S_ISREG(a->st_mode) && S_ISREG(b->st_mode) &&
           a->st_nlink == b->st_nlink &&
           a->st_dev == b->st_dev && a->st_ino == b->st_ino &&
           a->st_size == b->st_size &&
           a->st_mtim.tv_sec == b->st_mtim.tv_sec &&
           a->st_mtim.tv_nsec == b->st_mtim.tv_nsec &&
           a->st_ctim.tv_sec == b->st_ctim.tv_sec &&
           a->st_ctim.tv_nsec == b->st_ctim.tv_nsec;
}

static bool same_file_state(const struct stat *a, const struct stat *b)
{
    return a->st_nlink == 1 && same_inode_state(a, b);
}

/* A valid image can be visible after rename even when the writer's final
 * directory fsync failed. Recovery must complete that durability boundary
 * before using the image for admission or an idempotent success response.
 * Keep the store lock and bind each sync to the exact validated inode. */
static int sync_component(int dirfd, const char *name, const struct stat *expected)
{
    int fd, e;
    struct stat actual, named;
    fd = openat(dirfd, name, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) return -1;
    if (fstat(fd, &actual) < 0) goto error;
    if (!same_file_state(expected, &actual)) { errno = EILSEQ; goto error; }
    if (fsync(fd) < 0 || fstat(fd, &actual) < 0 ||
        fstatat(dirfd, name, &named, AT_SYMLINK_NOFOLLOW) < 0)
        goto error;
    if (!same_file_state(expected, &actual) || !same_file_state(expected, &named))
    { errno = EILSEQ; goto error; }
    return close(fd);
error:
    e = errno; close(fd); errno = e; return -1;
}

static int read_component(int dirfd, const char *name, size_t max_len,
                          unsigned char **out, size_t *out_len,
                          struct stat *out_stat)
{
    int fd = -1, e;
    struct stat st, after;
    unsigned char *data;
    fd = openat(dirfd, name, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) return -1;
    if (fstat(fd, &st) < 0 || !S_ISREG(st.st_mode) || st.st_nlink != 1 ||
        st.st_size < 0 || (uint64_t) st.st_size > max_len)
    {
        e = errno ? errno : EILSEQ;
        close(fd); errno = e; return -1;
    }
    data = malloc(st.st_size ? (size_t) st.st_size : 1);
    if (!data) { close(fd); return -1; }
    if (read_all(fd, data, (size_t) st.st_size) < 0)
    {
        e = errno; free(data); close(fd); errno = e; return -1;
    }
    if (fstat(fd, &after) < 0)
    {
        e = errno;
        free(data); close(fd); errno = e; return -1;
    }
    if (!same_file_state(&st, &after))
    {
        e = EILSEQ;
        free(data); close(fd); errno = e; return -1;
    }
    if (close(fd) < 0) { e = errno; free(data); errno = e; return -1; }
    *out = data;
    *out_len = (size_t) st.st_size;
    if (out_stat) *out_stat = st;
    return 0;
}

static int exclusive_create(int dirfd, const char *name,
                            const unsigned char *data, size_t len)
{
    int fd, e;
    fd = openat(dirfd, name, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW |
                O_CLOEXEC, 0600);
    if (fd < 0) return -1;
    if (write_all(fd, data, len) < 0 || fsync(fd) < 0)
    { e = errno; close(fd); errno = e; return -1; }
    if (close(fd) < 0) return -1;
    return fsync(dirfd);
}

static int atomic_replace(int dirfd, const char *name,
                          const unsigned char *data, size_t len,
                          const struct stat *expected, int test_stage)
{
    char temp[128];
    int fd = -1, e, attempt;
    struct stat named;
#ifndef RLI_TESTING
    (void) test_stage;
#endif
    for (attempt = 0; attempt < 32; attempt++)
    {
        int n = snprintf(temp, sizeof(temp), "%s.tmp.%ld.%u", name,
                         (long) getpid(), ++temp_counter);
        if (n < 0 || (size_t) n >= sizeof(temp)) { errno = ENAMETOOLONG; return -1; }
        fd = openat(dirfd, temp, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW |
                    O_CLOEXEC, 0600);
        if (fd >= 0) break;
        if (errno != EEXIST) return -1;
    }
    if (fd < 0) { errno = EEXIST; return -1; }
    if (fstatat(dirfd, name, &named, AT_SYMLINK_NOFOLLOW) < 0)
        goto error;
    if (!same_file_state(expected, &named))
    { errno = EILSEQ; goto error; }
    if (write_all(fd, data, len) < 0 || fsync(fd) < 0)
        goto error;
    if (close(fd) < 0) { fd = -1; goto error; }
    fd = -1;
    rli_test_exit_at(test_stage);
    if (fstatat(dirfd, name, &named, AT_SYMLINK_NOFOLLOW) < 0)
        goto error;
    if (!same_file_state(expected, &named))
    { errno = EILSEQ; goto error; }
    if (renameat(dirfd, temp, dirfd, name) < 0 || fsync(dirfd) < 0)
        goto error;
    return 0;
error:
    e = errno;
    if (fd >= 0) close(fd);
    (void) unlinkat(dirfd, temp, 0);
    errno = e;
    return -1;
}

static void encode_common(unsigned char *out, const unsigned char magic[8],
                          const RliIdentity *id, uint32_t len, uint32_t count)
{
    memset(out, 0, RLI_HEADER);
    memcpy(out, magic, 8);
    put32(out + 8, RLI_VERSION);
    put32(out + 12, len);
    put64(out + 16, id->system_identifier);
    put32(out + 24, id->node_id);
    put32(out + 28, count);
    memcpy(out + 32, id->cluster_uuid, RLI_UUID_LEN);
}

static bool common_valid(const unsigned char *data, const unsigned char magic[8],
                         const RliIdentity *id, uint32_t len)
{
    return memcmp(data, magic, 8) == 0 && get32(data + 8) == RLI_VERSION &&
           get32(data + 12) == len &&
           get64(data + 16) == id->system_identifier &&
           get32(data + 24) == id->node_id &&
           memcmp(data + 32, id->cluster_uuid, RLI_UUID_LEN) == 0;
}

static void encode_witness(unsigned char out[RLI_WITNESS_LEN],
                           const RliIdentity *id, uint32_t count,
                           uint32_t prefix_crc)
{
    encode_common(out, witness_magic, id, RLI_WITNESS_LEN, count);
    put64(out + 48, count);
    put32(out + 56, prefix_crc);
    put32(out + 60, crc32(out, 60));
}

static void encode_record(unsigned char out[RLI_RECORD], const RliRecord *r)
{
    memset(out, 0, RLI_RECORD);
    put64(out, r->group_id);
    put64(out + 8, r->group_generation);
    put64(out + 16, r->local_incarnation);
    put64(out + 24, r->sequence);
    put32(out + 32, r->state);
    put64(out + 40, r->authorization_group_id);
    put64(out + 48, r->authorization_index);
    put64(out + 56, r->authorization_term);
    memcpy(out + 64, r->request_id, RLI_UUID_LEN);
    put32(out + 80, crc32(out, 80));
}

static void decode_record(const unsigned char *data, RliRecord *r)
{
    memset(r, 0, sizeof(*r));
    r->group_id = get64(data);
    r->group_generation = get64(data + 8);
    r->local_incarnation = get64(data + 16);
    r->sequence = get64(data + 24);
    r->state = get32(data + 32);
    r->authorization_group_id = get64(data + 40);
    r->authorization_index = get64(data + 48);
    r->authorization_term = get64(data + 56);
    memcpy(r->request_id, data + 64, RLI_UUID_LEN);
}

static int find_latest(const unsigned char *history, uint32_t count,
                       uint64_t gid, RliRecord *out)
{
    uint32_t i;
    for (i = count; i > 0; i--)
    {
        const unsigned char *record = history + RLI_HEADER + (size_t) (i - 1) * RLI_RECORD;
        if (get64(record) == gid)
        {
            if (out) decode_record(record, out);
            return 1;
        }
    }
    return 0;
}

static bool records_valid(const unsigned char *history, uint32_t count)
{
    typedef struct { uint64_t gid; RliRecord last; } Slot;
    Slot *slots;
    size_t cap = 1, i;
    bool valid = true;
    while (cap < (size_t) count * 2 + 1) cap *= 2;
    slots = calloc(cap, sizeof(*slots));
    if (!slots) return false;
    for (i = 0; i < count; i++)
    {
        const unsigned char *raw = history + RLI_HEADER + i * RLI_RECORD;
        RliRecord now;
        size_t pos;
        if (get32(raw + 36) != 0 || get32(raw + 84) != 0 ||
            get32(raw + 80) != crc32(raw, 80)) { valid = false; break; }
        decode_record(raw, &now);
        if (now.group_id == 0 && now.state == RLI_STATE_NODE_RETIRED)
        {
            size_t j;
            /* One terminal node seal, including the empty-node case. The
             * same history lock serializes the inventory and publication.
             * There can be no later data admission or rejoin in this store. */
            if (i + 1 != count || now.group_generation != 1 || now.local_incarnation != 1 ||
                now.sequence != i + 1 || now.authorization_group_id != 0 ||
                !now.authorization_index || !now.authorization_term || !nonzero_uuid(now.request_id))
            { valid = false; break; }
            for (j = 0; j < cap; j++)
                if (slots[j].gid && slots[j].last.state != RLI_STATE_RETIRED)
                { valid = false; break; }
            if (!valid) break;
            continue;
        }
        if (!now.group_id || !now.group_generation ||
            !now.local_incarnation || now.sequence != i + 1 ||
            (now.authorization_group_id != 0 &&
             now.authorization_group_id != now.group_id) ||
            !now.authorization_index || !now.authorization_term ||
            !nonzero_uuid(now.request_id) ||
            (now.state != RLI_STATE_ACTIVE && now.state != RLI_STATE_RETIRED &&
             now.state != RLI_STATE_STAGING))
        { valid = false; break; }
        pos = (size_t) (now.group_id * UINT64_C(11400714819323198485)) & (cap - 1);
        while (slots[pos].gid && slots[pos].gid != now.group_id)
            pos = (pos + 1) & (cap - 1);
        if (!slots[pos].gid)
        {
            if ((now.state != RLI_STATE_ACTIVE && now.state != RLI_STATE_STAGING) ||
                now.local_incarnation != 1 ||
                (now.state == RLI_STATE_ACTIVE && now.authorization_group_id != 0))
            { valid = false; break; }
            slots[pos].gid = now.group_id;
        }
        else if (now.state == RLI_STATE_RETIRED)
        {
            if ((slots[pos].last.state != RLI_STATE_ACTIVE &&
                 slots[pos].last.state != RLI_STATE_STAGING) ||
                now.group_generation != slots[pos].last.group_generation ||
                now.local_incarnation != slots[pos].last.local_incarnation)
            { valid = false; break; }
        }
        else if (now.state == RLI_STATE_STAGING)
        {
            if (slots[pos].last.state != RLI_STATE_RETIRED ||
                now.authorization_group_id != now.group_id ||
                now.group_generation < slots[pos].last.group_generation ||
                slots[pos].last.local_incarnation == UINT64_MAX ||
                now.local_incarnation != slots[pos].last.local_incarnation + 1)
            { valid = false; break; }
        }
        else if (slots[pos].last.state != RLI_STATE_STAGING ||
                 now.group_generation != slots[pos].last.group_generation ||
                 now.local_incarnation != slots[pos].last.local_incarnation)
        { valid = false; break; }
        if (slots[pos].last.group_id != 0 &&
            now.authorization_group_id == slots[pos].last.authorization_group_id &&
            (now.authorization_index < slots[pos].last.authorization_index ||
             now.authorization_term < slots[pos].last.authorization_term ||
             (now.authorization_index == slots[pos].last.authorization_index &&
              !(slots[pos].last.state == RLI_STATE_STAGING &&
                now.state == RLI_STATE_ACTIVE &&
                now.authorization_term == slots[pos].last.authorization_term))))
        { valid = false; break; }
        slots[pos].last = now;
    }
    free(slots);
    if (!valid)
        errno = EILSEQ;
    return valid;
}

static int load_locked_unchecked(int dirfd, const RliIdentity *id,
                       unsigned char **history_out, uint32_t *count_out,
                       struct stat *history_stat_out,
                       struct stat *witness_stat_out, bool repair_witness)
{
    unsigned char *history = NULL, *witness = NULL;
    size_t history_len = 0, witness_len = 0;
    uint32_t count, witnessed, prefix_crc, expected_crc;
    size_t expected_len;
    struct stat history_stat, witness_stat, named;
    int e;
    if (read_component(dirfd, RLI_HISTORY,
                       RLI_HEADER + (size_t) RLI_MAX_RECORDS * RLI_RECORD + RLI_TRAILER,
                       &history, &history_len, &history_stat) < 0 ||
        read_component(dirfd, RLI_WITNESS, RLI_WITNESS_LEN,
                       &witness, &witness_len, &witness_stat) < 0)
        goto error;
    if (history_len < RLI_HEADER + RLI_TRAILER ||
        !common_valid(history, history_magic, id, (uint32_t) history_len) ||
        witness_len != RLI_WITNESS_LEN ||
        !common_valid(witness, witness_magic, id, RLI_WITNESS_LEN) ||
        get32(witness + 60) != crc32(witness, 60) ||
        get64(witness + 48) != get32(witness + 28) ||
        get64(history + 48) != get32(history + 28) ||
        get64(history + 56) != 0)
        goto corrupt;
    count = get32(history + 28);
    witnessed = get32(witness + 28);
    expected_len = RLI_HEADER + (size_t) count * RLI_RECORD + RLI_TRAILER;
    if (count > RLI_MAX_RECORDS || expected_len != history_len ||
        witnessed > count ||
        get32(history + history_len - RLI_TRAILER) !=
            crc32(history, history_len - RLI_TRAILER))
        goto corrupt;
    if (!records_valid(history, count))
        goto error;
    prefix_crc = crc32(history + RLI_HEADER, (size_t) witnessed * RLI_RECORD);
    if (get32(witness + 56) != prefix_crc)
        goto corrupt;
    if (witnessed < count)
    {
        unsigned char fresh[RLI_WITNESS_LEN];

        if (!repair_witness)
        { errno = EAGAIN; goto error; }
        /* The witness must never get ahead of the directory entry whose
         * content it certifies, including a previous failed history rename
         * sync. Finish that boundary before publishing a newer witness. */
        if (sync_component(dirfd, RLI_HISTORY, &history_stat) < 0 || fsync(dirfd) < 0)
            goto error;
        expected_crc = crc32(history + RLI_HEADER, (size_t) count * RLI_RECORD);
        encode_witness(fresh, id, count, expected_crc);
        if (atomic_replace(dirfd, RLI_WITNESS, fresh, sizeof(fresh),
                           &witness_stat, 3) < 0)
            goto error;
        rli_test_exit_at(4);
        if (fstatat(dirfd, RLI_WITNESS, &witness_stat,
                    AT_SYMLINK_NOFOLLOW) < 0)
            goto error;
    }
    if (fstatat(dirfd, RLI_HISTORY, &named, AT_SYMLINK_NOFOLLOW) < 0 ||
        !same_file_state(&history_stat, &named) ||
        fstatat(dirfd, RLI_WITNESS, &named, AT_SYMLINK_NOFOLLOW) < 0 ||
        !same_file_state(&witness_stat, &named))
    { errno = EILSEQ; goto error; }
    if (sync_component(dirfd, RLI_HISTORY, &history_stat) < 0 ||
        sync_component(dirfd, RLI_WITNESS, &witness_stat) < 0 || fsync(dirfd) < 0)
        goto error;
    free(witness);
    *history_out = history;
    *count_out = count;
    if (history_stat_out) *history_stat_out = history_stat;
    if (witness_stat_out) *witness_stat_out = witness_stat;
    return 0;
corrupt:
    errno = EILSEQ;
error:
    e = errno;
    free(history);
    free(witness);
    errno = e;
    return -1;
}

/* All ordinary readers and writers take the same node lock before this
 * check. A present, malformed or uncertain pending file fences the store;
 * ENOENT alone does not prove freshness against the control quorum. */
static int pending_absent(int dirfd)
{
    struct stat st;
    if (fstatat(dirfd, RLI_PENDING, &st, AT_SYMLINK_NOFOLLOW) == 0)
    { errno = EBUSY; return -1; }
    return errno == ENOENT ? 0 : -1;
}

static int load_locked(int dirfd, const RliIdentity *id,
                       unsigned char **history_out, uint32_t *count_out,
                       struct stat *history_stat_out,
                       struct stat *witness_stat_out, bool repair_witness)
{
    if (pending_absent(dirfd) < 0) return -1;
    return load_locked_unchecked(dirfd, id, history_out, count_out,
                                 history_stat_out, witness_stat_out, repair_witness);
}

static int lock_open_mode(int dirfd, const RliIdentity *id,
                          bool wait, bool exclusive)
{
    int fd, e;
    unsigned char data[RLI_HEADER];
    struct flock fl;
    struct stat locked, named;
    fd = openat(dirfd, RLI_LOCK, O_RDWR | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) return -1;
    memset(&fl, 0, sizeof(fl));
    fl.l_type = exclusive ? F_WRLCK : F_RDLCK;
    fl.l_whence = SEEK_SET;
    while (fcntl(fd, wait ? F_SETLKW : F_SETLK, &fl) < 0)
    {
        if (errno == EINTR) continue;
        e = errno;
        /* POSIX permits EACCES as the lock-conflict spelling. Preserve
         * EACCES from open/stat as a real permission failure. */
        if (!wait && e == EACCES)
            e = EAGAIN;
        close(fd); errno = e; return -1;
    }
    /* POSIX fcntl record locks are process-associated: closing ANY other fd
     * for this inode would release the lock. Validate through this fd only. */
    if (fstat(fd, &locked) < 0 ||
        fstatat(dirfd, RLI_LOCK, &named, AT_SYMLINK_NOFOLLOW) < 0 ||
        !S_ISREG(locked.st_mode) || locked.st_nlink != 1 ||
        locked.st_size != RLI_HEADER ||
        locked.st_dev != named.st_dev || locked.st_ino != named.st_ino ||
        lseek(fd, 0, SEEK_SET) < 0 || read_all(fd, data, sizeof(data)) < 0)
        goto error;
    if (!common_valid(data, lock_magic, id, RLI_HEADER) ||
        get32(data + 28) != 0 || get64(data + 48) != 0 ||
        get32(data + 60) != crc32(data, 60))
    { errno = EILSEQ; goto error; }
    return fd;
error:
    e = errno; close(fd); errno = e; return -1;
}

static int lock_open(int dirfd, const RliIdentity *id)
{
    return lock_open_mode(dirfd, id, true, true);
}

static int lock_path_current(int dirfd, int lockfd)
{
    struct stat locked, named;
    /* Do not reopen/close this inode: that would release POSIX locks held
     * through lockfd. Sync the already validated descriptor instead. */
    if (fsync(lockfd) < 0 || fstat(lockfd, &locked) < 0 ||
        fstatat(dirfd, RLI_LOCK, &named, AT_SYMLINK_NOFOLLOW) < 0)
        return -1;
    if (!same_file_state(&locked, &named))
    { errno = EILSEQ; return -1; }
    return 0;
}

static int install_missing_component(int dirfd, const char *name,
                                     const unsigned char *data, size_t len);

/* linkat publishes a fully synced inode before removing its temporary name.
 * If a process exits between those steps, an exact retry may finish unlinking
 * the sole matching temporary hard link. Never touch another inode or an
 * unexpected name; ambiguous situations stay fenced for controlled repair. */
static int pending_finish_link(int dirfd, const unsigned char *expected, size_t len)
{
    const char prefix[] = RLI_PENDING ".repair.";
    int fd = -1, scanfd = -1, e, matches = 0, result = -1;
    DIR *dir = NULL;
    struct dirent *entry;
    struct stat st, named, temp;
    unsigned char *bytes = NULL;
    char match[NAME_MAX + 1];
    fd = openat(dirfd, RLI_PENDING, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0) return -1;
    if (fstat(fd, &st) < 0 || !S_ISREG(st.st_mode) || st.st_size < 0 ||
        (uint64_t) st.st_size != len || (st.st_nlink != 1 && st.st_nlink != 2))
    { errno = EILSEQ; goto done; }
    bytes = malloc(len ? len : 1);
    if (!bytes || read_all(fd, bytes, len) < 0) goto done;
    if (memcmp(bytes, expected, len)) { errno = EEXIST; goto done; }
    if (fstatat(dirfd, RLI_PENDING, &named, AT_SYMLINK_NOFOLLOW) < 0 ||
        !same_inode_state(&st, &named)) { errno = EILSEQ; goto done; }
    if (st.st_nlink == 1) { result = 0; goto done; }
    scanfd = dup(dirfd);
    if (scanfd < 0) goto done;
    dir = fdopendir(scanfd);
    if (!dir) goto done;
    scanfd = -1;
    for (;;)
    {
        errno = 0;
        entry = readdir(dir);
        if (!entry) { if (errno) goto done; break; }
        if (strncmp(entry->d_name, prefix, sizeof(prefix) - 1)) continue;
        if (fstatat(dirfd, entry->d_name, &temp, AT_SYMLINK_NOFOLLOW) < 0)
            goto done;
        if (S_ISREG(temp.st_mode) && temp.st_dev == st.st_dev && temp.st_ino == st.st_ino)
        {
            if (++matches > 1) { errno = EILSEQ; goto done; }
            if (strlen(entry->d_name) >= sizeof(match)) { errno = ENAMETOOLONG; goto done; }
            strcpy(match, entry->d_name);
        }
    }
    if (matches != 1 || fstatat(dirfd, match, &temp, AT_SYMLINK_NOFOLLOW) < 0 ||
        temp.st_dev != st.st_dev || temp.st_ino != st.st_ino ||
        fstatat(dirfd, RLI_PENDING, &named, AT_SYMLINK_NOFOLLOW) < 0 ||
        !same_inode_state(&st, &named)) { errno = EILSEQ; goto done; }
    if (unlinkat(dirfd, match, 0) < 0 || fsync(dirfd) < 0) goto done;
    result = 0;
done:
    e = errno;
    if (dir) closedir(dir);
    if (scanfd >= 0) close(scanfd);
    if (fd >= 0) close(fd);
    free(bytes); errno = e; return result;
}

int rli_create(const char *directory, const RliIdentity *id)
{
    int dirfd, e;
    unsigned char lock[RLI_HEADER], history[RLI_HEADER + RLI_TRAILER];
    unsigned char witness[RLI_WITNESS_LEN];
    struct stat st;
    if (!valid_identity(id)) { errno = EINVAL; return -1; }
    dirfd = open_directory(directory);
    if (dirfd < 0) return -1;
    {
        const char *names[] = {"postmaster.pid", RLI_LOCK, RLI_HISTORY, RLI_WITNESS, RLI_PENDING};
        unsigned i;
        for (i = 0; i < sizeof(names) / sizeof(names[0]); i++)
        {
            if (fstatat(dirfd, names[i], &st, AT_SYMLINK_NOFOLLOW) == 0)
            { close(dirfd); errno = EEXIST; return -1; }
            if (errno != ENOENT)
            { e = errno; close(dirfd); errno = e; return -1; }
        }
    }
    encode_common(lock, lock_magic, id, RLI_HEADER, 0);
    put32(lock + 60, crc32(lock, 60));
    encode_common(history, history_magic, id, sizeof(history), 0);
    put32(history + sizeof(history) - RLI_TRAILER,
          crc32(history, sizeof(history) - RLI_TRAILER));
    encode_witness(witness, id, 0, 0);
    if (exclusive_create(dirfd, RLI_LOCK, lock, sizeof(lock)) < 0 ||
        exclusive_create(dirfd, RLI_HISTORY, history, sizeof(history)) < 0 ||
        exclusive_create(dirfd, RLI_WITNESS, witness, sizeof(witness)) < 0)
    { e = errno; close(dirfd); errno = e; return -1; }
    if (close(dirfd) < 0) return -1;
    return 0;
}

int rli_anchor_stage(const char *directory, const RliIdentity *id,
                     const unsigned char incarnation[16],
                     const unsigned char request[16],
                     const unsigned char *previous, size_t previous_len,
                     const unsigned char *target, size_t target_len)
{
    int dirfd = -1, lockfd = -1, e, result = -1;
    unsigned char *current = NULL, *pending = NULL, *existing = NULL;
    size_t current_len, total, existing_len = 0;
    uint32_t count, i, target_count;
    struct stat pending_stat;
    bool pending_exists;
    const size_t max_history = RLI_HEADER + (size_t) RLI_MAX_RECORDS * RLI_RECORD + RLI_TRAILER;
    if (!valid_identity(id) || !incarnation || !nonzero_uuid(incarnation) ||
        !request || !nonzero_uuid(request) || !previous || !target ||
        previous_len < RLI_HEADER + RLI_TRAILER || previous_len > max_history ||
        target_len < RLI_HEADER + RLI_TRAILER || target_len > max_history)
    { errno = EINVAL; return -1; }
    dirfd = open_directory(directory);
    if (dirfd < 0) return -1;
    lockfd = lock_open_mode(dirfd, id, false, true);
    if (lockfd < 0) goto done;
    if (fstatat(dirfd, RLI_PENDING, &pending_stat, AT_SYMLINK_NOFOLLOW) == 0)
        pending_exists = true;
    else if (errno == ENOENT)
        pending_exists = false;
    else
        goto done;
    /* The only unchecked reader is this staging protocol. It cannot make
     * the history authoritative or clear a previously staged operation.
     * A pending publication may have stopped between history and witness;
     * never repair that pair without the exact control proof. */
    if (load_locked_unchecked(dirfd, id, &current, &count, NULL, NULL, !pending_exists) < 0)
        goto done;
    current_len = RLI_HEADER + (size_t) count * RLI_RECORD + RLI_TRAILER;
    if (previous_len != current_len || memcmp(previous, current, current_len) ||
        count == RLI_MAX_RECORDS || target_len != current_len + RLI_RECORD ||
        !common_valid(target, history_magic, id, (uint32_t) target_len))
    { errno = ESTALE; goto done; }
    target_count = get32(target + 28);
    if (target_count != count + 1 || get64(target + 48) != target_count ||
        get64(target + 56) != 0 ||
        memcmp(target + RLI_HEADER, current + RLI_HEADER, (size_t) count * RLI_RECORD) ||
        get32(target + target_len - RLI_TRAILER) != crc32(target, target_len - RLI_TRAILER) ||
        memcmp(target + RLI_HEADER + (size_t) count * RLI_RECORD + 64, request, 16) ||
        !records_valid(target, target_count))
    { errno = EILSEQ; goto done; }
    for (i = 0; i < count; i++)
        if (!memcmp(current + RLI_HEADER + (size_t) i * RLI_RECORD + 64, request, 16))
        { errno = EEXIST; goto done; }
    total = RLI_PENDING_HEADER + previous_len + target_len + RLI_TRAILER;
    pending = calloc(1, total);
    if (!pending) goto done;
    memcpy(pending, pending_magic, 8); put32(pending + 8, 1);
    put32(pending + 12, (uint32_t) total); put64(pending + 16, id->system_identifier);
    put32(pending + 24, id->node_id); put32(pending + 28, count);
    memcpy(pending + 32, id->cluster_uuid, 16); memcpy(pending + 48, incarnation, 16);
    memcpy(pending + 64, request, 16); put32(pending + 80, (uint32_t) previous_len);
    put32(pending + 84, (uint32_t) target_len);
    memcpy(pending + RLI_PENDING_HEADER, previous, previous_len);
    memcpy(pending + RLI_PENDING_HEADER + previous_len, target, target_len);
    put32(pending + total - RLI_TRAILER, crc32(pending, total - RLI_TRAILER));
    /* A crash during initial write must not publish a truncated pending
     * record: install_missing_component fsyncs an exclusive temporary file
     * before linking its complete inode to the final name. */
    if (install_missing_component(dirfd, RLI_PENDING, pending, total) < 0)
    {
        if (errno != EEXIST || pending_finish_link(dirfd, pending, total) < 0 ||
            read_component(dirfd, RLI_PENDING,
             RLI_PENDING_HEADER + 2 * max_history + RLI_TRAILER,
             &existing, &existing_len, &pending_stat) < 0)
            goto done;
        if (existing_len != total || memcmp(existing, pending, total))
        { errno = EEXIST; goto done; }
        if (sync_component(dirfd, RLI_PENDING, &pending_stat) < 0 || fsync(dirfd) < 0)
            goto done;
    }
    if (lock_path_current(dirfd, lockfd) < 0) goto done;
    result = 0;
done:
    e = errno; free(current); free(pending); free(existing);
    if (lockfd >= 0) close(lockfd);
    if (dirfd >= 0) close(dirfd);
    errno = e;
    return result;
}

void rli_anchor_pending_free(RliAnchorPending *pending)
{
    if (!pending) return;
    free(pending->previous); free(pending->target);
    memset(pending, 0, sizeof(*pending));
}

int rli_anchor_inspect(const char *directory, const RliIdentity *id,
                       RliAnchorPending *out)
{
    int dirfd = -1, lockfd = -1, fd = -1, e, result = -1;
    unsigned char *raw = NULL, *check = NULL, *previous, *target;
    size_t len, check_len = 0, previous_len, target_len;
    uint32_t count, i;
    struct stat st, checked;
    RliAnchorPending pending = {0};
    const size_t max_history = RLI_HEADER + (size_t) RLI_MAX_RECORDS * RLI_RECORD + RLI_TRAILER;

    if (!valid_identity(id) || !out) { errno = EINVAL; return -1; }
    memset(out, 0, sizeof(*out));
    dirfd = open_directory(directory);
    if (dirfd < 0) return -1;
    lockfd = lock_open_mode(dirfd, id, false, true);
    if (lockfd < 0) goto done;
    fd = openat(dirfd, RLI_PENDING, O_RDONLY | O_NOFOLLOW | O_CLOEXEC);
    if (fd < 0)
    {
        if (errno == ENOENT && fsync(dirfd) == 0 && lock_path_current(dirfd, lockfd) == 0)
            result = 0;
        goto done;
    }
    if (fstat(fd, &st) < 0 || !S_ISREG(st.st_mode) || st.st_size < 0 ||
        (st.st_nlink != 1 && st.st_nlink != 2) ||
        (uint64_t) st.st_size > RLI_PENDING_HEADER + 2 * max_history + RLI_TRAILER ||
        (uint64_t) st.st_size < RLI_PENDING_HEADER + 2 * (RLI_HEADER + RLI_TRAILER) + RLI_TRAILER)
    { errno = EILSEQ; goto done; }
    len = (size_t) st.st_size;
    raw = malloc(len);
    if (!raw || read_all(fd, raw, len) < 0) goto done;
    count = get32(raw + 28); previous_len = get32(raw + 80); target_len = get32(raw + 84);
    if (memcmp(raw, pending_magic, 8) || get32(raw + 8) != 1 || get32(raw + 12) != len ||
        get64(raw + 16) != id->system_identifier || get32(raw + 24) != id->node_id ||
        memcmp(raw + 32, id->cluster_uuid, 16) || !nonzero_uuid(raw + 48) ||
        !nonzero_uuid(raw + 64) || count >= RLI_MAX_RECORDS ||
        previous_len != RLI_HEADER + (size_t) count * RLI_RECORD + RLI_TRAILER ||
        target_len != previous_len + RLI_RECORD ||
        len != RLI_PENDING_HEADER + previous_len + target_len + RLI_TRAILER ||
        get32(raw + len - RLI_TRAILER) != crc32(raw, len - RLI_TRAILER))
    { errno = EILSEQ; goto done; }
    previous = raw + RLI_PENDING_HEADER; target = previous + previous_len;
    if (!common_valid(previous, history_magic, id, (uint32_t) previous_len) ||
        !common_valid(target, history_magic, id, (uint32_t) target_len) ||
        get32(previous + 28) != count || get64(previous + 48) != count ||
        get64(previous + 56) != 0 || get32(target + 28) != count + 1 ||
        get64(target + 48) != count + 1 || get64(target + 56) != 0 ||
        get32(previous + previous_len - RLI_TRAILER) != crc32(previous, previous_len - RLI_TRAILER) ||
        get32(target + target_len - RLI_TRAILER) != crc32(target, target_len - RLI_TRAILER) ||
        memcmp(previous + RLI_HEADER, target + RLI_HEADER, (size_t) count * RLI_RECORD) ||
        memcmp(target + RLI_HEADER + (size_t) count * RLI_RECORD + 64, raw + 64, 16) ||
        !records_valid(previous, count) || !records_valid(target, count + 1))
    { errno = EILSEQ; goto done; }
    for (i = 0; i < count; i++)
        if (!memcmp(previous + RLI_HEADER + (size_t) i * RLI_RECORD + 64, raw + 64, 16))
        { errno = EILSEQ; goto done; }
    if (pending_finish_link(dirfd, raw, len) < 0 ||
        read_component(dirfd, RLI_PENDING, RLI_PENDING_HEADER + 2 * max_history + RLI_TRAILER,
                       &check, &check_len, &checked) < 0 ||
        check_len != len || memcmp(check, raw, len) ||
        sync_component(dirfd, RLI_PENDING, &checked) < 0 || fsync(dirfd) < 0 ||
        lock_path_current(dirfd, lockfd) < 0)
    { if (!errno) errno = EILSEQ; goto done; }
    pending.previous = malloc(previous_len); pending.target = malloc(target_len);
    if (!pending.previous || !pending.target) goto done;
    memcpy(pending.previous, previous, previous_len); memcpy(pending.target, target, target_len);
    pending.previous_len = previous_len; pending.target_len = target_len;
    memcpy(pending.node_incarnation, raw + 48, 16); memcpy(pending.request_id, raw + 64, 16);
    *out = pending; memset(&pending, 0, sizeof(pending)); result = 1;
done:
    e = errno;
    rli_anchor_pending_free(&pending); free(raw); free(check);
    if (fd >= 0) close(fd);
    if (lockfd >= 0) close(lockfd);
    if (dirfd >= 0) close(dirfd);
    errno = e; return result;
}

int rli_get(const char *directory, const RliIdentity *id,
            uint64_t group_id, RliRecord *out)
{
    int dirfd, lockfd, found, e;
    unsigned char *history = NULL;
    uint32_t count;
    struct stat history_stat, witness_stat;
    if (!valid_identity(id) || !group_id || !out)
    { errno = EINVAL; return -1; }
    dirfd = open_directory(directory);
    if (dirfd < 0) return -1;
    lockfd = lock_open(dirfd, id);
    if (lockfd < 0) { e = errno; close(dirfd); errno = e; return -1; }
    if (load_locked(dirfd, id, &history, &count,
                    &history_stat, &witness_stat, true) < 0)
    { e = errno; close(lockfd); close(dirfd); errno = e; return -1; }
    found = find_latest(history, count, group_id, out);
    if (lock_path_current(dirfd, lockfd) < 0)
    { e = errno; free(history); close(lockfd); close(dirfd); errno = e; return -1; }
    free(history); close(lockfd); close(dirfd);
    return found;
}

/* Unlike the offline blocking getter, runtime callers cannot wait in
 * F_SETLKW: PostgreSQL's cancellation signal merely interrupts that syscall
 * and a library EINTR retry would hide the pending backend interrupt. */
int rli_try_get(const char *directory, const RliIdentity *id,
                uint64_t group_id, RliRecord *out)
{
    int dirfd, lockfd, found, e;
    unsigned char *history = NULL;
    uint32_t count;
    RliRecord row;
    if (!valid_identity(id) || !group_id || !out)
    { errno = EINVAL; return -1; }
    dirfd = open_directory(directory);
    if (dirfd < 0) return -1;
    lockfd = lock_open_mode(dirfd, id, false, false);
    if (lockfd < 0) { e = errno; close(dirfd); errno = e; return -1; }
    if (load_locked(dirfd, id, &history, &count, NULL, NULL, false) < 0)
    {
        e = errno;
        close(lockfd);
        if (e != EAGAIN) { close(dirfd); errno = e; return -1; }
        lockfd = lock_open_mode(dirfd, id, false, true);
        if (lockfd < 0) { e = errno; close(dirfd); errno = e; return -1; }
        if (load_locked(dirfd, id, &history, &count, NULL, NULL, true) < 0)
            goto fail;
    }
    found = find_latest(history, count, group_id, &row);
    if (lock_path_current(dirfd, lockfd) < 0) goto fail;
    if (found == 1) *out = row;
    free(history); close(lockfd); close(dirfd);
    return found;
fail:
    e = errno; free(history); close(lockfd); close(dirfd); errno = e; return -1;
}

int rli_validate_store(const char *directory, const RliIdentity *id)
{
    int dirfd, lockfd, e;
    unsigned char *history = NULL;
    uint32_t count;
    if (!valid_identity(id)) { errno = EINVAL; return -1; }
    dirfd = open_directory(directory);
    if (dirfd < 0) return -1;
    /* Healthy admission is read-only. Concurrent readers share F_RDLCK;
     * legitimate writers create temporary unavailability, never an
     * indefinite wait or a false corruption diagnosis. */
    lockfd = lock_open_mode(dirfd, id, false, false);
    if (lockfd < 0) { e = errno; close(dirfd); errno = e; return -1; }
    if (load_locked(dirfd, id, &history, &count, NULL, NULL, false) < 0)
    {
        e = errno;
        close(lockfd);
        if (e != EAGAIN)
        { close(dirfd); errno = e; return -1; }
        /* Only a valid history-ahead witness can reach this point. Recheck
         * under an exclusive lock before completing the durable catch-up.
         * A concurrent transition may own that lock; the caller retries. */
        lockfd = lock_open_mode(dirfd, id, false, true);
        if (lockfd < 0)
        { e = errno; close(dirfd); errno = e; return -1; }
        if (load_locked(dirfd, id, &history, &count, NULL, NULL, true) < 0)
        {
            e = errno; close(lockfd); close(dirfd); errno = e; return -1;
        }
    }
    if (lock_path_current(dirfd, lockfd) < 0)
    { e = errno; free(history); close(lockfd); close(dirfd); errno = e; return -1; }
    free(history); close(lockfd); close(dirfd);
    return 0;
}

static int compare_latest(const void *a, const void *b)
{
    const RliRecord *left = a, *right = b;
    if (left->group_id != right->group_id)
        return left->group_id < right->group_id ? -1 : 1;
    if (left->sequence == right->sequence) return 0;
    return left->sequence > right->sequence ? -1 : 1;
}

static int export_history_mode(const char *directory, const RliIdentity *id,
                               unsigned char **bytes, size_t *length,
                               uint64_t *sequence, bool repair_witness)
{
    int dirfd, lockfd, e;
    unsigned char *history = NULL;
    uint32_t count;

    if (!bytes || !length || !sequence || !valid_identity(id))
    { errno = EINVAL; return -1; }
    *bytes = NULL;
    *length = 0;
    *sequence = 0;
    dirfd = open_directory(directory);
    if (dirfd < 0) return -1;
    lockfd = lock_open_mode(dirfd, id, false, repair_witness);
    if (lockfd < 0) { e = errno; close(dirfd); errno = e; return -1; }
    if (load_locked(dirfd, id, &history, &count, NULL, NULL, repair_witness) < 0 ||
        lock_path_current(dirfd, lockfd) < 0)
    {
        e = errno;
        free(history);
        close(lockfd);
        close(dirfd);
        errno = e;
        return -1;
    }
    close(lockfd);
    close(dirfd);
    *bytes = history;
    *length = RLI_HEADER + (size_t) count * RLI_RECORD + RLI_TRAILER;
    *sequence = count;
    return 0;
}

int rli_export_history(const char *directory, const RliIdentity *id,
                       unsigned char **bytes, size_t *length, uint64_t *sequence)
{
    return export_history_mode(directory, id, bytes, length, sequence, true);
}

int rli_export_history_shared(const char *directory, const RliIdentity *id,
                              unsigned char **bytes, size_t *length, uint64_t *sequence)
{
    return export_history_mode(directory, id, bytes, length, sequence, false);
}

static int export_history_prefix_mode(const char *directory, const RliIdentity *id,
                                       uint64_t sequence, unsigned char **bytes,
                                       size_t *length, bool repair_witness)
{
    unsigned char *history;
    size_t full_len, prefix_len;
    uint64_t current;

    if (!bytes || !length) { errno = EINVAL; return -1; }
    *bytes = NULL;
    *length = 0;
    if (export_history_mode(directory, id, &history, &full_len, &current, repair_witness) < 0)
        return -1;
    if (sequence > current)
    { free(history); errno = ESTALE; return -1; }
    /* A future multi-record event may only be anchored at a complete event
     * boundary; keep the historical validator authoritative for this too. */
    if (!records_valid(history, (uint32_t) sequence))
    { int e = errno; free(history); errno = e; return -1; }
    prefix_len = RLI_HEADER + (size_t) sequence * RLI_RECORD + RLI_TRAILER;
    put32(history + 12, (uint32_t) prefix_len);
    put32(history + 28, (uint32_t) sequence);
    put64(history + 48, sequence);
    put32(history + prefix_len - RLI_TRAILER,
          crc32(history, prefix_len - RLI_TRAILER));
    *bytes = history;
    *length = prefix_len;
    return 0;
}

int rli_export_history_prefix(const char *directory, const RliIdentity *id,
                              uint64_t sequence, unsigned char **bytes,
                              size_t *length)
{
    return export_history_prefix_mode(directory, id, sequence, bytes, length, true);
}

int rli_export_history_prefix_shared(const char *directory, const RliIdentity *id,
                                     uint64_t sequence, unsigned char **bytes,
                                     size_t *length)
{
    return export_history_prefix_mode(directory, id, sequence, bytes, length, false);
}

int rli_find_request(const char *directory, const RliIdentity *id,
                      const unsigned char request[16], RliRecord *out)
{
    unsigned char *history;
    size_t length;
    uint64_t sequence, i;
    int found = 0;
    RliRecord record;

    if (!request || !nonzero_uuid(request) || !out)
    { errno = EINVAL; return -1; }
    if (rli_export_history_shared(directory, id, &history, &length, &sequence) < 0)
        return -1;
    for (i = 0; i < sequence; i++)
    {
        const unsigned char *raw = history + RLI_HEADER + (size_t)i * RLI_RECORD;
        if (!memcmp(raw + 64, request, 16))
        {
            decode_record(raw, &record);
            found++;
        }
    }
    free(history);
    if (found > 1) { errno = EILSEQ; return -1; }
    if (found) *out = record;
    return found;
}

int rli_list(const char *directory, const RliIdentity *id,
             RliRecord **records, size_t *out_count)
{
    int dirfd, lockfd, e;
    unsigned char *history = NULL;
    RliRecord *rows = NULL;
    uint32_t count, i;
    size_t used = 0;
    if (!records || !out_count) { errno = EINVAL; return -1; }
    *records = NULL;
    *out_count = 0;
    if (!valid_identity(id)) { errno = EINVAL; return -1; }
    dirfd = open_directory(directory);
    if (dirfd < 0) return -1;
    lockfd = lock_open_mode(dirfd, id, false, false);
    if (lockfd < 0) { e = errno; close(dirfd); errno = e; return -1; }
    if (load_locked(dirfd, id, &history, &count, NULL, NULL, false) < 0)
    {
        e = errno;
        close(lockfd);
        if (e != EAGAIN) { close(dirfd); errno = e; return -1; }
        lockfd = lock_open_mode(dirfd, id, false, true);
        if (lockfd < 0) { e = errno; close(dirfd); errno = e; return -1; }
        if (load_locked(dirfd, id, &history, &count, NULL, NULL, true) < 0)
            goto fail;
    }
    if (count != 0)
    {
        rows = calloc(count, sizeof(*rows));
        if (rows == NULL) goto fail;
        for (i = 0; i < count; i++)
            decode_record(history + RLI_HEADER + (size_t) i * RLI_RECORD, &rows[i]);
        qsort(rows, count, sizeof(*rows), compare_latest);
        for (i = 0; i < count; i++)
            if (used == 0 || rows[i].group_id != rows[used - 1].group_id)
                rows[used++] = rows[i];
    }
    if (lock_path_current(dirfd, lockfd) < 0) goto fail;
    free(history);
    close(lockfd);
    close(dirfd);
    *records = rows;
    *out_count = used;
    return 0;
fail:
    e = errno;
    free(history);
    free(rows);
    close(lockfd);
    close(dirfd);
    errno = e;
    return -1;
}

static bool retry_same(const RliRecord *old, uint64_t gen,
                       uint64_t expected, uint32_t state, uint64_t auth_group,
                       uint64_t index,
                       uint64_t term, const unsigned char request_id[16])
{
    return old->group_generation == gen && old->state == state &&
           old->authorization_group_id == auth_group &&
           old->authorization_index == index && old->authorization_term == term &&
           memcmp(old->request_id, request_id, 16) == 0 &&
           (expected == old->local_incarnation ||
            ((state == RLI_STATE_STAGING || state == RLI_STATE_ACTIVE) &&
             old->local_incarnation >= 1 &&
             expected == old->local_incarnation - 1));
}

int rli_node_retirement(const char *directory, const RliIdentity *id, RliRecord *out)
{
    RliRecord *rows = NULL;
    size_t count = 0;
    int found;
    if (!out) { errno = EINVAL; return -1; }
    if (rli_list(directory, id, &rows, &count) < 0) return -1;
    found = count > 0 && rows[0].group_id == 0 && rows[0].state == RLI_STATE_NODE_RETIRED;
    if (found) *out = rows[0];
    free(rows);
    return found;
}

static int history_is_drained(const unsigned char *history, uint32_t count)
{
    RliRecord *rows;
    uint32_t i;
    int drained = 1;
    if (!count) return 1;
    rows = calloc(count, sizeof(*rows));
    if (!rows) return -1;
    for (i = 0; i < count; i++)
        decode_record(history + RLI_HEADER + (size_t)i * RLI_RECORD, &rows[i]);
    qsort(rows, count, sizeof(*rows), compare_latest);
    for (i = 0; i < count; i++)
        if ((i == 0 || rows[i].group_id != rows[i - 1].group_id) &&
            rows[i].state != RLI_STATE_RETIRED)
        { drained = 0; break; }
    free(rows);
    return drained;
}

static int rli_transition_internal(const char *directory, const RliIdentity *id,
                   uint64_t group_id, uint64_t group_generation,
                   uint64_t expected_incarnation, uint32_t new_state,
                   uint64_t authorization_group_id,
                   uint64_t authorization_index, uint64_t authorization_term,
                   const unsigned char request_id[16], RliRecord *out, bool wait,
                   bool retire_node)
{
    int dirfd = -1, lockfd = -1, e, found;
    unsigned char *history = NULL, witness[RLI_WITNESS_LEN], raw[RLI_RECORD];
    uint32_t count;
    size_t new_len;
    struct stat history_stat, witness_stat;
    RliRecord old, next;
    if (!valid_identity(id) || (!group_id && !retire_node) || !group_generation ||
        (authorization_group_id != 0 && authorization_group_id != group_id) ||
        !authorization_index || !authorization_term || !request_id ||
        !nonzero_uuid(request_id) || !out ||
        (retire_node ? (group_id != 0 || group_generation != 1 || expected_incarnation != 0 ||
                        authorization_group_id != 0 || new_state != RLI_STATE_NODE_RETIRED) :
         (new_state != RLI_STATE_ACTIVE && new_state != RLI_STATE_RETIRED &&
          new_state != RLI_STATE_STAGING)))
    { errno = EINVAL; return -1; }
    dirfd = open_directory(directory);
    if (dirfd < 0) return -1;
    lockfd = lock_open_mode(dirfd, id, wait, true);
    if (lockfd < 0) goto error;
    if (load_locked(dirfd, id, &history, &count,
                    &history_stat, &witness_stat, true) < 0) goto error;
    rli_test_pause_after_load();
    {
        RliRecord seal;
        if (find_latest(history, count, 0, &seal))
        {
            if (retire_node && seal.authorization_index == authorization_index &&
                seal.authorization_term == authorization_term &&
                memcmp(seal.request_id, request_id, 16) == 0)
            {
                if (lock_path_current(dirfd, lockfd) < 0) goto error;
                *out = seal; free(history); close(lockfd); close(dirfd); return 0;
            }
            errno = ESTALE; goto error;
        }
        if (retire_node)
        {
            int drained = history_is_drained(history, count);
            if (drained < 0) goto error;
            if (!drained) { errno = EBUSY; goto error; }
        }
    }
    found = find_latest(history, count, group_id, &old);
    if (found && retry_same(&old, group_generation, expected_incarnation,
                            new_state, authorization_group_id, authorization_index,
                            authorization_term, request_id))
    {
        if (lock_path_current(dirfd, lockfd) < 0) goto error;
        *out = old; free(history); close(lockfd); close(dirfd); return 0;
    }
    if (count == RLI_MAX_RECORDS) { errno = ENOSPC; goto error; }
    if (found && old.authorization_group_id == authorization_group_id &&
        (authorization_index < old.authorization_index ||
         authorization_term < old.authorization_term ||
         (authorization_index == old.authorization_index &&
          !(old.state == RLI_STATE_STAGING &&
            new_state == RLI_STATE_ACTIVE &&
            authorization_term == old.authorization_term))))
    { errno = ESTALE; goto error; }
    {
        uint32_t i;
        for (i = 0; i < count; i++)
        {
            const unsigned char *prior = history + RLI_HEADER + (size_t) i * RLI_RECORD;
            if (memcmp(prior + 64, request_id, 16) == 0)
            { errno = EEXIST; goto error; }
        }
    }
    memset(&next, 0, sizeof(next));
    next.group_id = group_id;
    next.group_generation = group_generation;
    next.sequence = count + 1;
    next.state = new_state;
    next.authorization_group_id = authorization_group_id;
    next.authorization_index = authorization_index;
    next.authorization_term = authorization_term;
    memcpy(next.request_id, request_id, 16);
    if (!found)
    {
        if (expected_incarnation != 0 ||
            (!retire_node && new_state != RLI_STATE_STAGING &&
             (new_state != RLI_STATE_ACTIVE || authorization_group_id != 0)))
        { errno = ESTALE; goto error; }
        next.local_incarnation = 1;
    }
    else if (new_state == RLI_STATE_RETIRED)
    {
        if ((old.state != RLI_STATE_ACTIVE && old.state != RLI_STATE_STAGING) ||
            old.group_generation != group_generation ||
            expected_incarnation != old.local_incarnation)
        { errno = ESTALE; goto error; }
        next.local_incarnation = old.local_incarnation;
    }
    else if (new_state == RLI_STATE_STAGING)
    {
        if (old.state != RLI_STATE_RETIRED ||
            authorization_group_id != group_id ||
            group_generation < old.group_generation ||
            old.local_incarnation == UINT64_MAX ||
            expected_incarnation != old.local_incarnation)
        { errno = ESTALE; goto error; }
        next.local_incarnation = old.local_incarnation + 1;
    }
    else
    {
        if (old.state != RLI_STATE_STAGING ||
            group_generation != old.group_generation ||
            expected_incarnation != old.local_incarnation)
        { errno = ESTALE; goto error; }
        next.local_incarnation = old.local_incarnation;
    }
    new_len = RLI_HEADER + (size_t) (count + 1) * RLI_RECORD + RLI_TRAILER;
    {
        unsigned char *expanded = realloc(history, new_len);
        if (!expanded) goto error;
        history = expanded;
    }
    encode_record(raw, &next);
    memcpy(history + RLI_HEADER + (size_t) count * RLI_RECORD, raw, RLI_RECORD);
    put32(history + 12, (uint32_t) new_len);
    put32(history + 28, count + 1);
    put64(history + 48, count + 1);
    put32(history + new_len - RLI_TRAILER,
          crc32(history, new_len - RLI_TRAILER));
    encode_witness(witness, id, count + 1,
                   crc32(history + RLI_HEADER, (size_t) (count + 1) * RLI_RECORD));
    if (atomic_replace(dirfd, RLI_HISTORY, history, new_len,
                       &history_stat, 1) < 0)
        goto error;
    rli_test_exit_at(2);
    if (atomic_replace(dirfd, RLI_WITNESS, witness,
                       sizeof(witness), &witness_stat, 3) < 0)
        goto error;
    rli_test_exit_at(4);
    if (lock_path_current(dirfd, lockfd) < 0)
        goto error;
    *out = next;
    free(history); close(lockfd); close(dirfd);
    return 0;
error:
    e = errno;
    free(history);
    if (lockfd >= 0) close(lockfd);
    if (dirfd >= 0) close(dirfd);
    errno = e;
    return -1;
}

int rli_transition(const char *directory, const RliIdentity *id,
                   uint64_t group_id, uint64_t group_generation,
                   uint64_t expected_incarnation, uint32_t new_state,
                   uint64_t authorization_group_id,
                   uint64_t authorization_index, uint64_t authorization_term,
                   const unsigned char request_id[16], RliRecord *out)
{
    return rli_transition_internal(directory, id, group_id, group_generation,
                                    expected_incarnation, new_state,
                                    authorization_group_id, authorization_index,
                                    authorization_term, request_id, out, true, false);
}

int rli_try_transition(const char *directory, const RliIdentity *id,
                   uint64_t group_id, uint64_t group_generation,
                   uint64_t expected_incarnation, uint32_t new_state,
                   uint64_t authorization_group_id,
                   uint64_t authorization_index, uint64_t authorization_term,
                   const unsigned char request_id[16], RliRecord *out)
{
    return rli_transition_internal(directory, id, group_id, group_generation,
                                    expected_incarnation, new_state,
                                    authorization_group_id, authorization_index,
                                    authorization_term, request_id, out, false, false);
}

int rli_try_retire_node(const char *directory, const RliIdentity *id,
                         uint64_t index, uint64_t term,
                         const unsigned char request[16], RliRecord *out)
{
    return rli_transition_internal(directory, id, 0, 1, 0, RLI_STATE_NODE_RETIRED,
                                    0, index, term, request, out, false, true);
}

int rli_validate_active(const char *directory, const RliIdentity *id,
                        uint64_t group_id, uint64_t group_generation,
                        uint64_t local_incarnation)
{
    RliRecord current;
    int found;
    if (!group_generation || !local_incarnation)
    { errno = EINVAL; return -1; }
    found = rli_get(directory, id, group_id, &current);
    if (found <= 0) return found;
    return current.state == RLI_STATE_ACTIVE &&
           current.group_generation == group_generation &&
           current.local_incarnation == local_incarnation;
}

static const char *const component_names[3] =
    { RLI_LOCK, RLI_HISTORY, RLI_WITNESS };

static size_t component_limit(unsigned i)
{
    return i == 1 ? RLI_HEADER + (size_t) RLI_MAX_RECORDS * RLI_RECORD +
                    RLI_TRAILER : RLI_HEADER;
}

static bool component_valid_any(unsigned i, const unsigned char *data, size_t len)
{
    uint32_t count;
    if (i == 0)
        return len == RLI_HEADER && memcmp(data, lock_magic, 8) == 0 &&
               get32(data + 8) == RLI_VERSION && get32(data + 12) == len &&
               get32(data + 28) == 0 && get64(data + 48) == 0 &&
               get32(data + 60) == crc32(data, 60);
    if (i == 2)
        return len == RLI_WITNESS_LEN &&
               memcmp(data, witness_magic, 8) == 0 &&
               get32(data + 8) == RLI_VERSION && get32(data + 12) == len &&
               get64(data + 48) == get32(data + 28) &&
               get32(data + 60) == crc32(data, 60);
    if (len < RLI_HEADER + RLI_TRAILER ||
        memcmp(data, history_magic, 8) != 0 ||
        get32(data + 8) != RLI_VERSION || get32(data + 12) != len)
        return false;
    count = get32(data + 28);
    return count <= RLI_MAX_RECORDS &&
           len == RLI_HEADER + (size_t) count * RLI_RECORD + RLI_TRAILER &&
           get64(data + 48) == count && get64(data + 56) == 0 &&
           get32(data + len - RLI_TRAILER) == crc32(data, len - RLI_TRAILER) &&
           records_valid(data, count);
}

static void free_components(unsigned char *data[3])
{
    unsigned i;
    for (i = 0; i < 3; i++) free(data[i]);
}

static int offline_read_complete(int dirfd, const RliIdentity *id,
                                 unsigned char *data[3], size_t len[3],
                                 struct stat stamps[3])
{
    unsigned i;
    uint32_t count;
    for (i = 0; i < 3; i++)
    {
        if (read_component(dirfd, component_names[i], component_limit(i),
                           &data[i], &len[i], &stamps[i]) < 0)
            return -1;
        if (!component_valid_any(i, data[i], len[i]))
        { errno = EILSEQ; return -1; }
    }
    if (!common_valid(data[0], lock_magic, id, RLI_HEADER) ||
        !common_valid(data[1], history_magic, id, (uint32_t) len[1]) ||
        !common_valid(data[2], witness_magic, id, RLI_WITNESS_LEN))
    { errno = EILSEQ; return -1; }
    count = get32(data[1] + 28);
    if (get32(data[2] + 28) != count ||
        get32(data[2] + 56) !=
        crc32(data[1] + RLI_HEADER, (size_t) count * RLI_RECORD))
    { errno = EILSEQ; return -1; }
    return 0;
}

static int refuse_running(int dirfd)
{
    struct stat st;
    if (pending_absent(dirfd) < 0) return -1;
    if (fstatat(dirfd, "postmaster.pid", &st, AT_SYMLINK_NOFOLLOW) == 0)
    { errno = EBUSY; return -1; }
    return errno == ENOENT ? 0 : -1;
}

static int install_missing_component(int dirfd, const char *name,
                                     const unsigned char *data, size_t len)
{
    char temp[128];
    int fd, e, n;
    n = snprintf(temp, sizeof(temp), "%s.repair.%ld.%u", name,
                 (long) getpid(), ++temp_counter);
    if (n < 0 || (size_t) n >= sizeof(temp))
    { errno = ENAMETOOLONG; return -1; }
    fd = openat(dirfd, temp, O_WRONLY | O_CREAT | O_EXCL |
                O_NOFOLLOW | O_CLOEXEC, 0600);
    if (fd < 0) return -1;
    if (write_all(fd, data, len) < 0 || fsync(fd) < 0)
    { e = errno; close(fd); unlinkat(dirfd, temp, 0); errno = e; return -1; }
    if (close(fd) < 0)
    { e = errno; unlinkat(dirfd, temp, 0); errno = e; return -1; }
    /* linkat never overwrites a component created by a racing actor. The
     * copied file is fully synced before its final name becomes visible. */
    if (linkat(dirfd, temp, dirfd, name, 0) < 0)
    { e = errno; unlinkat(dirfd, temp, 0); errno = e; return -1; }
    if (unlinkat(dirfd, temp, 0) < 0 || fsync(dirfd) < 0)
        return -1;
    return 0;
}

int rli_restore_one_component(const char *directory,
                              const char *backup_directory,
                              const RliIdentity *id,
                              const char *component)
{
    int target = -1, backup = -1, selected = -1, e, result = -1;
    unsigned i;
    unsigned char *source_data[3] = {NULL, NULL, NULL};
    unsigned char *target_data = NULL;
    size_t source_len[3] = {0, 0, 0}, target_len = 0;
    struct stat source_stat[3], target_stat, dir_stat, named;
    char damaged[128];
    if (!valid_identity(id) || !component)
    { errno = EINVAL; return -1; }
    for (i = 0; i < 3; i++)
        if (strcmp(component, component_names[i] + strlen("pg_raft_local_incarnation.")) == 0)
            selected = (int) i;
    if (selected < 0) { errno = EINVAL; return -1; }
    target = open_directory(directory);
    if (target < 0) return -1;
    backup = open_directory(backup_directory);
    if (backup < 0) goto done;
    if (fstat(target, &dir_stat) < 0 || dir_stat.st_uid != geteuid())
    { errno = EPERM; goto done; }
    if (fstat(backup, &named) < 0 ||
        (dir_stat.st_dev == named.st_dev && dir_stat.st_ino == named.st_ino))
    { errno = EINVAL; goto done; }
    if (refuse_running(target) < 0 || refuse_running(backup) < 0)
        goto done;
    if (offline_read_complete(backup, id, source_data,
                              source_len, source_stat) < 0)
        goto done;
    for (i = 0; i < 3; i++)
    {
        unsigned char *compare = NULL;
        size_t compare_len = 0;
        struct stat compared;
        if ((int) i == selected) continue;
        if (read_component(target, component_names[i], component_limit(i),
                           &compare, &compare_len, &compared) < 0)
            goto done;
        if (compare_len != source_len[i] ||
            memcmp(compare, source_data[i], compare_len) != 0)
        { free(compare); errno = EILSEQ; goto done; }
        free(compare);
    }
    if (read_component(target, component_names[selected],
                       component_limit((unsigned) selected),
                       &target_data, &target_len, &target_stat) == 0)
    {
        if (component_valid_any((unsigned) selected, target_data, target_len))
        { errno = EEXIST; goto done; }
        if (refuse_running(target) < 0) goto done;
        {
            int n = snprintf(damaged, sizeof(damaged), "%s.damaged.%ld.%u",
                             component_names[selected], (long) getpid(),
                             ++temp_counter);
            if (n < 0 || (size_t) n >= sizeof(damaged))
            { errno = ENAMETOOLONG; goto done; }
        }
        if (fstatat(target, damaged, &named, AT_SYMLINK_NOFOLLOW) == 0)
        { errno = EEXIST; goto done; }
        if (errno != ENOENT) goto done;
        if (fstatat(target, component_names[selected], &named,
                    AT_SYMLINK_NOFOLLOW) < 0 ||
            !same_file_state(&target_stat, &named))
        { errno = EILSEQ; goto done; }
        if (renameat(target, component_names[selected], target, damaged) < 0 ||
            fsync(target) < 0)
            goto done;
    }
    else if (errno != ENOENT)
        goto done;
    for (i = 0; i < 3; i++)
    {
        if (fstatat(backup, component_names[i], &named,
                    AT_SYMLINK_NOFOLLOW) < 0 ||
            !same_file_state(&source_stat[i], &named))
        { errno = EILSEQ; goto done; }
    }
    if (refuse_running(target) < 0 ||
        install_missing_component(target, component_names[selected],
                                  source_data[selected], source_len[selected]) < 0)
        goto done;
    {
        unsigned char *verified[3] = {NULL, NULL, NULL};
        size_t verified_len[3] = {0, 0, 0};
        struct stat verified_stat[3];
        if (offline_read_complete(target, id, verified,
                                  verified_len, verified_stat) == 0)
            result = 0;
        free_components(verified);
    }
done:
    e = errno;
    free(target_data);
    free_components(source_data);
    if (backup >= 0) close(backup);
    if (target >= 0) close(target);
    errno = result == 0 ? 0 : e;
    return result;
}
