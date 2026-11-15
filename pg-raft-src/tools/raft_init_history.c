/* Private companion to pg_raft_initdb; not a legacy migration utility. */
#define _GNU_SOURCE
#include "raft_seen_index.h"
#include "raft_cluster_identity.h"
#include "raft_local_incarnation.h"
#include "raft_bootstrap_format.h"
#include "raft_durable_log.h"
#include <errno.h>
#include <fcntl.h>
#include <stddef.h>
#include <stdint.h>
#include <stdio.h>
#include <stdlib.h>
#include <string.h>
#include <unistd.h>

/* Only pg_raft_initdb calls this companion, after initdb has finished in the
 * new directory it exclusively claimed. Initialize the control journal here,
 * before publishing the cluster identity. Runtime recovery must never infer
 * first use from missing hardstate/seen files. Partial output stays fenced by
 * the absent final cluster identity, and is never overwritten on a retry. */
static int
write_initial_file(const char *directory, const char *name,
                   const void *bytes, size_t length)
{
    int dirfd, fd, saved;
    size_t offset = 0;

    dirfd = open(directory, O_RDONLY | O_DIRECTORY | O_NOFOLLOW | O_CLOEXEC);
    if (dirfd < 0) return -1;
    fd = openat(dirfd, name, O_WRONLY | O_CREAT | O_EXCL | O_NOFOLLOW | O_CLOEXEC, 0600);
    if (fd < 0) { saved = errno; close(dirfd); errno = saved; return -1; }
    while (offset < length)
    {
        ssize_t n = write(fd, (const char *) bytes + offset, length - offset);
        if (n < 0 && errno == EINTR) continue;
        if (n <= 0)
        {
            saved = n == 0 ? EIO : errno;
            close(fd); close(dirfd); errno = saved; return -1;
        }
        offset += (size_t) n;
    }
    while (fsync(fd) != 0)
        if (errno != EINTR) { saved = errno; close(fd); close(dirfd); errno = saved; return -1; }
    if (close(fd) != 0) { saved = errno; close(dirfd); errno = saved; return -1; }
    while (fsync(dirfd) != 0)
        if (errno != EINTR) { saved = errno; close(dirfd); errno = saved; return -1; }
    return close(dirfd);
}

static uint32_t
initial_crc32c(const void *bytes, size_t length)
{
    const unsigned char *p = bytes;
    uint32_t crc = UINT32_MAX;
    size_t i;
    unsigned bit;
    for (i = 0; i < length; i++)
    {
        crc ^= p[i];
        for (bit = 0; bit < 8; bit++)
            crc = (crc >> 1) ^ (UINT32_C(0x82f63b78) & (uint32_t) -(int32_t) (crc & 1));
    }
    return ~crc;
}

static int
initialize_control(const char *directory, uint64_t system_identifier,
                    const unsigned char cluster_uuid[16], RaftSeenIndex *history)
{
    RdlIdentity identity = {0};
    RdlInitReservation *reservation;
    RaftDurableLog *journal;
    RaftSeenFile seen = {0};
    RaftHardStateFile hardstate = {0};
    char path[4096];
    int busy = 0;

    if (snprintf(path, sizeof(path), "%s/pg_raft_durable_log.0", directory) >= (int) sizeof(path))
    { errno = ENAMETOOLONG; return -1; }
    memcpy(identity.cluster_uuid, cluster_uuid, 16);
    identity.group = 0;
    identity.generation = 1;
    reservation = rdl_reserve_initial(path, &identity, 0, &busy);
    if (!reservation) return -1;
    if (rsi_record(history, 0) != 0)
    { int saved = errno; rdl_release_initial(reservation); errno = saved; return -1; }
    seen.magic = UINT32_C(0x5253454e);
    seen.version = 1;
    seen.system_identifier = system_identifier;
    seen.checksum = initial_crc32c(&seen, offsetof(RaftSeenFile, checksum));
    if (write_initial_file(directory, "pg_raft_seen", &seen, sizeof(seen)) != 0)
    { int saved = errno; rdl_release_initial(reservation); errno = saved; return -1; }
    journal = rdl_finish_initial(reservation);
    if (!journal)
    { int saved = errno; rdl_release_initial(reservation); errno = saved; return -1; }
    rdl_close(journal);
    hardstate.magic = UINT32_C(0x52484654);
    hardstate.version = 3;
    return write_initial_file(directory, "pg_raft_hardstate", &hardstate, sizeof(hardstate));
}

int main(int argc, char **argv)
{
    unsigned char incarnation[16];
    unsigned char cluster_uuid[16];
    uint32_t bootstrap_voters[RCI_MAX_BOOTSTRAP_VOTERS], n_voters;
    uint64_t sid, node;
    RliIdentity local_identity;
    char *end;
    RaftSeenIndex *history;
    int i;

    if (argc != 6 || rci_parse_uuid(argv[4], cluster_uuid) < 0 ||
        rci_parse_voters(argv[5], bootstrap_voters, &n_voters) < 0) return 2;
    errno = 0;
    sid = strtoull(argv[2], &end, 10);
    if (errno || argv[2][0] < '0' || argv[2][0] > '9' || *end || !sid) return 2;
    node = strtoull(argv[3], &end, 10);
    if (errno || argv[3][0] < '0' || argv[3][0] > '9' || *end || !node || node > 32767) {
        fprintf(stderr, "node ID must be 1..32767: VACU high-bit GXID recovery is not yet supported\n");
        return 2;
    }
    for (i = 0; i < (int)n_voters; i++)
        if (bootstrap_voters[i] > 32767) {
            fprintf(stderr, "bootstrap voter ID exceeds 32767: VACU high-bit GXID recovery is not yet supported\n");
            return 2;
        }
    for (i = 0; i < 8; i++)
    {
        incarnation[i] = (unsigned char) (sid >> (8 * i));
        incarnation[8 + i] = (unsigned char) (node >> (8 * i));
    }
    history = rsi_create(argv[1], sid, incarnation);
    if (!history) { perror("cannot initialize node history"); return 1; }
    local_identity.system_identifier = sid;
    local_identity.node_id = (uint32_t) node;
    for (i = 0; i < RLI_UUID_LEN; i++)
        local_identity.cluster_uuid[i] = cluster_uuid[i];
    if (rli_create(argv[1], &local_identity) < 0)
    {
        int saved = errno;
        rsi_close(history);
        errno = saved;
        perror("cannot initialize local replica incarnation history; partial PGDATA retained");
        return 1;
    }
    if (initialize_control(argv[1], sid, cluster_uuid, history) < 0)
    {
        int saved = errno;
        rsi_close(history);
        errno = saved;
        perror("cannot initialize control journal and hardstate; partial PGDATA retained");
        return 1;
    }
    rsi_close(history);
    /* The immutable identity is the final init certificate. If any earlier
     * component fails, a partial PGDATA has no identity and cannot vote. */
    if (rci_create(argv[1], sid, (uint32_t) node, cluster_uuid,
                   bootstrap_voters, n_voters) < 0)
    {
        perror("cannot initialize cluster identity; partial PGDATA retained");
        return 1;
    }
    return 0;
}
