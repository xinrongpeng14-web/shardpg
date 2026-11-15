#ifndef RAFT_BOOTSTRAP_FORMAT_H
#define RAFT_BOOTSTRAP_FORMAT_H

#include <stdint.h>

/* These native-layout files are local to the matching PostgreSQL build. */
typedef struct RaftHardStateFile
{
    uint32_t magic;
    uint32_t version;
    int64_t current_term;
    int32_t voted_for;
    int64_t commit_index;
    int64_t last_applied;
    int64_t base_index;
    int64_t base_term;
} RaftHardStateFile;

typedef struct RaftSeenFile
{
    uint32_t magic;
    uint32_t version;
    uint64_t system_identifier;
    int64_t group_id;
    uint32_t checksum;
} RaftSeenFile;

#endif
