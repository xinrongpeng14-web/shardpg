#ifndef RAFT_DATA_LOG_H
#define RAFT_DATA_LOG_H

#include "postgres.h"

#define RAFT_DLOG_OP_LEN        32
#define RAFT_DLOG_PAYLOAD_MAX   768

typedef struct RaftDataLogEntry
{
    int64       index;
    int64       term;
    bool        committed;
    char        op_type[RAFT_DLOG_OP_LEN];
    char        payload[RAFT_DLOG_PAYLOAD_MAX];
} RaftDataLogEntry;

extern Size raft_data_log_shmem_size(void);
extern void raft_data_log_shmem_request(void);
extern void raft_data_log_shmem_init(void);

extern void raft_data_log_append_batch(int64 group_id, int n, const int64 *indices,
                                       int64 term, const char *op_type,
                                       const char *const *payloads,
                                       bool committed, bool do_sync);
extern void raft_data_log_mark_committed(int64 group_id, int64 upto_index, bool do_sync);
extern void raft_data_log_truncate_after(int64 group_id, int64 keep_upto,
                                         bool uncommitted_only);
extern void raft_data_log_drop_group(int64 group_id);

extern void raft_data_log_defer_sync_begin(void);
extern void raft_data_log_defer_sync_end(void);
extern void raft_data_log_defer_sync_abort(void);

extern bool raft_data_log_get_entry(int64 group_id, int64 index,
                                    RaftDataLogEntry *out);
extern bool raft_data_log_load_range(int64 group_id, int64 from_idx, int64 to_idx,
                                     RaftDataLogEntry **entries_out,
                                     int *nentries_out);
extern bool raft_data_log_load_group(int64 group_id, int64 base_commit_idx,
                                     RaftDataLogEntry **entries_out,
                                     int *nentries_out,
                                     int64 *max_commit_out,
                                     int64 *trunc_all_after_out,
                                     bool *was_dropped_out,
                                     int64 *hole_trunc_from_out);

#endif /* RAFT_DATA_LOG_H */
