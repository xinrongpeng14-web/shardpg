#include "perf_stats.h"
#define PERF_API(name) RaftPerf##name
#define PERF_SQL pg_raft_perf_stats
#define PERF_SHMEM_NAME "pg_raft_perf_v1"
#define PERF_GUC "pg_raft.perf_enabled"
#define PERF_STAGE_NAMES {"commit_probe.gate", "commit_probe.xmin"}
#define PERF_LOCK_SPANS 0
#include "perf_stats_impl.h"
