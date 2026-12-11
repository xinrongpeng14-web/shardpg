/* The engine header is identical in both extensions; no cross-module linkage. */
#include "perf_stats.h"
#define PERF_API(name) PartdistPerf##name
#define PERF_SQL partdist_perf_stats
#define PERF_SHMEM_NAME "pg_partdist_perf_v1"
#define PERF_GUC "pg_partdist.perf_enabled"
#define PERF_STAGE_NAMES {"ring.flush.lock", "ring.marker.lock"}
#define PERF_LOCK_SPANS 1
#include "perf_stats_impl.h"
