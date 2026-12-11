#ifndef SHARDPG_RAFT_PERF_STATS_H
#define SHARDPG_RAFT_PERF_STATS_H

#include "postgres.h"
#include "portability/instr_time.h"

typedef struct ShardpgPerfSpan
{
    bool active;
    int stage;
    int scope;
    instr_time start;
    instr_time acquired;
} ShardpgPerfSpan;

#define RAFT_PERF_PROBE_GATE 0
#define RAFT_PERF_PROBE_XMIN 1

extern void RaftPerfDefineGuc(void);
extern Size RaftPerfShmemSize(void);
extern void RaftPerfShmemInit(void);
extern void RaftPerfBegin(volatile ShardpgPerfSpan *span, int stage);
extern void RaftPerfEnd(volatile ShardpgPerfSpan *span, bool error, bool skipped, uint64 rows);

#endif
