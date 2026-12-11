#ifndef SHARDPG_PERF_STATS_H
#define SHARDPG_PERF_STATS_H

#include "postgres.h"
#include "portability/instr_time.h"

/* A span is local to one invocation; volatile survives PostgreSQL longjmp. */
typedef struct ShardpgPerfSpan
{
    bool active;
    int stage;
    int scope;
    instr_time start;
    instr_time acquired;
} ShardpgPerfSpan;

#define PARTDIST_PERF_RING_FLUSH 0
#define PARTDIST_PERF_RING_MARKER 1

extern void PartdistPerfDefineGuc(void);
extern Size PartdistPerfShmemSize(void);
extern void PartdistPerfShmemInit(void);
extern void PartdistPerfBegin(volatile ShardpgPerfSpan *span, int stage);
extern void PartdistPerfAcquired(volatile ShardpgPerfSpan *span);
extern void PartdistPerfEndLock(volatile ShardpgPerfSpan *span, instr_time end, bool error);

#endif
