/*
 * Per-PGPROC cumulative counters. Kept byte-identical in the two extensions.
 * No allocation, SPI, logging, reset, or additional global lock on event paths.
 * Readers copy one process slot under its spinlock, aggregate outside it.
 */
#include "fmgr.h"
#include "funcapi.h"
#include "miscadmin.h"
#include "storage/proc.h"
#include "storage/shmem.h"
#include "storage/spin.h"
#include "utils/builtins.h"
#include "utils/guc.h"

#define PERF_STAGES 2
#define PERF_SCOPES 4
#define PERF_COUNTERS 11

enum PerfCounter
{
    PC_CALLS, PC_ERRORS, PC_SKIPS, PC_TOTAL_NS, PC_MAX_NS,
    PC_WAIT_NS, PC_MAX_WAIT_NS, PC_HOLD_NS, PC_MAX_HOLD_NS, PC_ROWS,
    PC_SATURATED
};

typedef struct PerfRow
{
    uint64 value[PERF_COUNTERS];
} PerfRow;

typedef struct PerfSlot
{
    slock_t mutex;
    PerfRow rows[PERF_STAGES][PERF_SCOPES];
} PerfSlot;

static PerfSlot *perf_slots = NULL;
static bool perf_enabled = false;
static const char *const perf_stages[PERF_STAGES] = PERF_STAGE_NAMES;
static const char *const perf_scopes[PERF_SCOPES] =
    {"load_direct", "citus_internal", "background", "other"};

void
PERF_API(DefineGuc)(void)
{
    DefineCustomBoolVariable(PERF_GUC,
                             "Collect cumulative, per-process performance spans.",
                             "Off by default; reload configuration on all nodes to enable.",
                             &perf_enabled, false, PGC_SIGHUP, 0, NULL, NULL, NULL);
}

Size
PERF_API(ShmemSize)(void)
{
    return mul_size(sizeof(PerfSlot), MaxBackends + NUM_AUXILIARY_PROCS);
}

/* Caller holds AddinShmemInitLock. */
void
PERF_API(ShmemInit)(void)
{
    bool found;
    int i;

    perf_slots = ShmemInitStruct(PERF_SHMEM_NAME, PERF_API(ShmemSize)(), &found);
    if (!found)
    {
        memset(perf_slots, 0, PERF_API(ShmemSize)());
        for (i = 0; i < MaxBackends + NUM_AUXILIARY_PROCS; i++)
            SpinLockInit(&perf_slots[i].mutex);
    }
}

static int
perf_scope(void)
{
    if (IsBackgroundWorker || !AmRegularBackendProcess())
        return 2;
    if (application_name != NULL && strcmp(application_name, "shardpg_perf_update") == 0)
        return 0;
    if (application_name != NULL && strncmp(application_name, "citus_internal", 14) == 0)
        return 1;
    return 3;
}

void
PERF_API(Begin)(volatile ShardpgPerfSpan *span, int stage)
{
    span->active = false;
    if (!perf_enabled || perf_slots == NULL || MyProc == NULL ||
        MyProc->pgprocno < 0 || MyProc->pgprocno >= MaxBackends + NUM_AUXILIARY_PROCS)
        return;
    Assert(stage >= 0 && stage < PERF_STAGES);
    span->stage = stage;
    span->scope = perf_scope();
    INSTR_TIME_SET_CURRENT(span->start);
    span->active = true;
}

/* Saturate before signed SQL bigint overflow, preserving an explicit flag. */
static void
perf_add(PerfRow *row, int counter, uint64 value)
{
    uint64 old = row->value[counter];

    if (value > (uint64) PG_INT64_MAX - old)
    {
        row->value[counter] = PG_INT64_MAX;
        row->value[PC_SATURATED] = 1;
    }
    else
        row->value[counter] = old + value;
}

static void
perf_record(volatile ShardpgPerfSpan *span, uint64 elapsed, uint64 wait,
            uint64 hold, bool error, bool skipped, uint64 rows)
{
    PerfSlot *slot;
    PerfRow *row;

    if (!span->active)
        return;
    span->active = false; /* A span is closed exactly once, including ERROR. */
    slot = &perf_slots[MyProc->pgprocno];
    SpinLockAcquire(&slot->mutex);
    row = &slot->rows[span->stage][span->scope];
    perf_add(row, PC_CALLS, 1);
    perf_add(row, PC_ERRORS, error ? 1 : 0);
    perf_add(row, PC_SKIPS, skipped ? 1 : 0);
    perf_add(row, PC_TOTAL_NS, elapsed);
    perf_add(row, PC_WAIT_NS, wait);
    perf_add(row, PC_HOLD_NS, hold);
    perf_add(row, PC_ROWS, rows);
    row->value[PC_MAX_NS] = Max(row->value[PC_MAX_NS], Min(elapsed, (uint64) PG_INT64_MAX));
    row->value[PC_MAX_WAIT_NS] = Max(row->value[PC_MAX_WAIT_NS], Min(wait, (uint64) PG_INT64_MAX));
    row->value[PC_MAX_HOLD_NS] = Max(row->value[PC_MAX_HOLD_NS], Min(hold, (uint64) PG_INT64_MAX));
    SpinLockRelease(&slot->mutex);
}

#if PERF_LOCK_SPANS
void
PERF_API(Acquired)(volatile ShardpgPerfSpan *span)
{
    if (span->active)
        INSTR_TIME_SET_CURRENT(span->acquired);
}

/* end was captured before releasing the business lock; publish AFTER release. */
void
PERF_API(EndLock)(volatile ShardpgPerfSpan *span, instr_time end, bool error)
{
    instr_time start;
    instr_time acquired;
    instr_time wait;
    instr_time hold;

    if (!span->active)
        return;
    start = span->start;
    acquired = span->acquired;
    wait = acquired;
    hold = end;
    INSTR_TIME_SUBTRACT(wait, start);
    INSTR_TIME_SUBTRACT(hold, acquired);
    perf_record(span, INSTR_TIME_GET_NANOSEC(wait) + INSTR_TIME_GET_NANOSEC(hold),
                INSTR_TIME_GET_NANOSEC(wait), INSTR_TIME_GET_NANOSEC(hold),
                error, false, 0);
}
#else
void
PERF_API(End)(volatile ShardpgPerfSpan *span, bool error, bool skipped, uint64 rows)
{
    instr_time elapsed;
    instr_time start;

    if (!span->active)
        return;
    INSTR_TIME_SET_CURRENT(elapsed);
    start = span->start;
    INSTR_TIME_SUBTRACT(elapsed, start);
    perf_record(span, INSTR_TIME_GET_NANOSEC(elapsed), 0, 0, error, skipped, rows);
}
#endif

PG_FUNCTION_INFO_V1(PERF_SQL);
Datum
PERF_SQL(PG_FUNCTION_ARGS)
{
    ReturnSetInfo *rsinfo = (ReturnSetInfo *) fcinfo->resultinfo;
    PerfRow totals[PERF_STAGES][PERF_SCOPES] = {{{{0}}}};
    int i, s, scope, k;

    InitMaterializedSRF(fcinfo, MAT_SRF_USE_EXPECTED_DESC | MAT_SRF_BLESS);
    if (perf_slots == NULL)
        PG_RETURN_VOID();

    for (i = 0; i < MaxBackends + NUM_AUXILIARY_PROCS; i++)
    {
        PerfRow local[PERF_STAGES][PERF_SCOPES];
        SpinLockAcquire(&perf_slots[i].mutex);
        memcpy(local, perf_slots[i].rows, sizeof(local));
        SpinLockRelease(&perf_slots[i].mutex);

        for (s = 0; s < PERF_STAGES; s++)
            for (scope = 0; scope < PERF_SCOPES; scope++)
                for (k = 0; k < PERF_COUNTERS; k++)
                {
                    uint64 v = local[s][scope].value[k];
                    if (k == PC_MAX_NS || k == PC_MAX_WAIT_NS || k == PC_MAX_HOLD_NS ||
                        k == PC_SATURATED)
                        totals[s][scope].value[k] = Max(totals[s][scope].value[k], v);
                    else
                        perf_add(&totals[s][scope], k, v);
                }
    }
    for (s = 0; s < PERF_STAGES; s++)
        for (scope = 0; scope < PERF_SCOPES; scope++)
        {
            Datum values[15];
            bool nulls[15] = {false};
            PerfRow *row = &totals[s][scope];

            values[0] = CStringGetTextDatum(perf_stages[s]);
            values[1] = CStringGetTextDatum(perf_scopes[scope]);
            values[2] = BoolGetDatum(perf_enabled);
            for (k = 0; k < PC_SATURATED; k++)
                values[3+k] = Int64GetDatum((int64) row->value[k]);
            values[13] = BoolGetDatum(row->value[PC_SATURATED] != 0);
            /* One format version, so a mismatched script fails explicitly. */
            values[14] = Int32GetDatum(1);
            tuplestore_putvalues(rsinfo->setResult, rsinfo->setDesc, values, nulls);
        }
    PG_RETURN_VOID();
}

