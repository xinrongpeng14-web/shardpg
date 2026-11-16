/* Test observers for the production native-image API, only in a disposable PG.
 * No mock preparation, replication, persistence or decision authority. */
#include "postgres.h"
#include "dtx_native_prepared.h"
#include "access/shard_stamp.h"
#include "access/twophase_rmgr.h"
#include "access/xact.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/wait_event.h"
#include "utils/memutils.h"

PG_MODULE_MAGIC;

/* Native-image fixture only. It refuses to replace a real production hook;
 * no driver seal verifier, Raft capability or business gate is substituted. */
static unsigned char *fixture_frame;
static uint32 fixture_len;
static int fixture_repetitions;
static uint16 fixture_info;
static bool fixture_callback_registered;

static void
fixture_at_prepare(void)
{
    int i;
    for (i = 0; fixture_frame && i < fixture_repetitions; i++)
        RegisterTwoPhaseRecord(TWOPHASE_RM_SHARD_ID, fixture_info, fixture_frame, fixture_len);
}

static void
fixture_reset(XactEvent event, void *arg)
{
    (void)arg;
    if (event == XACT_EVENT_PREPARE || event == XACT_EVENT_ABORT || event == XACT_EVENT_COMMIT)
    { fixture_frame = NULL; fixture_len = 0; fixture_repetitions = 0; }
}

PG_FUNCTION_INFO_V1(test_native_driver_record);
Datum
test_native_driver_record(PG_FUNCTION_ARGS)
{
    bytea *frame = PG_GETARG_BYTEA_PP(0);
    int repeat = PG_GETARG_INT32(1), info = PG_GETARG_INT32(2);
    MemoryContext before;

    if (!superuser() || IsSubTransaction() || repeat < 0 || repeat > 2 ||
        (info != DTX_NATIVE_DRIVER_SEAL_INFO && info != DTX_NATIVE_DRIVER_SEAL_INFO+1) ||
        VARSIZE_ANY_EXHDR(frame) > DTX_DRIVER_WIRE_MAX)
        elog(ERROR, "invalid native driver image fixture request");
    if (shard_at_prepare_hook && shard_at_prepare_hook != fixture_at_prepare)
        elog(ERROR, "native image fixture refuses to replace a production prepare hook");
    if (!fixture_callback_registered)
    { RegisterXactCallback(fixture_reset, NULL); fixture_callback_registered = true; }
    before = MemoryContextSwitchTo(TopTransactionContext);
    fixture_len = VARSIZE_ANY_EXHDR(frame);
    fixture_frame = palloc(Max(fixture_len, 1));
    memcpy(fixture_frame, VARDATA_ANY(frame), fixture_len);
    MemoryContextSwitchTo(before);
    fixture_repetitions = repeat; fixture_info = info;
    shard_at_prepare_hook = fixture_at_prepare;
    PG_RETURN_VOID();
}

static const DtxNativePreparedProviderV1 *
provider(void)
{
    void **slot;
    const DtxNativePreparedProviderV1 *p;
    load_file("$libdir/pg_partdist", false);
    slot = find_rendezvous_variable("partdist_native_prepared_image_v1");
    p = (const DtxNativePreparedProviderV1 *)*slot;
    if (!p || p->api_version != DTX_NATIVE_PREPARED_API_VERSION ||
        p->struct_bytes != sizeof(*p) || !p->supported || !p->with_proof || !p->supported())
        elog(ERROR, "native prepared production provider unavailable");
    return p;
}

static bool
hold_image(const DtxNativePreparedProofV1 *proof, void *arg)
{
    int milliseconds = *(int *)arg;
    (void)proof;
    pgstat_report_wait_start(PG_WAIT_EXTENSION);
    PG_TRY();
    {
        while (milliseconds > 0)
        {
            int interval = Min(milliseconds, 20);
            pg_usleep(interval * 1000L);
            CHECK_FOR_INTERRUPTS();
            milliseconds -= interval;
        }
    }
    PG_FINALLY(); { pgstat_report_wait_end(); } PG_END_TRY();
    return true;
}

static bool
fail_image(const DtxNativePreparedProofV1 *proof, void *arg)
{
    (void)proof; (void)arg;
    ereport(ERROR, (errmsg("native image observer test error")));
    return false;
}

static bool
decline_image(const DtxNativePreparedProofV1 *proof, void *arg)
{
    (void)proof; (void)arg;
    return false;
}

PG_FUNCTION_INFO_V1(test_native_prepared_hold);
Datum
test_native_prepared_hold(PG_FUNCTION_ARGS)
{
    char *gid = text_to_cstring(PG_GETARG_TEXT_PP(0));
    int ms = PG_GETARG_INT32(1);
    if (ms < 0 || ms > 10000) elog(ERROR, "invalid test hold interval");
    PG_RETURN_BOOL(provider()->with_proof(gid, hold_image, &ms));
}

PG_FUNCTION_INFO_V1(test_native_prepared_error);
Datum
test_native_prepared_error(PG_FUNCTION_ARGS)
{
    PG_RETURN_BOOL(provider()->with_proof(text_to_cstring(PG_GETARG_TEXT_PP(0)),
                                          fail_image, NULL));
}

PG_FUNCTION_INFO_V1(test_native_prepared_decline);
Datum
test_native_prepared_decline(PG_FUNCTION_ARGS)
{
    PG_RETURN_BOOL(provider()->with_proof(text_to_cstring(PG_GETARG_TEXT_PP(0)),
                                          decline_image, NULL));
}

static const DtxNativePreparedScopeProviderV1 *
scope_provider(void)
{
    void **slot;
    const DtxNativePreparedScopeProviderV1 *p;
    load_file("$libdir/pg_partdist",false);
    slot=find_rendezvous_variable("partdist_native_prepared_scope_v1");p=*slot;
    if(!p || p->api_version!=1 || p->struct_bytes!=sizeof(*p) || !p->supported ||
       !p->hold || !p->hold_driver || !p->held || !p->supported())
        elog(ERROR,"native prepared scope production provider unavailable");
    return p;
}

PG_FUNCTION_INFO_V1(test_native_prepared_scope_error);
Datum
test_native_prepared_scope_error(PG_FUNCTION_ARGS)
{
    PG_RETURN_BOOL(scope_provider()->hold(text_to_cstring(PG_GETARG_TEXT_PP(0)),fail_image,NULL));
}

PG_FUNCTION_INFO_V1(test_native_prepared_scope_decline);
Datum
test_native_prepared_scope_decline(PG_FUNCTION_ARGS)
{
    PG_RETURN_BOOL(scope_provider()->hold(text_to_cstring(PG_GETARG_TEXT_PP(0)),decline_image,NULL));
}
