/* Test observers for the production native-image API, only in a disposable PG.
 * No mock preparation, replication, persistence or decision authority. */
#include "postgres.h"
#include "dtx_native_prepared.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/wait_event.h"

PG_MODULE_MAGIC;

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
