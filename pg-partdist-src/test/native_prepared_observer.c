/* Test observers for the production native-image API, only in a disposable PG.
 * No mock preparation, replication, persistence or decision authority. */
#include "postgres.h"
#include "dtx_native_prepared.h"
#include "access/shard_stamp.h"
#include "access/twophase_rmgr.h"
#include "access/twophase.h"
#include "access/xact.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/wait_event.h"
#include "utils/memutils.h"
#include "lib/stringinfo.h"
#include "utils/json.h"
#include "utils/jsonb.h"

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

/* Core finish-exclusion component tests only. Never accept a VACU GID or
 * replace the production policy hook; no decision authority is fabricated. */
#ifdef SHARDPG_PREPARED_FINISH_API_VERSION
static int finish_mode,finish_milliseconds,finish_observations;
static bool finish_committed,finish_held_after_observation;
static DtxNativePreparedProofV1 finish_original;

static bool
finish_observe(const DtxNativePreparedProofV1 *proof,void *arg)
{
    (void)arg;
    if(!ShardpgPreparedFinishScopeHeldV1(proof->gid,proof->full_xid))
        elog(ERROR,"native finish component did not own its original GXACT");
    finish_original=*proof;finish_observations++;
    return true;
}

static bool
finish_core_decline(const ShardpgPreparedImageV1 *image,void *arg)
{
    (void)image;(void)arg;return false;
}

static void
finish_component_verify(const char *gid,bool committed)
{
    finish_observations=0;finish_held_after_observation=false;finish_committed=committed;
    if(strncmp(gid,"native_finish_",14))
        elog(ERROR,"native finish component accepts only its ordinary PG fixture GIDs");
    if(!provider()->with_proof(gid,finish_observe,NULL))
        elog(ERROR,"native finish component could not observe its original image");
    finish_held_after_observation=ShardpgPreparedFinishScopeHeldV1(gid,finish_original.full_xid);
    if(!finish_held_after_observation)
        elog(ERROR,"borrowed native observation unlocked the original finish GXACT");
    if(finish_mode==1)
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),errmsg("native finish component verifier refused completion")));
    if(finish_mode==2)
        (void)hold_image(&finish_original,&finish_milliseconds);
    if(finish_mode==3)
        (void)provider()->with_proof("native_finish_other",finish_observe,NULL);
    if(finish_mode==4)
        FinishPreparedTransaction(gid,!committed);
    if(finish_mode==5)
        (void)ShardpgHoldPreparedImageV1(gid,SHARDPG_PREPARED_IMAGE_API_VERSION,
                                       sizeof(ShardpgPreparedImageV1),finish_core_decline,NULL);
    if(finish_mode==6)
        CommitTransactionCommand();
    if(finish_mode==7)
        (void)provider()->with_proof(gid,fail_image,NULL);
    if(finish_mode==8)
    {
        if(provider()->with_proof(gid,decline_image,NULL) ||
           !ShardpgPreparedFinishScopeHeldV1(gid,finish_original.full_xid))
            elog(ERROR,"declined borrowed observer changed the original finish scope");
        (void)provider()->with_proof(gid,finish_observe,NULL);
    }
#ifdef SHARDPG_PREPARED_FINISH_POLICY_VERSION
    if(finish_mode>=9)
        ShardpgPreparedFinishAuthorizeV1(finish_mode==10?"native_finish_other":gid,
            finish_original.full_xid+(finish_mode==11?1:0),finish_mode==12?!committed:committed);
#endif
    if(!ShardpgPreparedFinishScopeHeldV1(gid,finish_original.full_xid))
        elog(ERROR,"native finish component lost its original GXACT");
}
#endif

PG_FUNCTION_INFO_V1(test_native_finish_configure);
Datum
test_native_finish_configure(PG_FUNCTION_ARGS)
{
#ifdef SHARDPG_PREPARED_FINISH_API_VERSION
    int mode=PG_GETARG_INT32(0),milliseconds=PG_GETARG_INT32(1);
    if(!superuser() || IsSubTransaction() || mode<0 ||
#ifdef SHARDPG_PREPARED_FINISH_POLICY_VERSION
       mode>12 ||
#else
       mode>8 ||
#endif
       milliseconds<0 || milliseconds>10000)
        elog(ERROR,"invalid native finish component configuration");
    if(shardpg_prepared_finish_hook && shardpg_prepared_finish_hook!=finish_component_verify)
        elog(ERROR,"native finish component refuses to replace a production finish hook");
    finish_mode=mode;finish_milliseconds=milliseconds;
    shardpg_prepared_finish_hook=finish_component_verify;
    PG_RETURN_BOOL(true);
#else
    ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("native finish component requires kernel patch 0023")));
    PG_RETURN_BOOL(false);
#endif
}

/* A no-op verifier is deliberately incapable of authorizing a sealed image.
 * This tests the core requirement; it cannot override a production verifier. */
#ifdef SHARDPG_PREPARED_FINISH_POLICY_VERSION
static void
finish_policy_noop(const char *gid,bool committed)
{
    (void)gid;(void)committed;
}
#endif

PG_FUNCTION_INFO_V1(test_native_finish_policy_noop);
Datum
test_native_finish_policy_noop(PG_FUNCTION_ARGS)
{
#ifdef SHARDPG_PREPARED_FINISH_POLICY_VERSION
    if(!superuser() || (shardpg_prepared_finish_hook && shardpg_prepared_finish_hook!=finish_policy_noop))
        elog(ERROR,"native policy fixture refuses to replace a production finish verifier");
    shardpg_prepared_finish_hook=finish_policy_noop;
    PG_RETURN_BOOL(true);
#else
    ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("native finish policy fixture requires kernel patch 0024")));
    PG_RETURN_BOOL(false);
#endif
}

PG_FUNCTION_INFO_V1(test_native_finish_authorize_outside);
Datum
test_native_finish_authorize_outside(PG_FUNCTION_ARGS)
{
#ifdef SHARDPG_PREPARED_FINISH_POLICY_VERSION
    if(!superuser()) elog(ERROR,"native policy fixture requires its isolated administrator");
    ShardpgPreparedFinishAuthorizeV1(text_to_cstring(PG_GETARG_TEXT_PP(0)),
                                    (uint64)PG_GETARG_INT64(1),PG_GETARG_BOOL(2));
    PG_RETURN_BOOL(true);
#else
    ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("native finish policy fixture requires kernel patch 0024")));
    PG_RETURN_BOOL(false);
#endif
}

PG_FUNCTION_INFO_V1(test_native_finish_last);
Datum
test_native_finish_last(PG_FUNCTION_ARGS)
{
#ifdef SHARDPG_PREPARED_FINISH_API_VERSION
    StringInfoData json;
    int i;
    if(!superuser()) elog(ERROR,"native finish component inspection requires superuser");
    initStringInfo(&json);
    appendStringInfo(&json,"{\"gid\":");escape_json(&json,finish_original.gid);
    appendStringInfo(&json,",\"full_xid\":\"%llu\",\"digest\":\"",(unsigned long long)finish_original.full_xid);
    for(i=0;i<32;i++)appendStringInfo(&json,"%02x",finish_original.digest[i]);
    appendStringInfo(&json,"\",\"from_file\":%s,\"observations\":%d,\"committed\":%s,\"held_after_observation\":%s,\"held_now\":%s,\"authorizes_vacu\":false}",
                     finish_original.from_file?"true":"false",finish_observations,finish_committed?"true":"false",
                     finish_held_after_observation?"true":"false",
                     ShardpgPreparedFinishScopeHeldV1(finish_original.gid,finish_original.full_xid)?"true":"false");
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in,CStringGetDatum(json.data)));
#else
    ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("native finish component requires kernel patch 0023")));
    PG_RETURN_NULL();
#endif
}
