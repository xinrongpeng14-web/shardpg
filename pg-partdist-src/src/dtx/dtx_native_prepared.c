/* Native 2PC image observation. A digest is evidence, not permission to vote. */
#include "postgres.h"

#include <dlfcn.h>
#include "access/twophase.h"
#include "access/twophase_rmgr.h"
#include "access/xact.h"
#include "access/xlog.h"
#include "common/cryptohash.h"
#include "dtx_native_prepared.h"
#include "dtx_coordinator.h"
#include "dtx_participant.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "postmaster/interrupt.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/jsonb.h"
#include "utils/timestamp.h"
#include <errno.h>
#include <stdlib.h>

#ifdef SHARDPG_PREPARED_IMAGE_API_VERSION
typedef bool (*NativeImageFn)(const char *, uint32, Size,
                              ShardpgPreparedImageObserverV1, void *);
static NativeImageFn native_image;

static bool
native_image_resolve(void)
{
    const uint32 *version = dlsym(RTLD_DEFAULT, "shardpg_prepared_image_api_version");
    NativeImageFn fn = (NativeImageFn)dlsym(RTLD_DEFAULT, "ShardpgWithPreparedImageV1");

    /* Resolve at use too: a dynamically loaded library does not run the
     * shared-preload-only initialization path. No PG work is done here. */
    native_image = version && *version == SHARDPG_PREPARED_IMAGE_API_VERSION ? fn : NULL;
    return native_image != NULL;
}

typedef struct NativeObserver
{
    const char *gid;
    DtxNativePreparedObserverV1 observer;
    void *arg;
    DtxNativePreparedDriverObserverV1 driver_observer;
    const unsigned char *expected_seal;
    DtxNativePreparedBranchObserverV1 branch_observer;
    bool allow_missing_manifest;
} NativeObserver;

/* PG16's prepared image uses the public xl_xact_prepare header followed by
 * aligned public arrays and this 8-byte native rmgr header (twophase.c).
 * Bind this reader to that major version and the scoped image API, rather
 * than scanning raw bytes for a magic string or guessing record boundaries. */
#if PG_VERSION_NUM >= 160000 && PG_VERSION_NUM < 170000
typedef struct NativeTwoPhaseRecord16
{
    uint32 len;
    TwoPhaseRmgrId rmid;
    uint16 info;
} NativeTwoPhaseRecord16;
StaticAssertDecl(sizeof(NativeTwoPhaseRecord16) == 8 && offsetof(NativeTwoPhaseRecord16, info) == 6,
                 "unexpected PG16 native two-phase record layout");

static Size
native_prepare_skip(const ShardpgPreparedImageV1 *image, Size at, int32 count, Size width)
{
    Size bytes;
    if (at > image->image_bytes || count < 0 || (Size)count > (image->image_bytes-at)/width)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("native prepared image contains an invalid array bound")));
    bytes = MAXALIGN((Size)count * width);
    if (bytes > image->image_bytes-at)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("native prepared image array is truncated")));
    return at + bytes;
}

static void
native_driver_manifest(const ShardpgPreparedImageV1 *image,
                        const unsigned char **frame, Size *frame_bytes,
                        DtxDriverWireInfo *manifest,bool driver_only,uint16 *branch_index,bool required)
{
    xl_xact_prepare header;
    Size at;
    bool ended = false;
    uint64 gxid, coord, connection;

    *frame = NULL; *frame_bytes = 0;
    if (image->image_bytes < MAXALIGN(sizeof(header)))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("native prepared driver header is truncated")));
    memcpy(&header, image->image, sizeof(header));
    at = native_prepare_skip(image, MAXALIGN(sizeof(header)), header.gidlen, 1);
    at = native_prepare_skip(image, at, header.nsubxacts, sizeof(TransactionId));
    at = native_prepare_skip(image, at, header.ncommitrels, sizeof(RelFileLocator));
    at = native_prepare_skip(image, at, header.nabortrels, sizeof(RelFileLocator));
    at = native_prepare_skip(image, at, header.ncommitstats, sizeof(xl_xact_stats_item));
    at = native_prepare_skip(image, at, header.nabortstats, sizeof(xl_xact_stats_item));
    at = native_prepare_skip(image, at, header.ninvalmsgs, sizeof(SharedInvalidationMessage));
    while (at < image->image_bytes)
    {
        NativeTwoPhaseRecord16 record;
        Size padded;
        if (image->image_bytes-at < MAXALIGN(sizeof(record)))
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("native prepared resource record is truncated")));
        memcpy(&record, image->image+at, sizeof(record));
        at += MAXALIGN(sizeof(record));
        if (record.rmid == TWOPHASE_RM_END_ID)
        {
            if (record.len || record.info || at != image->image_bytes)
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("native prepared image has an invalid end record")));
            ended = true;
            break;
        }
        padded = MAXALIGN((Size)record.len);
        if (record.rmid > TWOPHASE_RM_MAX_ID || padded < record.len || padded > image->image_bytes-at)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("native prepared resource record has an invalid bound or manager")));
        if (record.rmid == TWOPHASE_RM_SHARD_ID && record.info == DTX_NATIVE_DRIVER_SEAL_INFO)
        {
            if (*frame)
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("native prepared transaction contains duplicate driver seals")));
            *frame = (const unsigned char *)image->image+at;
            *frame_bytes = record.len;
            DtxDriverWireValidate(*frame, *frame_bytes, manifest);
            if (manifest->kind != DTX_DRIVER_PREPARE_SET ||
                !DtxDriverGidParse(image->gid, &gxid, &coord, &connection) ||
                gxid != manifest->gxid || coord != manifest->coord_group)
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("native prepared seal belongs to another global transaction or coordinator")));
            {
                int i,matched=-1;
                for(i=0;i<manifest->branch_count;i++)
                {
                    const DtxDriverBranch *branch=&manifest->branches[i];
                    if(branch->system_id!=image->system_identifier || branch->database_oid!=image->database ||
                       strcmp(branch->gid,image->gid)) continue;
                    if(matched>=0)
                        ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("native prepared image matches multiple original branches")));
                    matched=i;
                }
                if(matched<0 || (driver_only && !manifest->branches[matched].is_driver))
                    ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("native prepared seal does not match its original branch role or identity")));
                *branch_index=(uint16)matched;
            }
        }
        at += padded;
        CHECK_FOR_INTERRUPTS();
    }
    if (!ended)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("native prepared image has no complete end record")));
    if (!*frame && required)
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("native prepared transaction has no original driver participant seal")));
}
#endif

static void
put_be(unsigned char *p, uint64 n, int bytes)
{
    int i;
    for (i = bytes - 1; i >= 0; i--) { p[i] = n & 255; n >>= 8; }
}

static bool
observe_native_image(const ShardpgPreparedImageV1 *image, void *opaque)
{
    static const unsigned char domain[] = "shardpg/native-prepare-image/v1";
    NativeObserver *context = opaque;
    DtxNativePreparedProofV1 proof = {0};
    unsigned char identity[32];
    pg_cryptohash_ctx *hash;
    size_t gid_len = strlen(context->gid);
    bool result = false;
    DtxNativePreparedDriverProofV1 driver = {0};
    DtxNativePreparedBranchProofV1 branch = {0};
    uint16 branch_index=0;
    DtxDriverWireInfo *manifest = NULL;

    if (!image || image->api_version != SHARDPG_PREPARED_IMAGE_API_VERSION ||
        image->struct_bytes != sizeof(*image) || !image->image || !image->image_bytes ||
        !image->gid || strcmp(image->gid, context->gid) ||
        !image->system_identifier || image->full_xid < 3 ||
        image->database != MyDatabaseId || !OidIsValid(image->owner))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED),
                        errmsg("native prepared image does not match its observation scope")));
    proof.api_version = DTX_NATIVE_PREPARED_API_VERSION;
    proof.struct_bytes = sizeof(proof);
    proof.full_xid = image->full_xid;
    proof.system_identifier = image->system_identifier;
    proof.database = image->database;
    proof.owner = image->owner;
    proof.prepare_start_lsn = image->prepare_start_lsn;
    proof.prepare_end_lsn = image->prepare_end_lsn;
    proof.image_bytes = image->image_bytes;
    proof.from_file = image->from_file;
    memcpy(proof.gid, context->gid, gid_len + 1);
    if (context->driver_observer || context->branch_observer)
    {
#if PG_VERSION_NUM >= 160000 && PG_VERSION_NUM < 170000
        manifest = palloc0(sizeof(*manifest));
        native_driver_manifest(image, &driver.frame, &driver.frame_bytes, manifest,
                               context->driver_observer!=NULL,&branch_index,!context->allow_missing_manifest);
        if(!driver.frame) {pfree(manifest);manifest=NULL;}
        if (context->expected_seal && (!manifest || memcmp(context->expected_seal, manifest->digest, 32)))
            ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                            errmsg("native prepared driver seal differs from the original coordinator seal")));
#else
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("native driver record observation requires the supported PG16 layout")));
#endif
    }

    /* Source kind and transient source LSNs are diagnostic only. The original
     * WAL payload and its checkpointed pg_twophase image must hash identically.
     * Include full native identity so GID/XID reuse is not the same evidence. */
    put_be(identity, image->system_identifier, 8);
    put_be(identity + 8, image->full_xid, 8);
    put_be(identity + 16, image->database, 4);
    put_be(identity + 20, image->owner, 4);
    put_be(identity + 24, gid_len, 4);
    put_be(identity + 28, image->image_bytes, 4);
    hash = pg_cryptohash_create(PG_SHA256);
    if (!hash)
        elog(ERROR, "cannot allocate native prepared image hash");
    PG_TRY();
    {
        if (pg_cryptohash_init(hash) < 0 ||
            pg_cryptohash_update(hash, domain, sizeof(domain)) < 0 ||
            pg_cryptohash_update(hash, identity, sizeof(identity)) < 0 ||
            pg_cryptohash_update(hash, (const unsigned char *)context->gid, gid_len) < 0 ||
            pg_cryptohash_update(hash, (const unsigned char *)image->image, image->image_bytes) < 0 ||
            pg_cryptohash_final(hash, proof.digest, sizeof(proof.digest)) < 0)
            elog(ERROR, "cannot hash native prepared image");
        if (context->branch_observer)
        {
            branch.api_version=1;branch.struct_bytes=sizeof(branch);branch.native=proof;
            branch.manifest=manifest;branch.branch=manifest?&manifest->branches[branch_index]:NULL;branch.branch_index=branch_index;
            branch.frame=driver.frame;branch.frame_bytes=driver.frame_bytes;
            result=context->branch_observer(&branch,context->arg);
        }
        else if (context->driver_observer)
        {
            driver.api_version = 1; driver.struct_bytes = sizeof(driver);
            driver.native = proof; driver.manifest = manifest;
            result = context->driver_observer(&driver, context->arg);
        }
        else
            result = context->observer(&proof, context->arg);
    }
    PG_FINALLY();
    { pg_cryptohash_free(hash); if (manifest) pfree(manifest); }
    PG_END_TRY();
    return result;
}
#endif

bool
DtxNativePreparedSupported(void)
{
#ifdef SHARDPG_PREPARED_IMAGE_API_VERSION
    return native_image_resolve();
#else
    return false;
#endif
}

static void
native_observer_require_scope(const char *gid, bool has_observer)
{
    const unsigned char *p;

    if (!gid || !gid[0] || strlen(gid) > DTX_NATIVE_PREPARED_GID_MAX || !has_observer)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("native prepared proof requires an original GID of 1..63 bytes and an observer")));
    for (p = (const unsigned char *)gid; *p; p++)
        if (*p < 0x21 || *p > 0x7e)
            ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                            errmsg("native prepared proof GID must use printable non-space ASCII")));
    if (!DtxNativePreparedSupported())
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                        errmsg("native prepared image API is unavailable"),
                        errhint("Build PostgreSQL with the matching 0021 patch and rebuild pg_partdist against those headers. Driver preparation is not enabled by this API alone.")));
    if (!IsTransactionState() || IsSubTransaction())
        ereport(ERROR, (errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                        errmsg("native prepared observation requires a top-level transaction scope")));
}

bool
DtxWithNativePreparedProof(const char *gid, DtxNativePreparedObserverV1 observer, void *arg)
{
    native_observer_require_scope(gid, observer != NULL);
#ifdef SHARDPG_PREPARED_IMAGE_API_VERSION
    {
        NativeObserver context = {gid, observer, arg};
        return native_image(gid, SHARDPG_PREPARED_IMAGE_API_VERSION,
                            sizeof(ShardpgPreparedImageV1), observe_native_image, &context);
    }
#else
    return false;
#endif
}

static bool
native_driver_supported(void)
{
#if PG_VERSION_NUM >= 160000 && PG_VERSION_NUM < 170000
    return DtxNativePreparedSupported();
#else
    return false;
#endif
}

bool
DtxWithNativePreparedDriverProof(const char *gid, const unsigned char *expected_seal,
                                DtxNativePreparedDriverObserverV1 observer, void *arg)
{
    native_observer_require_scope(gid, observer != NULL);
    if (!native_driver_supported())
        ereport(ERROR, (errcode(ERRCODE_FEATURE_NOT_SUPPORTED), errmsg("native driver prepared image layout is unsupported")));
#ifdef SHARDPG_PREPARED_IMAGE_API_VERSION
    {
        NativeObserver context = {gid, NULL, arg, observer, expected_seal};
        return native_image(gid, SHARDPG_PREPARED_IMAGE_API_VERSION,
                            sizeof(ShardpgPreparedImageV1), observe_native_image, &context);
    }
#else
    return false;
#endif
}

#ifdef SHARDPG_PREPARED_SCOPE_API_VERSION
typedef bool (*NativeScopeHeldFn)(const char *, uint64);
static NativeImageFn native_hold_image;
static NativeScopeHeldFn native_scope_held;
#endif

bool
DtxNativePreparedScopeSupported(void)
{
#ifdef SHARDPG_PREPARED_SCOPE_API_VERSION
    const uint32 *version=dlsym(RTLD_DEFAULT,"shardpg_prepared_scope_api_version");
    native_hold_image=(NativeImageFn)dlsym(RTLD_DEFAULT,"ShardpgHoldPreparedImageV1");
    native_scope_held=(NativeScopeHeldFn)dlsym(RTLD_DEFAULT,"ShardpgPreparedImageScopeHeldV1");
    return DtxNativePreparedSupported() && version && *version==SHARDPG_PREPARED_SCOPE_API_VERSION &&
           native_hold_image && native_scope_held;
#else
    return false;
#endif
}

bool
DtxNativePreparedScopeHeld(const char *gid, uint64 full_xid)
{
#ifdef SHARDPG_PREPARED_SCOPE_API_VERSION
    return gid && DtxNativePreparedScopeSupported() && native_scope_held(gid,full_xid);
#else
    return false;
#endif
}

static void
native_observer_require_retained_scope(const char *gid, bool observer)
{
    native_observer_require_scope(gid,observer);
    if(!DtxNativePreparedScopeSupported())
        ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),
                       errmsg("native prepared transaction-lifetime scope is unavailable"),
                       errhint("Use the matching PostgreSQL 0022 patch and rebuilt pg_partdist. A single image observation cannot substitute for this scope.")));
    if(!IsTransactionBlock())
        ereport(ERROR,(errcode(ERRCODE_ACTIVE_SQL_TRANSACTION),
                       errmsg("native prepared hold requires an explicit top-level verification transaction")));
}

bool
DtxHoldNativePreparedProof(const char *gid, DtxNativePreparedObserverV1 observer, void *arg)
{
    native_observer_require_retained_scope(gid,observer!=NULL);
#ifdef SHARDPG_PREPARED_SCOPE_API_VERSION
    {
        NativeObserver context={gid,observer,arg};
        return native_hold_image(gid,SHARDPG_PREPARED_IMAGE_API_VERSION,
                                 sizeof(ShardpgPreparedImageV1),observe_native_image,&context);
    }
#else
    return false;
#endif
}

bool
DtxHoldNativePreparedDriverProof(const char *gid, const unsigned char *seal,
                                 DtxNativePreparedDriverObserverV1 observer, void *arg)
{
    native_observer_require_retained_scope(gid,observer!=NULL);
    if(!native_driver_supported() || !seal)
        ereport(ERROR,(errcode(ERRCODE_INVALID_PARAMETER_VALUE),errmsg("native driver hold requires its exact original participant seal")));
#ifdef SHARDPG_PREPARED_SCOPE_API_VERSION
    {
        NativeObserver context={gid,NULL,arg,observer,seal};
        return native_hold_image(gid,SHARDPG_PREPARED_IMAGE_API_VERSION,
                                 sizeof(ShardpgPreparedImageV1),observe_native_image,&context);
    }
#else
    return false;
#endif
}

static bool
native_branch_proof(const char *gid,const unsigned char *seal,
                    DtxNativePreparedBranchObserverV1 observer,void *arg,bool retain)
{
    if(retain) native_observer_require_retained_scope(gid,observer!=NULL);
    else native_observer_require_scope(gid,observer!=NULL);
    if(!native_driver_supported() || (retain && !seal))
        ereport(ERROR,(errcode(ERRCODE_FEATURE_NOT_SUPPORTED),errmsg("native branch observation requires its supported original image and participant seal")));
#ifdef SHARDPG_PREPARED_IMAGE_API_VERSION
    {
        NativeObserver context={.gid=gid,.arg=arg,.expected_seal=seal,.branch_observer=observer};
        NativeImageFn observe=native_image;
#ifdef SHARDPG_PREPARED_SCOPE_API_VERSION
        if(retain) observe=native_hold_image;
#endif
        return observe(gid,SHARDPG_PREPARED_IMAGE_API_VERSION,sizeof(ShardpgPreparedImageV1),observe_native_image,&context);
    }
#else
    return false;
#endif
}

bool
DtxWithNativePreparedBranchProof(const char *gid,const unsigned char *seal,
                                 DtxNativePreparedBranchObserverV1 observer,void *arg)
{
    return native_branch_proof(gid,seal,observer,arg,false);
}

bool
DtxHoldNativePreparedBranchProof(const char *gid,const unsigned char *seal,
                                 DtxNativePreparedBranchObserverV1 observer,void *arg)
{
    return native_branch_proof(gid,seal,observer,arg,true);
}

#ifdef SHARDPG_PREPARED_FINISH_API_VERSION
typedef void (*NativeFinishHookFn)(const char *,bool);
static NativeFinishHookFn *native_finish_slot;
static NativeFinishHookFn previous_native_finish;
static bool (*native_finish_held)(const char *,uint64);
static void (*native_finish_authorize)(const char *,uint64,bool);
typedef struct NativeFinishContext
{
    DtxNativePreparedProofV1 original;
    bool committed;
    Datum json;
    const char *why;
} NativeFinishContext;
static NativeFinishContext *native_finish_current;
static Datum native_proof_json(const DtxNativePreparedProofV1 *);
static bool copy_driver_json(const DtxNativePreparedDriverProofV1 *,void *);

static bool
native_finish_original(const DtxNativePreparedBranchProofV1 *proof,void *arg)
{
    NativeFinishContext *context=arg;
    Datum json,extra;
    char *fields;
    if(!DtxNativePreparedFinishScopeHeld(proof->native.gid,proof->native.full_xid))
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),errmsg("native prepared finish lost its original GXACT scope")));
    context->original=proof->native;
    if(proof->manifest)
    {
        void **slot=find_rendezvous_variable("partdist_native_prepared_final_v1");
        const DtxNativePreparedFinalProviderV1 *provider=slot?*slot:NULL;
        DtxNativePreparedFinalV1 outcome={0};
        DtxNativePreparedDriverProofV1 image={0};
        context->why="matching native committed-final provider is unavailable";
        if(!provider || provider->api_version!=1 || provider->struct_bytes!=sizeof(*provider) || !provider->verify ||
           !provider->verify(proof,context->committed,&outcome,&context->why)) return false;
        if(outcome.api_version!=1 || outcome.struct_bytes!=sizeof(outcome) || !outcome.final_plsn ||
           outcome.final_plsn>PG_INT64_MAX || outcome.verdict!=(context->committed?DTX_VERDICT_COMMIT:DTX_VERDICT_ABORT) ||
           (context->committed?(!outcome.commit_ts || outcome.commit_ts>PG_INT64_MAX):outcome.commit_ts!=0))
            ereport(ERROR,(errcode(ERRCODE_DATA_CORRUPTED),errmsg("native prepared final provider returned an inconsistent outcome")));
        /* copy_driver_json only marshals the original bytes; branch role was
         * selected and checked by the native image parser above. */
        image.api_version=1;image.struct_bytes=sizeof(image);image.native=proof->native;
        image.manifest=proof->manifest;image.frame=proof->frame;image.frame_bytes=proof->frame_bytes;
        (void)copy_driver_json(&image,&json);
        fields=psprintf("{\"protocol\":\"sealed\",\"branch_index\":%u,\"verified_final\":{\"verdict\":%u,\"commit_ts\":%llu,\"final_plsn\":%llu}}",
                        proof->branch_index,outcome.verdict,(unsigned long long)outcome.commit_ts,(unsigned long long)outcome.final_plsn);
        extra=DirectFunctionCall1(jsonb_in,CStringGetDatum(fields));
        context->json=DirectFunctionCall2(jsonb_concat,json,extra);
    }
    else
    {
        Jsonb *native=DatumGetJsonbP(native_proof_json(&proof->native));
        fields=psprintf("{\"protocol\":\"legacy\",\"native\":%s}",JsonbToCString(NULL,&native->root,VARSIZE(native)));
        context->json=DirectFunctionCall1(jsonb_in,CStringGetDatum(fields));
    }
    return true;
}

static void
native_finish_verify(const char *gid,bool committed)
{
    NativeFinishContext context={0};
    NativeObserver observer={.gid=gid,.arg=&context,.branch_observer=native_finish_original,.allow_missing_manifest=true};
    int64 dtxid;
    TimestampTz reload=PgReloadTime;
    if(previous_native_finish) previous_native_finish(gid,committed);
    if(strncmp(gid,"shardpg_fc_",11) || !DtxidFromGid(gid,&dtxid)) return;
    if(!enableFsync || ConfigReloadPending)
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                       errmsg("native VACU prepared completion requires durable settings without a pending reload"),
                       errhint("Retain the original prepared transaction; restore fsync, finish configuration reload and retry its same durable decision.")));
    if(native_finish_current)
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),errmsg("native prepared finish verification is already active")));
    context.committed=committed;
    native_observer_require_scope(gid,true);
    if(!native_image(gid,SHARDPG_PREPARED_IMAGE_API_VERSION,sizeof(ShardpgPreparedImageV1),observe_native_image,&observer))
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                       errmsg("native prepared branch lacks a verified durable terminal verdict"),
                       errdetail("Sealed branch: %s.",context.why?context.why:"original native final evidence is unavailable"),
                       errhint("Retain the original prepared transaction and retry delivery of its same coordinator decision; absence never authorizes ABORT.")));
    /* This now executes inside core's actual completion exclusion, rather
     * than authorizing a later GID lookup from an earlier utility check. */
    native_finish_current=&context;
    PG_TRY();{DtxFinishPrepared(gid,committed);}
    PG_FINALLY();{native_finish_current=NULL;}PG_END_TRY();
    if(!enableFsync || ConfigReloadPending || PgReloadTime!=reload ||
       !DtxNativePreparedFinishScopeHeld(gid,context.original.full_xid))
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),errmsg("native prepared finish verification changed its original transaction")));
    if(!native_finish_authorize)
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),errmsg("native prepared finish requires the persistent core policy verifier")));
    native_finish_authorize(gid,context.original.full_xid,committed);
}
#endif

bool
DtxNativePreparedFinishSupported(void)
{
#if defined(SHARDPG_PREPARED_FINISH_API_VERSION) && defined(SHARDPG_PREPARED_FINISH_POLICY_VERSION)
    const uint32 *version=dlsym(RTLD_DEFAULT,"shardpg_prepared_finish_api_version");
    const uint32 *policy=dlsym(RTLD_DEFAULT,"shardpg_prepared_finish_policy_version");
    native_finish_slot=(NativeFinishHookFn *)dlsym(RTLD_DEFAULT,"shardpg_prepared_finish_hook");
    native_finish_held=(bool (*)(const char *,uint64))dlsym(RTLD_DEFAULT,"ShardpgPreparedFinishScopeHeldV1");
    native_finish_authorize=(void (*)(const char *,uint64,bool))dlsym(RTLD_DEFAULT,"ShardpgPreparedFinishAuthorizeV1");
    return version && *version==SHARDPG_PREPARED_FINISH_API_VERSION && native_finish_slot &&
           policy && *policy==SHARDPG_PREPARED_FINISH_POLICY_VERSION && native_finish_authorize &&
           native_finish_held && DtxNativePreparedSupported();
#else
    return false;
#endif
}

bool
DtxNativePreparedFinishInstalled(void)
{
#ifdef SHARDPG_PREPARED_FINISH_API_VERSION
    return DtxNativePreparedFinishSupported() && *native_finish_slot==native_finish_verify;
#else
    return false;
#endif
}

bool
DtxNativePreparedFinishScopeHeld(const char *gid,uint64 xid)
{
#ifdef SHARDPG_PREPARED_FINISH_API_VERSION
    return gid && DtxNativePreparedFinishSupported() && native_finish_held(gid,xid);
#else
    return false;
#endif
}

void
DtxNativePreparedInstallFinishHook(void)
{
#ifdef SHARDPG_PREPARED_FINISH_API_VERSION
    if(!DtxNativePreparedFinishSupported() || *native_finish_slot==native_finish_verify) return;
    previous_native_finish=*native_finish_slot;
    *native_finish_slot=native_finish_verify;
#endif
}

/* This is a read of the current core-owned verification context, not a
 * setter or a way to carry an authorization into another SQL transaction. */
PG_FUNCTION_INFO_V1(partdist_native_prepared_finish_verdict);
Datum
partdist_native_prepared_finish_verdict(PG_FUNCTION_ARGS)
{
    if(!superuser())
        ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("native finish context requires superuser")));
#ifdef SHARDPG_PREPARED_FINISH_API_VERSION
    {
        text *input=PG_GETARG_TEXT_PP(0);
        Size length=VARSIZE_ANY_EXHDR(input);
        if(!native_finish_current || length!=strlen(native_finish_current->original.gid) ||
           memcmp(VARDATA_ANY(input),native_finish_current->original.gid,length) ||
           PG_GETARG_BOOL(1)!=native_finish_current->committed ||
           !DtxNativePreparedFinishScopeHeld(native_finish_current->original.gid,native_finish_current->original.full_xid)) PG_RETURN_NULL();
        PG_RETURN_DATUM(native_finish_current->json);
    }
#else
    PG_RETURN_NULL();
#endif
}

void
DtxNativePreparedInit(void)
{
    static const DtxNativePreparedProviderV1 provider = {
        DTX_NATIVE_PREPARED_API_VERSION, sizeof(DtxNativePreparedProviderV1),
        DtxNativePreparedSupported, DtxWithNativePreparedProof
    };
    void **slot = find_rendezvous_variable("partdist_native_prepared_image_v1");
    static const DtxNativePreparedDriverProviderV1 driver = {
        1, sizeof(DtxNativePreparedDriverProviderV1), native_driver_supported,
        DtxWithNativePreparedDriverProof
    };
    static const DtxNativePreparedScopeProviderV1 scope = {
        1,sizeof(DtxNativePreparedScopeProviderV1),DtxNativePreparedScopeSupported,
        DtxHoldNativePreparedProof,DtxHoldNativePreparedDriverProof,DtxNativePreparedScopeHeld
    };
    static const DtxNativePreparedBranchProviderV1 branch = {
        1,sizeof(DtxNativePreparedBranchProviderV1),native_driver_supported,DtxNativePreparedScopeSupported,
        DtxWithNativePreparedBranchProof,DtxHoldNativePreparedBranchProof,DtxNativePreparedScopeHeld
    };
    static const DtxNativePreparedFinishProviderV1 finish = {
        1,sizeof(DtxNativePreparedFinishProviderV1),DtxNativePreparedFinishSupported,
        DtxNativePreparedFinishInstalled,DtxNativePreparedFinishScopeHeld
    };
    *slot = (void *)&provider;
    *find_rendezvous_variable("partdist_native_prepared_driver_v1") = (void *)&driver;
    *find_rendezvous_variable("partdist_native_prepared_scope_v1") = (void *)&scope;
    *find_rendezvous_variable("partdist_native_prepared_branch_v1") = (void *)&branch;
    *find_rendezvous_variable("partdist_native_prepared_finish_v1") = (void *)&finish;
}

static bool
copy_proof(const DtxNativePreparedProofV1 *proof, void *destination)
{
    memcpy(destination, proof, sizeof(*proof));
    return true;
}

static Datum
native_proof_json(const DtxNativePreparedProofV1 *proof)
{
    StringInfoData json;
    int i;
    initStringInfo(&json);
    appendStringInfo(&json, "{\"api_version\":1,\"full_xid\":\"%llu\",\"system_identifier\":\"%llu\","
                     "\"database_oid\":%u,\"owner\":%u,\"image_bytes\":%u,\"gid\":",
                     (unsigned long long)proof->full_xid, (unsigned long long)proof->system_identifier,
                     proof->database, proof->owner, proof->image_bytes);
    escape_json(&json, proof->gid);
    appendStringInfoString(&json, ",\"digest\":\"");
    for (i = 0; i < sizeof(proof->digest); i++) appendStringInfo(&json, "%02x", proof->digest[i]);
    appendStringInfo(&json, "\",\"source\":\"%s\",\"prepare_start_lsn\":\"%X/%X\","
                     "\"prepare_end_lsn\":\"%X/%X\",\"authorizes_vote\":false}",
                     proof->from_file ? "pg_twophase" : "pg_wal",
                     LSN_FORMAT_ARGS(proof->prepare_start_lsn), LSN_FORMAT_ARGS(proof->prepare_end_lsn));
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(json.data)));
}

PG_FUNCTION_INFO_V1(partdist_native_prepared_proof);
Datum
partdist_native_prepared_proof(PG_FUNCTION_ARGS)
{
    text *input = PG_GETARG_TEXT_PP(0);
    size_t len = VARSIZE_ANY_EXHDR(input);
    char gid[DTX_NATIVE_PREPARED_GID_MAX + 1];
    DtxNativePreparedProofV1 proof;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),
                        errmsg("native prepared proof requires superuser")));
    if (!len || len > DTX_NATIVE_PREPARED_GID_MAX || memchr(VARDATA_ANY(input), '\0', len))
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE),
                        errmsg("native prepared proof requires an original GID of 1..63 bytes")));
    memcpy(gid, VARDATA_ANY(input), len);
    gid[len] = '\0';
    if (!DtxWithNativePreparedProof(gid, copy_proof, &proof))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),
                        errmsg("native prepared observation did not complete")));
    return native_proof_json(&proof);
}

static bool
copy_driver_json(const DtxNativePreparedDriverProofV1 *proof, void *output)
{
    static const char digits[] = "0123456789abcdef";
    Jsonb *native = DatumGetJsonbP(native_proof_json(&proof->native));
    Jsonb *manifest = DatumGetJsonbP(DtxDriverWireJson(proof->manifest));
    StringInfoData json;
    Size i;

    initStringInfo(&json);
    appendStringInfo(&json, "{\"native\":%s,\"manifest\":%s,\"manifest_frame\":\"",
                     JsonbToCString(NULL, &native->root, VARSIZE(native)),
                     JsonbToCString(NULL, &manifest->root, VARSIZE(manifest)));
    enlargeStringInfo(&json, proof->frame_bytes*2+2);
    for (i = 0; i < proof->frame_bytes; i++)
    {
        appendStringInfoChar(&json, digits[proof->frame[i] >> 4]);
        appendStringInfoChar(&json, digits[proof->frame[i] & 15]);
    }
    appendStringInfoString(&json, "\"}");
    *(Datum *)output = DirectFunctionCall1(jsonb_in, CStringGetDatum(json.data));
    return true;
}

PG_FUNCTION_INFO_V1(partdist_native_prepared_driver_proof);
Datum
partdist_native_prepared_driver_proof(PG_FUNCTION_ARGS)
{
    text *input;
    char gid[DTX_NATIVE_PREPARED_GID_MAX+1];
    Size len;
    bytea *seal = NULL;
    Datum output = (Datum)0;

    if (!superuser())
        ereport(ERROR, (errcode(ERRCODE_INSUFFICIENT_PRIVILEGE), errmsg("native prepared driver proof requires superuser")));
    if (PG_ARGISNULL(0))
        ereport(ERROR, (errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED), errmsg("native prepared driver GID cannot be null")));
    input = PG_GETARG_TEXT_PP(0); len = VARSIZE_ANY_EXHDR(input);
    if (!len || len > DTX_NATIVE_PREPARED_GID_MAX || memchr(VARDATA_ANY(input), '\0', len))
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid original native prepared driver GID")));
    memcpy(gid, VARDATA_ANY(input), len); gid[len] = '\0';
    if (!PG_ARGISNULL(1))
    {
        seal = PG_GETARG_BYTEA_PP(1);
        if (VARSIZE_ANY_EXHDR(seal) != 32)
            ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("native driver seal must contain exactly 32 bytes")));
    }
    if (!DtxWithNativePreparedDriverProof(gid, seal ? (unsigned char *)VARDATA_ANY(seal) : NULL,
                                         copy_driver_json, &output))
        ereport(ERROR, (errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE), errmsg("native prepared driver observation did not complete")));
    PG_RETURN_DATUM(output);
}

static void
native_scope_sql_gid(text *input, char gid[DTX_NATIVE_PREPARED_GID_MAX+1])
{
    Size len=VARSIZE_ANY_EXHDR(input);
    if(!len || len>DTX_NATIVE_PREPARED_GID_MAX || memchr(VARDATA_ANY(input),'\0',len))
        ereport(ERROR,(errcode(ERRCODE_INVALID_PARAMETER_VALUE),errmsg("native prepared scope requires an original GID of 1..63 bytes")));
    memcpy(gid,VARDATA_ANY(input),len);gid[len]='\0';
}

static Datum
native_scoped_proof_json(Datum json, const DtxNativePreparedProofV1 *proof)
{
    char *scope;
    if(!DtxNativePreparedScopeHeld(proof->gid,proof->full_xid))
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),errmsg("original native prepared scope is no longer held")));
    scope=psprintf("{\"scope_held\":true,\"scope_backend_pid\":%d,\"authorizes_vote\":false}",MyProcPid);
    return DirectFunctionCall2(jsonb_concat,json,DirectFunctionCall1(jsonb_in,CStringGetDatum(scope)));
}

PG_FUNCTION_INFO_V1(partdist_native_prepared_scope_proof);
Datum
partdist_native_prepared_scope_proof(PG_FUNCTION_ARGS)
{
    char gid[DTX_NATIVE_PREPARED_GID_MAX+1];
    DtxNativePreparedProofV1 proof;
    if(!superuser())
        ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("native prepared scope requires superuser")));
    native_scope_sql_gid(PG_GETARG_TEXT_PP(0),gid);
    if(!DtxHoldNativePreparedProof(gid,copy_proof,&proof))
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),errmsg("native prepared scope did not retain its original image")));
    PG_RETURN_DATUM(native_scoped_proof_json(native_proof_json(&proof),&proof));
}

typedef struct NativeScopedDriverOutput
{
    Datum json;
    DtxNativePreparedProofV1 proof;
} NativeScopedDriverOutput;

static bool
copy_scoped_driver(const DtxNativePreparedDriverProofV1 *proof, void *arg)
{
    NativeScopedDriverOutput *output=arg;
    output->proof=proof->native;
    return copy_driver_json(proof,&output->json);
}

PG_FUNCTION_INFO_V1(partdist_native_prepared_driver_scope_proof);
Datum
partdist_native_prepared_driver_scope_proof(PG_FUNCTION_ARGS)
{
    char gid[DTX_NATIVE_PREPARED_GID_MAX+1];
    bytea *seal=PG_GETARG_BYTEA_PP(1);
    NativeScopedDriverOutput output={0};
    if(!superuser())
        ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("native driver prepared scope requires superuser")));
    native_scope_sql_gid(PG_GETARG_TEXT_PP(0),gid);
    if(VARSIZE_ANY_EXHDR(seal)!=32)
        ereport(ERROR,(errcode(ERRCODE_INVALID_PARAMETER_VALUE),errmsg("native driver scope requires the exact 32-byte participant seal")));
    if(!DtxHoldNativePreparedDriverProof(gid,(unsigned char *)VARDATA_ANY(seal),copy_scoped_driver,&output))
        ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),errmsg("native prepared driver scope did not retain its original image")));
    PG_RETURN_DATUM(native_scoped_proof_json(output.json,&output.proof));
}

PG_FUNCTION_INFO_V1(partdist_native_prepared_scope_held);
Datum
partdist_native_prepared_scope_held(PG_FUNCTION_ARGS)
{
    char gid[DTX_NATIVE_PREPARED_GID_MAX+1];
    text *input=PG_GETARG_TEXT_PP(1);
    char *number=text_to_cstring(input),*end;
    unsigned long long full_xid;
    Size len=VARSIZE_ANY_EXHDR(input);
    if(!superuser())
        ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("native prepared scope inspection requires superuser")));
    native_scope_sql_gid(PG_GETARG_TEXT_PP(0),gid);
    errno=0;full_xid=strtoull(number,&end,10);
    if(!len || len>20 || memchr(VARDATA_ANY(input),'\0',len) || number[0]<'1' || number[0]>'9' ||
       *end || errno || full_xid<3)
        ereport(ERROR,(errcode(ERRCODE_INVALID_PARAMETER_VALUE),errmsg("native prepared scope requires its canonical full transaction ID")));
    PG_RETURN_BOOL(DtxNativePreparedScopeHeld(gid,(uint64)full_xid));
}

static bool
copy_branch_json(const DtxNativePreparedBranchProofV1 *proof,void *arg)
{
    NativeScopedDriverOutput *output=arg;
    DtxNativePreparedDriverProofV1 image={0};
    char *index;
    image.api_version=1;image.struct_bytes=sizeof(image);image.native=proof->native;
    image.manifest=proof->manifest;image.frame=proof->frame;image.frame_bytes=proof->frame_bytes;
    output->proof=proof->native;
    (void)copy_driver_json(&image,&output->json);
    index=psprintf("{\"branch_index\":%u,\"authorizes_vote\":false}",proof->branch_index);
    output->json=DirectFunctionCall2(jsonb_concat,output->json,
                                   DirectFunctionCall1(jsonb_in,CStringGetDatum(index)));
    return true;
}

static Datum
native_branch_sql_proof(FunctionCallInfo fcinfo,bool retain)
{
    char gid[DTX_NATIVE_PREPARED_GID_MAX+1];
    bytea *seal=NULL;
    NativeScopedDriverOutput output={0};
    bool observed;
    if(!superuser()) ereport(ERROR,(errcode(ERRCODE_INSUFFICIENT_PRIVILEGE),errmsg("native prepared branch proof requires superuser")));
    if(PG_ARGISNULL(0)) ereport(ERROR,(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),errmsg("native prepared branch GID cannot be null")));
    native_scope_sql_gid(PG_GETARG_TEXT_PP(0),gid);
    if(!PG_ARGISNULL(1))
    {
        seal=PG_GETARG_BYTEA_PP(1);
        if(VARSIZE_ANY_EXHDR(seal)!=32) ereport(ERROR,(errcode(ERRCODE_INVALID_PARAMETER_VALUE),errmsg("native branch seal must contain exactly 32 bytes")));
    }
    if(retain && !seal) ereport(ERROR,(errcode(ERRCODE_NULL_VALUE_NOT_ALLOWED),errmsg("native branch scope requires its original participant seal")));
    if(retain) observed=DtxHoldNativePreparedBranchProof(gid,(unsigned char *)VARDATA_ANY(seal),copy_branch_json,&output);
    else observed=DtxWithNativePreparedBranchProof(gid,seal?(unsigned char *)VARDATA_ANY(seal):NULL,copy_branch_json,&output);
    if(!observed) ereport(ERROR,(errcode(ERRCODE_OBJECT_NOT_IN_PREREQUISITE_STATE),errmsg("native prepared branch observation did not complete")));
    return retain?native_scoped_proof_json(output.json,&output.proof):output.json;
}

PG_FUNCTION_INFO_V1(partdist_native_prepared_branch_proof);
Datum
partdist_native_prepared_branch_proof(PG_FUNCTION_ARGS)
{
    return native_branch_sql_proof(fcinfo,false);
}

PG_FUNCTION_INFO_V1(partdist_native_prepared_branch_scope_proof);
Datum
partdist_native_prepared_branch_scope_proof(PG_FUNCTION_ARGS)
{
    return native_branch_sql_proof(fcinfo,true);
}
