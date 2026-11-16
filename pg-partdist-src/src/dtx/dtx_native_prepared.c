/* Native 2PC image observation. A digest is evidence, not permission to vote. */
#include "postgres.h"

#include <dlfcn.h>
#include "access/twophase.h"
#include "access/xact.h"
#include "common/cryptohash.h"
#include "dtx_native_prepared.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "miscadmin.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/jsonb.h"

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
} NativeObserver;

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
        result = context->observer(&proof, context->arg);
    }
    PG_FINALLY();
    { pg_cryptohash_free(hash); }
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

bool
DtxWithNativePreparedProof(const char *gid, DtxNativePreparedObserverV1 observer,
                          void *arg)
{
    const unsigned char *p;

    if (!gid || !gid[0] || strlen(gid) > DTX_NATIVE_PREPARED_GID_MAX || !observer)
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

void
DtxNativePreparedInit(void)
{
    static const DtxNativePreparedProviderV1 provider = {
        DTX_NATIVE_PREPARED_API_VERSION, sizeof(DtxNativePreparedProviderV1),
        DtxNativePreparedSupported, DtxWithNativePreparedProof
    };
    void **slot = find_rendezvous_variable("partdist_native_prepared_image_v1");
    *slot = (void *)&provider;
}

static bool
copy_proof(const DtxNativePreparedProofV1 *proof, void *destination)
{
    memcpy(destination, proof, sizeof(*proof));
    return true;
}

PG_FUNCTION_INFO_V1(partdist_native_prepared_proof);
Datum
partdist_native_prepared_proof(PG_FUNCTION_ARGS)
{
    text *input = PG_GETARG_TEXT_PP(0);
    size_t len = VARSIZE_ANY_EXHDR(input);
    char gid[DTX_NATIVE_PREPARED_GID_MAX + 1];
    DtxNativePreparedProofV1 proof;
    StringInfoData json;
    int i;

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
    initStringInfo(&json);
    appendStringInfo(&json, "{\"api_version\":1,\"full_xid\":\"%llu\",\"system_identifier\":\"%llu\","
                     "\"database_oid\":%u,\"owner\":%u,\"image_bytes\":%u,\"gid\":",
                     (unsigned long long)proof.full_xid, (unsigned long long)proof.system_identifier,
                     proof.database, proof.owner, proof.image_bytes);
    escape_json(&json, proof.gid);
    appendStringInfoString(&json, ",\"digest\":\"");
    for (i = 0; i < sizeof(proof.digest); i++) appendStringInfo(&json, "%02x", proof.digest[i]);
    appendStringInfo(&json, "\",\"source\":\"%s\",\"prepare_start_lsn\":\"%X/%X\","
                     "\"prepare_end_lsn\":\"%X/%X\",\"authorizes_vote\":false}",
                     proof.from_file ? "pg_twophase" : "pg_wal",
                     LSN_FORMAT_ARGS(proof.prepare_start_lsn), LSN_FORMAT_ARGS(proof.prepare_end_lsn));
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(json.data)));
}
