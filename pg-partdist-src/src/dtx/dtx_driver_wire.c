/* Canonical, bounded DTX driver record validation. This parser does not
 * authorize a writer or prove a participant was prepared. */
#include "postgres.h"

#include "access/transam.h"
#include "common/cryptohash.h"
#include "dtx_record.h"
#include "fmgr.h"
#include "lib/stringinfo.h"
#include "port/pg_crc32c.h"
#include "utils/builtins.h"
#include "utils/json.h"
#include "utils/jsonb.h"

/* Parse canonical unsigned decimal without scanf's undefined overflow on a
 * malformed, but length-valid, transaction identifier. */
static bool
driver_gid_number(const char **cursor, uint64 limit, uint64 *value)
{
    const unsigned char *p = (const unsigned char *) *cursor;
    uint64 n = 0;

    if (*p < '0' || *p > '9' || (*p == '0' && p[1] >= '0' && p[1] <= '9'))
        return false;
    do
    {
        unsigned digit = *p++ - '0';
        if (n > (limit - digit) / 10)
            return false;
        n = n * 10 + digit;
    } while (*p >= '0' && *p <= '9');
    *cursor = (const char *) p;
    *value = n;
    return true;
}

bool
DtxDriverGidParse(const char *gid, uint64 *gxid, uint64 *coordinator, uint64 *connection)
{
    const char *cursor;
    uint64 g, c, n;
    if (!gid || !gxid || !coordinator || !connection || strlen(gid) > DTX_DRIVER_MAX_GID ||
        strncmp(gid, "shardpg_fc_", sizeof("shardpg_fc_")-1))
        return false;
    cursor = gid + sizeof("shardpg_fc_")-1;
    if (!driver_gid_number(&cursor, PG_INT64_MAX, &g) || *cursor++ != '_' ||
        !driver_gid_number(&cursor, PG_INT64_MAX, &c) || *cursor++ != '_' ||
        !driver_gid_number(&cursor, UINT64_MAX, &n) || *cursor || !g || !c || !n)
        return false;
    *gxid = g; *coordinator = c; *connection = n;
    return true;
}

/* DTS1/v1, all integers big-endian: magic[4], version:u8, kind:u8,
 * reserved:u16, total:u32, crc32c:u32 (calculated with this field zero),
 * cluster UUID[16], database UUID[16], coordinator group/generation/GXID
 * u64 each, request UUID[16], driver node:u32/system:u64/incarnation[16]/
 * database OID:u32/GID length:u16/branch count:u16, then driver GID bytes.
 * Kind 7 appends canonical branches: node:u32, system:u64, incarnation[16],
 * database OID:u32, type:u8, flags:u8 (bit 0 is driver, bit 1 denotes local
 * non-shard writes), shard count:u16,
 * GID length:u16, GID bytes, ascending u64 shard IDs. Branches are sorted by
 * node, system, incarnation, database OID and GID. Kinds 8-10 first append
 * the 32-byte SHA-256 of the complete kind-7 frame. Kind 8 then carries one
 * branch (same encoding), native xid:u64 and evidence digest[32]. Kind 9
 * has no more bytes. Kind 10 carries verdict:u8, seven zero bytes and commit
 * timestamp:u64. A format is not authorization or evidence verification. */

typedef struct DriverCursor
{
    const unsigned char *p;
    const unsigned char *end;
} DriverCursor;

typedef struct DriverBranchKey
{
    uint32 node;
    uint64 sysid;
    unsigned char incarnation[16];
    uint32 db;
    uint16 gid_len;
    unsigned char gid[DTX_DRIVER_MAX_GID];
} DriverBranchKey;

static const unsigned char *
driver_take(DriverCursor *c, size_t n)
{
    const unsigned char *p = c->p;
    if (n > (size_t) (c->end - c->p))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("truncated DTX driver record")));
    c->p += n;
    return p;
}

static uint64
driver_uint(DriverCursor *c, size_t n)
{
    const unsigned char *p = driver_take(c, n);
    uint64 v = 0;
    size_t i;
    for (i = 0; i < n; i++) v = (v << 8) | p[i];
    return v;
}

static bool
driver_nonzero(const unsigned char *p, size_t n)
{
    size_t i;
    for (i = 0; i < n; i++) if (p[i]) return true;
    return false;
}

static int
driver_key_compare(const DriverBranchKey *a, const DriverBranchKey *b)
{
    int r;
    size_t n;
    if (a->node != b->node) return a->node < b->node ? -1 : 1;
    if (a->sysid != b->sysid) return a->sysid < b->sysid ? -1 : 1;
    r = memcmp(a->incarnation, b->incarnation, 16);
    if (r) return r;
    if (a->db != b->db) return a->db < b->db ? -1 : 1;
    n = Min(a->gid_len, b->gid_len);
    r = memcmp(a->gid, b->gid, n);
    if (r) return r;
    return a->gid_len < b->gid_len ? -1 : a->gid_len != b->gid_len;
}

static void
driver_read_gid(DriverCursor *c, uint16 len, unsigned char *out)
{
    const unsigned char *p;
    size_t i;
    if (!len || len > DTX_DRIVER_MAX_GID)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid DTX driver GID length")));
    p = driver_take(c, len);
    for (i = 0; i < len; i++)
        if (p[i] < 0x21 || p[i] > 0x7e)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("non-canonical DTX driver GID")));
    memcpy(out, p, len);
}

void
DtxDriverWireValidate(const unsigned char *data, size_t len, DtxDriverWireInfo *out)
{
    DriverCursor c;
    DriverBranchKey driver, prev, cur;
    const unsigned char *p;
    pg_crc32c crc;
    uint32 expected, total_shards = 0, drivers = 0;
    uint16 nbranches, n, gidlen;
    uint8 kind;
    pg_cryptohash_ctx *hash;

    if (!data || !out || len < 124 || len > DTX_DRIVER_WIRE_MAX)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid DTX driver frame length")));
    memset(out, 0, sizeof(*out));
    memset(&driver, 0, sizeof(driver));
    memset(&prev, 0, sizeof(prev));
    c.p = data; c.end = data + len;
    p = driver_take(&c, 4);
    if (memcmp(p, "DTS1", 4) || driver_uint(&c, 1) != 1)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("unknown DTX driver wire version")));
    kind = (uint8) driver_uint(&c, 1);
    if (kind < DTX_DRIVER_PREPARE_SET || kind > DTX_DRIVER_FINAL ||
        driver_uint(&c, 2) != 0 || driver_uint(&c, 4) != len)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid DTX driver wire header")));
    expected = (uint32) driver_uint(&c, 4);
    INIT_CRC32C(crc);
    COMP_CRC32C(crc, data, 12);
    { const unsigned char zero[4] = {0}; COMP_CRC32C(crc, zero, 4); }
    COMP_CRC32C(crc, data + 16, len - 16);
    FIN_CRC32C(crc);
    if ((uint32) crc != expected)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("DTX driver record CRC mismatch")));
    memcpy(out->cluster_uuid, driver_take(&c, 16), 16);
    memcpy(out->database_uuid, driver_take(&c, 16), 16);
    if (!driver_nonzero(out->cluster_uuid, 16) ||
        !driver_nonzero(out->database_uuid, 16))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid DTX cluster or database UUID")));
    out->coord_group = driver_uint(&c, 8);
    out->coord_generation = driver_uint(&c, 8);
    out->gxid = driver_uint(&c, 8);
    memcpy(out->request_uuid, driver_take(&c, 16), 16);
    if (!out->coord_group || out->coord_group > PG_INT64_MAX ||
        !out->coord_generation || out->coord_generation > PG_INT64_MAX ||
        !out->gxid || out->gxid > PG_INT64_MAX ||
        !driver_nonzero(out->request_uuid, 16))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid DTX transaction identity")));
    driver.node = (uint32) driver_uint(&c, 4);
    driver.sysid = driver_uint(&c, 8);
    memcpy(driver.incarnation, driver_take(&c, 16), 16);
    driver.db = (uint32) driver_uint(&c, 4);
    driver.gid_len = (uint16) driver_uint(&c, 2);
    nbranches = (uint16) driver_uint(&c, 2);
    driver_read_gid(&c, driver.gid_len, driver.gid);
    out->driver_node = driver.node;
    out->driver_system_id = driver.sysid;
    memcpy(out->driver_incarnation, driver.incarnation, 16);
    out->driver_database_oid = driver.db;
    memcpy(out->driver_gid, driver.gid, driver.gid_len);
    out->branch_count = nbranches;
    if (!driver.node || driver.node > PG_INT32_MAX || !driver.sysid || !driver.db ||
        !driver_nonzero(driver.incarnation, 16) ||
        nbranches > DTX_DRIVER_MAX_BRANCHES ||
        (kind == DTX_DRIVER_PREPARE_SET && nbranches == 0) ||
        (kind == DTX_DRIVER_PREPARED_VOTE && nbranches != 1) ||
        (kind >= DTX_DRIVER_COMMIT_CHOICE && nbranches != 0))
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid DTX driver identity or branch count")));

    if (kind != DTX_DRIVER_PREPARE_SET)
    {
        memcpy(out->seal, driver_take(&c, 32), 32);
        if (!driver_nonzero(out->seal, 32))
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("empty DTX participant seal")));
    }
    for (n = 0; n < nbranches; n++)
    {
        uint8 branch_kind, flags;
        uint16 nshards, j;
        uint64 last = 0;
        memset(&cur, 0, sizeof(cur));
        cur.node = (uint32) driver_uint(&c, 4);
        cur.sysid = driver_uint(&c, 8);
        memcpy(cur.incarnation, driver_take(&c, 16), 16);
        cur.db = (uint32) driver_uint(&c, 4);
        branch_kind = (uint8) driver_uint(&c, 1);
        flags = (uint8) driver_uint(&c, 1);
        nshards = (uint16) driver_uint(&c, 2);
        gidlen = (uint16) driver_uint(&c, 2);
        cur.gid_len = gidlen;
        driver_read_gid(&c, gidlen, cur.gid);
        if (!cur.node || cur.node > PG_INT32_MAX || !cur.sysid || !cur.db || !driver_nonzero(cur.incarnation, 16) ||
            branch_kind < 1 || branch_kind > 4 || (flags & ~3U) ||
            ((flags & 2U) && (!(flags & 1U) || branch_kind == 2)) ||
            nshards > DTX_DRIVER_MAX_SHARDS || total_shards + nshards > DTX_DRIVER_MAX_SHARDS ||
            (n && driver_key_compare(&prev, &cur) >= 0))
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid or unordered DTX participant")));
        if (flags & 1U)
        {
            drivers++;
            if (driver_key_compare(&driver, &cur) != 0)
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("DTX driver branch identity mismatch")));
        }
        if (((branch_kind == 1 || branch_kind == 3) && !nshards) ||
            (branch_kind == 2 && nshards) ||
            (branch_kind == 4 && (nshards || (flags & 3U) != 3U)))
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid DTX participant shard set")));
        for (j = 0; j < nshards; j++)
        {
            uint64 shard = driver_uint(&c, 8);
            if (!shard || shard > PG_INT64_MAX || (j && shard <= last))
                ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("unordered DTX participant shards")));
            out->shards[total_shards + j] = shard;
            last = shard;
        }
        total_shards += nshards;
        out->branches[n].node = cur.node;
        out->branches[n].system_id = cur.sysid;
        memcpy(out->branches[n].incarnation, cur.incarnation, 16);
        out->branches[n].database_oid = cur.db;
        out->branches[n].kind = branch_kind;
        out->branches[n].is_driver = (flags & 1U) != 0;
        out->branches[n].local_nonshard_writes = (flags & 2U) != 0;
        out->branches[n].gid_len = cur.gid_len;
        memcpy(out->branches[n].gid, cur.gid, cur.gid_len);
        out->branches[n].shard_count = nshards;
        out->branches[n].shard_offset = total_shards - nshards;
        prev = cur;
    }
    if (kind == DTX_DRIVER_PREPARE_SET && drivers != 1)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("DTX participant set requires exactly one driver")));
    if (kind == DTX_DRIVER_PREPARED_VOTE)
    {
        out->native_xid = driver_uint(&c, 8);
        memcpy(out->prepare_evidence, driver_take(&c, 32), 32);
        if (!TransactionIdIsNormal((TransactionId)out->native_xid) ||
            !driver_nonzero(out->prepare_evidence, 32))
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid DTX prepared vote evidence")));
    }
    else if (kind == DTX_DRIVER_FINAL)
    {
        out->verdict = (uint8) driver_uint(&c, 1);
        if (driver_uint(&c, 7) != 0)
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid DTX final reserved bytes")));
        out->commit_ts = driver_uint(&c, 8);
        if ((out->verdict == DTX_VERDICT_COMMIT && !out->commit_ts) ||
            (out->verdict == DTX_VERDICT_ABORT && out->commit_ts) ||
            (out->verdict != DTX_VERDICT_COMMIT && out->verdict != DTX_VERDICT_ABORT))
            ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("invalid DTX final verdict")));
    }
    if (c.p != c.end)
        ereport(ERROR, (errcode(ERRCODE_DATA_CORRUPTED), errmsg("trailing bytes in DTX driver record")));
    hash = pg_cryptohash_create(PG_SHA256);
    if (!hash || pg_cryptohash_init(hash) < 0 ||
        pg_cryptohash_update(hash, data, len) < 0 ||
        pg_cryptohash_final(hash, out->digest, sizeof(out->digest)) < 0)
        elog(ERROR, "cannot compute DTX driver record SHA-256");
    pg_cryptohash_free(hash);
    if (kind == DTX_DRIVER_PREPARE_SET)
        memcpy(out->seal, out->digest, sizeof(out->seal));
    out->shard_count = total_shards;
    out->kind = kind;
}

static void
driver_json_hex(StringInfo s, const unsigned char *p, size_t len)
{
    static const char hex[] = "0123456789abcdef";
    size_t i;
    appendStringInfoChar(s, '"');
    for (i = 0; i < len; i++)
    {
        appendStringInfoChar(s, hex[p[i] >> 4]);
        appendStringInfoChar(s, hex[p[i] & 15]);
    }
    appendStringInfoChar(s, '"');
}

static void
driver_put_uint(StringInfo s, uint64 value, unsigned n)
{
    unsigned char bytes[8];
    unsigned i;
    Assert(n <= sizeof(bytes));
    for (i = 0; i < n; i++)
        bytes[n - i - 1] = (unsigned char) (value >> (i * 8));
    appendBinaryStringInfo(s, (const char *) bytes, n);
}

unsigned char *
DtxDriverWireEncode(const DtxDriverWireInfo *in, size_t *out_len)
{
    StringInfoData s;
    DtxDriverWireInfo *check;
    size_t gidlen;
    uint32 shard_pos = 0;
    uint16 i;
    pg_crc32c crc;

    if (!in || !out_len || in->kind < DTX_DRIVER_PREPARE_SET ||
        in->kind > DTX_DRIVER_FINAL || in->branch_count > DTX_DRIVER_MAX_BRANCHES ||
        in->shard_count > DTX_DRIVER_MAX_SHARDS)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid DTX driver encoder input")));
    gidlen = strnlen(in->driver_gid, sizeof(in->driver_gid));
    if (!gidlen || gidlen > DTX_DRIVER_MAX_GID)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid DTX driver GID")));
    initStringInfo(&s);
    appendBinaryStringInfo(&s, "DTS1", 4);
    driver_put_uint(&s, 1, 1);
    driver_put_uint(&s, in->kind, 1);
    driver_put_uint(&s, 0, 2);
    driver_put_uint(&s, 0, 4); /* total length */
    driver_put_uint(&s, 0, 4); /* CRC */
    appendBinaryStringInfo(&s, (const char *) in->cluster_uuid, 16);
    appendBinaryStringInfo(&s, (const char *) in->database_uuid, 16);
    driver_put_uint(&s, in->coord_group, 8);
    driver_put_uint(&s, in->coord_generation, 8);
    driver_put_uint(&s, in->gxid, 8);
    appendBinaryStringInfo(&s, (const char *) in->request_uuid, 16);
    driver_put_uint(&s, in->driver_node, 4);
    driver_put_uint(&s, in->driver_system_id, 8);
    appendBinaryStringInfo(&s, (const char *) in->driver_incarnation, 16);
    driver_put_uint(&s, in->driver_database_oid, 4);
    driver_put_uint(&s, gidlen, 2);
    driver_put_uint(&s, in->branch_count, 2);
    appendBinaryStringInfo(&s, in->driver_gid, gidlen);
    if (in->kind != DTX_DRIVER_PREPARE_SET)
        appendBinaryStringInfo(&s, (const char *) in->seal, 32);
    for (i = 0; i < in->branch_count; i++)
    {
        const DtxDriverBranch *b = &in->branches[i];
        uint16 j;
        size_t branch_gidlen = strnlen(b->gid, sizeof(b->gid));
        if (!branch_gidlen || branch_gidlen != b->gid_len ||
            b->shard_offset != shard_pos ||
            shard_pos + b->shard_count > in->shard_count)
            ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("invalid DTX driver branch encoder input")));
        driver_put_uint(&s, b->node, 4);
        driver_put_uint(&s, b->system_id, 8);
        appendBinaryStringInfo(&s, (const char *) b->incarnation, 16);
        driver_put_uint(&s, b->database_oid, 4);
        driver_put_uint(&s, b->kind, 1);
        driver_put_uint(&s, (b->is_driver ? 1 : 0) | (b->local_nonshard_writes ? 2 : 0), 1);
        driver_put_uint(&s, b->shard_count, 2);
        driver_put_uint(&s, branch_gidlen, 2);
        appendBinaryStringInfo(&s, b->gid, branch_gidlen);
        for (j = 0; j < b->shard_count; j++)
            driver_put_uint(&s, in->shards[shard_pos++], 8);
    }
    if (shard_pos != in->shard_count)
        ereport(ERROR, (errcode(ERRCODE_INVALID_PARAMETER_VALUE), errmsg("unreferenced DTX driver shard input")));
    if (in->kind == DTX_DRIVER_PREPARED_VOTE)
    {
        driver_put_uint(&s, in->native_xid, 8);
        appendBinaryStringInfo(&s, (const char *) in->prepare_evidence, 32);
    }
    else if (in->kind == DTX_DRIVER_FINAL)
    {
        driver_put_uint(&s, in->verdict, 1);
        driver_put_uint(&s, 0, 7);
        driver_put_uint(&s, in->commit_ts, 8);
    }
    if (s.len > DTX_DRIVER_WIRE_MAX)
        ereport(ERROR, (errcode(ERRCODE_PROGRAM_LIMIT_EXCEEDED), errmsg("DTX driver record exceeds the wire limit")));
    s.data[8] = (s.len >> 24) & 0xff; s.data[9] = (s.len >> 16) & 0xff;
    s.data[10] = (s.len >> 8) & 0xff; s.data[11] = s.len & 0xff;
    INIT_CRC32C(crc);
    COMP_CRC32C(crc, s.data, s.len);
    FIN_CRC32C(crc);
    s.data[12] = (crc >> 24) & 0xff; s.data[13] = (crc >> 16) & 0xff;
    s.data[14] = (crc >> 8) & 0xff; s.data[15] = crc & 0xff;
    /* Apply the same strict limits and semantic checks to constructed input. */
    check = palloc0(sizeof(*check));
    DtxDriverWireValidate((const unsigned char *) s.data, s.len, check);
    pfree(check);
    *out_len = s.len;
    return (unsigned char *) s.data;
}

void
DtxDriverWireInit(void)
{
    static const DtxDriverCodecV1 codec = {
        DTX_DRIVER_CODEC_API_VERSION, sizeof(DtxDriverCodecV1), sizeof(DtxDriverWireInfo),
        DtxDriverWireValidate, DtxDriverWireEncode, DtxDriverGidParse
    };
    void **slot = find_rendezvous_variable("partdist_dtx_driver_encode_v1");
    *slot = (void *) DtxDriverWireEncode;
    *find_rendezvous_variable("partdist_dtx_driver_codec_v1") = (void *)&codec;
}

PG_FUNCTION_INFO_V1(pg_partdist_dtx_driver_wire_decode);

Datum
DtxDriverWireJson(const DtxDriverWireInfo *info)
{
    StringInfoData json;
    uint16 i;

    initStringInfo(&json);
    appendStringInfo(&json, "{\"kind\":%u,\"cluster_uuid\":", info->kind);
    driver_json_hex(&json, info->cluster_uuid, 16);
    appendStringInfoString(&json, ",\"database_uuid\":");
    driver_json_hex(&json, info->database_uuid, 16);
    appendStringInfoString(&json, ",\"request_uuid\":");
    driver_json_hex(&json, info->request_uuid, 16);
    appendStringInfo(&json, ",\"coordinator_group\":%llu,\"generation\":%llu,\"gxid\":%llu,"
                     "\"driver_node\":%u,\"driver_system_id\":%llu,\"driver_incarnation\":",
                     (unsigned long long) info->coord_group,
                     (unsigned long long) info->coord_generation,
                     (unsigned long long) info->gxid, info->driver_node,
                     (unsigned long long) info->driver_system_id);
    driver_json_hex(&json, info->driver_incarnation, 16);
    appendStringInfo(&json, ",\"driver_database_oid\":%u,\"driver_gid\":", info->driver_database_oid);
    escape_json(&json, info->driver_gid);
    appendStringInfoString(&json, ",\"digest\":");
    driver_json_hex(&json, info->digest, 32);
    appendStringInfoString(&json, ",\"seal\":");
    driver_json_hex(&json, info->seal, 32);
    appendStringInfo(&json, ",\"native_xid\":%llu,\"prepare_evidence\":",
                     (unsigned long long) info->native_xid);
    driver_json_hex(&json, info->prepare_evidence, 32);
    appendStringInfo(&json, ",\"verdict\":%u,\"commit_ts\":%llu",
                     info->verdict, (unsigned long long) info->commit_ts);
    appendStringInfoString(&json, ",\"participants\":[");
    for (i = 0; i < info->branch_count; i++)
    {
        const DtxDriverBranch *b = &info->branches[i];
        uint16 j;
        if (i) appendStringInfoChar(&json, ',');
        appendStringInfo(&json, "{\"node\":%u,\"system_id\":%llu,\"incarnation\":",
                         b->node, (unsigned long long) b->system_id);
        driver_json_hex(&json, b->incarnation, 16);
        appendStringInfo(&json, ",\"database_oid\":%u,\"kind\":%u,\"is_driver\":%s,"
                         "\"local_nonshard_writes\":%s,\"gid\":",
                         b->database_oid, b->kind, b->is_driver ? "true" : "false",
                         b->local_nonshard_writes ? "true" : "false");
        escape_json(&json, b->gid);
        appendStringInfoString(&json, ",\"shards\":[");
        for (j = 0; j < b->shard_count; j++)
            appendStringInfo(&json, "%s%llu", j ? "," : "",
                             (unsigned long long) info->shards[b->shard_offset + j]);
        appendStringInfoString(&json, "]}");
    }
    appendStringInfoString(&json, "]}");
    PG_RETURN_DATUM(DirectFunctionCall1(jsonb_in, CStringGetDatum(json.data)));
}

Datum
pg_partdist_dtx_driver_wire_decode(PG_FUNCTION_ARGS)
{
    bytea *wire = PG_GETARG_BYTEA_PP(0);
    DtxDriverWireInfo *info = palloc0(sizeof(*info));
    DtxDriverWireValidate((const unsigned char *)VARDATA_ANY(wire),
                          VARSIZE_ANY_EXHDR(wire), info);
    return DtxDriverWireJson(info);
}
