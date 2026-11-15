/* Test-only PostgreSQL module; never include this in the release object list. */
#include "postgres.h"
#include "fmgr.h"
#include "dtx_record.h"
#include "utils/builtins.h"
#include "varatt.h"

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(test_dtx_wire_roundtrip);
PG_FUNCTION_INFO_V1(test_dtx_wire_encoder_invalid);

Datum
test_dtx_wire_roundtrip(PG_FUNCTION_ARGS)
{
    bytea *input = PG_GETARG_BYTEA_PP(0);
    DtxDriverWireInfo *info = palloc0(sizeof(*info));
    unsigned char *encoded;
    size_t n;
    bytea *result;
    DtxDriverWireValidate((const unsigned char *) VARDATA_ANY(input),
                          VARSIZE_ANY_EXHDR(input), info);
    encoded = DtxDriverWireEncode(info, &n);
    result = palloc(VARHDRSZ + n);
    SET_VARSIZE(result, VARHDRSZ + n);
    memcpy(VARDATA(result), encoded, n);
    PG_RETURN_BYTEA_P(result);
}

Datum
test_dtx_wire_encoder_invalid(PG_FUNCTION_ARGS)
{
    DtxDriverWireInfo *info = palloc0(sizeof(*info));
    size_t n;
    info->kind = DTX_DRIVER_PREPARE_SET;
    info->branch_count = DTX_DRIVER_MAX_BRANCHES + 1;
    (void) DtxDriverWireEncode(info, &n);
    PG_RETURN_VOID();
}
