/* Test-only PG WAL boundary probe. Never install into a production instance. */
#include "postgres.h"
#include "fmgr.h"
#include "access/xlog.h"
#include "access/xlogrecord.h"
#include "access/xloginsert.h"
#include "catalog/pg_control.h"
#include "miscadmin.h"
#include "utils/builtins.h"
PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(shardpg_test_wal_boundary);
Datum shardpg_test_wal_boundary(PG_FUNCTION_ARGS);
Datum
shardpg_test_wal_boundary(PG_FUNCTION_ARGS)
{
    static char padding[XLOG_BLCKSZ];
    bool legacy = PG_GETARG_BOOL(0);
    int i;
    FILE *f;
    char marker[80];
    const char *root = "/work/scale-e2e-v8/";
    if (!superuser() || !DataDir || strncmp(DataDir, root, strlen(root)) != 0)
        elog(ERROR,"test function restricted to disposable v8");
    f = fopen("/work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE", "r");
    if (!f) elog(ERROR,"fixture marker unavailable");
    if (!fgets(marker,sizeof(marker),f)) marker[0]='\0';
    fclose(f);
    if (strcmp(marker,"SHARDPG DISPOSABLE SCALE TEST ONLY\n")) elog(ERROR,"fixture marker mismatch");
    for (i=0;i<128;i++)
    {
        XLogRecPtr end = GetXLogInsertEndRecPtr();
        uint32 room = XLOG_BLCKSZ - (end % XLOG_BLCKSZ);
        uint32 n = room > SizeOfXLogRecord + 5 + 255 ? room - SizeOfXLogRecord - 5 : 512;
        XLogRecPtr next, observed_end;
        XLogBeginInsert();
        XLogRegisterData(padding,n);
        end = XLogInsert(RM_XLOG_ID,XLOG_NOOP);
        observed_end = GetXLogInsertEndRecPtr();
        next = GetXLogInsertRecPtr();
        if (end % XLOG_BLCKSZ != 0 || observed_end != end || next <= end)
            continue;
        elog(LOG,"r32 WAL boundary probe legacy=%d end=%X/%X next=%X/%X",legacy,LSN_FORMAT_ARGS(end),LSN_FORMAT_ARGS(next));
        XLogFlush(legacy ? next : end);
        PG_RETURN_TEXT_P(cstring_to_text(psprintf("legacy=%d end=%X/%X next=%X/%X",legacy,LSN_FORMAT_ARGS(end),LSN_FORMAT_ARGS(next))));
    }
    elog(ERROR,"could not capture quiet WAL page boundary within bounded probe");
    PG_RETURN_NULL();
}
