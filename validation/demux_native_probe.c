/* Disposable fixture only: run the real pre-connect production worker.
 * No provider, catalog identity, voter, descriptor or acknowledgement is
 * replaced. Call only on the new, still-unbound owned node before DB_BIND.
 */
#include "postgres.h"
#include "fmgr.h"
#include "miscadmin.h"
#include "postmaster/bgworker.h"
#include "storage/ipc.h"
#include "storage/lock.h"
#include "tcop/tcopprot.h"
#include "utils/builtins.h"
#include "utils/resowner.h"

#include "shard_managed_database_protocol.h"

PG_MODULE_MAGIC;
PG_FUNCTION_INFO_V1(shardpg_test_demux_probe);
PG_FUNCTION_INFO_V1(shardpg_test_preconnect_contention);
PGDLLEXPORT void shardpg_test_preconnect_probe_main(Datum argument);

/* Invoke the actual native provider with precisely the same pre-InitPostgres
 * lifecycle as demux. The caller holds the real group-zero transition lock;
 * a safe proof must return unknown without entering a heavyweight wait. */
PGDLLEXPORT void
shardpg_test_preconnect_probe_main(Datum argument)
{
    typedef int (*BindingProvider)(ShardManagedDatabaseProofV1 *);
    void **slot;
    ShardManagedDatabaseProofV1 proof;
    int state;

    (void) argument;
    pqsignal(SIGTERM, die);
    BackgroundWorkerUnblockSignals();
    if (OidIsValid(MyDatabaseId) || CurrentResourceOwner != NULL)
        elog(ERROR, "pre-connect contention probe already initialized a database");
    slot = find_rendezvous_variable("partdist_verified_recovery_database_v1");
    if (*slot == NULL)
        elog(ERROR, "actual native recovery binding provider is missing");
    state = ((BindingProvider) *slot)(&proof);
    if (state != -1 || OidIsValid(MyDatabaseId) || CurrentResourceOwner != NULL)
        elog(ERROR, "contended pre-connect proof did not remain unknown and unconnected");
    ereport(LOG, (errmsg("SHARDPG_TEST_PRECONNECT_CONTENTION passed: unknown proof, no database connection")));
    proc_exit(0);
}

Datum
shardpg_test_preconnect_contention(PG_FUNCTION_ARGS)
{
    BackgroundWorker worker = {0};
    BackgroundWorkerHandle *handle = NULL;
    LOCKTAG transition;
    char *library;
    volatile bool stopped = false;

    if (!superuser())
        ereport(ERROR, (errmsg("pre-connect contention probe requires the fixture superuser")));
    library = text_to_cstring(PG_GETARG_TEXT_PP(0));
    if (strlen(library) >= sizeof(worker.bgw_library_name))
        elog(ERROR, "pre-connect probe library path is too long");
    SET_LOCKTAG_ADVISORY(transition, InvalidOid, 0, 0, 0x5246);
    if (LockHeldByMe(&transition, ExclusiveLock) ||
        LockAcquire(&transition, ExclusiveLock, true, true) == LOCKACQUIRE_NOT_AVAIL)
        elog(ERROR, "pre-connect probe requires a separately owned control transition");
    PG_TRY();
    {
        strlcpy(worker.bgw_name, "native pre-connect contention probe", BGW_MAXLEN);
        strlcpy(worker.bgw_type, "native pre-connect contention probe", BGW_MAXLEN);
        strlcpy(worker.bgw_library_name, library, sizeof(worker.bgw_library_name));
        strlcpy(worker.bgw_function_name, "shardpg_test_preconnect_probe_main", BGW_MAXLEN);
        worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
        worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
        worker.bgw_restart_time = BGW_NEVER_RESTART;
        worker.bgw_notify_pid = MyProcPid;
        if (!RegisterDynamicBackgroundWorker(&worker, &handle))
            elog(ERROR, "could not start the actual pre-connect binding probe");
        /* The original unsafe code crashes when its unregistered deadlock
         * timer fires. The fix exits while this exact lock remains held.
         * The integration caller also checks the child's success log and
         * original postmaster/backend continuity, so STOPPED alone is not
         * accepted as a successful proof. */
        stopped = WaitForBackgroundWorkerShutdown(handle) == BGWH_STOPPED;
    }
    PG_FINALLY();
    {
        (void) LockRelease(&transition, ExclusiveLock, true);
    }
    PG_END_TRY();
    PG_RETURN_BOOL(stopped);
}

Datum
shardpg_test_demux_probe(PG_FUNCTION_ARGS)
{
    BackgroundWorker worker = {0};
    if (!superuser())
        ereport(ERROR, (errmsg("native demux probe requires the fixture superuser")));
    strlcpy(worker.bgw_name, "pg_partdist demux probe", BGW_MAXLEN);
    strlcpy(worker.bgw_type, "pg_partdist demux probe", BGW_MAXLEN);
    strlcpy(worker.bgw_library_name, "pg_partdist", BGW_MAXLEN);
    strlcpy(worker.bgw_function_name, "DemuxWorkerMain", BGW_MAXLEN);
    worker.bgw_flags = BGWORKER_SHMEM_ACCESS | BGWORKER_BACKEND_DATABASE_CONNECTION;
    worker.bgw_start_time = BgWorkerStart_RecoveryFinished;
    worker.bgw_restart_time = BGW_NEVER_RESTART;
    PG_RETURN_BOOL(RegisterDynamicBackgroundWorker(&worker, NULL));
}
