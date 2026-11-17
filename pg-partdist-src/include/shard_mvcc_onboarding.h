#ifndef SHARD_MVCC_ONBOARDING_H
#define SHARD_MVCC_ONBOARDING_H

#include "postgres.h"
#include "utils/uuid.h"

/*
 * Backend-local rendezvous installed only while a trusted pg_raft outer
 * endpoint holds the relation and group transition locks and has independently
 * verified the exact original worker-create receipt, initial RLI/baseline,
 * complete data history and fresh committed control authorization.
 *
 * This is not a user-settable GUC or an SQL boolean. An absent callback is a
 * hard failure. The outer endpoint must restore the previous pointer in
 * PG_FINALLY on success, error and cancellation.
 */
typedef bool (*ShardpgVerifiedInitialMvccProofHook)(
    int64 group_id, const pg_uuid_t *allocation_request, Oid database_id,
    Oid relation_id, Oid relfilenode, int32 node_id, const char *cluster_uuid,
    const char *node_incarnation, const char *system_identifier,
    uint64 generation, uint64 local_incarnation);
extern PGDLLEXPORT ShardpgVerifiedInitialMvccProofHook
    partdist_verified_initial_mvcc_onboarding_v1;

/* Read-only reconciliation of an already durable DONE receipt. The native
 * caller supplies independently verified current identity and original
 * allocation under its relation/storage/transition fences. This neither
 * creates state nor grants service/capture/voting readiness. */
extern PGDLLEXPORT bool ShardMvccInitialReceiptRecovered(
    int64 group_id, const pg_uuid_t *allocation_request, Oid database_id,
    Oid relation_id, Oid relfilenode, int32 node_id, const char *cluster_uuid,
    const char *node_incarnation, const char *system_identifier,
    uint64 generation, uint64 local_incarnation);

#endif
