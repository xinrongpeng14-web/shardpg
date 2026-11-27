#ifndef SHARD_SCHEMA_CREATE_H
#define SHARD_SCHEMA_CREATE_H

#include "postgres.h"
#include "nodes/pg_list.h"
#include "nodes/parsenodes.h"
#include "nodes/plannodes.h"
#include "utils/rel.h"

/* The utility hook is the only producer of this scope. This is empty schema
 * publication using native PG/Citus 2PC, never data-group/voting authority. */
extern void ShardSchemaCreateInit(void);
/* Acquire the recovery fence before a discontinuous native WAL advance. */
extern void ShardNativeCheckWalCapacity(XLogRecPtr target);
extern void ShardNativeAdvanceBaselineWal(XLogRecPtr target, Oid relation);
extern void ShardNativeAdvanceWal(XLogRecPtr target, Oid relation);
/* Installed immutable-schema/storage profile; never a per-request grant. */
extern bool ShardSchemaCreateInstalled(void);
extern void ShardSchemaCreateShmemRequest(void);
extern void ShardSchemaCreateShmemStartup(void);
extern void ShardSchemaCreateBegin(Oid relation);
extern bool ShardSchemaCreateTask(Oid relation, uint64 shard, uint32 group,
                                  List **commands);
extern bool ShardSchemaCreateNativeCommit(void);
extern void ShardSchemaCreatePrecreate(Relation relation);
extern bool ShardSchemaCreateObserved(Oid relation);
extern void ShardSchemaCreatePlanGuard(Query *query);
extern void ShardSchemaCreateExecutorGuard(PlannedStmt *plan);
extern void ShardSchemaCreateUtilityGuard(Node *utility);

#endif
