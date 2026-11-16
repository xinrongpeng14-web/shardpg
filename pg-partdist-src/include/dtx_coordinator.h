#ifndef DTX_COORDINATOR_H
#define DTX_COORDINATOR_H

#include "postgres.h"
#include "executor/executor.h"
#include "tcop/utility.h"

extern bool shardpg_first_shard_coordinator;
extern void DtxCoordinatorInit(void);
extern void DtxRequireRouterHooks(void);
extern void DtxEnlistPlan(PlannedStmt *plan);
/* Enter only with an exact, authenticated, committed coordinator seal. The
 * backend-local verifier is intentionally absent until the driver protocol is
 * implemented; a SQL caller cannot create a seal by supplying these values. */
extern bool DtxDriverSealEnter(const char *gid, int64 gxid,
                               const unsigned char digest[32],
                               const Oid *shards, int nshards,
                               const unsigned char *manifest, Size manifest_bytes);
extern void DtxDriverSealAtPrepare(void);
extern void DtxDriverGuardPlan(PlannedStmt *plan);
extern void DtxDriverGuardUtility(Node *stmt);
extern bool DtxDriverCaptureAllowed(Oid shard, uint64 plsn, uint64 orig_lsn,
                                    uint8 rmid, uint8 info, uint8 flags,
                                    uint64 record_gxid, const char *bytes, uint32 len);
extern int DtxBranchPartitions(const Oid **partitions);
extern bool DtxHandoffUtility(Node *stmt, ProcessUtilityContext context,
                              QueryCompletion *qc);
extern void DtxScheduleDecision(int64 dtxid, int verdict, int64 commit_ts);
extern void DtxFinishPrepared(const char *gid, bool committed);

#endif
