#ifndef DTX_COORDINATOR_H
#define DTX_COORDINATOR_H

#include "postgres.h"
#include "executor/executor.h"
#include "tcop/utility.h"

extern bool shardpg_first_shard_coordinator;
extern void DtxCoordinatorInit(void);
extern void DtxRequireRouterHooks(void);
extern void DtxEnlistPlan(PlannedStmt *plan);
extern void DtxEnlistUtility(Node *stmt);
/* Enter only with the exact committed coordinator seal and the original
 * executed branch's native identity/storage authority. The private verifier
 * must hold its adoption scope; SQL arguments alone cannot create a seal. */
extern bool DtxDriverSealEnter(const char *gid, int64 gxid,
                               const unsigned char digest[32],
                               const Oid *shards, int nshards,
                               const unsigned char *manifest, Size manifest_bytes);
extern void DtxDriverSealAtPrepare(void);
extern void DtxDriverPrepareBegin(const char *,const Oid *,int);
extern void DtxDriverPrepareEnd(void);
extern void DtxDriverPrepareSucceeded(void);
extern void DtxDriverAbort(void);
extern bool DtxDriverPrepareRecordEnter(Oid,uint8,uint8,uint64,const char *,uint32);
extern void DtxDriverPrepareRecordEnd(bool);
extern void DtxDriverGuardPlan(PlannedStmt *plan);
extern void DtxDriverGuardUtility(Node *stmt);
extern bool DtxDriverCaptureAllowed(Oid shard, uint64 plsn, uint64 orig_lsn,
                                    uint8 rmid, uint8 info, uint8 flags,
                                    uint64 record_gxid, const char *bytes, uint32 len);
extern void DtxBeginNativeTableDrop(bool had_local_xid);
extern void DtxEndNativeTableDrop(void);
extern void DtxNoteSnapshotPlan(PlannedStmt *plan);
extern int DtxBranchPartitions(const Oid **partitions);
extern bool DtxHandoffUtility(Node *stmt, ProcessUtilityContext context,
                              QueryCompletion *qc);
extern void DtxScheduleDecision(int64 dtxid, int verdict, int64 commit_ts);
extern void DtxFinishPrepared(const char *gid, bool committed);
extern void DtxFinishPreparedNotify(const char *gid, bool committed);

#endif
