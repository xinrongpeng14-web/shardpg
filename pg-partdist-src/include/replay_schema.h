#ifndef PARTDIST_REPLAY_SCHEMA_H
#define PARTDIST_REPLAY_SCHEMA_H
#include "postgres.h"
#include "access/tupdesc.h"
#include "access/xlogreader.h"
#include "storage/relfilelocator.h"
#include "nodes/nodes.h"

/* Persisted local tuple layout: background redo has no catalog connection.
 * Source/target semantic compatibility is checked separately before admission. */
extern void PartDistReplayRemapToast(Oid shard, const RelFileLocator *local_heap,
                                     const DecodedXLogRecord *record);
extern bool PartDistReplaySchemaPresent(Oid shard);
extern void PartDistReplaySchemaUtilityGuard(Node *stmt);
extern void PartDistReplaySchemaDropGuard(Oid relation);
/* A retired storage marker is a permanent local replay fence. It does not
 * authorize deletion; that requires the RLI and current cleanup evidence. */
extern bool PartDistReplayRetiredStoragePresent(Oid relation);
extern void PartDistReplicaCleanupDefineGucs(void);
#endif
