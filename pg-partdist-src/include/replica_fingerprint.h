#ifndef PARTDIST_REPLICA_FINGERPRINT_H
#define PARTDIST_REPLICA_FINGERPRINT_H
#include "postgres.h"
#include "access/tupdesc.h"
#include "storage/bufpage.h"
#include "common/cryptohash.h"
/* Scratch page normalization only. A NULL hash omits CLOG hashing; callers
 * that use this mode must independently verify referenced outcome slots. */
/* Read-only, fixed observation scope; never authorizes warning archival. */
extern bool PartDistReplicaObservationActive(void);
extern void PartDistReplicaObservationDefineGucs(void);
extern void PartDistReplicaObservationFault(int stage);
/* Reject unsupported log-image histories cheaply; never supplies proof. */
extern void PartDistLogImagePreflight(Oid shard);
extern void PartDistReplicaCanonicalHeap(Page page, TupleDesc desc, Oid toast,
                                        Oid shard, bool check_owner,
                                        pg_cryptohash_ctx *hash);
#endif
