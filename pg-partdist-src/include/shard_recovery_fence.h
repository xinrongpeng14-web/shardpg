#ifndef SHARD_RECOVERY_FENCE_H
#define SHARD_RECOVERY_FENCE_H

#include "postgres.h"
#include "shard_managed_database.h"

/* Call only after authoritative managed identity is established. Transaction
 * leases survive PREPARE through PostgreSQL's two-phase lock records. */
extern bool ShardRecoveryTryEnterTransaction(void);
/* Backend-local, no waiting/SPI; valid only for the current transaction. */
extern bool ShardRecoveryTransactionHeld(void);
/* For nontransactional background requests only; release in PG_FINALLY. */
extern bool ShardRecoveryTryEnterSession(void);
extern bool ShardRecoveryLeaveSession(void);
/* Recovery must be authenticated outside group transition locks. The
 * partdist_verified_node_recovery_scope_v1 verifier is bool (*)(const
 * ShardManagedDatabaseProofV1 *); it must be bounded, backend-local and
 * nonblocking, with no SPI, and compare the exact already-authorized request
 * and incarnation. It is called before and after exclusive acquisition. A
 * failed drain leaves the gate closed; no group state may change until
 * success. Absence of the verifier always fails. */
extern bool ShardRecoveryTryBeginExclusive(const ShardManagedDatabaseProofV1 *binding);
/* Caller supplies the exact original binding; verifier must be bounded,
 * backend-local and nonblocking. This is only one recovery precondition:
 * group transition and exact durable RDL evidence are independently needed. */
extern bool ShardRecoveryExclusiveHeld(const ShardManagedDatabaseProofV1 *binding);
extern bool ShardRecoveryEndExclusive(void);
extern void ShardRecoveryFenceInit(void);

#endif
