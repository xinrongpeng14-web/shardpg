# Local replica incarnation history

`pg_raft_initdb` creates three node-local files in every new PGDATA:
`pg_raft_local_incarnation.lock`, `.history`, and `.witness`. Their header
binds the PostgreSQL system identifier, Raft node number, and immutable
cluster UUID. An append-only logical record carries the global group ID and
generation, local incarnation, STAGING, ACTIVE or RETIRED state, request UUID, and the
authorizing Raft **group**, index, and term. A fresh activation starts at local
incarnation 1; retirement retains that number; a later authorized rejoin must
first enter nonvoting STAGING with the next number. STAGING permits a future
caller to receive a physical baseline and catch up without granting a vote.
Only a separate request after baseline proof may advance STAGING to ACTIVE;
the two steps may cite the same committed learner authorization and use
distinct request UUIDs. An initial control-authorized placement can still
start ACTIVE after its caller proves local data is already complete. The persistent identity is separate from a shared-memory slot. Safe runtime
slot retirement/reuse is still pending; this ledger alone does not implement it.
The initializer writes the immutable cluster identity last, after seen
history and this ledger. An interrupted earlier step therefore leaves no
certificate with which the partial node could claim cluster membership.

History changes use a stable per-node file lock and copy-on-write replacement.
The new history is fsynced and the directory synced before the witness is
advanced. If a process exits after the history switch, a subsequent read can
advance a matching older witness. A witness ahead of history, missing or
corrupt component, stale expected incarnation, conflicting request UUID, or
two-file mismatch is rejected. Repeated requests with the same authorization
return the original result. The module does not remove retired records.
`rli_validate_store` checks the complete three-file store without inventing a
group ID. It uses a nonblocking lock: concurrent transition returns EAGAIN
and should temporarily defer admission; missing or damaged files must fence
the node. Validation may finish a previously fsynced history replacement by
advancing an older matching witness. The SQL function
`partdist.pg_raft_local_incarnation_status(group_id)` reports this node's
durable record or `never_seen`; PUBLIC has no EXECUTE permission. It is
diagnostic evidence and does not authorize voting or promotion.

`pg_raft_repair_local_incarnation PGDATA BACKUP_DIR SYSTEM_ID NODE_ID
CLUSTER_UUID lock|history|witness` can restore exactly one missing/corrupt
component while both source and target are stopped. The other two target
components must match a fully validated backup byte for byte. It preserves a
corrupt component under a `.damaged.*` name. A stale backup, valid foreign
component, running postmaster, or multiple missing components is refused.
This repair does not prove that the node may rejoin: the operator must still
verify the committed control/data-group configuration, physical baseline,
ParWAL, and Raft journal before admitting the replica.

The runtime uses this ledger to fence control-node identity and to prepare and
rediscover the allocation-designated **initial nonvoting data placement**.
`pg_raft_group_bootstrap_allocated(group_id)` validates the committed control
allocation, existing physical shard identity, empty heap/ParWAL for first
initialization, and independently durable initial baseline/RDL/hardstate/seen
files before returning `prepared_nonvoting`. A repeated request verifies the
same files and returns `already_prepared`; it does not reinitialize missing
ACTIVE history. `pg_raft_restore_local_replicas()` enumerates verified latest
records with `rli_list`, then checks allocation and physical identity before
restoring slots after restart. Its integer result counts discovered slots,
not healthy voters or admitted business routes.

The physical inspection uses ShareRowExclusiveLock (blocks writes, VACUUM,
index creation and rewrites while allowing ordinary reads), with Citus physical
catalog visibility scoped to the inspection and restored on success/error.
Direct administrator calls therefore use the same catalog evidence as Citus
internal connections. Tests and current build-specific results are recorded in
`pg-partdist-src/docs/VACU_REPAIR_20261103.md`.

Data voting admission, data RPC incarnation binding, authorized rejoin and
removal remain incomplete. Local ACTIVE alone never grants a vote;
the caller must prove the committed member configuration and bind its local
incarnation to messages. The record's control-group allocation index and a
data-group membership index belong to different logs and cannot be compared
numerically. The caller must prove their causal relationship. Replacing both
history and witness with a coherent older pair also needs an external
committed-log anchor to detect; this module alone does not establish it.
Old PGDATA has no automatic incarnation import. Its acknowledged history
cannot be reconstructed from SQL rows after a rollback; use the read-only
legacy evidence audit and controlled reprovisioning instead of creating empty
files on the old node.

The standalone test `test_raft_local_incarnation.py` covers concurrent
mutations, process-exit points, lost replies, partial component loss, stale
replay, exact-backup repair, and write failures. These tests do not establish
Raft membership or full power-loss durability.

Runtime lookups use `rli_try_get` and transitions use `rli_try_transition`:
nonblocking POSIX file locks return EAGAIN/SQL 55P03 on contention. A validated
history ahead of its matching witness is completed only after an exclusive
nonblocking recheck; missing or damaged components are never fabricated.
Offline callers retain the blocking APIs. The real SQL regression is
`validation/rli_runtime_lock_r27.log`; both status and bootstrap return promptly
while another process holds the writer lock, then the original request resumes.

As of r30, validated reads also synchronize the exact checked history/witness
inodes and their parent directory before returning success. Recovery synchronizes
the history and directory before advancing a matching older witness. A visible
rename after a failed directory sync is not a durability certificate. The lock
inode is synced through its existing descriptor without releasing POSIX locks.
File and directory I/O failures return SQL 58030; lock conflicts remain 55P03
and invalid history remains XX001. Real SQL fault tests are recorded in
`validation/rli_recovery_sync_r30_after.log`, separately from the earlier missing
sync-call reproducer. These are simulated I/O errors, not a power-loss test.
