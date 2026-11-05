BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_reconcile_handover_warning(bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_reconcile_handover_warning'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_reconcile_handover_warning(bigint) FROM PUBLIC;
COMMIT;

-- Read-only observation or proof-bearing warning archival; never grants membership.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_reconcile_handover_warning_from_peer(bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_reconcile_handover_warning_from_peer'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_reconcile_handover_warning_from_peer(bigint) FROM PUBLIC;

-- Append/replay a consensus repair; this does not remove a warning or grant membership.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_repair_abort_metadata(bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_repair_abort_metadata'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_repair_abort_metadata(bigint) FROM PUBLIC;

-- Re-enable only an established follower whose physical state can be derived
-- from its authenticated retained log. Keeps the old checkpoint and warning.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_resume_verified_replay(bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_resume_verified_replay'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_resume_verified_replay(bigint) FROM PUBLIC;
