-- Install only after the matching pg_raft binary on an existing node.
-- This local administrator API is a nonvoting placement preparation step;
-- it does not enable shardpg_onboarding_protocol_version or migration.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_bootstrap_allocated(p_group_id bigint)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_bootstrap_allocated'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_bootstrap_allocated(bigint) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_bootstrap_allocated(bigint) IS
    'Prepare only the allocation-designated empty local placement durably; no voting or route admission.';
