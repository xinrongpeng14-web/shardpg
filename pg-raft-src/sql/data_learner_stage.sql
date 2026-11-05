-- Fixed local extension definitions only.
BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_stage_learner(p_group_id bigint, p_source integer, p_invitation uuid)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_stage_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_stage_learner(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_stage_learner(bigint,integer,uuid) IS
'Authenticated target-side pull of the exact committed learner invitation and RDL/ParWAL prefix. Durably records STAGING intent and immutable prefix receipt with idempotent retry. Does not create or activate a physical replica, vote, route, or authorize cleanup.';
COMMIT;
