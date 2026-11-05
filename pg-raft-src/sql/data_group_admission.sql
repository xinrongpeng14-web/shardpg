-- Fixed extension metadata, installed locally on each management database.
BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_admit_initial(p_group_id bigint)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_admit_initial'
LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_admit_initial(bigint) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_admit_initial(bigint) IS
'Explicit, idempotent admission of the allocated never-voted empty initial placement; verifies physical baseline/RLI/allocation and independently persists admission before voting. Not a learner-rejoin API.';
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_membership_request_status(p_group_id bigint, p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_membership_request_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_membership_request_status(bigint,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_membership_request_status(bigint,uuid) IS
'Local independently durable request history bound to the exact group and generation. Absence is not proof of global failure; this function does not initiate or authorize a membership change.';
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_add_learner(p_group_id bigint, p_node integer, p_request uuid)
RETURNS bigint AS '$libdir/pg_raft', 'pg_raft_group_add_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_add_learner(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_add_learner(bigint,integer,uuid) IS
'Durable nonvoting invitation in an admitted data group, using an exact retry UUID and existing voters. Does not prepare target storage, grant votes, complete migration or admit business writes. Zero is an unknown result; inspect and retry the same UUID.';
COMMIT;
