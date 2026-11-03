BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
-- Positive index means committed; zero means outcome unknown. Reuse request UUID.
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_add_learner(p_node integer, p_request uuid)
RETURNS bigint AS '$libdir/pg_raft', 'pg_raft_control_add_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_add_learner(integer,uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_promote_learner(p_node integer, p_request uuid)
RETURNS bigint AS '$libdir/pg_raft', 'pg_raft_control_promote_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_promote_learner(integer,uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_remove_voter(p_node integer, p_request uuid)
RETURNS bigint AS '$libdir/pg_raft', 'pg_raft_control_remove_voter'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_remove_voter(integer,uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_finalize(p_request uuid)
RETURNS bigint AS '$libdir/pg_raft', 'pg_raft_control_finalize'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_finalize(uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_membership_request_status(p_request uuid)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_control_membership_request_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_membership_request_status(uuid) FROM PUBLIC;
COMMIT;
