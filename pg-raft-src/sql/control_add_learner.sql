-- Explicit installation after matching binary; this does not enable the gate.
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_add_learner(p_node integer, p_request uuid)
RETURNS bigint AS '$libdir/pg_raft', 'pg_raft_control_add_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_add_learner(integer,uuid) FROM PUBLIC;
