-- Fixed local extension metadata only, on every management database after
-- matching binaries are installed. Does not change voters or user data.
BEGIN;
SET LOCAL citus.enable_ddl_propagation = off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_accept_prefix(
    certificate bytea, sender integer, target integer, term bigint, prefix bytea)
RETURNS text LANGUAGE c VOLATILE
AS '$libdir/pg_raft', 'pg_raft_control_accept_prefix';
CREATE OR REPLACE FUNCTION partdist.pg_raft_control_prefix_evidence()
RETURNS bytea LANGUAGE c VOLATILE
AS '$libdir/pg_raft', 'pg_raft_control_prefix_evidence';
REVOKE ALL ON FUNCTION partdist.pg_raft_control_accept_prefix(bytea, integer, integer, bigint, bytea),
    partdist.pg_raft_control_prefix_evidence() FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_control_state_image()
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_control_state_image'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_state_image() FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_control_state_image() IS
'Capture the committed control request receipts, membership and routing, allocation and activation projections at one applied boundary. Capture does not compact a log or install a data replica.';
COMMIT;
