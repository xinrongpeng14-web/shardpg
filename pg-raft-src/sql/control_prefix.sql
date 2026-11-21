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

CREATE OR REPLACE FUNCTION partdist.pg_raft_control_state_snapshot()
RETURNS bytea AS '$libdir/pg_raft','pg_raft_control_state_snapshot'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_state_snapshot() FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_control_state_snapshot() IS
'Capture a control projection and its native identity checkpoint at one committed cut.';

CREATE OR REPLACE FUNCTION partdist.pg_raft_control_state_snapshot_matches(candidate bytea)
RETURNS boolean AS '$libdir/pg_raft','pg_raft_control_state_snapshot_matches'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_control_state_snapshot_matches(bytea) FROM PUBLIC;

-- One receiver-owned, WAL-logged staging slot. Publishing or replacing this
-- row never advances Raft, truncates the old prefix, or grants a vote.
CREATE TABLE IF NOT EXISTS partdist.control_snapshot_stage (
    singleton boolean PRIMARY KEY CHECK (singleton),
    cluster_uuid uuid NOT NULL,
    receiver_node integer NOT NULL,
    receiver_incarnation uuid NOT NULL,
    system_identifier text NOT NULL,
    database_oid oid NOT NULL,
    included_index bigint NOT NULL CHECK (included_index > 0),
    included_term bigint NOT NULL CHECK (included_term > 0),
    image bytea NOT NULL
);
REVOKE ALL ON TABLE partdist.control_snapshot_stage FROM PUBLIC;
CREATE TABLE IF NOT EXISTS partdist.control_snapshot_active
    (LIKE partdist.control_snapshot_stage INCLUDING ALL);
REVOKE ALL ON TABLE partdist.control_snapshot_active FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_activate_control_snapshot(candidate bytea)
RETURNS bigint AS '$libdir/pg_raft','pg_raft_activate_control_snapshot'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_activate_control_snapshot(bytea) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_activate_control_snapshot(bytea) IS
'Activate an independently committed, locally matched control snapshot on its receiving management database. Retry the same bytes to confirm the current installed cut.';
CREATE OR REPLACE FUNCTION partdist.pg_raft_stage_control_snapshot(candidate bytea)
RETURNS bigint AS '$libdir/pg_raft','pg_raft_stage_control_snapshot'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_stage_control_snapshot(bytea) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_stage_control_snapshot(bytea) IS
'Return the staged control index after local validation. The staging row is durable on standalone transaction commit and does not activate the snapshot.';
COMMIT;
