-- Internal first-shard manifest producer and read-only reader checks.
-- A seal records the complete original executed connection inventory. It
-- does not prepare the driver, create a vote or choose a transaction outcome.
CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_driver_seal(
 p_coord bigint,p_xid bigint,p_driver_node integer,p_driver_gid text,
 p_driver_shards bigint[],p_local_nonshard boolean,p_remote_branches jsonb,p_request uuid)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_driver_seal';
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_driver_format(
 p_group bigint,p_generation bigint,p_config_index bigint,p_config_term bigint,
 p_node integer,p_system_identifier text,p_incarnation uuid,p_cluster uuid,p_database uuid,p_database_oid oid)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_group_driver_format';
CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_driver_is_sealed(bigint,bigint)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_driver_is_sealed';
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_driver_seal(bigint,bigint,integer,text,bigint[],boolean,jsonb,uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_driver_format(bigint,bigint,bigint,bigint,integer,text,uuid,uuid,uuid,oid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_driver_is_sealed(bigint,bigint) FROM PUBLIC;

-- The driver branch is one vote in the complete manifest, not the whole vote
-- set. Native source evidence is obtained on its own held verifier connection.
CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_driver_vote(bigint,bigint,uuid)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_driver_vote';
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_driver_vote(bigint,bigint,uuid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_branch_vote(bigint,bigint,text,uuid)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_branch_vote';
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_branch_vote(bigint,bigint,text,uuid) FROM PUBLIC;

-- Native history supplies the complete receipts, choice and immutable final
-- outcome. Callers cannot provide a timestamp, evidence or encoded record.
-- Writing FINAL does not itself complete any native prepared transaction.
CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_driver_choose_commit(bigint,bigint,uuid)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_driver_choose_commit';
CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_driver_final(bigint,bigint,integer,uuid)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_driver_final';
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_driver_choose_commit(bigint,bigint,uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_driver_final(bigint,bigint,integer,uuid) FROM PUBLIC;

-- Fresh native coordinator command; legacy SQL phase is considered only
-- after the original committed prefix proves there is no sealed manifest.
CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_branch_command(bigint,text)
RETURNS text LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_branch_command';
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_branch_command(bigint,text) FROM PUBLIC;

-- Positive local committed history; NULL is unknown, never an ABORT proof.
CREATE OR REPLACE FUNCTION partdist.pg_raft_dtx_driver_history(bigint,bigint)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_raft','pg_raft_dtx_driver_history';
REVOKE ALL ON FUNCTION partdist.pg_raft_dtx_driver_history(bigint,bigint) FROM PUBLIC;
