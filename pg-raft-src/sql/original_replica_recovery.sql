BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_prepare_original_baseline(bigint,integer,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_prepare_original_baseline'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_prepare_original_baseline(bigint,integer,uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_original_replay_plan(bigint,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_original_replay_plan'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_original_replay_plan(bigint,uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_original_replay_status(bigint,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_original_replay_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_original_replay_status(bigint,uuid) FROM PUBLIC;
COMMIT;
