BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_prepare_learner_baseline(bigint,integer,uuid)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_prepare_learner_baseline'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_prepare_learner_baseline(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_prepare_learner_baseline(bigint,integer,uuid) IS
'On the current data leader, verify the exact learner invitation and emit a targeted maintenance-lock physical baseline if its first complete FULL/END is not yet committed. Repeat alone with the same UUID to verify completion; lost replies require status/retry, not cleanup. Source emission alone grants no target admission or voting.';
COMMIT;
