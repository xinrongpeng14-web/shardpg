BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_import_learner(bigint,integer,uuid)
RETURNS jsonb AS '$libdir/pg_raft', 'pg_raft_group_import_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_import_learner(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_import_learner(bigint,integer,uuid) IS
'Import an authenticated committed source prefix into a never-voted STAGING learner with previously committed schema origin; independently persists RDL and exact physical ParWAL bytes. No physical baseline/apply, activation, voting or cleanup claim. Retry the same invitation after an unknown result.';
COMMIT;
