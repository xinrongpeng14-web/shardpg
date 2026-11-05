BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
-- A single observation under the replay/checkpoint lock. This grants no vote.
CREATE OR REPLACE FUNCTION partdist.replay_recovery_catalog(oid)
RETURNS jsonb AS '$libdir/pg_partdist','pg_partdist_replay_recovery_catalog'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.replay_recovery_catalog(oid) FROM PUBLIC;
COMMIT;
