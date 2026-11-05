BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
-- Runtime fence only: committed FINAL removal, durable incarnation retirement,
-- holder drain and slot release. Physical files and history remain intact.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_retire_removed(bigint,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_retire_removed'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_retire_removed(bigint,uuid) FROM PUBLIC;
COMMIT;
