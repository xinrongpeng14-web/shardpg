-- Requires the exact in-backend Raft FGI/epoch proof callback.
DO $defer_acl$
BEGIN
  IF to_regprocedure('partdist.partwal_defer_sync_begin()') IS NOT NULL THEN
    REVOKE ALL ON FUNCTION partdist.partwal_defer_sync_begin() FROM PUBLIC;
  END IF;
  IF to_regprocedure('partdist.partwal_defer_sync_end()') IS NOT NULL THEN
    REVOKE ALL ON FUNCTION partdist.partwal_defer_sync_end() FROM PUBLIC;
  END IF;
END
$defer_acl$;
CREATE OR REPLACE FUNCTION partdist.partwal_initialize_pristine(oid)
RETURNS boolean AS '$libdir/pg_partdist','pg_partdist_partwal_initialize_pristine'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.partwal_initialize_pristine(oid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.partwal_verify_foreign_and_sync_record(
    oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)
RETURNS bigint AS '$libdir/pg_partdist','pg_partdist_partwal_verify_foreign_and_sync_record'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.partwal_foreign_marker_state(oid)
RETURNS boolean AS '$libdir/pg_partdist','pg_partdist_partwal_foreign_marker_state'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.partwal_conflict_durable_intent(oid)
RETURNS jsonb AS '$libdir/pg_partdist','pg_partdist_partwal_conflict_durable_intent'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.pg_partdist_replication_protocol()
RETURNS jsonb AS '$libdir/pg_partdist','pg_partdist_replication_protocol'
LANGUAGE C VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.partwal_recovery_demote(oid,bigint,bigint,bigint,bigint,bigint,uuid)
RETURNS boolean AS '$libdir/pg_partdist','pg_partdist_partwal_recovery_demote'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.shard_storage_fence(oid)
RETURNS boolean AS '$libdir/pg_partdist','pg_partdist_shard_storage_fence'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.partwal_verify_foreign_and_sync_record(
    oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea),
    partdist.partwal_foreign_marker_state(oid),
    partdist.partwal_conflict_durable_intent(oid),
    partdist.partwal_recovery_demote(oid,bigint,bigint,bigint,bigint,bigint,uuid),
    partdist.shard_storage_fence(oid) FROM PUBLIC;
DO $upgrade$
DECLARE signature text;
BEGIN
  FOREACH signature IN ARRAY ARRAY[
    'partdist.partwal_notify_primary_switch(oid,integer,integer,pg_lsn)',
    'partdist.partwal_follower_append(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)',
    'partdist.partwal_follower_append_fresh(oid,bigint,pg_lsn,integer,integer,integer,bigint,bytea)'
  ] LOOP
    IF to_regprocedure(signature) IS NOT NULL THEN
      EXECUTE format('REVOKE ALL ON FUNCTION %s FROM PUBLIC', signature);
    END IF;
  END LOOP;
END
$upgrade$;
