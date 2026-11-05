BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.shard_physical_fingerprint(oid)
RETURNS jsonb AS '$libdir/pg_partdist','partdist_shard_physical_fingerprint'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.shard_physical_fingerprint(oid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.finish_handover_reconciliation(oid,text,jsonb)
RETURNS text AS '$libdir/pg_partdist','partdist_finish_handover_reconciliation'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.finish_handover_reconciliation(oid,text,jsonb) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.handover_recovery_observation(p_group bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false AS $fn$
DECLARE recovery jsonb; local_oid oid; fingerprint jsonb; checkpoint bigint;
BEGIN
 recovery:=partdist.pg_raft_group_local_recovery_status(p_group);
 SELECT i.local_oid INTO STRICT local_oid FROM partdist.shard_identity i WHERE global_shard_id=p_group;
 IF EXISTS(SELECT 1 FROM pg_prepared_xacts) OR partdist.dtx_pending_count()<>0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='handover reconciliation requires resolved transactions';
 END IF;
 fingerprint:=partdist.shard_physical_fingerprint(local_oid);
 checkpoint:=(partdist.shard_baseline_status(local_oid)->>'checkpoint_durable')::bigint;
 RETURN jsonb_build_object('recovery',recovery,'fingerprint',fingerprint,'checkpoint',checkpoint,
   'warning',partdist.shard_divergence(local_oid),'schema',partdist.replica_schema_signature(local_oid));
END $fn$;
REVOKE ALL ON FUNCTION partdist.handover_recovery_observation(bigint) FROM PUBLIC;
COMMIT;
