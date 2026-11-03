\set ON_ERROR_STOP on
\echo 'scale journal probe: coordinator-local persistence and exact retries'
SELECT current_database() AS database_name,
       current_setting('pg_raft.node_id') AS node_id,
       pg_catalog.citus_is_coordinator() AS coordinator,
       current_setting('fsync') AS fsync,
       current_setting('synchronous_commit') AS synchronous_commit;

DO $probe$
DECLARE
    v_key text := 'migration-journal-probe-20261102-r1';
    v_status jsonb;
    v_code text;
BEGIN
    IF EXISTS (SELECT 1 FROM partdist.scale_operation WHERE operation_key = v_key) THEN
        RAISE EXCEPTION 'probe key already exists; use a new key';
    END IF;
    PERFORM partdist.scale_operation_note(v_key, 'move_replica', 2, 47,
        ARRAY[970001::bigint], 'intent', 'confirmed', '{"probe":"r1"}'::jsonb);
    PERFORM partdist.scale_operation_note(v_key, 'move_replica', 2, 47,
        ARRAY[970001::bigint], 'intent', 'confirmed', '{"probe":"r1"}'::jsonb);
    PERFORM partdist.scale_operation_note(v_key, 'move_replica', 2, 47,
        ARRAY[970001::bigint], 'target_prepared', 'unknown', '{"probe":"r1"}'::jsonb);
    v_status := partdist.scale_operation_observe(v_key, 'move_replica', 2, 47,
        ARRAY[970001::bigint], 'target_prepared', 'unknown', '{"probe":"r1"}'::jsonb);
    IF v_status->>'observed_event_id' IS NULL
       OR v_status->>'confirmed_stage' IS DISTINCT FROM 'intent' THEN
        RAISE EXCEPTION 'exact unknown-event readback failed: %', v_status;
    END IF;
    IF partdist.scale_operation_observe(v_key, 'move_replica', 2, 47,
        ARRAY[970001::bigint], 'target_prepared', 'confirmed', '{"probe":"r1"}'::jsonb) IS NOT NULL THEN
        RAISE EXCEPTION 'readback invented a confirmed event';
    END IF;
    v_code := NULL;
    BEGIN
        PERFORM partdist.scale_operation_note(v_key, 'move_replica', 2, 47,
            ARRAY[970001::bigint], 'restart_verified', 'confirmed', '{"probe":"r1"}'::jsonb);
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_code = RETURNED_SQLSTATE;
    END;
    IF v_code IS DISTINCT FROM '55000' THEN
        RAISE EXCEPTION 'confirmed phase gap was not rejected: %', v_code;
    END IF;
    PERFORM partdist.scale_operation_note(v_key, 'move_replica', 2, 47,
        ARRAY[970001::bigint], 'target_prepared', 'confirmed', '{"probe":"r1"}'::jsonb);
    PERFORM partdist.scale_operation_note(v_key, 'move_replica', 2, 47,
        ARRAY[970001::bigint], 'intent', 'confirmed', '{"probe":"r1"}'::jsonb);
    IF (SELECT count(*) FROM partdist.scale_operation_event WHERE operation_key = v_key) <> 3
       OR (SELECT attempts FROM partdist.scale_operation WHERE operation_key = v_key) <> 3
       OR (SELECT confirmed_stage FROM partdist.scale_operation WHERE operation_key = v_key)
          IS DISTINCT FROM 'target_prepared' THEN
        RAISE EXCEPTION 'exact retries duplicated or regressed the journal';
    END IF;
    v_code := NULL;
    BEGIN
        PERFORM partdist.scale_operation_observe(v_key, 'move_replica', 2, 48,
            ARRAY[970001::bigint], 'intent', 'confirmed', '{"probe":"r1"}'::jsonb);
    EXCEPTION WHEN OTHERS THEN
        GET STACKED DIAGNOSTICS v_code = RETURNED_SQLSTATE;
    END;
    IF v_code IS DISTINCT FROM '23505' THEN
        RAISE EXCEPTION 'wrong identity was not rejected: %', v_code;
    END IF;
END
$probe$;

SELECT operation_key, confirmed_stage, attempted_stage, outcome, attempts
  FROM partdist.scale_operation
 WHERE operation_key = 'migration-journal-probe-20261102-r1';
SELECT event_id, attempted_stage, outcome, evidence
  FROM partdist.scale_operation_event
 WHERE operation_key = 'migration-journal-probe-20261102-r1'
 ORDER BY event_id;

\echo 'scale journal probe: independent coordinator connection survives outer rollback'
BEGIN;
SELECT partdist.scale_operation_note_remote(
    'migration-journal-remote-20261102-r1', 'move_replica', 2, 47,
    ARRAY[970002::bigint], 'intent', 'confirmed', '{"probe":"remote-r1"}'::jsonb);
ROLLBACK;
SELECT operation_key, confirmed_stage, outcome, attempts
  FROM partdist.scale_operation
 WHERE operation_key = 'migration-journal-remote-20261102-r1';
SELECT partdist.scale_operation_note_remote(
    'migration-journal-remote-20261102-r1', 'move_replica', 2, 47,
    ARRAY[970002::bigint], 'intent', 'confirmed', '{"probe":"remote-r1"}'::jsonb);
SELECT count(*) AS remote_exact_events
  FROM partdist.scale_operation_event
 WHERE operation_key = 'migration-journal-remote-20261102-r1';
