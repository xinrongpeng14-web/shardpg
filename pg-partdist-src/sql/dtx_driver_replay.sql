-- Driver indexes are rebuildable projections. Neither these rows nor the
-- pure transition helper grant a vote, a decision, visibility or cleanup.
CREATE OR REPLACE FUNCTION partdist.partwal_read_dtx_driver_required(
 oid,bigint,integer,integer,bytea)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','pg_partdist_partwal_read_dtx_driver_required';
REVOKE ALL ON FUNCTION partdist.partwal_read_dtx_driver_required(oid,bigint,integer,integer,bytea) FROM PUBLIC;

CREATE TABLE IF NOT EXISTS partdist.dtx_driver_replay (
 coord_gsid bigint PRIMARY KEY CHECK(coord_gsid>0),
 local_oid oid NOT NULL,
 cluster_uuid uuid NOT NULL,
 database_uuid uuid NOT NULL,
 generation bigint NOT NULL CHECK(generation>0),
 plsn bigint NOT NULL DEFAULT 0 CHECK(plsn>=0)
);
CREATE TABLE IF NOT EXISTS partdist.dtx_driver_state (
 coord_gsid bigint NOT NULL CHECK(coord_gsid>0),
 gxid bigint NOT NULL UNIQUE CHECK(gxid>0),
 state jsonb NOT NULL CHECK(jsonb_typeof(state)='object'),
 updated_plsn bigint NOT NULL CHECK(updated_plsn>0),
 PRIMARY KEY(coord_gsid,gxid)
);
REVOKE ALL ON partdist.dtx_driver_replay,partdist.dtx_driver_state FROM PUBLIC;

-- Deterministic validation only. Inputs to this helper are not evidence of
-- committed history. The actual replayer below reads the native committed
-- RDL and verifies exact physical ParWAL before projecting any transition.
CREATE OR REPLACE FUNCTION partdist.dtx_driver_transition(
 p_state jsonb,p_frame bytea,p_plsn bigint)
RETURNS jsonb LANGUAGE plpgsql IMMUTABLE SET search_path=pg_catalog,partdist AS $driver$
DECLARE j jsonb; m jsonb; k integer; wire text; slot text; old jsonb; branch jsonb;
 excluded text[]:=ARRAY['kind','digest','seal','native_xid','prepare_evidence','verdict','commit_ts','participants'];
BEGIN
 IF p_frame IS NULL OR coalesce(p_plsn,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='driver transition requires a frame and positive physical position';
 END IF;
 j:=partdist.dtx_driver_wire_decode(p_frame); k:=(j->>'kind')::integer;
 wire:=encode(p_frame,'hex');
 IF p_state IS NOT NULL THEN
  IF jsonb_typeof(p_state) IS DISTINCT FROM 'object'
     OR NOT(p_state ?& ARRAY['manifest','manifest_frame','manifest_plsn','votes','choice','terminal'])
     OR (SELECT count(*) FROM jsonb_object_keys(p_state))<>6
     OR jsonb_typeof(p_state->'manifest') IS DISTINCT FROM 'object'
     OR jsonb_typeof(p_state->'votes') IS DISTINCT FROM 'object'
     OR jsonb_typeof(p_state->'choice') NOT IN ('object','null')
     OR jsonb_typeof(p_state->'terminal') NOT IN ('object','null')
     OR coalesce((p_state->>'manifest_plsn')::bigint,0)<=0 THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver projection state is incomplete or malformed';
  END IF;
  m:=partdist.dtx_driver_wire_decode(decode(p_state->>'manifest_frame','hex'));
  IF m->>'kind' IS DISTINCT FROM '7' OR m IS DISTINCT FROM p_state->'manifest' THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver projection differs from its original canonical participant set';
  END IF;
 END IF;
 IF k=7 THEN
  IF NOT EXISTS(SELECT FROM jsonb_array_elements(j->'participants') b
                CROSS JOIN LATERAL jsonb_array_elements(b->'shards') s
                WHERE s=(j->'coordinator_group')) THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver participant set does not contain its coordinator shard';
  END IF;
  IF p_state IS NOT NULL THEN
   IF p_state->>'manifest_frame' IS DISTINCT FROM wire THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver participant set changed after sealing';
   END IF;
   RETURN p_state;
  END IF;
  RETURN jsonb_build_object('manifest',j,'manifest_frame',wire,'manifest_plsn',p_plsn,
                            'votes','{}'::jsonb,'choice',NULL,'terminal',NULL);
 END IF;
 IF p_state IS NULL OR jsonb_typeof(p_state)<>'object'
    OR jsonb_typeof(p_state->'manifest') IS DISTINCT FROM 'object'
    OR jsonb_typeof(p_state->'votes') IS DISTINCT FROM 'object' THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver record has no original sealed participant set';
 END IF;
 m:=p_state->'manifest';
 IF j->'seal' IS DISTINCT FROM m->'digest' OR (j-excluded) IS DISTINCT FROM (m-excluded) THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver record identity or seal differs from its original participant set';
 END IF;
 IF k=8 THEN
  branch:=j->'participants'->0;
  SELECT (ordinality-1)::text INTO slot
   FROM jsonb_array_elements(m->'participants') WITH ORDINALITY b(value,ordinality)
   WHERE value=branch;
  IF slot IS NULL THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared vote does not match an original complete branch identity';
  END IF;
  old:=p_state->'votes'->slot;
  IF old IS NOT NULL THEN
   IF old->>'frame' IS DISTINCT FROM wire THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='prepared vote changed its original native transaction or evidence';
   END IF;
   RETURN p_state;
  END IF;
  IF p_state->'choice'<>'null'::jsonb OR p_state->'terminal'<>'null'::jsonb THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='new prepared vote follows an already chosen outcome';
  END IF;
  RETURN jsonb_set(p_state,ARRAY['votes',slot],jsonb_build_object(
     'frame',wire,'plsn',p_plsn,'native_xid',j->'native_xid','evidence',j->'prepare_evidence'),true);
 ELSIF k=9 THEN
  old:=p_state->'choice';
  IF old<>'null'::jsonb THEN
   IF old->>'frame' IS DISTINCT FROM wire THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver COMMIT choice changed its original bytes';
   END IF;
   RETURN p_state;
  END IF;
  IF p_state->'terminal'<>'null'::jsonb OR
     (SELECT count(*) FROM jsonb_object_keys(p_state->'votes'))<>jsonb_array_length(m->'participants') THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver COMMIT choice requires every original prepared branch and no terminal outcome';
  END IF;
  RETURN jsonb_set(p_state,'{choice}',jsonb_build_object('frame',wire,'plsn',p_plsn));
 ELSIF k=10 THEN
  old:=p_state->'terminal';
  IF old<>'null'::jsonb THEN
   IF old->>'frame' IS DISTINCT FROM wire THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver terminal decision changed its verdict or timestamp';
   END IF;
   RETURN p_state;
  END IF;
  IF ((j->>'verdict')::integer=1 AND p_state->'choice'='null'::jsonb)
     OR ((j->>'verdict')::integer=2 AND p_state->'choice'<>'null'::jsonb) THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver terminal decision contradicts its irreversible COMMIT choice';
  END IF;
  RETURN jsonb_set(p_state,'{terminal}',jsonb_build_object(
        'frame',wire,'plsn',p_plsn,'verdict',j->'verdict','commit_ts',j->'commit_ts'));
 END IF;
 RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='unsupported driver transition';
END $driver$;
REVOKE ALL ON FUNCTION partdist.dtx_driver_transition(jsonb,bytea,bigint) FROM PUBLIC;

-- Cursor, complete branch set, votes and outcome are one SQL transaction.
-- A PostgreSQL rollback loses only this projection; the committed native
-- RDL/ParWAL prefix remains its sole reconstruction source. Decision writers
-- must still establish a fresh quorum and verify original records, rather
-- than treating a SQL row or an absent row as decision authority.
CREATE OR REPLACE FUNCTION partdist.dtx_driver_reindex_committed(
 p_coord bigint,p_oid oid,p_upto bigint)
RETURNS void LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $driver$
DECLARE membership jsonb; binding jsonb; cursor_row partdist.dtx_driver_replay;
 r record; j jsonb; previous jsonb; next_state jsonb; from_plsn bigint; xid bigint;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='driver recovery requires the internal administrator';
 END IF;
 IF coalesce(p_coord,0)<=0 OR p_oid IS NULL OR p_upto IS NULL OR p_upto<0
    OR NOT EXISTS(SELECT FROM partdist.shard_identity WHERE global_shard_id=p_coord AND local_oid=p_oid)
    OR p_upto>partdist.pg_raft_group_committed_plsn(p_coord) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='driver recovery requires the exact shard and native committed prefix';
 END IF;
 membership:=partdist.pg_raft_membership_status(p_coord);
 binding:=partdist.pg_raft_recovery_database_binding();
 IF membership IS NULL OR membership->>'group_id' IS DISTINCT FROM p_coord::text
    OR coalesce((membership->>'generation')::bigint,0)<=0 OR membership->>'cluster_uuid' IS NULL
    OR binding->>'database' IS NULL OR binding->>'cluster' IS DISTINCT FROM membership->>'cluster_uuid'
    OR (binding->>'database_oid')::oid IS DISTINCT FROM
       (SELECT oid FROM pg_database WHERE datname=current_database()) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='driver recovery native group or managed database identity is unavailable';
 END IF;
 INSERT INTO partdist.dtx_driver_replay(coord_gsid,local_oid,cluster_uuid,database_uuid,generation)
  VALUES(p_coord,p_oid,(binding->>'cluster')::uuid,(binding->>'database')::uuid,(membership->>'generation')::bigint)
  ON CONFLICT DO NOTHING;
 SELECT * INTO STRICT cursor_row FROM partdist.dtx_driver_replay WHERE coord_gsid=p_coord FOR UPDATE;
 IF cursor_row.local_oid<>p_oid OR cursor_row.cluster_uuid<>(binding->>'cluster')::uuid
    OR cursor_row.database_uuid<>(binding->>'database')::uuid
    OR cursor_row.generation<>(membership->>'generation')::bigint OR cursor_row.plsn>p_upto THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver recovery cursor identity or progress conflicts with native history';
 END IF;
 from_plsn:=cursor_row.plsn;
 IF from_plsn=p_upto THEN RETURN; END IF;
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_data(p_coord,from_plsn,p_upto) ORDER BY plsn LOOP
  j:=partdist.partwal_read_dtx_driver_required(p_oid,r.plsn,r.info,r.flags,decode(r.record_hex,'hex'));
  IF j IS NULL THEN CONTINUE; END IF;
  IF j->>'coordinator_group' IS DISTINCT FROM p_coord::text
     OR j->>'generation' IS DISTINCT FROM cursor_row.generation::text
     OR j->>'cluster_uuid' IS DISTINCT FROM replace(cursor_row.cluster_uuid::text,'-','')
     OR j->>'database_uuid' IS DISTINCT FROM replace(cursor_row.database_uuid::text,'-','') THEN
   RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='driver frame belongs to another native group generation or database';
  END IF;
  xid:=(j->>'gxid')::bigint;
  SELECT state INTO previous FROM partdist.dtx_driver_state WHERE coord_gsid=p_coord AND gxid=xid FOR UPDATE;
  next_state:=partdist.dtx_driver_transition(previous,decode(r.record_hex,'hex'),r.plsn);
  INSERT INTO partdist.dtx_driver_state(coord_gsid,gxid,state,updated_plsn)
   VALUES(p_coord,xid,next_state,r.plsn)
   ON CONFLICT(coord_gsid,gxid) DO UPDATE SET state=EXCLUDED.state,updated_plsn=EXCLUDED.updated_plsn;
 END LOOP;
 UPDATE partdist.dtx_driver_replay SET plsn=p_upto WHERE coord_gsid=p_coord;
END $driver$;
REVOKE ALL ON FUNCTION partdist.dtx_driver_reindex_committed(bigint,oid,bigint) FROM PUBLIC;

-- A positive immutable fact is read back from the complete native committed
-- prefix, not from the replay cursor or SQL projection. Absence remains an
-- observation of this replica; a decision writer must establish its fresh
-- quorum and settle captured history before using the returned bound.
CREATE OR REPLACE FUNCTION partdist.dtx_driver_inspect_committed(p_coord bigint,p_xid bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $driver$
DECLARE membership jsonb; binding jsonb; local_oid oid; bound bigint; r record;
 j jsonb; state jsonb; legacy boolean:=false; d record;
BEGIN
 IF NOT EXISTS(SELECT FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='committed driver inspection requires the internal administrator';
 END IF;
 IF coalesce(p_coord,0)<=0 OR coalesce(p_xid,0)<=0 THEN
  RAISE EXCEPTION USING ERRCODE='22023',MESSAGE='driver inspection requires positive coordinator and transaction identifiers';
 END IF;
 membership:=partdist.pg_raft_membership_status(p_coord);
 binding:=partdist.pg_raft_recovery_database_binding();
 SELECT si.local_oid INTO local_oid FROM partdist.shard_identity si WHERE si.global_shard_id=p_coord;
 IF membership IS NULL OR membership->>'group_id' IS DISTINCT FROM p_coord::text
    OR coalesce((membership->>'generation')::bigint,0)<=0 OR local_oid IS NULL
    OR binding->>'database' IS NULL OR binding->>'cluster' IS DISTINCT FROM membership->>'cluster_uuid'
    OR (binding->>'database_oid')::oid IS DISTINCT FROM (SELECT oid FROM pg_database WHERE datname=current_database()) THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='committed driver inspection native group or database identity is unavailable';
 END IF;
 bound:=partdist.pg_raft_group_committed_plsn(p_coord);
 IF bound IS NULL OR bound<0 THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='committed driver inspection cannot determine its native log boundary';
 END IF;
 FOR r IN SELECT * FROM partdist.pg_raft_group_committed_data(p_coord,0,bound)
           WHERE (flags & 8)<>0 ORDER BY plsn LOOP
  IF r.info BETWEEN 1 AND 6 THEN
   SELECT * INTO d FROM partdist.partwal_read_dtx_record_required(local_oid,r.plsn,r.info,r.flags,decode(r.record_hex,'hex'));
   IF d.dtxid=p_xid AND d.coord_gsid=p_coord AND d.kind IN (2,5,6) THEN legacy:=true; END IF;
  ELSE
   j:=partdist.partwal_read_dtx_driver_required(local_oid,r.plsn,r.info,r.flags,decode(r.record_hex,'hex'));
   IF j IS NULL OR j->>'coordinator_group' IS DISTINCT FROM p_coord::text
      OR j->>'generation' IS DISTINCT FROM membership->>'generation'
      OR j->>'cluster_uuid' IS DISTINCT FROM replace(binding->>'cluster','-','')
      OR j->>'database_uuid' IS DISTINCT FROM replace(binding->>'database','-','') THEN
    RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='committed driver frame differs from its original native identity';
   END IF;
   IF j->>'gxid'=p_xid::text THEN
    state:=partdist.dtx_driver_transition(state,decode(r.record_hex,'hex'),r.plsn);
   END IF;
  END IF;
 END LOOP;
 IF state IS NOT NULL AND legacy THEN
  RAISE EXCEPTION USING ERRCODE='XX001',MESSAGE='transaction history mixes legacy and sealed-driver decisions';
 END IF;
 RETURN jsonb_build_object('coordinator',p_coord,'gxid',p_xid,'generation',membership->'generation',
   'cluster',binding->'cluster','database',binding->'database','committed_plsn',bound,
   'driver_state',state,'legacy_outcome',legacy,'absence_authoritative',false);
END $driver$;
REVOKE ALL ON FUNCTION partdist.dtx_driver_inspect_committed(bigint,bigint) FROM PUBLIC;
