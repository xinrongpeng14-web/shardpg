-- Binary-compatible heap/btree subset. Unsupported types/access methods are
-- diagnosed before admission; equal file counts or equal SQL row counts are
-- not proofs that raw heap/index bytes can be interpreted on another node.
CREATE OR REPLACE FUNCTION partdist.prepare_replay_schema(oid) RETURNS boolean
AS '$libdir/pg_partdist','pg_partdist_prepare_replay_schema' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.prepare_replay_schema(oid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.replay_schema_ready(oid) RETURNS boolean
AS '$libdir/pg_partdist','pg_partdist_replay_schema_ready' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.replay_schema_ready(oid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_binary_format() RETURNS jsonb
AS '$libdir/pg_partdist','pg_partdist_replica_binary_format' LANGUAGE C STABLE PARALLEL SAFE;
REVOKE ALL ON FUNCTION partdist.replica_binary_format() FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_schema_signature(p_rel oid)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist
SET citus.override_table_visibility=false AS $fn$
DECLARE columns jsonb; indexes jsonb; unsupported text;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica binary schema inspection requires superuser';
 END IF;
 IF NOT EXISTS(SELECT 1 FROM pg_class c JOIN pg_am a ON a.oid=c.relam WHERE c.oid=p_rel
   AND c.relkind='r' AND c.relpersistence='p' AND a.amname='heap' AND NOT c.relrowsecurity AND NOT c.relforcerowsecurity)
   OR EXISTS(SELECT 1 FROM pg_inherits WHERE inhrelid=p_rel OR inhparent=p_rel)
   OR EXISTS(SELECT 1 FROM pg_constraint WHERE conrelid=p_rel AND contype='f') THEN
  RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='physical replica requires a permanent heap without inheritance, row policies or foreign keys';
 END IF;
 SELECT string_agg(attname,', ' ORDER BY attnum) INTO unsupported FROM pg_attribute
 WHERE attrelid=p_rel AND attnum>0 AND (attisdropped OR atthasmissing OR attgenerated<>'' OR attidentity<>'' OR
  atttypid<>ALL(ARRAY['bool'::regtype,'int2'::regtype,'int4'::regtype,'int8'::regtype,'float4'::regtype,'float8'::regtype,
    'text'::regtype,'varchar'::regtype,'bpchar'::regtype,'bytea'::regtype,'numeric'::regtype,'date'::regtype,
    'time'::regtype,'timetz'::regtype,'timestamp'::regtype,'timestamptz'::regtype,'interval'::regtype,
    'uuid'::regtype,'json'::regtype,'jsonb'::regtype,'inet'::regtype,'cidr'::regtype,'macaddr'::regtype,
    'macaddr8'::regtype,'bit'::regtype,'varbit'::regtype,'money'::regtype]::oid[])
  OR attcollation>=16384);
 IF unsupported IS NOT NULL THEN
  RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='physical replica has unsupported column layout or catalog-dependent values',
   DETAIL='columns='||unsupported,HINT='Inspect types, collations, dropped/missing columns and generated/identity values. This protocol currently supports the listed built-in scalar types; it does not copy catalog OIDs between nodes.';
 END IF;
 IF EXISTS(SELECT 1 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am a ON a.oid=c.relam
  WHERE i.indrelid=p_rel AND (a.amname<>'btree' OR i.indexprs IS NOT NULL OR i.indpred IS NOT NULL OR
    NOT i.indisvalid OR NOT i.indisready OR NOT i.indislive OR i.indisexclusion OR
    EXISTS(SELECT 1 FROM unnest(i.indclass::oid[]) x(v) WHERE v>=16384) OR
    EXISTS(SELECT 1 FROM unnest(i.indcollation::oid[]) x(v) WHERE v>=16384))) THEN
  RAISE EXCEPTION USING ERRCODE='0A000',MESSAGE='physical replica index is not a supported ready plain btree',
   HINT='Expression, partial, extension-defined and non-btree indexes need their own physical compatibility and replay validation.';
 END IF;
 SELECT jsonb_agg(jsonb_build_array(a.attnum,a.attname,a.atttypid::bigint,a.atttypmod,a.attlen,
  a.attbyval,a.attalign,a.attstorage,a.attcompression,a.attnotnull,a.attcollation::bigint,
  coalesce(c.collversion,''),coalesce(pg_collation_actual_version(c.oid),''),
  coalesce(pg_get_expr(d.adbin,d.adrelid),'')) ORDER BY a.attnum) INTO columns
 FROM pg_attribute a LEFT JOIN pg_collation c ON c.oid=a.attcollation
 LEFT JOIN pg_attrdef d ON d.adrelid=a.attrelid AND d.adnum=a.attnum WHERE a.attrelid=p_rel AND a.attnum>0;
 -- fileset ordinals currently enumerate indexes by relation OID. Compare
 -- that exact order, not just a set of definitions. A mismatch is recoverable
 -- by preparing a matching schema, never by swapping physical files blindly.
 SELECT coalesce(jsonb_agg(jsonb_build_array(i.indnatts,i.indnkeyatts,i.indisunique,i.indnullsnotdistinct,
  i.indisprimary,i.indimmediate,i.indkey::text,i.indcollation::text,i.indclass::text,i.indoption::text,
  a.amname,coalesce(c.reloptions,'{}'::text[])) ORDER BY i.indexrelid),'[]'::jsonb) INTO indexes
 FROM pg_index i JOIN pg_class c ON c.oid=i.indexrelid JOIN pg_am a ON a.oid=c.relam WHERE i.indrelid=p_rel;
 RETURN jsonb_build_object('format',1,'binary',partdist.replica_binary_format(),'server',current_setting('server_version_num'),
  'block_size',current_setting('block_size'),'encoding',current_setting('server_encoding'),
  'database_locale',(SELECT jsonb_build_array(datlocprovider,datcollate,datctype,daticulocale,
    coalesce(datcollversion,''),coalesce(pg_database_collation_actual_version(oid),''))
    FROM pg_database WHERE datname=current_database()),
  'columns',columns,'indexes',indexes,'toast',(SELECT reltoastrelid<>0 FROM pg_class WHERE oid=p_rel));
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_schema_signature(oid) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_schema_source(p_group bigint)
RETURNS jsonb LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE loc oid;
BEGIN
 SELECT local_oid INTO STRICT loc FROM partdist.shard_identity WHERE global_shard_id=p_group;
 RETURN jsonb_build_object('identity',partdist.pg_raft_node_identity_status(),'group',p_group,
  'schema',partdist.replica_schema_signature(loc));
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_schema_source(bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.verify_local_replica_schema(p_local oid,p_group bigint,p_source integer)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE source jsonb; registered jsonb; expected jsonb;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) OR NOT EXISTS(
  SELECT 1 FROM partdist.shard_identity WHERE local_oid=p_local AND global_shard_id=p_group) THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='replica schema check requires the registered shard and superuser';
 END IF;
 registered:=partdist.pg_raft_registered_node_identity(p_source);
 IF registered->>'state' IS DISTINCT FROM 'active' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica schema source has no active committed identity';
 END IF;
 source:=partdist.addr_exec(registered->>'hostname',(registered->>'port')::integer,
  format('SELECT partdist.replica_schema_source(%s)::text',p_group))::jsonb;
 IF source->'identity'->>'state' IS DISTINCT FROM 'active'
    OR source->'identity'->>'node_id' IS DISTINCT FROM p_source::text
    OR source->'identity'->>'cluster_uuid' IS DISTINCT FROM registered->>'cluster_uuid'
    OR source->'identity'->>'system_identifier' IS DISTINCT FROM registered->>'system_identifier'
    OR source->'identity'->>'incarnation' IS DISTINCT FROM registered->>'incarnation'
    OR source->>'group' IS DISTINCT FROM p_group::text THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica schema source identity changed';
 END IF;
 expected:=partdist.replica_schema_signature(p_local);
 IF expected IS DISTINCT FROM source->'schema' THEN
  RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica heap or index layout is not binary-compatible with its source',
   DETAIL=format('group=%s local=%s source=%s expected=%s received=%s',p_group,p_local,p_source,expected,source->'schema');
 END IF;
 -- Recovery can already hold a WAL-logged relation lock and therefore own
 -- an XID. Observe the existing checked immutable tuple manifest instead
 -- of requesting a fresh catalog publication on every schema comparison.
 IF partdist.replay_schema_ready(p_local) THEN RETURN true; END IF;
 RETURN partdist.prepare_replay_schema(p_local);
END $fn$;
REVOKE ALL ON FUNCTION partdist.verify_local_replica_schema(oid,bigint,integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.replica_schema_readiness(p_operation uuid)
RETURNS boolean LANGUAGE plpgsql VOLATILE SET search_path=pg_catalog,partdist AS $fn$
DECLARE op partdist.shardpg_onboarding_operation%ROWTYPE; expected jsonb; actual jsonb; status jsonb;
 shard record; voter integer; local_id oid; raw text; owner integer;
BEGIN
 IF NOT EXISTS(SELECT 1 FROM pg_roles WHERE rolname=current_user AND rolsuper) OR NOT citus_is_coordinator()
    OR current_setting('pg_raft.node_id')<>current_setting('pg_raft.coordinator_node_id') THEN
  RAISE EXCEPTION USING ERRCODE='42501',MESSAGE='table replica schema verification requires the coordinator';
 END IF;
 SELECT * INTO STRICT op FROM partdist.shardpg_onboarding_operation WHERE operation_id=p_operation;
 expected:=partdist.replica_schema_signature(op.table_oid);
 FOR shard IN SELECT shard_id FROM partdist.shardpg_onboarding_shard WHERE operation_id=p_operation ORDER BY shard_id LOOP
  SELECT primary_node INTO STRICT owner FROM partdist.partition_map WHERE partition_id=shard.shard_id::oid;
  status:=partdist.node_exec(owner,format('SELECT partdist.pg_raft_membership_status(%s)::text',shard.shard_id))::jsonb;
  IF status->>'role' IS DISTINCT FROM 'leader' OR status->>'phase' IS DISTINCT FROM 'stable'
     OR status->'learners'<>'[]'::jsonb OR jsonb_array_length(status->'committed_voters')<>op.requested_replicas+1 THEN
   RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica schema verification requires stable final members and current primary routing';
  END IF;
  FOR voter IN SELECT value::integer FROM jsonb_array_elements_text(status->'committed_voters') LOOP
   local_id:=partdist.node_exec(voter,format('SELECT local_oid::text FROM partdist.shard_identity WHERE global_shard_id=%s',shard.shard_id))::oid;
   actual:=partdist.node_exec(voter,format('SELECT partdist.replica_schema_signature(%s::oid)::text',local_id))::jsonb;
   IF actual IS DISTINCT FROM expected THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica heap layout, index order or binary compatibility differs',
     DETAIL=format('shard=%s node=%s expected=%s actual=%s',shard.shard_id,voter,expected,actual),
     HINT='Keep the existing replicas. Inspect column layouts, index ordinals, collations and server versions before resuming; do not replace other shards on the target worker.';
   END IF;
   raw:=partdist.node_exec(voter,format('SELECT partdist.prepare_replay_schema(%s::oid)::text',local_id));
   IF raw IS DISTINCT FROM 'true' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica tuple-layout persistence is not confirmed',
     DETAIL=format('shard=%s node=%s operation=%s',shard.shard_id,voter,p_operation),HINT='Retry the unchanged operation after storage and connectivity recover.';
   END IF;
   -- VACU requires the shared shard-XID universe, not a source PostgreSQL
   -- cluster's native CLOG. Existing native-XID rows cannot be relabelled.
   raw:=partdist.node_exec(voter,format('SELECT partdist.shard_mvcc_status(%s::oid)',local_id));
   IF raw IS NULL OR raw NOT LIKE '%evidence=yes%' THEN
    RAISE EXCEPTION USING ERRCODE='55000',MESSAGE='replica lacks the VACU shard-XID visibility evidence',
     DETAIL=format('shard=%s node=%s observation=%s',shard.shard_id,voter,raw),
     HINT='Register the empty source through shard_mvcc_register and replicate its committed SHARD_MVCC record before activation. Never relabel existing native-XID business rows.';
   END IF;
  END LOOP;
 END LOOP;
 RETURN true;
END $fn$;
REVOKE ALL ON FUNCTION partdist.replica_schema_readiness(uuid) FROM PUBLIC;
