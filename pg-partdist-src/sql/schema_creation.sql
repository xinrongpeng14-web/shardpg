-- Empty schema receipts are PG WAL state, committed atomically with the
-- physical CREATE by Citus native 2PC. They grant neither active data access
-- nor Raft membership. Data admission must independently verify the native
-- database identity, committed Citus placement, empty baseline and allocation.
CREATE TABLE IF NOT EXISTS partdist.shardpg_schema_creation_receipt (
    request uuid PRIMARY KEY,
    authorization_frame jsonb NOT NULL,
    shard_id bigint NOT NULL CHECK(shard_id>0),
    relation_oid oid NOT NULL UNIQUE,
    tablespace_oid oid NOT NULL,
    database_oid oid NOT NULL,
    relfilenumber oid NOT NULL CHECK(relfilenumber<>0),
    creation_xid xid8 NOT NULL,
    created_at timestamptz NOT NULL DEFAULT clock_timestamp()
);
REVOKE ALL ON partdist.shardpg_schema_creation_receipt FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.schema_create_grant(uuid)
RETURNS jsonb AS '$libdir/pg_partdist','partdist_schema_create_grant'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.schema_create_begin(uuid)
RETURNS void AS '$libdir/pg_partdist','partdist_schema_create_begin'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
CREATE OR REPLACE FUNCTION partdist.schema_create_finish(uuid)
RETURNS void AS '$libdir/pg_partdist','partdist_schema_create_finish'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.schema_create_grant(uuid),
    partdist.schema_create_begin(uuid),partdist.schema_create_finish(uuid) FROM PUBLIC;
