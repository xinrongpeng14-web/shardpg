-- This row is inserted only inside the worker's original physical CREATE
-- transaction. It proves neither current authorization nor complete history.
CREATE TABLE IF NOT EXISTS partdist.shardpg_worker_creation_receipt (
    operation uuid PRIMARY KEY,
    cluster uuid NOT NULL,
    database_uuid uuid NOT NULL,
    allocation uuid NOT NULL,
    source_incarnation uuid NOT NULL,
    target_incarnation uuid NOT NULL,
    shard_id bigint NOT NULL,
    data_group bigint NOT NULL,
    group_generation bigint NOT NULL,
    local_incarnation bigint NOT NULL,
    source_system_identifier bigint NOT NULL,
    target_system_identifier bigint NOT NULL,
    control_index bigint NOT NULL,
    control_term bigint NOT NULL,
    -- high 32 bits: source node; low 32 bits: target node
    node_pair bigint NOT NULL,
    database_oid oid NOT NULL,
    relation_oid oid NOT NULL,
    tablespace_oid oid NOT NULL,
    locator_database_oid oid NOT NULL,
    relfilenumber oid NOT NULL,
    control_digest bytea NOT NULL CHECK (octet_length(control_digest) = 32),
    source_principal text NOT NULL,
    source_session_role text NOT NULL,
    creation_xid xid NOT NULL,
    source_auth_method integer NOT NULL CHECK (source_auth_method IN (1,2)),
    schema_name text NOT NULL,
    relation_name text NOT NULL
);
REVOKE ALL ON partdist.shardpg_worker_creation_receipt FROM PUBLIC;
