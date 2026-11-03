-- Existing databases only, during a full-cluster maintenance window, after
-- installing the matching binary everywhere. Run separately on EVERY node in
-- the management database. Mixed old/new peers are intentionally unable to
-- exchange consensus RPCs. This changes function metadata only.
BEGIN;
SET LOCAL citus.enable_ddl_propagation = off;

CREATE OR REPLACE FUNCTION partdist.pg_raft_peer_hello(
    p_cluster_uuid bytea, p_genesis integer[], p_sender integer, p_target integer)
    RETURNS boolean LANGUAGE c VOLATILE
    AS '$libdir/pg_raft', 'pg_raft_peer_hello';

CREATE OR REPLACE FUNCTION partdist.pg_raft_peer_hello_v2(
    p_cluster_uuid bytea, p_genesis integer[], p_sender integer, p_target integer,
    p_node_certificate bytea, p_sender_system_identifier text, p_sender_incarnation bytea)
    RETURNS text LANGUAGE c VOLATILE
    AS '$libdir/pg_raft', 'pg_raft_peer_hello_v2';

REVOKE ALL ON FUNCTION partdist.pg_raft_peer_hello(bytea, integer[], integer, integer),
    partdist.pg_raft_peer_hello_v2(bytea, integer[], integer, integer, bytea, text, bytea),
    partdist.pg_raft_rpc(text),
    partdist.pg_raft_append_entries(bigint, integer, bigint, bigint, bigint, bigint, bigint, text, text, bigint, bytea),
    partdist.pg_raft_heartbeat_multi(integer, text),
    partdist.pg_raft_append_entries_batch(bigint, integer, bigint, bigint, bigint, bigint, bigint[], bigint, text[], text[]),
    partdist.pg_raft_install_snapshot(bigint, integer, bigint, bigint, text, text)
    FROM PUBLIC;
COMMIT;
