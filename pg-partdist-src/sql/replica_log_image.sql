-- Read-only log image evidence. Raft/RDL authentication remains separate;
-- this function never clears a warning or authorizes membership/cleanup.
CREATE OR REPLACE FUNCTION partdist.shard_log_image_status(oid,bigint)
RETURNS jsonb AS '$libdir/pg_partdist','partdist_shard_log_image_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.shard_log_image_status(oid,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.handover_image_observation(bigint)
RETURNS jsonb AS '$libdir/pg_partdist','partdist_handover_image_observation'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.handover_image_observation(bigint) FROM PUBLIC;

-- Read-only observation or proof-bearing warning archival; never grants membership.
CREATE OR REPLACE FUNCTION partdist.handover_peer_observation(bigint)
RETURNS jsonb AS '$libdir/pg_partdist','partdist_handover_peer_observation'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.handover_peer_observation(bigint) FROM PUBLIC;

-- No direct SQL caller can supply the internal live Raft proof permit.
CREATE OR REPLACE FUNCTION partdist.emit_abort_metadata_repair(oid,jsonb)
RETURNS bigint AS '$libdir/pg_partdist','partdist_emit_abort_metadata_repair'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.emit_abort_metadata_repair(oid,jsonb) FROM PUBLIC;
