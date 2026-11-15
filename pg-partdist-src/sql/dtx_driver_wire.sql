-- Decode validates only the frame; it does not authorize a transaction.
CREATE OR REPLACE FUNCTION partdist.dtx_driver_wire_decode(bytea)
RETURNS jsonb LANGUAGE C IMMUTABLE STRICT PARALLEL SAFE
AS '$libdir/pg_partdist', 'pg_partdist_dtx_driver_wire_decode';

-- The fixed Raft scope is mandatory even for a superuser.
CREATE OR REPLACE FUNCTION partdist.partwal_append_dtx_driver(oid, bytea)
RETURNS bigint LANGUAGE C VOLATILE STRICT PARALLEL UNSAFE
AS '$libdir/pg_partdist', 'pg_partdist_partwal_append_dtx_driver';
REVOKE ALL ON FUNCTION partdist.partwal_append_dtx_driver(oid, bytea) FROM PUBLIC;
