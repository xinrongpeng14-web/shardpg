-- Observation of the original native PG preparation image. This function
-- never authorizes voting, decides a transaction, or enables driver prepare.
CREATE OR REPLACE FUNCTION partdist.native_prepared_proof(text)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist', 'partdist_native_prepared_proof';
REVOKE ALL ON FUNCTION partdist.native_prepared_proof(text) FROM PUBLIC;

-- Complete original driver manifest, read inside the held native GXACT.
-- A NULL expected seal is diagnostic only. This does not authorize a vote.
CREATE OR REPLACE FUNCTION partdist.native_prepared_driver_proof(text,bytea DEFAULT NULL)
RETURNS jsonb LANGUAGE C VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist', 'partdist_native_prepared_driver_proof';
REVOKE ALL ON FUNCTION partdist.native_prepared_driver_proof(text,bytea) FROM PUBLIC;
