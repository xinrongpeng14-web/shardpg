-- Observation of the original native PG preparation image. This function
-- never authorizes voting, decides a transaction, or enables driver prepare.
CREATE OR REPLACE FUNCTION partdist.native_prepared_proof(text)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist', 'partdist_native_prepared_proof';
REVOKE ALL ON FUNCTION partdist.native_prepared_proof(text) FROM PUBLIC;
