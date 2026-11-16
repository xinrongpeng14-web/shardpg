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

-- Hold native completion exclusion across commands in an explicit verifier
-- transaction. Commit/abort/disconnect releases only the verification scope;
-- the original prepared transaction remains. No Raft vote is authorized.
CREATE OR REPLACE FUNCTION partdist.native_prepared_scope_proof(text)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_native_prepared_scope_proof';
CREATE OR REPLACE FUNCTION partdist.native_prepared_driver_scope_proof(text,bytea)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_native_prepared_driver_scope_proof';
CREATE OR REPLACE FUNCTION partdist.native_prepared_scope_held(text,text)
RETURNS boolean LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_native_prepared_scope_held';
REVOKE ALL ON FUNCTION partdist.native_prepared_scope_proof(text) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.native_prepared_driver_scope_proof(text,bytea) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.native_prepared_scope_held(text,text) FROM PUBLIC;

-- Exact original participant branch, including non-driver native GIDs.
-- The driver-only API retains its stricter driver-role contract.
CREATE OR REPLACE FUNCTION partdist.native_prepared_branch_proof(text,bytea DEFAULT NULL)
RETURNS jsonb LANGUAGE C VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_native_prepared_branch_proof';
CREATE OR REPLACE FUNCTION partdist.native_prepared_branch_scope_proof(text,bytea)
RETURNS jsonb LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE
AS '$libdir/pg_partdist','partdist_native_prepared_branch_scope_proof';
REVOKE ALL ON FUNCTION partdist.native_prepared_branch_proof(text,bytea) FROM PUBLIC;
REVOKE ALL ON FUNCTION partdist.native_prepared_branch_scope_proof(text,bytea) FROM PUBLIC;
