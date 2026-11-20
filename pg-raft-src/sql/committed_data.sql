-- Read only the identity-validated, CRC-checked committed RDL prefix.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_committed_data(bigint,bigint,bigint)
RETURNS TABLE(plsn bigint,info integer,flags integer,record_hex text)
AS '$libdir/pg_raft','pg_raft_group_committed_data'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_committed_data(bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_committed_records(bigint,bigint,bigint)
RETURNS TABLE(plsn bigint,info integer,flags integer,record_hex text,descriptor jsonb)
AS '$libdir/pg_raft','pg_raft_group_committed_records'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_committed_records(bigint,bigint,bigint) FROM PUBLIC;

-- Exact original physical writer; full durable-prefix validation is retained.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_committed_writer_records(bigint,bigint,bigint,bigint)
RETURNS TABLE(plsn bigint,info integer,flags integer,record_hex text,descriptor jsonb)
AS '$libdir/pg_raft','pg_raft_group_committed_writer_records'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_committed_writer_records(bigint,bigint,bigint,bigint) FROM PUBLIC;

-- Only a post-validation output filter; selected records still require
-- exact physical ParWAL and canonical transaction decision verification.
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_committed_prepare_candidates(bigint,bigint,bigint)
RETURNS TABLE(plsn bigint,info integer,flags integer,record_hex text,descriptor jsonb)
AS '$libdir/pg_raft','pg_raft_group_committed_prepare_candidates'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_committed_prepare_candidates(bigint,bigint,bigint) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_committed_dtx(bigint,bigint,bigint)
RETURNS TABLE(plsn bigint,info integer,flags integer,record_hex text)
AS '$libdir/pg_raft','pg_raft_group_committed_dtx'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_committed_dtx(bigint,bigint,bigint) FROM PUBLIC;
