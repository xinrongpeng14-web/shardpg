BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_promote_learner(bigint,integer,uuid)
RETURNS bigint AS '$libdir/pg_raft','pg_raft_group_promote_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_promote_learner(bigint,integer,uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_remove_voter(bigint,integer,uuid)
RETURNS bigint AS '$libdir/pg_raft','pg_raft_group_remove_voter'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_remove_voter(bigint,integer,uuid) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_finalize(bigint,uuid)
RETURNS bigint AS '$libdir/pg_raft','pg_raft_group_finalize'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_finalize(bigint,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_promote_learner(bigint,integer,uuid) IS
'Append a request-bound JOINT only after fresh authenticated fixed-prefix learner ACK, baseline/ParWAL/RDL/replay proof, and unchanged source term/configuration/target incarnation. Positive index is committed; zero is unknown. Finalize with the same UUID. Does not change business routing or authorize source deletion.';
COMMIT;
