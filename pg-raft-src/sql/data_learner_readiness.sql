BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_learner_readiness(bigint,integer,bigint,bigint,bigint,bigint,bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_learner_readiness'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_learner_readiness(bigint,integer,bigint,bigint,bigint,bigint,bigint) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_verify_learner(bigint,integer)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_verify_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_verify_learner(bigint,integer) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_verify_learner(bigint,integer) IS
'Fresh authenticated fixed-prefix ACK plus target baseline, ParWAL, RDL, configuration, SQL apply and durable physical replay verification; source term/configuration/prefix are rechecked after the remote call. This observation grants no votes or cleanup authority and must be repeated by an actual membership transition.';
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_replica_readiness(bigint,integer,bigint,bigint,bigint,bigint,bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_replica_readiness'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_replica_readiness(bigint,integer,bigint,bigint,bigint,bigint,bigint) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_verify_replicas(bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_verify_replicas'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_verify_replicas(bigint) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_verify_replicas(bigint) IS
'Fresh fixed-prefix physical recovery verification for all committed voting replicas. This observation changes no membership, routing or source storage; callers must serialize and revalidate before subsequent transitions.';
CREATE OR REPLACE FUNCTION partdist.pg_raft_replay_follower_batch(bigint)
RETURNS integer AS '$libdir/pg_raft','pg_raft_replay_follower_batch' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.pg_raft_replay_follower_batch(bigint) FROM PUBLIC;
CREATE OR REPLACE FUNCTION partdist.pg_raft_replay_follower_batch(bigint,integer)
RETURNS bigint[] AS '$libdir/pg_raft','pg_raft_follower_batch_report' LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.pg_raft_replay_follower_batch(bigint,integer) FROM PUBLIC;

CREATE OR REPLACE FUNCTION partdist.pg_raft_group_local_recovery_status(bigint)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_local_recovery_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_local_recovery_status(bigint) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_local_recovery_status(bigint) IS
'Local recovery observation using the actual voting-admission physical verifier: committed incarnation/baseline, RDL/ParWAL, configuration and durable replay or local leader epoch. Requires standalone autocommit; removed replicas cannot certify readiness. Grants neither membership nor cleanup authorization.';
COMMIT;
