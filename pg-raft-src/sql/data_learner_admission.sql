BEGIN;
SET LOCAL citus.enable_ddl_propagation=off;
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_learner_admission_status(bigint,integer,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_learner_admission_status'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_learner_admission_status(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_learner_admission_status(bigint,integer,uuid) IS
'Observe the independently persisted admission receipt under the original incarnation and invitation. A recorded receipt requires resuming admission, not reimporting a baseline. This observation alone grants no activation, vote, route or cleanup authority.';
CREATE OR REPLACE FUNCTION partdist.pg_raft_group_admit_learner(bigint,integer,uuid)
RETURNS jsonb AS '$libdir/pg_raft','pg_raft_group_admit_learner'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.pg_raft_group_admit_learner(bigint,integer,uuid) FROM PUBLIC;
COMMENT ON FUNCTION partdist.pg_raft_group_admit_learner(bigint,integer,uuid) IS
'Admit the exact never-voted learner only after its independently durable descriptor/ParWAL prefix, physical FULL/END baseline, replay checkpoint and relation mapping agree. Persist activation receipt, historical participation and initial nonvoting hardstate before ACTIVE publication; same-invitation retry preserves unknown outcomes. This does not promote membership, change routing or permit source cleanup.';
COMMIT;
