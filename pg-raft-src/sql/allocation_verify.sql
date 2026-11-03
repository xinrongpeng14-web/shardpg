-- Evidence only: this does not authorize group bootstrap or voting.
CREATE OR REPLACE FUNCTION partdist.pg_raft_verify_group_allocation(p_group_id bigint)
RETURNS boolean AS '$libdir/pg_raft', 'pg_raft_verify_group_allocation'
LANGUAGE C STRICT;
REVOKE ALL ON FUNCTION partdist.pg_raft_verify_group_allocation(bigint) FROM PUBLIC;

-- Run in a separate autocommit maintenance session; this does not grant votes.
CREATE OR REPLACE FUNCTION partdist.pg_raft_reconcile_group_allocations(p_limit integer)
RETURNS integer AS '$libdir/pg_raft', 'pg_raft_reconcile_group_allocations'
LANGUAGE C STRICT VOLATILE;
REVOKE ALL ON FUNCTION partdist.pg_raft_reconcile_group_allocations(integer) FROM PUBLIC;
