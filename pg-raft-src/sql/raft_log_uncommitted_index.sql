-- Apply separately on every existing node, outside a transaction block.
-- CONCURRENTLY keeps appends/commit marking available while the index builds.
-- A failed concurrent build must be inspected/dropped before rerunning this file;
-- IF NOT EXISTS is deliberately omitted so an invalid index is never accepted.
SET citus.enable_ddl_propagation = off;
CREATE INDEX CONCURRENTLY idx_raft_log_uncommitted
    ON partdist.raft_log(group_id, log_index) WHERE committed = false;
