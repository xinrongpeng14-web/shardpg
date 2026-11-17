-- Observation only. Publication requires the private native recovery scope.
CREATE OR REPLACE FUNCTION partdist.node_recovery_ready()
RETURNS boolean LANGUAGE C VOLATILE
AS '$libdir/pg_partdist','pg_partdist_node_recovery_ready';
