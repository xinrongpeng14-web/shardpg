-- The input must come from independently validated RDL history. These fixed
-- superuser recovery functions grant no vote and publish no applied cursor.
CREATE OR REPLACE FUNCTION partdist.partwal_verify_and_sync_batch(oid,text[],text[])
RETURNS integer AS '$libdir/pg_partdist', 'pg_partdist_partwal_verify_and_sync_batch'
LANGUAGE C STRICT VOLATILE PARALLEL UNSAFE;
REVOKE ALL ON FUNCTION partdist.partwal_verify_and_sync_batch(oid,text[],text[]) FROM PUBLIC;
COMMENT ON FUNCTION partdist.partwal_verify_and_sync_batch(oid,text[],text[]) IS
'Compare exact RDL descriptors and bytes, sync matching ParWAL segments/directory/checkpoint, or use bounded exact-tail repair; at most 32 records and 1 MiB per batch (one larger record allowed). No cached durability proof.';
