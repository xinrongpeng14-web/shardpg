CREATE OR REPLACE FUNCTION partdist.drop_local_replicas(p_node integer, p_sids bigint[], p_names text[])
 RETURNS text
 LANGUAGE plpgsql
AS $function$
BEGIN
    RAISE EXCEPTION USING ERRCODE = '0A000',
        MESSAGE = 'legacy local replica cleanup is unsafe',
        HINT = 'This helper drops Raft group and hardstate before a fenced local-retire/rejoin protocol exists. Preserve the source copy and use the future verified migration cleanup path.';
END $function$
