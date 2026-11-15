CREATE OR REPLACE FUNCTION partdist.drop_local_replicas(p_node integer, p_sids bigint[], p_names text[])
 RETURNS text
 LANGUAGE plpgsql
AS $function$
DECLARE
    v_list text := array_to_string(p_sids, ',');
    v_left text;
    i      integer;
BEGIN
    RAISE EXCEPTION USING ERRCODE = '0A000',
        MESSAGE = 'legacy local replica cleanup is unsafe',
        HINT = 'This helper drops Raft group and hardstate before a fenced local-retire/rejoin protocol exists. Preserve the source copy and use the future verified migration cleanup path.';
    FOR i IN 1..5 LOOP
        PERFORM partdist.node_exec(p_node, format(
            $q$SELECT count(partdist.replay_disable(pg_catalog.to_regclass(t)))
                 FROM unnest(%L::text[]) t WHERE pg_catalog.to_regclass(t) IS NOT NULL$q$, p_names), false);
        PERFORM partdist.node_exec(p_node, format(
            'SELECT count(partdist.pg_raft_group_drop(group_id)) FROM partdist.pg_raft_group_status() WHERE group_id IN (%s)', v_list), false);
        PERFORM pg_catalog.pg_sleep(3);
        PERFORM partdist.node_exec(p_node, format(
            'SELECT count(partdist.pg_raft_group_drop(group_id)) FROM partdist.pg_raft_group_status() WHERE group_id IN (%s)', v_list), false);
        -- ★ P7-N110：按组号删 hardstate 文件（拆组时被写回来的也删掉）
        PERFORM partdist.node_exec(p_node, format(
            'SELECT partdist.pg_raft_hardstate_purge(ARRAY[%s]::bigint[])', v_list), false);
        -- 副本表名是 Citus 的分片名，worker 上 Citus 把它当分片、不许直接删：本语句内放开
        PERFORM partdist.node_exec(p_node, format(
            $o$DO $$ DECLARE t text; BEGIN
                 PERFORM set_config('citus.enable_ddl_propagation', 'off', true);
                 PERFORM set_config('citus.enable_manual_changes_to_shards', 'on', true);
                 FOREACH t IN ARRAY %L::text[] LOOP
                   BEGIN
                     IF pg_catalog.to_regclass(t) IS NOT NULL THEN
                       EXECUTE 'DROP TABLE IF EXISTS ' || t;
                     END IF;
                   EXCEPTION WHEN OTHERS THEN
                     RAISE WARNING 'drop_local_replicas：删 %% 失败：%%', t, SQLERRM;
                   END;
                 END LOOP; END $$$o$, p_names), false);
        PERFORM partdist.node_exec(p_node, format(
            'DELETE FROM partdist.follower_partition_map WHERE global_shard_id IN (%s)', v_list), false);
        PERFORM partdist.node_exec(p_node, format(
            'DELETE FROM partdist.shard_identity WHERE global_shard_id IN (%s)', v_list), false);
        PERFORM partdist.node_exec(p_node, 'SELECT partdist.follower_map_gc_orphans()', false);
        PERFORM partdist.node_exec(p_node, 'SELECT partdist.shard_mvcc_gc_orphans()', false);
        PERFORM partdist.node_exec(p_node, 'SELECT slots_freed FROM partdist.replay_reclaim_stale(0)', false);
        v_left := partdist.node_exec(p_node, format(
            $q$SELECT (SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id IN (%1$s)) || '|' ||
                      (SELECT count(*) FROM unnest(%2$L::text[]) t WHERE pg_catalog.to_regclass(t) IS NOT NULL) || '|' ||
                      (SELECT count(*) FROM partdist.follower_partition_map WHERE global_shard_id IN (%1$s)) || '|' ||
                      (SELECT count(*) FROM pg_catalog.pg_ls_dir('.') f
                        WHERE f IN (SELECT 'pg_raft_hardstate.' || x FROM unnest(ARRAY[%1$s]) x))$q$,
            v_list, p_names), false);
        EXIT WHEN v_left = '0|0|0|0';
        PERFORM pg_catalog.pg_sleep(3);
    END LOOP;
    RETURN coalesce(v_left, '连不上');
END $function$
