#!/usr/bin/env bash
set -euo pipefail
pgbin=/work/pg-install/bin
base=/work/onboarding-citus-check-r5
stop_private_nodes() {
    "$pgbin/pg_ctl" -D "$base/worker" -m fast -w stop >/dev/null 2>&1 || true
    "$pgbin/pg_ctl" -D "$base/coordinator" -m fast -w stop >/dev/null 2>&1 || true
}
trap stop_private_nodes EXIT
"$pgbin/pg_ctl" -D "$base/coordinator" -o '-p 34741 -h 127.0.0.1 -c shared_preload_libraries=citus -c citus.local_hostname=127.0.0.1' -l "$base/coordinator-inspect.log" -w start
"$pgbin/pg_ctl" -D "$base/worker" -o '-p 34742 -h 127.0.0.1 -c shared_preload_libraries=citus -c citus.local_hostname=127.0.0.1' -l "$base/worker-inspect.log" -w start
"$pgbin/psql" -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 34741 -U postgres -d postgres <<'SQL'
SELECT s.shardid,p.groupid,n.nodename,n.nodeport
FROM pg_dist_shard s JOIN pg_dist_placement p USING(shardid)
JOIN pg_dist_node n USING(groupid)
WHERE s.logicalrelid='public.onboarding_check_probe'::regclass;
SELECT c.relname,co.conname,pg_get_constraintdef(co.oid)
FROM pg_class c JOIN pg_constraint co ON co.conrelid=c.oid
WHERE c.relname LIKE 'onboarding_check_probe%';
SELECT pg_catalog.shard_name('public.onboarding_check_probe'::regclass,102008),
       pg_catalog.to_regclass(pg_catalog.shard_name('public.onboarding_check_probe'::regclass,102008));
DO $$ BEGIN
  BEGIN
    INSERT INTO public.onboarding_check_probe VALUES(1);
    RAISE EXCEPTION 'coordinator write bypassed pending CHECK fence';
  EXCEPTION WHEN check_violation THEN NULL;
  END;
END $$;
SQL
"$pgbin/psql" -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 34742 -U postgres -d postgres <<'SQL'
SET citus.override_table_visibility=false;
SELECT oid::regclass::text,relname,relkind FROM pg_class WHERE relname LIKE 'onboarding_check_probe%';
SELECT c.relname,co.conname,pg_get_constraintdef(co.oid)
FROM pg_class c JOIN pg_constraint co ON co.conrelid=c.oid
WHERE c.relname LIKE 'onboarding_check_probe%';
SELECT pg_catalog.shard_name('public.onboarding_check_probe'::regclass,102008),
       pg_catalog.to_regclass(pg_catalog.shard_name('public.onboarding_check_probe'::regclass,102008));
SELECT n.nspname,c.relname,c.relkind
FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
WHERE c.relname LIKE '%102008%' ORDER BY n.nspname,c.relname;
DO $$ BEGIN
  BEGIN
    INSERT INTO public.onboarding_check_probe_102008 VALUES(1);
    RAISE EXCEPTION 'direct worker shard write bypassed pending CHECK fence';
  EXCEPTION WHEN check_violation THEN NULL;
  END;
END $$;
SQL
