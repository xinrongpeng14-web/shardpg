#!/usr/bin/env bash
# Citus trigger propagation mechanics only, in new PGDATA inside the one
# disposable Docker container. This is not SHARD KEY or VACU acceptance.
set -euo pipefail

pgbin=/work/pg-install/bin
base=/work/onboarding-citus-trigger-r4
if [[ -e "$base" ]]; then
    echo "private test directory already exists: $base" >&2
    exit 1
fi
mkdir -p "$base"
started_coordinator=0
started_worker=0
stop_private_nodes() {
    if [[ $started_worker -eq 1 ]]; then
        "$pgbin/pg_ctl" -D "$base/worker" -m fast -w stop >"$base/worker-stop.log" 2>&1 || true
    fi
    if [[ $started_coordinator -eq 1 ]]; then
        "$pgbin/pg_ctl" -D "$base/coordinator" -m fast -w stop >"$base/coordinator-stop.log" 2>&1 || true
    fi
}
trap stop_private_nodes EXIT

"$pgbin/initdb" -D "$base/coordinator" --no-locale -A trust >"$base/coordinator-init.log" 2>&1
"$pgbin/initdb" -D "$base/worker" --no-locale -A trust >"$base/worker-init.log" 2>&1
"$pgbin/pg_ctl" -D "$base/coordinator" -o '-p 34741 -h 127.0.0.1 -c shared_preload_libraries=citus -c citus.local_hostname=127.0.0.1' -l "$base/coordinator.log" -w start
started_coordinator=1
"$pgbin/pg_ctl" -D "$base/worker" -o '-p 34742 -h 127.0.0.1 -c shared_preload_libraries=citus -c citus.local_hostname=127.0.0.1' -l "$base/worker.log" -w start
started_worker=1

"$pgbin/psql" -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 34742 -U postgres -d postgres -c 'CREATE EXTENSION citus'
"$pgbin/psql" -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 34741 -U postgres -d postgres -c 'CREATE EXTENSION citus'

"$pgbin/psql" -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 34742 -U postgres -d postgres <<'SQL'
CREATE OR REPLACE FUNCTION pg_catalog.test_block_write()
RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'onboarding fence'; END $$;
SQL
"$pgbin/psql" -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 34741 -U postgres -d postgres <<'SQL'
CREATE OR REPLACE FUNCTION pg_catalog.test_block_write()
RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'onboarding fence'; END $$;
SQL
"$pgbin/psql" -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 34741 -U postgres -d postgres -c "SELECT citus_add_node('127.0.0.1',34742)"

"$pgbin/psql" -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 34741 -U postgres -d postgres <<'SQL'
CREATE TABLE public.onboarding_trigger_probe(id integer PRIMARY KEY);
SELECT create_distributed_table('public.onboarding_trigger_probe','id',shard_count=>1);
CREATE TRIGGER shardpg_onboarding_dml_fence BEFORE INSERT OR UPDATE OR DELETE
ON public.onboarding_trigger_probe FOR EACH ROW EXECUTE FUNCTION pg_catalog.test_block_write();
CREATE TRIGGER shardpg_onboarding_truncate_fence BEFORE TRUNCATE
ON public.onboarding_trigger_probe FOR EACH STATEMENT EXECUTE FUNCTION pg_catalog.test_block_write();
SELECT shardid FROM pg_dist_shard WHERE logicalrelid='public.onboarding_trigger_probe'::regclass;
SQL

"$pgbin/psql" -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 34742 -U postgres -d postgres <<'SQL'
SELECT c.relname,t.tgname,t.tgenabled
FROM pg_class c JOIN pg_trigger t ON t.tgrelid=c.oid
WHERE c.relname LIKE 'onboarding_trigger_probe_%' AND NOT t.tgisinternal
ORDER BY c.relname,t.tgname;
SQL
