#!/usr/bin/env bash
# Citus CHECK fence propagation mechanics only, in new PGDATA inside the one
# disposable Docker container. This is not SHARD KEY or VACU acceptance.
set -euo pipefail

pgbin=/work/pg-install/bin
base=/work/onboarding-citus-check-r7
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

"$pgbin/psql" -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 34741 -U postgres -d postgres -c "SELECT citus_add_node('127.0.0.1',34742)"

"$pgbin/psql" -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 34741 -U postgres -d postgres <<'SQL'
BEGIN;
CREATE TABLE public.onboarding_check_probe(id integer PRIMARY KEY);
ALTER TABLE public.onboarding_check_probe
    ADD CONSTRAINT shardpg_onboarding_write_fence CHECK (false) NOT VALID;
SELECT create_distributed_table('public.onboarding_check_probe','id',shard_count=>1);
SELECT shardid FROM pg_dist_shard WHERE logicalrelid='public.onboarding_check_probe'::regclass;
COMMIT;
SQL

"$pgbin/psql" -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 34742 -U postgres -d postgres <<'SQL'
SELECT c.relname,co.conname,pg_get_constraintdef(co.oid)
FROM pg_class c JOIN pg_constraint co ON co.conrelid=c.oid
WHERE c.relname LIKE 'onboarding_check_probe_%' AND co.conname='shardpg_onboarding_write_fence';
SQL
