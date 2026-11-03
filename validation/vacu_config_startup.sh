#!/usr/bin/env bash
# Verify actual config-file values survive all extension GUC registration.
set -euo pipefail
[[ -f /.dockerenv && $(hostname) == 118ac2a4668c ]]
[[ $(cat /work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE) == 'SHARDPG DISPOSABLE SCALE TEST ONLY' ]]
[[ $# == 2 && $1 == /work/pg-partdist-* && $2 =~ ^[a-z0-9-]+$ ]]
build=$1
base=/work/vacu-config-$2
pgbin=/work/pg-install/bin
[[ ! -e "$base" && -f "$build/pg_partdist.so" ]]
mkdir "$base"
started=0
finish() {
    if [[ $started == 1 ]]; then
        "$pgbin/pg_ctl" -D "$base/pgdata" -t 45 -m fast -w stop >"$base/stop.log" 2>&1
    fi
}
trap finish EXIT
"$pgbin/initdb" -D "$base/pgdata" --no-locale -A trust >"$base/init.log" 2>&1
cat >>"$base/pgdata/postgresql.conf" <<EOF
port = 34753
listen_addresses = '127.0.0.1'
dynamic_library_path = '$build:/work/pg-install/lib/postgresql'
shared_preload_libraries = 'citus,pg_partdist'
shardpg.first_shard_coordinator = on
shardpg.prepare_timeout_ms = 43210
EOF
"$pgbin/pg_ctl" -D "$base/pgdata" -l "$base/server.log" -w start
started=1
"$pgbin/psql" -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 34753 -U postgres -d postgres <<'SQL'
SELECT name,setting,source FROM pg_settings WHERE name IN
    ('shardpg.first_shard_coordinator','shardpg.prepare_timeout_ms');
DO $f$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_settings WHERE name='shardpg.first_shard_coordinator'
                   AND setting='on' AND source='configuration file')
       OR NOT EXISTS (SELECT 1 FROM pg_settings WHERE name='shardpg.prepare_timeout_ms'
                       AND setting='43210' AND source='configuration file') THEN
        RAISE EXCEPTION 'VACU configuration was discarded during GUC registration';
    END IF;
END $f$;
SQL
