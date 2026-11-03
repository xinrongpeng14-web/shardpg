#!/usr/bin/env bash
# Execute the real pg_partdist ProcessUtility hook in one new private PGDATA.
# This does not exercise Citus placement creation or enable SHARD KEY.
set -euo pipefail
[[ -f /.dockerenv && $(hostname) == 118ac2a4668c ]] || exit 1
[[ $(cat /work/scale-e2e-v8/DISPOSABLE-SCALE-FIXTURE) == "SHARDPG DISPOSABLE SCALE TEST ONLY" ]] || exit 1

pgbin=/work/pg-install/bin
base=/work/onboarding-utility-guard-r6
if [[ -e "$base" ]]; then
    echo "private test directory already exists: $base" >&2
    exit 1
fi
mkdir -p "$base"
started=0
stop_private_node() {
    if [[ $started -eq 1 ]]; then
        "$pgbin/pg_ctl" -D "$base/pgdata" -m fast -w stop >"$base/stop.log" 2>&1 || true
    fi
}
trap stop_private_node EXIT

"$pgbin/initdb" -D "$base/pgdata" --no-locale -A trust >"$base/init.log" 2>&1
"$pgbin/pg_ctl" -D "$base/pgdata" \
    -o '-p 34743 -h 127.0.0.1 -c dynamic_library_path=/work/pg-partdist-onboarding-r1:/work/pg-install/lib/postgresql -c shared_preload_libraries=citus,pg_partdist' \
    -l "$base/server.log" -w start
started=1

"$pgbin/psql" -X -v ON_ERROR_STOP=1 -h 127.0.0.1 -p 34743 -U postgres -d postgres <<'SQL'
CREATE SCHEMA partdist;
CREATE SCHEMA probe_ns;
CREATE TABLE partdist.shardpg_onboarding_operation(
    operation_id uuid PRIMARY KEY,
    table_oid oid NOT NULL,
    table_schema name NOT NULL
);
CREATE TABLE probe_ns.pending(id integer,
    CONSTRAINT shardpg_onboarding_write_fence CHECK(false) NOT VALID);
INSERT INTO partdist.shardpg_onboarding_operation
VALUES('11111111-1111-4111-8111-111111111111',
       'probe_ns.pending'::regclass::oid,'probe_ns');
CREATE TABLE probe_ns.unrelated(id integer);
DROP TABLE probe_ns.unrelated;
DO $f$ BEGIN
    BEGIN
        EXECUTE 'ALTER TABLE probe_ns.pending DROP CONSTRAINT shardpg_onboarding_write_fence';
        RAISE EXCEPTION 'ALTER bypassed pending utility guard';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
    END;
    BEGIN
        EXECUTE 'TRUNCATE probe_ns.pending';
        RAISE EXCEPTION 'TRUNCATE bypassed pending utility guard';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
    END;
    BEGIN
        EXECUTE 'CREATE INDEX pending_idx ON probe_ns.pending(id)';
        RAISE EXCEPTION 'CREATE INDEX bypassed pending utility guard';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
    END;
    BEGIN
        EXECUTE 'DROP TABLE probe_ns.pending';
        RAISE EXCEPTION 'DROP TABLE bypassed pending utility guard';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
    END;
    BEGIN
        EXECUTE 'DROP SCHEMA probe_ns CASCADE';
        RAISE EXCEPTION 'DROP SCHEMA bypassed pending utility guard';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
    END;
    BEGIN
        EXECUTE 'DROP SCHEMA probe_ns RESTRICT';
        RAISE EXCEPTION 'DROP SCHEMA RESTRICT bypassed pending utility guard';
    EXCEPTION WHEN object_not_in_prerequisite_state THEN NULL;
    END;
    IF NOT EXISTS (SELECT 1 FROM pg_constraint WHERE conrelid='probe_ns.pending'::regclass
                   AND conname='shardpg_onboarding_write_fence') THEN
        RAISE EXCEPTION 'pending CHECK fence disappeared';
    END IF;
END $f$;
SELECT 'ONBOARDING_UTILITY_GUARD_OK';
SQL
