#!/usr/bin/env bash
# Run only inside the marked disposable scale container. Uses one new PGDATA;
# no installed library, existing node or container is changed.
set -euo pipefail

fixture=/work/scale-e2e-v8
scratch=/work/physical-proof-single-r2
pg_bin=/work/pg-install/bin
partdist_lib=/work/pg-partdist-physical-proof-r1/pg_partdist

test "$(cat "$fixture/DISPOSABLE-SCALE-FIXTURE")" = 'SHARDPG DISPOSABLE SCALE TEST ONLY'
test "$(hostname)" = '118ac2a4668c'
test "$(id -un)" = postgres
test ! -e "$scratch"
test -f "$partdist_lib.so"
mkdir -p "$scratch"

run_sql() {
    local sql_file=$1
    local log_file=$2
    shift 2
    "$pg_bin/postgres" --single -D "$scratch/data" -P "$@" postgres \
        < "$sql_file" > "$log_file" 2>&1
    if grep -E 'ERROR:|FATAL:' "$log_file"; then
        return 1
    fi
}

"$pg_bin/initdb" -D "$scratch/data" --auth=trust \
    > "$scratch/initdb.log" 2>&1
cat >> "$scratch/data/postgresql.conf" <<EOF
shared_preload_libraries = 'citus'
fsync = on
EOF

cat > "$scratch/01-unregistered.sql" <<EOF
CREATE TABLE physical_probe(id integer PRIMARY KEY, payload text);
INSERT INTO physical_probe VALUES (1, repeat('x', 10000));
CREATE TABLE physical_unrelated(id integer PRIMARY KEY, payload text);
INSERT INTO physical_unrelated VALUES (7, 'preserve');
CREATE FUNCTION public.partdist_fileset_status(oid) RETURNS jsonb LANGUAGE C STRICT VOLATILE AS '$partdist_lib', 'pg_partdist_shard_fileset_status';
SELECT CASE WHEN (public.partdist_fileset_status('physical_probe'::regclass)->>'persisted_match')::boolean IS FALSE THEN 'PASS-unregistered' ELSE 'FAIL-unregistered' END;
COPY (SELECT 'physical_probe'::regclass::oid) TO '$scratch/shard_oid';
EOF
run_sql "$scratch/01-unregistered.sql" "$scratch/01-unregistered.log"
grep -q 'PASS-unregistered' "$scratch/01-unregistered.log"

cat >> "$scratch/data/postgresql.conf" <<EOF
shared_preload_libraries = 'citus,$partdist_lib'
EOF
cat > "$scratch/02-register.sql" <<EOF
CREATE FUNCTION public.partdist_register_fileset(oid) RETURNS integer LANGUAGE C STRICT VOLATILE AS '$partdist_lib', 'pg_partdist_register_shard_fileset';
SELECT public.partdist_register_fileset('physical_probe'::regclass);
SELECT CASE WHEN (public.partdist_fileset_status('physical_probe'::regclass)->>'persisted_fsync_verified')::boolean IS TRUE AND (public.partdist_fileset_status('physical_probe'::regclass)->>'persisted_match')::boolean IS TRUE THEN 'PASS-registered' ELSE 'FAIL-registered' END;
EOF
run_sql "$scratch/02-register.sql" "$scratch/02-register.log"
grep -q 'PASS-registered' "$scratch/02-register.log"

cat > "$scratch/03-restart.sql" <<'EOF'
SELECT CASE WHEN (public.partdist_fileset_status('physical_probe'::regclass)->>'persisted_match')::boolean IS TRUE AND (SELECT payload FROM physical_unrelated WHERE id = 7) = 'preserve' THEN 'PASS-restart-and-unrelated' ELSE 'FAIL-restart-and-unrelated' END;
EOF
run_sql "$scratch/03-restart.sql" "$scratch/03-restart.log"
grep -q 'PASS-restart-and-unrelated' "$scratch/03-restart.log"

cat > "$scratch/04-fsync-off.sql" <<'EOF'
SELECT CASE WHEN (public.partdist_fileset_status('physical_probe'::regclass)->>'persisted_fsync_verified')::boolean IS FALSE AND (public.partdist_fileset_status('physical_probe'::regclass)->>'persisted_match')::boolean IS FALSE THEN 'PASS-fsync-off' ELSE 'FAIL-fsync-off' END;
EOF
run_sql "$scratch/04-fsync-off.sql" "$scratch/04-fsync-off.log" -c fsync=off
grep -q 'PASS-fsync-off' "$scratch/04-fsync-off.log"

shard_oid=$(cat "$scratch/shard_oid")
fileset="$scratch/data/pg_parwal/$shard_oid/fileset"
backup="$scratch/fileset.before_oversize"
cp "$fileset" "$backup"
trap 'cp "$backup" "$fileset"' EXIT
printf X >> "$fileset"
cat > "$scratch/05-oversize.sql" <<'EOF'
SELECT CASE WHEN (public.partdist_fileset_status('physical_probe'::regclass)->>'persisted_match')::boolean IS FALSE AND (SELECT payload FROM physical_unrelated WHERE id = 7) = 'preserve' THEN 'PASS-oversize-and-unrelated' ELSE 'FAIL-oversize-and-unrelated' END;
EOF
run_sql "$scratch/05-oversize.sql" "$scratch/05-oversize.log"
grep -q 'PASS-oversize-and-unrelated' "$scratch/05-oversize.log"
cp "$backup" "$fileset"
trap - EXIT

run_sql "$scratch/03-restart.sql" "$scratch/06-restored.log"
grep -q 'PASS-restart-and-unrelated' "$scratch/06-restored.log"
printf 'PASS physical fileset single-user smoke; evidence %s\n' "$scratch"
