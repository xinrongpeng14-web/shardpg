#!/usr/bin/env bash
# Verify both disabled reset entrypoints on two disposable node1 data groups:
# one healthy and one with hardstate_error, both with registry/log rows. A
# BEFORE DELETE trigger increments a non-transactional sequence, making a
# hidden DELETE followed by transaction rollback observable. This fixture
# deliberately corrupts one group's marker; never run on a real cluster.
set -euo pipefail
[[ ${SHARDPG_TEST_ISOLATED:-} == 1 && -f /.dockerenv &&
   -n ${SHARDPG_TEST_CONTAINER_HOSTNAME:-} && $(hostname) == "$SHARDPG_TEST_CONTAINER_HOSTNAME" ]] || {
  echo 'Refusing: dedicated test container and matching hostname required.' >&2; exit 2;
}
root=/work/fault-test
bin=/work/pg-install/bin
[[ -f $root/DISPOSABLE-RAFT-FIXTURE && ! -L $root/DISPOSABLE-RAFT-FIXTURE &&
   $(cat "$root/DISPOSABLE-RAFT-FIXTURE") == 'SHARDPG DISPOSABLE FAULT TEST ONLY' && ! -e $root/active ]] || {
  echo 'Refusing: invalid fixture or active fault trigger.' >&2; exit 2;
}
gid=${FAULT_GROUP:?Set a fresh positive FAULT_GROUP}
[[ $gid =~ ^[1-9][0-9]{0,12}$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
other=$((gid+1))
q() {
  timeout 30 "$bin/psql" -X -w -h 127.0.0.1 -p 18532 -U postgres -d postgres \
    -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -qAt -c "$1"
}
# Node1 starts with no pre-existing data groups in this dedicated fixture.
empty=$(q "SELECT (SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id<>0)||':'||(SELECT count(*) FROM partdist.raft_group)||':'||(SELECT count(*) FROM partdist.raft_log WHERE group_id<>0)")
[[ $empty == 0:0:0 ]] || { echo "Refusing to set up reset: node1 already has data-group state $empty." >&2; exit 2; }
for group in "$gid" "$other"; do
  [[ ! -e $root/node1/pg_raft_seen.$group && ! -e $root/node1/pg_raft_hardstate.$group ]] || { echo 'Test group files exist.' >&2; exit 2; }
  [[ $(q "SELECT partdist.pg_raft_group_create($group,ARRAY[2,3])") == t ]] || { echo 'Could not create group.' >&2; exit 1; }
done
# Seed log table entries deliberately and locally for deletion-observation.
q "INSERT INTO partdist.raft_log(group_id,log_index,term,op_type,payload,committed) VALUES ($gid,1,1,'OP_TEST','{}'::jsonb,false),($other,1,1,'OP_TEST','{}'::jsonb,false)"
seen=$root/node1/pg_raft_seen.$gid
[[ -f $seen ]] || { echo 'Failed group has no marker to corrupt.' >&2; exit 1; }
cp -- "$seen" "$root/reset-$gid-marker-original"
python3 - "$seen" <<'PY'
import os, pathlib, sys
p = pathlib.Path(sys.argv[1]); data = bytearray(p.read_bytes())
if len(data) != 32:
    raise SystemExit('Unexpected marker format')
data[24] ^= 1
with p.open('wb') as f:
    f.write(data); f.flush(); os.fsync(f.fileno())
PY
# This synthetic RPC only forces a marker recheck on the local fixture; no
# claim is made that coordinator node1 is an eligible data-group voter.
vote=$(q "SELECT partdist.pg_raft_rpc('RV 100 2 9223372036854775807 9223372036854775807 $gid')")
[[ $vote =~ ^[0-9]+\ 0$ ]] || { echo "FAIL: corrupt marker RPC unexpectedly succeeded: $vote" >&2; exit 1; }
states=$(q "SELECT string_agg(group_id||':'||state,',' ORDER BY group_id) FROM partdist.pg_raft_group_status() WHERE group_id IN ($gid,$other)")
[[ $states == "$gid:hardstate_error,$other:follower" ]] || { echo "FAIL: expected one failed and one healthy group: $states" >&2; exit 1; }

# Install the actual upgrade in an already initialized DB. Its settings affect
# only this maintenance connection; the test still runs with VACU settings on.
env PGOPTIONS='-c citus.enable_ddl_propagation=off' "$bin/psql" -X -w -h 127.0.0.1 -p 18532 -U postgres -d postgres \
  -v ON_ERROR_STOP=1 -q -f /source/pg-raft-src/sql/membership_capability.sql > "$root/reset-$gid-upgrade.log" 2>&1
q "SELECT to_regclass('partdist._reset_fault_probe_seq') IS NULL AND to_regprocedure('partdist._reset_fault_probe_fn()') IS NULL" | grep -qx t || {
  echo 'Refusing: reset probe objects already exist.' >&2; exit 2;
}
cleanup() {
  q 'DROP TRIGGER IF EXISTS _reset_fault_probe_groups ON partdist.raft_group; DROP TRIGGER IF EXISTS _reset_fault_probe_log ON partdist.raft_log; DROP FUNCTION IF EXISTS partdist._reset_fault_probe_fn(); DROP SEQUENCE IF EXISTS partdist._reset_fault_probe_seq' >/dev/null 2>&1 || true
}
trap cleanup EXIT
q 'CREATE SEQUENCE partdist._reset_fault_probe_seq'
q "CREATE FUNCTION partdist._reset_fault_probe_fn() RETURNS trigger LANGUAGE plpgsql AS \$fn\$ BEGIN PERFORM nextval('partdist._reset_fault_probe_seq'); RETURN OLD; END \$fn\$"
q 'CREATE TRIGGER _reset_fault_probe_groups BEFORE DELETE ON partdist.raft_group FOR EACH ROW EXECUTE FUNCTION partdist._reset_fault_probe_fn()'
q 'CREATE TRIGGER _reset_fault_probe_log BEFORE DELETE ON partdist.raft_log FOR EACH ROW EXECUTE FUNCTION partdist._reset_fault_probe_fn()'
snapshot() {
  q "SELECT 'groups='||coalesce((SELECT string_agg(group_id||':'||members::text,',' ORDER BY group_id) FROM partdist.raft_group WHERE group_id IN ($gid,$other)),'')||'|logs='||coalesce((SELECT string_agg(group_id||':'||log_index||':'||term||':'||op_type||':'||payload::text||':'||committed,',' ORDER BY group_id,log_index) FROM partdist.raft_log WHERE group_id IN ($gid,$other)),'')||'|memory='||coalesce((SELECT string_agg(group_id||':'||state||':'||cluster_size,',' ORDER BY group_id) FROM partdist.pg_raft_group_status() WHERE group_id IN ($gid,$other)),'')"
  for group in "$gid" "$other"; do
    for prefix in pg_raft_seen pg_raft_hardstate; do
      path=$root/node1/$prefix.$group
      if [[ -f $path ]]; then sha256sum "$path"; else printf 'missing:%s\n' "$path"; fi
    done
  done
}
snapshot > "$root/reset-$gid-before.snapshot"
for entry in sql internal; do
  if [[ $entry == sql ]]; then stmt='SELECT partdist.pg_raft_group_reset()'; else stmt='SELECT partdist.pg_raft_group_reset_internal()'; fi
  set +e
  q "$stmt" > "$root/reset-$gid-$entry.out" 2> "$root/reset-$gid-$entry.err"
  rc=$?
  set -e
  [[ $rc != 0 && $rc != 124 ]] && grep -q '0A000:' "$root/reset-$gid-$entry.err" || {
    echo "FAIL: $entry reset was not rejected with 0A000." >&2; cat "$root/reset-$gid-$entry.err" >&2; exit 1;
  }
  [[ $(q 'SELECT is_called FROM partdist._reset_fault_probe_seq') == f ]] || {
    echo "FAIL: $entry reset attempted DELETE before failing." >&2; exit 1;
  }
  snapshot > "$root/reset-$gid-$entry.snapshot"
  cmp -s "$root/reset-$gid-before.snapshot" "$root/reset-$gid-$entry.snapshot" || {
    echo "FAIL: $entry reset changed registry/log/memory/files." >&2; exit 1;
  }
  echo "PASS: $entry reset rejected before DELETE; healthy/failed groups and files unchanged."
done
echo 'PASS: upgraded SQL wrapper and direct internal reset rejected without side effects.'
