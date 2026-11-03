#!/usr/bin/env bash
# Deterministic real-Raft two-writer test. Node 2 must be running with
# FAULT_NODE=2 FAULT_MODE=hold_rename FAULT_GROUP matching this script.
# This checks hardstate write ordering only; it is not a complete Raft proof.
set -euo pipefail
[[ ${SHARDPG_TEST_ISOLATED:-} == 1 && -f /.dockerenv &&
   -n ${SHARDPG_TEST_CONTAINER_HOSTNAME:-} && $(hostname) == "$SHARDPG_TEST_CONTAINER_HOSTNAME" ]] || {
  echo 'Refusing: dedicated test container and matching hostname required.' >&2; exit 2;
}
root=/work/fault-test
bin=/work/pg-install/bin
[[ -f $root/DISPOSABLE-RAFT-FIXTURE && ! -L $root/DISPOSABLE-RAFT-FIXTURE &&
   $(cat "$root/DISPOSABLE-RAFT-FIXTURE") == 'SHARDPG DISPOSABLE FAULT TEST ONLY' ]] || {
  echo 'Refusing: missing disposable fixture marker.' >&2; exit 2;
}
gid=${FAULT_GROUP:?Set a fresh positive FAULT_GROUP matching node 2}
[[ $gid =~ ^[1-9][0-9]{0,12}$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
[[ ! -e $root/active && ! -e $root/hit && ! -e $root/release ]] || {
  echo 'Archive old active/hit/release markers before testing.' >&2; exit 2;
}
pid=$(head -n1 "$root/node2/postmaster.pid")
[[ $pid =~ ^[1-9][0-9]*$ && -r /proc/$pid/environ ]] || { echo 'Node 2 is not running or its environment is unreadable.' >&2; exit 2; }
for entry in "SHARDPG_FAULT_MODE=hold_rename" "SHARDPG_FAULT_TARGET=$root/node2/pg_raft_hardstate.$gid" "LD_PRELOAD=$root/hardstate_fault.so"; do
  tr '\0' '\n' < "/proc/$pid/environ" | grep -Fxq "$entry" || { echo "Node 2 missing expected test environment: $entry" >&2; exit 2; }
done
q() {
  timeout 30 "$bin/psql" -X -w -h 127.0.0.1 -p 18533 -U postgres -d postgres \
    -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -qAt -c "$1"
}
[[ $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$gid") == 0 ]] || {
  echo 'Test group is already present.' >&2; exit 2;
}
[[ ! -e $root/node2/pg_raft_hardstate.$gid ]] || { echo 'Test group already has hardstate.' >&2; exit 2; }
if [[ ${SHARDPG_TEST_PRESEED_NEW_GROUP:-} == 1 ]]; then
  python3 /source/pg-raft-src/test/fixture_seed_hardstate.py 2 "$gid"
fi
[[ $(q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])") == t ]] || {
  echo 'Could not create isolated test group.' >&2; exit 1;
}
term=$(q "SELECT current_term FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $term =~ ^[0-9]+$ ]] || { echo 'Could not read the initial term.' >&2; exit 1; }
first=$((term+100))
second=$((first+1))
pid1= pid2=
cleanup() {
  rm -f -- "$root/active"
  [[ -z $pid1 ]] || { kill "$pid1" 2>/dev/null || true; wait "$pid1" 2>/dev/null || true; }
  [[ -z $pid2 ]] || { kill "$pid2" 2>/dev/null || true; wait "$pid2" 2>/dev/null || true; }
}
trap cleanup EXIT
touch "$root/active"
q "SELECT partdist.pg_raft_rpc('RV $first 3 9223372036854775807 9223372036854775807 $gid')" \
  > "$root/concurrent-$gid-first.out" 2> "$root/concurrent-$gid-first.err" &
pid1=$!
for _ in {1..300}; do
  if [[ -f $root/hit ]] && grep -q '^hold_rename pid=' "$root/hit"; then break; fi
  kill -0 "$pid1" 2>/dev/null || { echo 'FAIL: first RPC exited before rename was intercepted.' >&2; exit 1; }
  sleep 0.1
done
[[ -f $root/hit ]] && grep -q '^hold_rename pid=' "$root/hit" || { echo 'FAIL: first rename was not intercepted.' >&2; exit 1; }
kill -0 "$pid1" 2>/dev/null || { echo 'FAIL: first RPC did not wait at the barrier.' >&2; exit 1; }
q "SELECT partdist.pg_raft_rpc('RV $second 3 9223372036854775807 9223372036854775807 $gid')" \
  > "$root/concurrent-$gid-second.out" 2> "$root/concurrent-$gid-second.err" &
pid2=$!
wait_event=
for _ in {1..100}; do
  if ! kill -0 "$pid2" 2>/dev/null; then
    wait "$pid2" || true
    pid2=
    echo 'FAIL: second RequestVote completed while the first hardstate write was paused.' >&2
    exit 1
  fi
  # A live client process alone could merely be waiting for CPU or connection.
  # Require the real server backend to reach the named hardstate LWLock.
  wait_event=$(q "SELECT coalesce(wait_event_type,'')||':'||coalesce(wait_event,'') FROM pg_stat_activity WHERE pid<>pg_backend_pid() AND query LIKE '%RV $second 3 %$gid%' ORDER BY pid DESC LIMIT 1")
  [[ $wait_event == LWLock:pg_raft_hardstate ]] && break
  sleep 0.05
done
[[ $wait_event == LWLock:pg_raft_hardstate ]] || {
  echo "FAIL: second backend did not reach the expected hardstate lock (observed: $wait_event)." >&2
  exit 1
}
printf 'second_backend_wait=%s\n' "$wait_event"
if grep -q '^concurrent_before_release pid=' "$root/hit"; then
  echo 'FAIL: a second writer entered rename before the first was released.' >&2
  exit 1
fi
touch "$root/release"
wait "$pid1" || { echo 'FAIL: first RequestVote errored after release.' >&2; exit 1; }
pid1=
wait "$pid2" || { echo 'FAIL: second RequestVote errored after release.' >&2; exit 1; }
pid2=
if grep -q '^concurrent_before_release pid=' "$root/hit"; then
  echo 'FAIL: overlapping rename before release.' >&2; exit 1;
fi
python3 - "$root/node2/pg_raft_hardstate.$gid" "$second" <<'PY'
import pathlib, struct, sys
raw = pathlib.Path(sys.argv[1]).read_bytes()
if len(raw) != 56:
    raise SystemExit(f'FAIL: hardstate is {len(raw)} bytes, expected v3 size 56')
magic, version, term, voted_for = struct.unpack_from('=IIqi', raw)
if (magic, version) != (0x52484654, 3) or term < int(sys.argv[2]):
    raise SystemExit(f'FAIL: final durable term went backwards: {(magic, version, term, voted_for)}')
PY
echo 'PASS: second RequestVote waited for the first durable write; disk term did not regress.'
