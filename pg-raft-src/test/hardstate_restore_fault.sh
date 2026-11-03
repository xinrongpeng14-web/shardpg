#!/usr/bin/env bash
# Test I/O failure reading an existing durable group during recovery. This
# creates a fresh vote, restarts node2 with a targeted preload interceptor,
# then checks group creation fails closed, sticky RV denial and unchanged file.
# It does NOT prove recovery from missing files or power loss.
set -euo pipefail
[[ ${SHARDPG_TEST_ISOLATED:-} == 1 && -f /.dockerenv &&
   -n ${SHARDPG_TEST_CONTAINER_HOSTNAME:-} && $(hostname) == "$SHARDPG_TEST_CONTAINER_HOSTNAME" ]] || {
  echo 'Refusing: dedicated test container and matching hostname required.' >&2; exit 2;
}
root=/work/fault-test
bin=/work/pg-install/bin
cluster=/source/pg-raft-src/test/fault_cluster.sh
[[ -f $root/DISPOSABLE-RAFT-FIXTURE && ! -L $root/DISPOSABLE-RAFT-FIXTURE &&
   $(cat "$root/DISPOSABLE-RAFT-FIXTURE") == 'SHARDPG DISPOSABLE FAULT TEST ONLY' ]] || {
  echo 'Refusing: missing disposable fixture marker.' >&2; exit 2;
}
gid=${FAULT_GROUP:?Set a fresh positive FAULT_GROUP}
mode=${FAULT_MODE:?Set FAULT_MODE to open_read or read}
[[ $gid =~ ^[1-9][0-9]{0,12}$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
case $mode in open_read|read) ;; *) echo 'Invalid FAULT_MODE.' >&2; exit 2;; esac
[[ ! -e $root/active && ! -e $root/hit ]] || { echo 'Archive old active/hit markers before testing.' >&2; exit 2; }
path=$root/node2/pg_raft_hardstate.$gid
[[ ! -e $path ]] || { echo 'Test group already has hardstate.' >&2; exit 2; }
q() {
  timeout 30 "$bin/psql" -X -w -h 127.0.0.1 -p 18533 -U postgres -d postgres \
    -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -qAt -c "$1"
}
[[ $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$gid") == 0 ]] || {
  echo 'Test group already exists in memory.' >&2; exit 2;
}
if [[ ${SHARDPG_TEST_PRESEED_NEW_GROUP:-} == 1 ]]; then
  python3 /source/pg-raft-src/test/fixture_seed_hardstate.py 2 "$gid"
fi
[[ $(q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])") == t ]] || exit 1
term=$(q "SELECT current_term FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $term =~ ^[0-9]+$ ]] || { echo 'Could not read initial term.' >&2; exit 1; }
next=$((term+100))
response=$(q "SELECT partdist.pg_raft_rpc('RV $next 3 9223372036854775807 9223372036854775807 $gid')")
[[ $response =~ ^[0-9]+\ 1$ ]] || { echo "Failed to seed real vote: $response" >&2; exit 1; }
before=$(sha256sum "$path" | cut -d ' ' -f1)
env -u FAULT_NODE -u FAULT_MODE -u FAULT_GROUP bash "$cluster" stop-node 2
FAULT_NODE=2 FAULT_MODE="$mode" FAULT_GROUP="$gid" bash "$cluster" start-node 2
pid=$(head -n1 "$root/node2/postmaster.pid")
for entry in "SHARDPG_FAULT_MODE=$mode" "SHARDPG_FAULT_TARGET=$path" "LD_PRELOAD=$root/hardstate_fault.so"; do
  tr '\0' '\n' < "/proc/$pid/environ" | grep -Fxq "$entry" || { echo "Node 2 missing expected environment: $entry" >&2; exit 2; }
done
out=$root/restore-$mode-$gid-create.out
err=$root/restore-$mode-$gid-create.err
touch "$root/active"
trap 'rm -f -- "$root/active"' EXIT
set +e
q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])" > "$out" 2> "$err"
rc=$?
set -e
[[ $rc != 124 ]] || { echo 'FAIL: group recreation timed out.' >&2; exit 1; }
[[ -f $root/hit ]] && grep -q "^$mode pid=" "$root/hit" || { echo 'FAIL: restore I/O fault was not hit.' >&2; exit 1; }
if [[ $rc == 0 ]]; then
  result=$(cat "$out")
  [[ $result == f ]] || { echo "FAIL: group creation returned success or unexpected result: $result" >&2; exit 1; }
else
  grep -Eiq 'hardstate|pg_raft|input.output|I/O' "$err" || { echo 'FAIL: unrelated SQL error.' >&2; cat "$err" >&2; exit 1; }
fi
rm -f -- "$root/active"
state=$(q "SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $state == hardstate_error ]] || { echo "FAIL: no sticky hardstate_error after restore fault: $state" >&2; exit 1; }
response=$(q "SELECT partdist.pg_raft_rpc('RV $((next+1)) 2 9223372036854775807 9223372036854775807 $gid')")
[[ $response =~ ^[0-9]+\ 0$ ]] || { echo "FAIL: node granted vote after restore failure: $response" >&2; exit 1; }
after=$(sha256sum "$path" | cut -d ' ' -f1)
[[ $before == "$after" ]] || { echo 'FAIL: existing durable vote evidence was overwritten.' >&2; exit 1; }
echo "PASS: $mode restore fault was hit; create and later RV denied; original file unchanged."
