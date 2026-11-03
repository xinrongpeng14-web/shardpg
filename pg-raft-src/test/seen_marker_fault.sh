#!/usr/bin/env bash
# Real fresh-group seen-marker creation faults. Node 2 must be started with
# FAULT_KIND=seen, matching FAULT_MODE and FAULT_GROUP. This does not test
# missing pre-upgrade state, full-directory rollback or power loss.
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
gid=${FAULT_GROUP:?Set a fresh positive FAULT_GROUP}
mode=${FAULT_MODE:?Set FAULT_MODE matching the test node}
[[ $gid =~ ^[1-9][0-9]{0,12}$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
case $mode in open_write|write|short_write|fsync|dir_fsync|close) ;;
  *) echo 'Invalid marker-creation fault mode.' >&2; exit 2 ;;
esac
[[ ! -e $root/active && ! -e $root/hit ]] || { echo 'Archive old active/hit markers before testing.' >&2; exit 2; }
seen=$root/node2/pg_raft_seen.$gid
hardstate=$root/node2/pg_raft_hardstate.$gid
[[ ! -e $seen && ! -e $hardstate ]] || { echo 'Test group already has marker or hardstate.' >&2; exit 2; }
pid=$(head -n1 "$root/node2/postmaster.pid")
[[ $pid =~ ^[1-9][0-9]*$ && -r /proc/$pid/environ ]] || { echo 'Node 2 environment unavailable.' >&2; exit 2; }
for entry in "SHARDPG_FAULT_MODE=$mode" "SHARDPG_FAULT_TARGET=$seen" "LD_PRELOAD=$root/hardstate_fault.so"; do
  tr '\0' '\n' < "/proc/$pid/environ" | grep -Fxq "$entry" || { echo "Node 2 missing expected test environment: $entry" >&2; exit 2; }
done
q() {
  timeout 30 "$bin/psql" -X -w -h 127.0.0.1 -p 18533 -U postgres -d postgres \
    -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -qAt -c "$1"
}
[[ $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$gid") == 0 ]] || {
  echo 'Test group already exists in memory.' >&2; exit 2;
}
out=$root/seen-$mode-$gid-create.out
err=$root/seen-$mode-$gid-create.err
touch "$root/active"
trap 'rm -f -- "$root/active"' EXIT
set +e
q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])" > "$out" 2> "$err"
rc=$?
set -e
[[ $rc != 124 ]] || { echo 'FAIL: group creation timed out.' >&2; exit 1; }
[[ -f $root/hit ]] && grep -q "^$mode pid=" "$root/hit" || { echo 'FAIL: marker I/O fault did not hit.' >&2; exit 1; }
result=$(cat "$out")
echo "mode=$mode group=$gid create_exit=$rc result=$result"
if [[ $mode == short_write ]]; then
  [[ $rc == 0 && $result == t && -f $seen ]] || { echo 'FAIL: marker short write did not complete successfully.' >&2; cat "$err" >&2; exit 1; }
  rm -f -- "$root/active"
  vote=$(q "SELECT partdist.pg_raft_rpc('RV 100 3 9223372036854775807 9223372036854775807 $gid')")
  [[ $vote == '100 1' && -s $hardstate ]] || { echo "FAIL: fresh group could not persist/vote after short marker writes: $vote" >&2; exit 1; }
  echo 'PASS: short marker writes completed before the group granted a durable vote.'
  exit 0
fi
if [[ $rc == 0 ]]; then
  [[ $result == f ]] || { echo 'FAIL: group creation reported success despite marker I/O fault.' >&2; exit 1; }
else
  grep -Eiq 'seen|hardstate|pg_raft|input.output|I/O' "$err" || { echo 'FAIL: unrelated SQL error.' >&2; cat "$err" >&2; exit 1; }
fi
rm -f -- "$root/active"
state=$(q "SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $state == hardstate_error ]] || { echo "FAIL: group was not fenced after marker error: $state" >&2; exit 1; }
[[ $(q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])") == f ]] || { echo 'FAIL: repeated group create was not fenced.' >&2; exit 1; }
vote=$(q "SELECT partdist.pg_raft_rpc('RV 100 3 9223372036854775807 9223372036854775807 $gid')")
[[ $vote =~ ^[0-9]+\ 0$ ]] || { echo "FAIL: vote granted after marker failure: $vote" >&2; exit 1; }
[[ ! -e $hardstate ]] || { echo 'FAIL: hardstate was created after marker initialization failed.' >&2; exit 1; }
echo 'PASS: marker fault hit; group creation and subsequent vote were fenced.'
