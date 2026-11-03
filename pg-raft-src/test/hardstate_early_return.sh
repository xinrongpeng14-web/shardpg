#!/usr/bin/env bash
# Test durable term before a negative AppendEntries reply or an idempotent
# InstallSnapshot success. Requires the disposable fault_cluster fixture.
#   SCENARIO=append FAULT_GROUP=<fresh group> bash .../hardstate_early_return.sh
#   SCENARIO=snapshot FAULT_GROUP=0 bash .../hardstate_early_return.sh
# Add FAULT_MODE=write (or another error mode) only when node 2 was started
# with matching FAULT_NODE, FAULT_MODE and FAULT_GROUP. Without FAULT_MODE this
# tests the non-fault early-return path. These tests do not prove consensus.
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
scenario=${SCENARIO:?Set SCENARIO to append or snapshot}
gid=${FAULT_GROUP:?Set FAULT_GROUP}
[[ $gid =~ ^(0|[1-9][0-9]{0,12})$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
case "$scenario:$gid" in append:0|snapshot:[1-9]*) echo 'Scenario and group do not match.' >&2; exit 2;;
  append:*|snapshot:0) ;;
  *) echo 'Invalid SCENARIO.' >&2; exit 2;;
esac
mode=${FAULT_MODE:-none}
case $mode in none|open_write|write|fsync|dir_fsync|rename|close) ;;
  *) echo 'Use none or an error-injection mode.' >&2; exit 2 ;;
esac
[[ ! -e $root/active && ! -e $root/hit ]] || {
  echo 'Archive old active/hit markers before testing.' >&2; exit 2;
}
pid=$(head -n1 "$root/node2/postmaster.pid")
[[ $pid =~ ^[1-9][0-9]*$ && -r /proc/$pid/environ ]] || { echo 'Node 2 is not running or its environment is unreadable.' >&2; exit 2; }
path=$root/node2/pg_raft_hardstate
[[ $gid == 0 ]] || path=$path.$gid
if [[ $mode != none ]]; then
  for entry in "SHARDPG_FAULT_MODE=$mode" "SHARDPG_FAULT_TARGET=$path" "LD_PRELOAD=$root/hardstate_fault.so"; do
    tr '\0' '\n' < "/proc/$pid/environ" | grep -Fxq "$entry" || { echo "Node 2 missing expected test environment: $entry" >&2; exit 2; }
  done
fi
q() {
  timeout 30 "$bin/psql" -X -w -h 127.0.0.1 -p 18533 -U postgres -d postgres \
    -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -qAt -c "$1"
}
if [[ $scenario == append ]]; then
  [[ $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$gid") == 0 && ! -e $path ]] || {
    echo 'Test data group must not already exist.' >&2; exit 2;
  }
  if [[ ${SHARDPG_TEST_PRESEED_NEW_GROUP:-} == 1 ]]; then
    python3 /source/pg-raft-src/test/fixture_seed_hardstate.py 2 "$gid"
  fi
  [[ $(q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])") == t ]] || exit 1
fi
term=$(q "SELECT current_term FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $term =~ ^[0-9]+$ ]] || { echo 'Could not read term.' >&2; exit 1; }
next=$((term+100))
if [[ $scenario == append ]]; then
  # An impossibly far-away prev index forces a negative reply after term update.
  sql="SELECT partdist.pg_raft_append_entries($next,3,9223372036854775807,9223372036854775807,0,NULL,NULL,NULL,NULL,$gid,NULL)"
else
  # last_included_index=0 is guaranteed to be <= the local base index.
  sql="SELECT partdist.pg_raft_install_snapshot($next,3,0,0,'','')"
fi
if [[ $mode != none ]]; then touch "$root/active"; fi
trap 'rm -f -- "$root/active"' EXIT
out=$root/early-$scenario-$gid-$mode.out
err=$root/early-$scenario-$gid-$mode.err
set +e
q "$sql" > "$out" 2> "$err"
rc=$?
set -e
[[ $rc != 124 ]] || { echo 'FAIL: RPC timed out.' >&2; exit 1; }
result=$(cat "$out")
printf 'scenario=%s mode=%s group=%s request_exit=%s response=%s\n' "$scenario" "$mode" "$gid" "$rc" "$result"
if [[ $mode != none ]]; then
  [[ -f $root/hit ]] && grep -q "^$mode pid=" "$root/hit" || {
    echo 'FAIL: intended I/O injection did not fire.' >&2; exit 1;
  }
  rm -f -- "$root/active"
  if [[ $rc == 0 ]]; then
    [[ $result =~ ^[0-9]+\ 0$ ]] || { echo 'FAIL: RPC returned success after I/O fault.' >&2; exit 1; }
  else
    grep -Eiq 'hardstate|pg_raft|input.output|I/O' "$err" || {
      echo 'FAIL: unrecognized SQL failure.' >&2; cat "$err" >&2; exit 1;
    }
  fi
  state=$(q "SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
  [[ $state == hardstate_error ]] || { echo "FAIL: group did not expose sticky hardstate_error: $state" >&2; exit 1; }
  echo 'PASS: injected I/O fault prevented successful reply and fenced the group.'
  exit 0
fi
[[ $rc == 0 ]] || { cat "$err" >&2; echo 'FAIL: RPC errored.' >&2; exit 1; }
if [[ $scenario == append ]]; then
  [[ $result =~ ^[0-9]+\ 0$ ]] || { echo 'FAIL: mismatched previous index was not rejected.' >&2; exit 1; }
else
  [[ $result =~ ^[0-9]+\ 1$ ]] || { echo 'FAIL: idempotent snapshot did not succeed.' >&2; exit 1; }
fi
python3 - "$path" "$next" <<'PY'
import pathlib, struct, sys
raw = pathlib.Path(sys.argv[1]).read_bytes()
if len(raw) != 56:
    raise SystemExit(f'FAIL: hardstate is {len(raw)} bytes, expected v3 size 56')
magic, version, term, voted_for = struct.unpack_from('=IIqi', raw)
if (magic, version) != (0x52484654, 3) or term < int(sys.argv[2]):
    raise SystemExit(f'FAIL: early RPC returned before durable term: {(magic, version, term, voted_for)}')
PY
echo 'PASS: early RPC response followed durable persistence of its term.'
