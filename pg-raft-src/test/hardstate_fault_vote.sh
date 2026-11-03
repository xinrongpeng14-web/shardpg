#!/usr/bin/env bash
# One real RequestVote fault test against fault_cluster.sh's disposable node 2.
# The node MUST have been restarted with matching FAULT_NODE=2, FAULT_GROUP and
# FAULT_MODE. Run one fresh group per mode; the test never modifies membership.
# A fault marker is required, so an uninstrumented or mismatched node cannot
# produce a false success. This is not a consensus or crash-recovery proof.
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
gid=${FAULT_GROUP:?Set a fresh positive FAULT_GROUP matching the test node environment}
mode=${FAULT_MODE:?Set FAULT_MODE matching the test node environment}
[[ $gid =~ ^[1-9][0-9]{0,12}$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
case $mode in open_write|write|short_write|fsync|dir_fsync|rename|close) ;;
  *) echo 'Use an error-injection mode or short_write for this test.' >&2; exit 2 ;;
esac
[[ ! -e $root/active && ! -e $root/hit ]] || {
  echo 'Remove or archive old active/hit files before this test.' >&2; exit 2;
}
pid=$(head -n1 "$root/node2/postmaster.pid")
[[ $pid =~ ^[1-9][0-9]*$ && -r /proc/$pid/environ ]] || { echo 'Node 2 is not running or its environment is unreadable.' >&2; exit 2; }
tr '\0' '\n' < "/proc/$pid/environ" | grep -Fxq "SHARDPG_FAULT_MODE=$mode" || {
  echo 'Node 2 was not started with the requested fault mode.' >&2; exit 2;
}
tr '\0' '\n' < "/proc/$pid/environ" | grep -Fxq "SHARDPG_FAULT_TARGET=$root/node2/pg_raft_hardstate.$gid" || {
  echo 'Node 2 target does not match FAULT_GROUP.' >&2; exit 2;
}
tr '\0' '\n' < "/proc/$pid/environ" | grep -Fxq "LD_PRELOAD=$root/hardstate_fault.so" || {
  echo 'Node 2 does not use the test injector.' >&2; exit 2;
}

q() {
  timeout 30 "$bin/psql" -X -w -h 127.0.0.1 -p 18533 -U postgres -d postgres \
    -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -qAt -c "$1"
}
[[ $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$gid") == 0 ]] || {
  echo 'Test group is already present.' >&2; exit 2;
}
[[ ! -e $root/node2/pg_raft_hardstate.$gid ]] || { echo 'Test group already has a hardstate file.' >&2; exit 2; }
if [[ ${SHARDPG_TEST_PRESEED_NEW_GROUP:-} == 1 ]]; then
  python3 /source/pg-raft-src/test/fixture_seed_hardstate.py 2 "$gid"
fi
[[ $(q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])") == t ]] || {
  echo 'Could not create isolated test group.' >&2; exit 1;
}
term=$(q "SELECT current_term FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $term =~ ^[0-9]+$ ]] || { echo 'Could not read the initial term.' >&2; exit 1; }
next=$((term+100))
out=$root/vote-$gid-$mode.out
err=$root/vote-$gid-$mode.err
touch "$root/active"
trap 'rm -f -- "$root/active"' EXIT
set +e
q "SELECT partdist.pg_raft_rpc('RV $next 3 9223372036854775807 9223372036854775807 $gid')" > "$out" 2> "$err"
rc=$?
set -e
[[ $rc != 124 ]] || { echo 'FAIL: RequestVote timed out.' >&2; exit 1; }
[[ -f $root/hit ]] && grep -q "^$mode pid=" "$root/hit" || {
  echo 'FAIL: intended I/O injection did not fire.' >&2; exit 1;
}
result=$(cat "$out")
printf 'mode=%s group=%s request_exit=%s response=%s\n' "$mode" "$gid" "$rc" "$result"

if [[ $mode == short_write ]]; then
  [[ $rc == 0 && $result =~ ^[0-9]+\ 1$ ]] || {
    echo 'FAIL: short writes should be completed before a successful vote.' >&2; cat "$err" >&2; exit 1;
  }
  python3 - "$root/node2/pg_raft_hardstate.$gid" "$next" <<'PY'
import pathlib, struct, sys
raw = pathlib.Path(sys.argv[1]).read_bytes()
if len(raw) != 56:
    raise SystemExit(f'FAIL: short-write recovery left a {len(raw)} byte hardstate, expected v3 size 56')
magic, version, term, voted_for = struct.unpack_from('=IIqi', raw)
if (magic, version, term, voted_for) != (0x52484654, 3, int(sys.argv[2]), 3):
    raise SystemExit(f'FAIL: incorrect durable hardstate after short writes: {(magic, version, term, voted_for)}')
PY
  echo 'PASS: short write was observed and complete hardstate permitted the vote.'
  exit 0
fi

if [[ $rc == 0 ]]; then
  [[ $result =~ ^[0-9]+\ 0$ ]] || { echo 'FAIL: a vote was granted after hardstate I/O failure.' >&2; exit 1; }
else
  grep -Eiq 'hardstate|pg_raft|input.output|I/O' "$err" || {
    echo 'FAIL: SQL failed for an unrelated or unrecognized reason.' >&2; cat "$err" >&2; exit 1;
  }
fi
[[ $(q 'SELECT 1') == 1 ]] || { echo 'FAIL: node is not responding to an unrelated query.' >&2; exit 1; }
rm -f -- "$root/active"

state=$(q "SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $state == hardstate_error ]] || { echo "FAIL: group did not expose sticky hardstate_error: $state" >&2; exit 1; }
[[ $(q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])") == f ]] || {
  echo 'FAIL: group_create_internal reported success after hardstate failure.' >&2; exit 1;
}
[[ $(q "SELECT partdist.pg_raft_group_campaign($gid)") == f ]] || {
  echo 'FAIL: group_campaign reported success after hardstate failure.' >&2; exit 1;
}

# Failure is sticky for the in-memory group, even after the I/O fault clears.
later=$((next+1))
for rpc in "RV $later 3 9223372036854775807 9223372036854775807 $gid" "AE $later 3 0 0 $gid"; do
  response=$(q "SELECT partdist.pg_raft_rpc('$rpc')") || {
    echo 'FAIL: retry could not be classified; inspect node logs.' >&2; exit 1;
  }
  [[ $response =~ ^[0-9]+\ 0$ ]] || { echo "FAIL: RPC acknowledged after failure: $rpc => $response" >&2; exit 1; }
done

# A poisoned group must not fence a different independent group. Each q() is
# a new client backend, so this also exercises shared rather than local state.
other=$((gid+10000))
[[ $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$other") == 0 &&
   ! -e $root/node2/pg_raft_hardstate.$other ]] || { echo 'Other-group test id is already in use.' >&2; exit 2; }
if [[ ${SHARDPG_TEST_PRESEED_NEW_GROUP:-} == 1 ]]; then
  python3 /source/pg-raft-src/test/fixture_seed_hardstate.py 2 "$other"
fi
[[ $(q "SELECT partdist.pg_raft_group_create_internal($other,ARRAY[2,3])") == t ]] || {
  echo 'FAIL: could not create an independent data group for the test.' >&2; exit 1;
}
other_response=$(q "SELECT partdist.pg_raft_rpc('RV 100 3 9223372036854775807 9223372036854775807 $other')")
[[ $other_response =~ ^[0-9]+\ 1$ ]] || { echo "FAIL: independent group could not vote: $other_response" >&2; exit 1; }
echo 'PASS: fault hit, create/campaign rejected, later vote/heartbeat fenced across backends, independent group still voted.'
