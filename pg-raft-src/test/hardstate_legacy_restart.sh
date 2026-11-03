#!/usr/bin/env bash
# Restore a real durable vote from complete v1/v2/v3 hardstate, or
# demonstrate the known missing-file ambiguity. Only use fault_cluster.sh's
# disposable node 2. SCENARIO=missing may exit 1 for the expected safety bug;
# that is deliberately NOT marked as a passing test.
# SHARDPG_TEST_LEGACY_WITHOUT_SEEN=1 moves a valid marker aside while the node
# is stopped and then requires enrollment from the intact legacy hardstate.
# SHARDPG_TEST_REQUIRE_SEEN=1 verifies a marker before the missing-file test.
# SCENARIO=missing_both removes both files after a genuine durable vote, to
# demonstrate the distinct whole-history-loss limitation of a local marker.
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
scenario=${SCENARIO:?Set SCENARIO to v1, v2, v3, missing or missing_both}
[[ $gid =~ ^[1-9][0-9]{0,12}$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
case $scenario in v1|v2|v3|missing|missing_both) ;; *) echo 'Invalid SCENARIO.' >&2; exit 2;; esac
[[ ! -e $root/active ]] || { echo 'Fault trigger must be absent.' >&2; exit 2; }
path=$root/node2/pg_raft_hardstate.$gid
backup=$root/legacy-$scenario-$gid.original
seen=$root/node2/pg_raft_seen.$gid
seen_backup=$root/legacy-$scenario-$gid.seen-original
[[ ! -e $path && ! -e $backup ]] || { echo 'Test group or backup already exists.' >&2; exit 2; }
if [[ ${SHARDPG_TEST_LEGACY_WITHOUT_SEEN:-} == 1 && ($scenario == missing* || -e $seen_backup) ]]; then
  echo 'Legacy migration requires v1/v2/v3 and a fresh marker backup path.' >&2; exit 2
fi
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
if [[ ${SHARDPG_TEST_REQUIRE_SEEN:-} == 1 || ${SHARDPG_TEST_LEGACY_WITHOUT_SEEN:-} == 1 || $scenario == missing_both ]]; then
  [[ -f $seen && ! -L $seen ]] || { echo 'FAIL: seeded group has no marker pathname.' >&2; exit 1; }
fi
env -u FAULT_NODE -u FAULT_MODE -u FAULT_GROUP bash "$cluster" stop-node 2
if [[ ${SHARDPG_TEST_LEGACY_WITHOUT_SEEN:-} == 1 || $scenario == missing_both ]]; then
  [[ ! -e $seen_backup ]] || { echo 'Marker backup already exists.' >&2; exit 2; }
  mv -- "$seen" "$seen_backup"
  python3 - "$root/node2" <<'PY'
import os, sys
fd = os.open(sys.argv[1], os.O_RDONLY | os.O_DIRECTORY)
try: os.fsync(fd)
finally: os.close(fd)
PY
  echo "Saved marker at $seen_backup while node2 is stopped."
fi
python3 - "$path" "$backup" "$next" "$scenario" <<'PY'
import os, pathlib, struct, sys
path, backup = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
expected_term, scenario = int(sys.argv[3]), sys.argv[4]
data = path.read_bytes()
if len(data) != 56:
    raise SystemExit(f'FAIL: seed hardstate is {len(data)} bytes, expected v3 size 56')
magic, version, term, vote = struct.unpack_from('=IIqi', data)
if (magic, version, term, vote) != (0x52484654, 3, expected_term, 3):
    raise SystemExit(f'FAIL: seed vote was not durable: {(magic, version, term, vote)}')
if scenario in ('missing', 'missing_both'):
    os.rename(path, backup)  # preserve the exact original in the test directory
    dfd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
    try: os.fsync(dfd)
    finally: os.close(dfd)
    if path.exists():
        raise SystemExit('FAIL: test path still exists after rename')
    print(f'Preserved original vote state at {backup}; original group path is absent.')
else:
    backup.write_bytes(data)
    nbytes = {'v1': 32, 'v2': 40, 'v3': 56}[scenario]
    legacy = bytearray(data[:nbytes])
    struct.pack_into('=I', legacy, 4, {'v1': 1, 'v2': 2, 'v3': 3}[scenario])
    with path.open('wb') as f:
        f.write(legacy)
        f.flush()
        os.fsync(f.fileno())
    print(f'Prepared complete {scenario} state with {nbytes} bytes; v3 original preserved.')
PY
env -u FAULT_NODE -u FAULT_MODE -u FAULT_GROUP bash "$cluster" start-node 2
create_out=$root/legacy-$scenario-$gid-create.out
create_err=$root/legacy-$scenario-$gid-create.err
set +e
q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])" > "$create_out" 2> "$create_err"
create_rc=$?
set -e
[[ $create_rc != 124 ]] || { echo 'FAIL: group recreation timed out.' >&2; exit 1; }
created=$(cat "$create_out")
create_denied=0
if [[ $create_rc != 0 ]]; then
  [[ $scenario == missing* ]] && grep -Eiq 'hardstate|pg_raft|input.output|I/O' "$create_err" || {
    echo 'FAIL: group recreation returned an unexpected error.' >&2; cat "$create_err" >&2; exit 1;
  }
  create_denied=1
elif [[ $created == f && $scenario == missing* ]]; then
  create_denied=1
elif [[ $created != t ]]; then
  echo "FAIL: group recreation returned unexpected result $created." >&2; exit 1
fi
restored=$(q "SELECT state||':'||current_term FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
echo "scenario=$scenario seed_term=$next restored=$restored"
if [[ ${SHARDPG_TEST_LEGACY_WITHOUT_SEEN:-} == 1 ]]; then
  [[ -f $seen && ! -L $seen ]] || { echo 'FAIL: valid legacy hardstate was not enrolled with a marker.' >&2; exit 1; }
  echo 'PASS: valid historical hardstate caused a marker to be created.'
fi
if [[ $scenario != missing* && $restored != *":$next" ]]; then
  echo 'FAIL: complete historical state did not restore the original term.' >&2; exit 1
fi
if [[ $create_denied == 1 ]]; then
  [[ -z $restored || $restored == hardstate_error:* ]] || {
    echo "FAIL: rejected missing-state group exposes an unfenced state: $restored" >&2; exit 1;
  }
  set +e
  q "SELECT partdist.pg_raft_rpc('RV $next 2 9223372036854775807 9223372036854775807 $gid')" > "$root/legacy-$scenario-$gid-rpc.out" 2> "$root/legacy-$scenario-$gid-rpc.err"
  rpc_rc=$?
  set -e
  [[ $rpc_rc != 124 ]] || { echo 'FAIL: missing-state RV timed out.' >&2; exit 1; }
  if [[ $rpc_rc == 0 ]]; then
    rpc_response=$(cat "$root/legacy-$scenario-$gid-rpc.out")
    [[ $rpc_response =~ ^[0-9]+\ 0$ ]] || { echo "FAIL: rejected group granted RV: $rpc_response" >&2; exit 1; }
  else
    grep -Eiq 'hardstate|pg_raft|input.output|I/O' "$root/legacy-$scenario-$gid-rpc.err" || {
      echo 'FAIL: missing-state RV had an unrecognized error.' >&2; exit 1;
    }
  fi
  [[ $(q 'SELECT 1') == 1 && -s $backup ]] || { echo 'FAIL: node unavailable or vote evidence missing.' >&2; exit 1; }
  echo 'PASS: missing-state group creation was fenced and it could not grant a second vote.'
  exit 0
fi
prevote=$(q "SELECT partdist.pg_raft_rpc('PV $((next+1)) 2 9223372036854775807 9223372036854775807 $gid')")
[[ $prevote =~ ^[0-9]+\ 1$ ]] || {
  echo "INCONCLUSIVE: pre-vote was not eligible: $prevote" >&2; exit 2;
}
second=$(q "SELECT partdist.pg_raft_rpc('RV $next 2 9223372036854775807 9223372036854775807 $gid')")
echo "same_term_second_candidate=$second"
if [[ $scenario == missing* && $second =~ ^[0-9]+\ 1$ ]]; then
  echo "KNOWN DEFECT: $scenario state was treated as new and a different candidate received a second vote in the same term." >&2
  exit 1
fi
[[ $second == "$next 0" ]] || { echo 'FAIL: recovered vote did not fence a different candidate.' >&2; exit 1; }
if [[ $scenario == missing* ]]; then
  echo 'PASS: existing missing state refused a second vote in this scenario.'
else
  # A legitimate later term must persist successfully too; v1/v2 input should
  # be upgraded to a complete v3 file only after the trusted old state read.
  later=$((next+1))
  later_response=$(q "SELECT partdist.pg_raft_rpc('RV $later 2 9223372036854775807 9223372036854775807 $gid')")
  [[ $later_response == "$later 1" ]] || { echo "FAIL: valid $scenario state could not vote in a later term: $later_response" >&2; exit 1; }
  python3 - "$path" "$later" <<'PY'
import pathlib, struct, sys
raw = pathlib.Path(sys.argv[1]).read_bytes()
if len(raw) != 56:
    raise SystemExit(f'FAIL: upgraded hardstate has {len(raw)} bytes, expected v3 size 56')
state = struct.unpack_from('=IIqi', raw)
if state != (0x52484654, 3, int(sys.argv[2]), 2):
    raise SystemExit(f'FAIL: incorrect upgraded hardstate: {state}')
PY
  echo "PASS: complete $scenario restored term/vote, rejected duplicate same-term vote and upgraded a later vote to v3."
fi
