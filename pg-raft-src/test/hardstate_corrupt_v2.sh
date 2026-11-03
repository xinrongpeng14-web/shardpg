#!/usr/bin/env bash
# Test fail-closed recovery of an EXISTING v2 hardstate truncated in the
# last_applied field. This deliberately corrupts only a freshly created group
# in fault_cluster.sh's disposable node 2; it does not test missing files,
# power loss, or complete Raft recovery.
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
[[ $gid =~ ^[1-9][0-9]{0,12}$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
[[ ! -e $root/active ]] || { echo 'Fault trigger must be absent.' >&2; exit 2; }
path=$root/node2/pg_raft_hardstate.$gid
backup=$root/corrupt-v2-$gid.original
[[ ! -e $path && ! -e $backup ]] || { echo 'Test group or backup already exists.' >&2; exit 2; }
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
env -u FAULT_NODE -u FAULT_MODE -u FAULT_GROUP bash "$cluster" stop-node 2
python3 - "$path" "$backup" "$next" <<'PY'
import os, pathlib, struct, sys
path, backup, expected_term = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), int(sys.argv[3])
data = path.read_bytes()
if len(data) != 56:
    raise SystemExit(f'FAIL: seed hardstate is {len(data)} bytes, expected v3 size 56')
magic, version, term, vote = struct.unpack_from('=IIqi', data)
if (magic, version, term, vote) != (0x52484654, 3, expected_term, 3):
    raise SystemExit(f'FAIL: seed vote was not durable: {(magic, version, term, vote)}')
backup.write_bytes(data)
truncated = bytearray(data[:36])
struct.pack_into('=I', truncated, 4, 2)
with path.open('wb') as f:
    f.write(truncated)
    f.flush()
    os.fsync(f.fileno())
print('Created 36-byte version-2 file with partial last_applied; original saved separately.')
PY
env -u FAULT_NODE -u FAULT_MODE -u FAULT_GROUP bash "$cluster" start-node 2
out=$root/corrupt-v2-$gid-create.out
err=$root/corrupt-v2-$gid-create.err
set +e
q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])" > "$out" 2> "$err"
rc=$?
set -e
[[ $rc != 124 ]] || { echo 'FAIL: group recreation timed out.' >&2; exit 1; }
if [[ $rc == 0 ]]; then
  result=$(cat "$out")
  [[ $result == f ]] || { echo "FAIL: corrupt v2 group creation returned success or unexpected result: $result" >&2; exit 1; }
else
  grep -Eiq 'hardstate|pg_raft|input.output|I/O' "$err" || {
    echo 'FAIL: group creation failed for an unrecognized reason.' >&2; cat "$err" >&2; exit 1;
  }
fi
state=$(q "SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $state == hardstate_error ]] || {
  echo "FAIL: truncated v2 state was not fenced: $state" >&2; exit 1;
}
response=$(q "SELECT partdist.pg_raft_rpc('RV $((next+1)) 3 9223372036854775807 9223372036854775807 $gid')")
[[ $response =~ ^[0-9]+\ 0$ ]] || { echo "FAIL: node granted vote after corrupt restore: $response" >&2; exit 1; }
[[ $(stat -c %s "$path") == 36 ]] || { echo 'FAIL: corrupt state was unexpectedly overwritten.' >&2; exit 1; }
echo 'PASS: truncated existing v2 hardstate fenced group and denied a vote after restart.'
