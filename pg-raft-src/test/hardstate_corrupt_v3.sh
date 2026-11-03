#!/usr/bin/env bash
# Exercise corrupt but length-correct v3 state after a genuine persisted vote.
# This creates and damages only a fresh group inside fault_cluster.sh's node2.
# Does not test missing files, checksums, power loss, or complete Raft safety.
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
scenario=${SCENARIO:?Set SCENARIO to base_over_commit, applied_over_commit, base_term_future or base_zero_term_nonzero}
[[ $gid =~ ^[1-9][0-9]{0,12}$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
case $scenario in base_over_commit|applied_over_commit|base_term_future|base_zero_term_nonzero) ;;
  *) echo 'Invalid SCENARIO.' >&2; exit 2;;
esac
[[ ! -e $root/active ]] || { echo 'Fault trigger must be absent.' >&2; exit 2; }
path=$root/node2/pg_raft_hardstate.$gid
backup=$root/corrupt-v3-$scenario-$gid.original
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
backup.write_bytes(data)
corrupt = bytearray(data)
if scenario == 'base_over_commit':
    struct.pack_into('=q', corrupt, 40, 1)  # base_index > commit and applied
    struct.pack_into('=q', corrupt, 48, 1)
elif scenario == 'applied_over_commit':
    struct.pack_into('=q', corrupt, 32, 1)  # last_applied > commit
elif scenario == 'base_term_future':
    for offset in (24, 32, 40):
        struct.pack_into('=q', corrupt, offset, 1)  # commit=applied=base
    struct.pack_into('=q', corrupt, 48, expected_term + 1)
elif scenario == 'base_zero_term_nonzero':
    struct.pack_into('=q', corrupt, 48, 1)
with path.open('wb') as f:
    f.write(corrupt)
    f.flush()
    os.fsync(f.fileno())
print(f'Prepared corrupt v3 relationship {scenario}; original preserved at {backup}.')
PY
before=$(sha256sum "$path" | cut -d ' ' -f1)
env -u FAULT_NODE -u FAULT_MODE -u FAULT_GROUP bash "$cluster" start-node 2
out=$root/corrupt-v3-$scenario-$gid-create.out
err=$root/corrupt-v3-$scenario-$gid-create.err
set +e
q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])" > "$out" 2> "$err"
rc=$?
set -e
[[ $rc != 124 ]] || { echo 'FAIL: group recreation timed out.' >&2; exit 1; }
if [[ $rc == 0 ]]; then
  result=$(cat "$out")
  [[ $result == f ]] || { echo "FAIL: corrupt v3 group creation returned success or unexpected result: $result" >&2; exit 1; }
else
  grep -Eiq 'hardstate|pg_raft|input.output|I/O' "$err" || {
    echo 'FAIL: group creation failed for an unrecognized reason.' >&2; cat "$err" >&2; exit 1;
  }
fi
state=$(q "SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $state == hardstate_error ]] || { echo "FAIL: corrupt $scenario state was not fenced: $state" >&2; exit 1; }
response=$(q "SELECT partdist.pg_raft_rpc('RV $((next+1)) 3 9223372036854775807 9223372036854775807 $gid')")
[[ $response =~ ^[0-9]+\ 0$ ]] || { echo "FAIL: node granted vote after corrupt restore: $response" >&2; exit 1; }
after=$(sha256sum "$path" | cut -d ' ' -f1)
[[ $before == "$after" ]] || { echo 'FAIL: corrupted evidence was unexpectedly overwritten.' >&2; exit 1; }
echo "PASS: corrupt v3 $scenario state fenced the group and denied a vote after restart."
