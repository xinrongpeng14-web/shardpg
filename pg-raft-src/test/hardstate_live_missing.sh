#!/usr/bin/env bash
# Test removal of an existing hardstate while its group remains alive.
# SCENARIO=unchanged repeats the same vote; SCENARIO=changed advances term and
# changes the vote. The latter is a known uncovered path in the current code:
# if it silently recreates the missing file and grants, this script exits 1
# as KNOWN GAP, not PASS. Deliberately operates only on the disposable fixture.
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
scenario=${SCENARIO:?Set SCENARIO to unchanged or changed}
[[ $gid =~ ^[1-9][0-9]{0,12}$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
case $scenario in unchanged|changed) ;; *) echo 'Invalid SCENARIO.' >&2; exit 2;; esac
[[ ! -e $root/active ]] || { echo 'Fault trigger must be absent.' >&2; exit 2; }
path=$root/node2/pg_raft_hardstate.$gid
backup=$root/live-missing-$scenario-$gid.original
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
python3 - "$path" "$backup" "$next" <<'PY'
import os, pathlib, struct, sys
path, backup = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2])
data = path.read_bytes()
if len(data) != 56:
    raise SystemExit(f'FAIL: seed hardstate length {len(data)}')
state = struct.unpack_from('=IIqi', data)
if state != (0x52484654, 3, int(sys.argv[3]), 3):
    raise SystemExit(f'FAIL: seed vote not durable: {state}')
os.rename(path, backup)
fd = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY)
try: os.fsync(fd)
finally: os.close(fd)
if path.exists():
    raise SystemExit('FAIL: source path was not removed')
print(f'Preserved real vote state at {backup}; original pathname is absent.')
PY
if [[ $scenario == unchanged ]]; then request_term=$next; candidate=3; else request_term=$((next+1)); candidate=2; fi
out=$root/live-missing-$scenario-$gid.out
err=$root/live-missing-$scenario-$gid.err
set +e
q "SELECT partdist.pg_raft_rpc('RV $request_term $candidate 9223372036854775807 9223372036854775807 $gid')" > "$out" 2> "$err"
rc=$?
set -e
[[ $rc != 124 ]] || { echo 'FAIL: RequestVote timed out.' >&2; exit 1; }
result=$(cat "$out")
state=$(q "SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
exists=no; [[ -e $path ]] && exists=yes
printf 'scenario=%s exit=%s reply=%s state=%s path_recreated=%s\n' "$scenario" "$rc" "$result" "$state" "$exists"
if [[ $scenario == changed && $rc == 0 && $result =~ ^[0-9]+\ 1$ && $exists == yes ]]; then
  echo 'KNOWN GAP: changed state silently recreated a vanished existing hardstate and granted a vote.' >&2
  exit 1
fi
if [[ $rc == 0 ]]; then
  [[ $result =~ ^[0-9]+\ 0$ ]] || { echo 'FAIL: vote not rejected.' >&2; exit 1; }
else
  grep -Eiq 'hardstate|pg_raft|input.output|I/O' "$err" || { echo 'FAIL: unrelated SQL error.' >&2; cat "$err" >&2; exit 1; }
fi
[[ $state == hardstate_error && $exists == no ]] || {
  echo 'FAIL: vanished state was not fenced without replacement.' >&2; exit 1;
}
[[ $(q 'SELECT 1') == 1 && -s $backup ]] || { echo 'FAIL: node unavailable or evidence missing.' >&2; exit 1; }
echo "PASS: live missing hardstate fenced $scenario state without granting a vote."
