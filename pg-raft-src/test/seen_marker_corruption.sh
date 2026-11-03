#!/usr/bin/env bash
# Real marker corruption on a fresh disposable data group. A real vote is
# persisted first; marker is altered only while node2 is stopped. Existing
# hardstate remains untouched. A rejected group must not vote after restart.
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
scenario=${SCENARIO:?Set SCENARIO to truncated, wrong_group or bad_checksum}
[[ $gid =~ ^[1-9][0-9]{0,12}$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
case $scenario in truncated|wrong_group|bad_checksum) ;; *) echo 'Invalid SCENARIO.' >&2; exit 2;; esac
[[ ! -e $root/active ]] || { echo 'Fault trigger must be absent.' >&2; exit 2; }
seen=$root/node2/pg_raft_seen.$gid
hardstate=$root/node2/pg_raft_hardstate.$gid
backup=$root/seen-corrupt-$scenario-$gid.original
[[ ! -e $seen && ! -e $hardstate && ! -e $backup ]] || { echo 'Test path exists.' >&2; exit 2; }
q() {
  timeout 30 "$bin/psql" -X -w -h 127.0.0.1 -p 18533 -U postgres -d postgres \
    -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -qAt -c "$1"
}
[[ $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$gid") == 0 ]] || {
  echo 'Test group already exists in memory.' >&2; exit 2;
}
[[ $(q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])") == t ]] || exit 1
term=$(q "SELECT current_term FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $term =~ ^[0-9]+$ ]] || { echo 'Could not read initial term.' >&2; exit 1; }
next=$((term+100))
vote=$(q "SELECT partdist.pg_raft_rpc('RV $next 3 9223372036854775807 9223372036854775807 $gid')")
[[ $vote == "$next 1" && -f $seen && -f $hardstate ]] || { echo "Missing durable marker/vote: $vote" >&2; exit 1; }
hs_before=$(sha256sum "$hardstate" | cut -d ' ' -f1)
env -u FAULT_NODE -u FAULT_MODE -u FAULT_GROUP -u FAULT_KIND bash "$cluster" stop-node 2
python3 - "$seen" "$backup" "$gid" "$scenario" <<'PY'
import os, pathlib, struct, sys
path, backup, gid, scenario = pathlib.Path(sys.argv[1]), pathlib.Path(sys.argv[2]), int(sys.argv[3]), sys.argv[4]
data = bytearray(path.read_bytes())
if len(data) != 32 or struct.unpack_from('=q', data, 16)[0] != gid:
    raise SystemExit('FAIL: seed marker layout/group invalid')
backup.write_bytes(data)
if scenario == 'truncated': data = data[:16]
elif scenario == 'wrong_group': struct.pack_into('=q', data, 16, gid + 1)
else: data[24] ^= 1  # damage checksum, leave group id intact
with path.open('wb') as f:
    f.write(data)
    f.flush()
    os.fsync(f.fileno())
print(f'Prepared {scenario} marker corruption; original preserved at {backup}.')
PY
seen_before=$(sha256sum "$seen" | cut -d ' ' -f1)
env -u FAULT_NODE -u FAULT_MODE -u FAULT_GROUP -u FAULT_KIND bash "$cluster" start-node 2
out=$root/seen-corrupt-$scenario-$gid-create.out
err=$root/seen-corrupt-$scenario-$gid-create.err
set +e
q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])" > "$out" 2> "$err"
rc=$?
set -e
[[ $rc != 124 ]] || { echo 'FAIL: group creation timed out.' >&2; exit 1; }
if [[ $rc == 0 ]]; then
  [[ $(cat "$out") == f ]] || { echo 'FAIL: corrupt marker group creation reported success.' >&2; exit 1; }
else
  grep -Eiq 'seen|hardstate|pg_raft|input.output|I/O' "$err" || { echo 'FAIL: unrelated SQL error.' >&2; cat "$err" >&2; exit 1; }
fi
state=$(q "SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $state == hardstate_error ]] || { echo "FAIL: corrupt marker did not fence group: $state" >&2; exit 1; }
vote=$(q "SELECT partdist.pg_raft_rpc('RV $((next+1)) 2 9223372036854775807 9223372036854775807 $gid')")
[[ $vote =~ ^[0-9]+\ 0$ ]] || { echo "FAIL: vote granted after marker corruption: $vote" >&2; exit 1; }
[[ $(sha256sum "$seen" | cut -d ' ' -f1) == "$seen_before" && $(sha256sum "$hardstate" | cut -d ' ' -f1) == "$hs_before" ]] || {
  echo 'FAIL: damaged marker or existing hardstate was overwritten.' >&2; exit 1;
}
echo "PASS: $scenario marker fenced group creation and voting; evidence unchanged."
