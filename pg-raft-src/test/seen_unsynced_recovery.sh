#!/usr/bin/env bash
# Reproduce a marker fsync failure on a legacy hardstate and verify that a
# restart re-syncs any previously visible marker before trusting it. Run once
# with SECOND_MODE=fsync and once with SECOND_MODE=dir_fsync_existing.
# Current vulnerable implementations exit 1 as KNOWN DEFECT, not PASS.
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
second=${SECOND_MODE:?Set SECOND_MODE to fsync or dir_fsync_existing}
[[ $gid =~ ^[1-9][0-9]{0,12}$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
case $second in fsync|dir_fsync_existing) ;; *) echo 'Invalid SECOND_MODE.' >&2; exit 2;; esac
[[ ! -e $root/active && ! -e $root/hit ]] || { echo 'Archive old fault markers first.' >&2; exit 2; }
seen=$root/node2/pg_raft_seen.$gid
hardstate=$root/node2/pg_raft_hardstate.$gid
backup=$root/unsynced-seen-$gid.original
[[ ! -e $seen && ! -e $hardstate && ! -e $backup ]] || { echo 'Test group files already exist.' >&2; exit 2; }
q() {
  timeout 30 "$bin/psql" -X -w -h 127.0.0.1 -p 18533 -U postgres -d postgres \
    -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -qAt -c "$1"
}
[[ $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$gid") == 0 ]] || { echo 'Test group already in memory.' >&2; exit 2; }
[[ $(q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])") == t ]] || exit 1
vote=$(q "SELECT partdist.pg_raft_rpc('RV 100 3 9223372036854775807 9223372036854775807 $gid')")
[[ $vote == '100 1' && -f $seen && -f $hardstate ]] || { echo "Could not seed real vote/marker: $vote" >&2; exit 1; }
hs_before=$(sha256sum "$hardstate" | cut -d ' ' -f1)
env -u FAULT_NODE -u FAULT_MODE -u FAULT_GROUP -u FAULT_KIND bash "$cluster" stop-node 2
mv -- "$seen" "$backup" # simulate a valid old deployment with no marker
python3 - "$root/node2" <<'PY'
import os, sys
fd = os.open(sys.argv[1], os.O_RDONLY | os.O_DIRECTORY)
try: os.fsync(fd)
finally: os.close(fd)
PY
FAULT_NODE=2 FAULT_KIND=seen FAULT_MODE=fsync FAULT_GROUP="$gid" bash "$cluster" start-node 2
touch "$root/active"
trap 'rm -f -- "$root/active"' EXIT
out=$root/unsynced-seen-$gid-first.out
err=$root/unsynced-seen-$gid-first.err
set +e
q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])" > "$out" 2> "$err"
rc=$?
set -e
[[ $rc != 124 && -f $root/hit ]] && grep -q '^fsync pid=' "$root/hit" || { echo 'FAIL: first marker fsync fault did not hit.' >&2; exit 1; }
if [[ $rc == 0 ]]; then [[ $(cat "$out") == f ]] || { echo 'FAIL: first failed fsync reported group success.' >&2; exit 1; }
else grep -Eiq 'seen|hardstate|pg_raft|input.output|I/O' "$err" || { echo 'FAIL: unrelated first SQL error.' >&2; exit 1; }; fi
[[ -f $seen && -f $hardstate && $(sha256sum "$hardstate" | cut -d ' ' -f1) == "$hs_before" ]] || {
  echo 'FAIL: expected visible marker and unchanged legacy hardstate after first fault.' >&2; exit 1;
}
rm -f -- "$root/active"
mv -- "$root/hit" "$root/unsynced-seen-$gid-first.hit"
env -u FAULT_NODE -u FAULT_MODE -u FAULT_GROUP -u FAULT_KIND bash "$cluster" stop-node 2
FAULT_NODE=2 FAULT_KIND=seen FAULT_MODE="$second" FAULT_GROUP="$gid" bash "$cluster" start-node 2
touch "$root/active"
out=$root/unsynced-seen-$gid-second.out
err=$root/unsynced-seen-$gid-second.err
set +e
q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])" > "$out" 2> "$err"
rc=$?
set -e
[[ $rc != 124 ]] || { echo 'FAIL: second group creation timed out.' >&2; exit 1; }
result=$(cat "$out")
hit=no; [[ -f $root/hit ]] && hit=yes
echo "second_mode=$second create_exit=$rc result=$result fault_hit=$hit"
if [[ $rc == 0 && $result == t && $hit == no ]]; then
  echo 'KNOWN DEFECT: marker accepted after prior fsync failure without the attempted re-sync being hit.' >&2
  exit 1
fi
[[ $hit == yes ]] && grep -q "^$second pid=" "$root/hit" || { echo 'FAIL: second marker re-sync fault was not hit.' >&2; exit 1; }
if [[ $rc == 0 ]]; then [[ $result == f ]] || { echo 'FAIL: group accepted after second marker sync failure.' >&2; exit 1; }
else grep -Eiq 'seen|hardstate|pg_raft|input.output|I/O' "$err" || { echo 'FAIL: unrelated second SQL error.' >&2; exit 1; }; fi
rm -f -- "$root/active"
state=$(q "SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $state == hardstate_error ]] || { echo "FAIL: group not fenced: $state" >&2; exit 1; }
vote=$(q "SELECT partdist.pg_raft_rpc('RV 101 2 9223372036854775807 9223372036854775807 $gid')")
[[ $vote =~ ^[0-9]+\ 0$ ]] || { echo "FAIL: vote granted after marker sync failure: $vote" >&2; exit 1; }
[[ $(sha256sum "$hardstate" | cut -d ' ' -f1) == "$hs_before" ]] || { echo 'FAIL: hardstate evidence changed.' >&2; exit 1; }
echo "PASS: restart retried marker $second, fault hit, and group remained fenced."
