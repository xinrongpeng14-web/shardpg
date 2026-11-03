#!/usr/bin/env bash
# A fresh group creates seen successfully but fails to synchronize its first
# hardstate. After restart, inject another error into the re-sync of the still
# visible hardstate; recovery must not accept the group. This does not prove
# power-loss behavior or fix missing legacy marker/HS simultaneously.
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
first=${FIRST_MODE:?Set FIRST_MODE to fsync or dir_fsync}
second=${SECOND_MODE:?Set SECOND_MODE to fsync or dir_fsync_existing}
[[ $gid =~ ^[1-9][0-9]{0,12}$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
case $first in fsync|dir_fsync) ;; *) echo 'Invalid FIRST_MODE.' >&2; exit 2;; esac
case $second in fsync|dir_fsync_existing) ;; *) echo 'Invalid SECOND_MODE.' >&2; exit 2;; esac
[[ ! -e $root/active && ! -e $root/hit ]] || { echo 'Archive old fault markers first.' >&2; exit 2; }
seen=$root/node2/pg_raft_seen.$gid
hardstate=$root/node2/pg_raft_hardstate.$gid
[[ ! -e $seen && ! -e $hardstate ]] || { echo 'Test group files exist.' >&2; exit 2; }
q() {
  timeout 30 "$bin/psql" -X -w -h 127.0.0.1 -p 18533 -U postgres -d postgres \
    -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -qAt -c "$1"
}
[[ $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$gid") == 0 ]] || { echo 'Group already in memory.' >&2; exit 2; }
env -u FAULT_NODE -u FAULT_MODE -u FAULT_GROUP -u FAULT_KIND bash "$cluster" stop-node 2
FAULT_NODE=2 FAULT_KIND=hardstate FAULT_MODE="$first" FAULT_GROUP="$gid" bash "$cluster" start-node 2
touch "$root/active"
trap 'rm -f -- "$root/active"' EXIT
out=$root/initial-hs-$gid-first.out
err=$root/initial-hs-$gid-first.err
set +e
q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])" > "$out" 2> "$err"
rc=$?
set -e
[[ $rc != 124 && -f $root/hit ]] && grep -q "^$first pid=" "$root/hit" || { echo 'FAIL: first hardstate sync fault did not hit.' >&2; exit 1; }
if [[ $rc == 0 ]]; then [[ $(cat "$out") == f ]] || { echo 'FAIL: first sync failure reported group success.' >&2; exit 1; }
else grep -Eiq 'seen|hardstate|pg_raft|input.output|I/O' "$err" || { echo 'FAIL: unrelated first SQL error.' >&2; exit 1; }; fi
[[ -f $seen && -f $hardstate && $(stat -c %s "$hardstate") == 56 ]] || {
  echo 'FAIL: expected complete but not confirmed durable initial hardstate plus marker.' >&2; exit 1;
}
hs_before=$(sha256sum "$hardstate" | cut -d ' ' -f1)
seen_before=$(sha256sum "$seen" | cut -d ' ' -f1)
rm -f -- "$root/active"
mv -- "$root/hit" "$root/initial-hs-$gid-first.hit"
env -u FAULT_NODE -u FAULT_MODE -u FAULT_GROUP -u FAULT_KIND bash "$cluster" stop-node 2
FAULT_NODE=2 FAULT_KIND=hardstate FAULT_MODE="$second" FAULT_GROUP="$gid" bash "$cluster" start-node 2
touch "$root/active"
out=$root/initial-hs-$gid-second.out
err=$root/initial-hs-$gid-second.err
set +e
q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])" > "$out" 2> "$err"
rc=$?
set -e
[[ $rc != 124 ]] || { echo 'FAIL: second group creation timed out.' >&2; exit 1; }
result=$(cat "$out")
hit=no; [[ -f $root/hit ]] && hit=yes
echo "first_mode=$first second_mode=$second create_exit=$rc result=$result fault_hit=$hit"
if [[ $rc == 0 && $result == t && $hit == no ]]; then
  echo 'KNOWN DEFECT: initial hardstate accepted after prior sync failure without the attempted re-sync being hit.' >&2
  exit 1
fi
[[ $hit == yes ]] && grep -q "^$second pid=" "$root/hit" || { echo 'FAIL: hardstate re-sync fault was not hit.' >&2; exit 1; }
if [[ $rc == 0 ]]; then [[ $result == f ]] || { echo 'FAIL: group accepted after second hardstate sync failure.' >&2; exit 1; }
else grep -Eiq 'seen|hardstate|pg_raft|input.output|I/O' "$err" || { echo 'FAIL: unrelated second SQL error.' >&2; exit 1; }; fi
rm -f -- "$root/active"
state=$(q "SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $state == hardstate_error ]] || { echo "FAIL: group not fenced: $state" >&2; exit 1; }
vote=$(q "SELECT partdist.pg_raft_rpc('RV 100 2 9223372036854775807 9223372036854775807 $gid')")
[[ $vote =~ ^[0-9]+\ 0$ ]] || { echo "FAIL: vote granted after initial hardstate sync failure: $vote" >&2; exit 1; }
[[ $(sha256sum "$hardstate" | cut -d ' ' -f1) == "$hs_before" && $(sha256sum "$seen" | cut -d ' ' -f1) == "$seen_before" ]] || {
  echo 'FAIL: initial hardstate or marker evidence changed.' >&2; exit 1;
}
echo "PASS: first $first failure, restart and second $second failure kept the group fenced."
