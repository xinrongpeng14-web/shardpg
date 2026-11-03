#!/usr/bin/env bash
# Check marker retention across drop/purge on the disposable fixture. Bulk
# reset is disabled and is covered separately by reset_no_side_effects.sh.
# These operations are destructive within the selected test group only.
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
scenario=${SCENARIO:?Set SCENARIO to drop or purge}
[[ $gid =~ ^[1-9][0-9]{0,12}$ ]] || { echo 'Invalid FAULT_GROUP.' >&2; exit 2; }
case $scenario in drop|purge) ;; *) echo 'Invalid SCENARIO; reset is disabled.' >&2; exit 2;; esac
[[ ! -e $root/active ]] || { echo 'Fault trigger must be absent.' >&2; exit 2; }
node=2; port=18533
seen=$root/node$node/pg_raft_seen.$gid
hardstate=$root/node$node/pg_raft_hardstate.$gid
backup=$root/seen-$scenario-$gid.hardstate-original
[[ ! -e $seen && ! -e $hardstate && ! -e $backup ]] || { echo 'Test group path already exists.' >&2; exit 2; }
q() {
  timeout 30 "$bin/psql" -X -w -h 127.0.0.1 -p "$port" -U postgres -d postgres \
    -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -qAt -c "$1"
}
[[ $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$gid") == 0 ]] || { echo 'Group exists in memory.' >&2; exit 2; }
[[ $(q "SELECT partdist.pg_raft_group_create($gid,ARRAY[2,3])") == t ]] || { echo 'Could not create test group.' >&2; exit 1; }
[[ -f $seen ]] || { echo 'FAIL: group creation did not create a marker.' >&2; exit 1; }
seen_before=$(sha256sum "$seen" | cut -d ' ' -f1)
term=$(q "SELECT current_term FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $term =~ ^[0-9]+$ ]] || exit 1
vote=$(q "SELECT partdist.pg_raft_rpc('RV $((term+100)) 3 9223372036854775807 9223372036854775807 $gid')")
[[ $vote =~ ^[0-9]+\ 1$ && -f $hardstate ]] || { echo "Could not seed hardstate: $vote" >&2; exit 1; }
cp -- "$hardstate" "$backup"
case $scenario in
  drop)
    [[ $(q "SELECT partdist.pg_raft_group_drop($gid)") == t ]] || { echo 'FAIL: drop returned false.' >&2; exit 1; }
    ;;
  purge)
    [[ $(q "SELECT partdist.pg_raft_group_drop_internal($gid)") == t ]] || { echo 'FAIL: internal drop returned false.' >&2; exit 1; }
    [[ ! -e $hardstate ]] || { echo 'FAIL: drop did not remove test hardstate.' >&2; exit 1; }
    # Reintroduce only this test group's saved file to exercise actual purge.
    cp -n -- "$backup" "$hardstate"
    [[ $(q "SELECT partdist.pg_raft_hardstate_purge(ARRAY[$gid]::bigint[])") == 1 ]] || { echo 'FAIL: purge did not remove the test file.' >&2; exit 1; }
    ;;
esac
[[ -f $seen && ! -e $hardstate && $(sha256sum "$seen" | cut -d ' ' -f1) == "$seen_before" ]] || {
  echo 'FAIL: marker was deleted/changed or hardstate remained.' >&2; exit 1;
}
[[ $(q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])") == f ]] || {
  echo 'FAIL: same group ID was reinitialized despite its retained marker.' >&2; exit 1;
}
state=$(q "SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $state == hardstate_error && ! -e $hardstate ]] || { echo "FAIL: reuse not fenced: state=$state" >&2; exit 1; }
echo "PASS: $scenario retained marker and fenced same-ID recreation with no hardstate."
