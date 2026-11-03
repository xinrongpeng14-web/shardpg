#!/usr/bin/env bash
# A fresh group is created but never votes; restart without deleting either
# marker or hardstate. It must still be usable. On marker-only implementations
# a crash/restart can otherwise be mistaken for lost committed hardstate.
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
seen=$root/node2/pg_raft_seen.$gid
hardstate=$root/node2/pg_raft_hardstate.$gid
[[ ! -e $seen && ! -e $hardstate ]] || { echo 'Test group files already exist.' >&2; exit 2; }
q() {
  timeout 30 "$bin/psql" -X -w -h 127.0.0.1 -p 18533 -U postgres -d postgres \
    -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -qAt -c "$1"
}
[[ $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$gid") == 0 ]] || {
  echo 'Test group already exists in memory.' >&2; exit 2;
}
[[ $(q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])") == t ]] || { echo 'FAIL: first group creation failed.' >&2; exit 1; }
[[ -f $seen && ! -L $seen ]] || { echo 'FAIL: fresh group marker missing.' >&2; exit 1; }
seen_before=$(sha256sum "$seen" | cut -d ' ' -f1)
before=no; [[ -e $hardstate ]] && before=yes
echo "fresh_group_created=yes vote_issued=no hardstate_before_restart=$before"
env -u FAULT_NODE -u FAULT_MODE -u FAULT_GROUP -u FAULT_KIND bash "$cluster" stop-node 2
[[ -f $seen && $(sha256sum "$seen" | cut -d ' ' -f1) == "$seen_before" ]] || { echo 'FAIL: marker changed before restart.' >&2; exit 1; }
env -u FAULT_NODE -u FAULT_MODE -u FAULT_GROUP -u FAULT_KIND bash "$cluster" start-node 2
result=$(q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])")
state=$(q "SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
echo "after_restart_create=$result state=$state"
[[ $result == t && $state != hardstate_error ]] || {
  echo 'FAIL: an untouched fresh group was not usable after a normal restart.' >&2; exit 1;
}
vote=$(q "SELECT partdist.pg_raft_rpc('RV 100 3 9223372036854775807 9223372036854775807 $gid')")
[[ $vote == '100 1' && -s $hardstate ]] || { echo "FAIL: restarted group could not persist a vote: $vote" >&2; exit 1; }
echo 'PASS: untouched no-vote group restarted and persisted its first vote.'
