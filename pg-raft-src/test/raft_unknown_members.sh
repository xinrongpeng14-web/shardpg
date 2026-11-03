#!/usr/bin/env bash
# Real C/Raft checks on a disposable node only; these intentionally create
# unregistered groups and vote history. Never point this at a real cluster.
set -euo pipefail
[[ ${SHARDPG_TEST_ISOLATED:-} == 1 ]] || { echo 'A disposable cluster is required' >&2; exit 2; }
: "${PGHOST:?Set the disposable host}" "${PGPORT:?Set the disposable port}"
: "${RAFT_TEST_MEMBERS:?Set two comma-separated non-coordinator node IDs}"
[[ $RAFT_TEST_MEMBERS =~ ^[1-9][0-9]*,[1-9][0-9]*$ ]] || exit 2
PSQL=${PSQL:-psql}
q() { "$PSQL" -X -w -qAt -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -d "${PGDATABASE:-postgres}" -c "$1"; }
fresh=1999901
clean=1999902
voted=1999903
self=$(q 'SHOW pg_raft.node_id')
[[ $self =~ ^[1-9][0-9]*$ ]] || exit 2
[[ $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id IN ($fresh,$clean,$voted)") == 0 ]] || { echo 'Test group already exists' >&2; exit 2; }
[[ $(q "SELECT count(*) FROM partdist.partition_map WHERE partition_id::bigint IN ($fresh,$clean,$voted)") == 0 ]] || { echo 'Test partition already exists' >&2; exit 2; }
[[ $(q "SELECT partdist.pg_raft_group_create_internal($fresh,ARRAY[$RAFT_TEST_MEMBERS])") == t ]]
[[ $(q "SELECT partdist.pg_raft_group_create_internal($fresh,ARRAY[$RAFT_TEST_MEMBERS])") == t ]]
echo 'PASS new group and identical re-registration'

# A pre-vote creates an empty group without changing its term. A request-vote
# then creates a separate group with actual vote/term history.
q "SELECT partdist.pg_raft_rpc('PV 1 $self 0 0 $clean')" >/dev/null
[[ $(q "SELECT cluster_size FROM partdist.pg_raft_group_status() WHERE group_id=$clean") == 0 ]]
q "SELECT partdist.pg_raft_rpc('RV 1 $self 0 0 $voted')" >/dev/null
[[ $(q "SELECT current_term FROM partdist.pg_raft_group_status() WHERE group_id=$voted") == 1 ]]
for gid in "$clean" "$voted"; do
    rc=0
    out=$(q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[$RAFT_TEST_MEMBERS])" 2>&1) || rc=$?
    [[ $rc != 0 && $out == *'cannot replace members of existing group'* ]] || { printf 'FAIL group %s: %s\n' "$gid" "$out" >&2; exit 1; }
    [[ $(q "SELECT cluster_size FROM partdist.pg_raft_group_status() WHERE group_id=$gid") == 0 ]] || { echo 'FAIL unknown membership changed' >&2; exit 1; }
done
echo 'PASS pristine hearsay and voted unknown groups reject explicit voters'
