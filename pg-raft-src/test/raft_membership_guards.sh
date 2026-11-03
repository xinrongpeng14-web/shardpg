#!/usr/bin/env bash
# Run only against a disposable cluster and a disposable existing data group.
# The group must have a stable leader and at least two members.  An unfixed
# binary can actually remove the leader when exercising this test.
set -euo pipefail

[[ ${SHARDPG_TEST_ISOLATED:-} == 1 ]] || {
    echo 'Set SHARDPG_TEST_ISOLATED=1 only for a disposable test cluster.' >&2
    exit 2
}
: "${PGHOST:?Set PGHOST to the disposable leader host}"
: "${PGPORT:?Set PGPORT to the disposable leader port}"
: "${RAFT_TEST_GROUP:?Set RAFT_TEST_GROUP to a disposable data group}"
[[ $RAFT_TEST_GROUP =~ ^[1-9][0-9]*$ ]] || { echo 'Invalid RAFT_TEST_GROUP' >&2; exit 2; }
[[ $PGPORT =~ ^[0-9]+$ ]] || { echo 'Invalid PGPORT' >&2; exit 2; }

PSQL=${PSQL:-psql}
q() { "$PSQL" -X -w -qAt -v ON_ERROR_STOP=1 -v VERBOSITY=verbose -d "${PGDATABASE:-postgres}" -c "$1"; }
expect_error() {
    local name=$1 sql=$2 needle=$3 out rc=0
    out=$(q "$sql" 2>&1) || rc=$?
    if [[ $rc == 0 || "$out" != *"$needle"* ]]; then
        printf 'FAIL %s: exit=%s output=%s\n' "$name" "$rc" "$out" >&2
        exit 1
    fi
    printf 'PASS %s\n' "$name"
}

self=$(q "SHOW pg_raft.node_id")
state=$(q "SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=$RAFT_TEST_GROUP")
before=$(q "SELECT members::text FROM partdist.raft_group WHERE group_id=$RAFT_TEST_GROUP")
[[ $self =~ ^[1-9][0-9]*$ && $state == leader && -n $before ]] || {
    echo 'The selected disposable data group must exist and be led locally.' >&2
    exit 2
}
[[ $(q "SELECT count(*) FROM partdist.raft_group WHERE group_id=$RAFT_TEST_GROUP AND $self=ANY(members) AND cardinality(members)>=2") == 1 ]] || {
    echo 'The local leader must be a member of a group with at least two members.' >&2
    exit 2
}
[[ $(q "SELECT partdist.pg_raft_group_membership_change_supported(0),partdist.pg_raft_group_membership_change_supported($RAFT_TEST_GROUP)") == 'f|f' ]] || {
    echo 'FAIL capability must report both groups unsupported' >&2
    exit 1
}
echo 'PASS capability reports control and data groups unsupported'

reversed=$(q "SELECT string_agg(x::text,',' ORDER BY ord DESC) FROM partdist.raft_group g CROSS JOIN LATERAL unnest(g.members) WITH ORDINALITY AS t(x,ord) WHERE g.group_id=$RAFT_TEST_GROUP")
[[ $reversed =~ ^[0-9]+(,[0-9]+)*$ ]] || { echo 'Invalid existing members' >&2; exit 2; }
[[ $(q "SELECT partdist.pg_raft_group_create($RAFT_TEST_GROUP, ARRAY[$reversed]::integer[])") == t ]] || {
    echo 'FAIL identical members in another order must be accepted' >&2
    exit 1
}
echo 'PASS re-registering the same members in reverse order'

expect_error 'cannot replace an existing registered group' \
    "SELECT partdist.pg_raft_group_create($RAFT_TEST_GROUP, ARRAY[$self]::integer[])" \
    'cannot replace or infer members of existing group'
expect_error 'internal create cannot bypass voter-set guard' \
    "SELECT partdist.pg_raft_group_create_internal($RAFT_TEST_GROUP, ARRAY[$self]::integer[])" \
    'cannot replace members of existing group'

expect_error 'group 0 change rejected' \
    "SELECT partdist.pg_raft_group_change_member(0,$self,false)" \
    'control-group membership changes are not supported'
expect_error 'direct config proposal rejected' \
    "SELECT partdist.pg_raft_group_propose(9223372036854775807,'OP_CONFIG','{}')" \
    'OP_CONFIG cannot be proposed directly'

# An older peer must not bypass the API gate through AppendEntries, including
# creating a brand-new group by hearsay. This group and leader are disposable.
runtime_before=$(q "SELECT state||':'||current_term||':'||last_log_index||':'||commit_index FROM partdist.pg_raft_group_status() WHERE group_id=$RAFT_TEST_GROUP")
reply=$(q "SELECT partdist.pg_raft_append_entries(current_term,$self,0,0,0,last_log_index+1,current_term,'OP_CONFIG','{}',$RAFT_TEST_GROUP,NULL) FROM partdist.pg_raft_group_status() WHERE group_id=$RAFT_TEST_GROUP")
[[ $reply =~ ^[0-9]+\ 0$ ]] || { echo "FAIL incoming CONFIG accepted: $reply" >&2; exit 1; }
runtime_after=$(q "SELECT state||':'||current_term||':'||last_log_index||':'||commit_index FROM partdist.pg_raft_group_status() WHERE group_id=$RAFT_TEST_GROUP")
[[ $runtime_before == "$runtime_after" ]] || { echo "FAIL incoming CONFIG modified group: $runtime_before -> $runtime_after" >&2; exit 1; }
echo 'PASS incoming CONFIG rejected without modifying the existing group'

unknown=9223372036854775807
[[ $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$unknown") == 0 ]] || { echo 'Unexpected test group exists' >&2; exit 2; }
reply=$(q "SELECT partdist.pg_raft_append_entries(1,$self,0,0,0,1,1,'OP_CONFIG','{}',$unknown,NULL)")
[[ $reply =~ ^[0-9]+\ 0$ && $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$unknown") == 0 ]] || {
    echo 'FAIL incoming CONFIG created an unknown group' >&2
    exit 1
}
echo 'PASS incoming CONFIG did not allocate an unknown group'

expect_error 'invalid node id rejected' \
    "SELECT partdist.pg_raft_group_change_member($RAFT_TEST_GROUP,65535,true)" \
    'invalid member node id'

unused=65534
while [[ $unused -gt 0 ]] && [[ $(q "SELECT current_setting('pg_raft.peers') ~ '(^|,)$unused@'") == t ]]; do
    unused=$((unused-1))
done
[[ $unused -gt 0 ]] || { echo 'Could not find an unused test node id.' >&2; exit 2; }
expect_error 'unknown peer rejected' \
    "SELECT partdist.pg_raft_group_change_member($RAFT_TEST_GROUP,$unused,true)" \
    'has no unique peer address'
expect_error 'leader self-removal rejected' \
    "SELECT partdist.pg_raft_group_change_member($RAFT_TEST_GROUP,$self,false)" \
    'a leader cannot remove itself'

other=$(q "SELECT x FROM partdist.raft_group g, unnest(g.members) AS x WHERE g.group_id=$RAFT_TEST_GROUP AND x<>$self ORDER BY x LIMIT 1")
[[ $other =~ ^[1-9][0-9]*$ ]] || { echo 'Missing second member' >&2; exit 2; }
expect_error 'data-group removal fails closed with 0A000' \
    "SELECT partdist.pg_raft_group_change_member($RAFT_TEST_GROUP,$other,false)" \
    '0A000: pg_raft: data-group membership changes are not supported safely'

candidate=$(q "SELECT split_part(p,'@',1)::int FROM unnest(string_to_array(current_setting('pg_raft.peers'),',')) AS p WHERE split_part(p,'@',1)::int <> current_setting('pg_raft.coordinator_node_id')::int AND NOT EXISTS (SELECT 1 FROM partdist.raft_group g WHERE g.group_id=$RAFT_TEST_GROUP AND split_part(p,'@',1)::int = ANY(g.members)) ORDER BY 1 LIMIT 1")
if [[ -n $candidate ]]; then
    expect_error 'data-group addition fails closed with 0A000' \
        "SELECT partdist.pg_raft_group_change_member($RAFT_TEST_GROUP,$candidate,true)" \
        '0A000: pg_raft: data-group membership changes are not supported safely'
else
    echo 'SKIP data-group addition: no configured nonmember peer'
fi

after=$(q "SELECT members::text FROM partdist.raft_group WHERE group_id=$RAFT_TEST_GROUP")
[[ $before == "$after" ]] || { echo 'FAIL committed membership changed' >&2; exit 1; }
echo 'PASS committed membership unchanged'
