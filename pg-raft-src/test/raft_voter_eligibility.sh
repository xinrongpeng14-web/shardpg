#!/usr/bin/env bash
# Known-voter PV/RV checks against fault_cluster.sh's disposable node 2.
# This is not a complete membership, concurrent reconfiguration, or recovery test.
set -euo pipefail
[[ ${SHARDPG_TEST_ISOLATED:-} == 1 && -f /.dockerenv &&
   -n ${SHARDPG_TEST_CONTAINER_HOSTNAME:-} && $(hostname) == "$SHARDPG_TEST_CONTAINER_HOSTNAME" ]] || {
    echo 'Refusing: dedicated test container and matching hostname required.' >&2; exit 2;
}
root=/work/fault-test
bin=/work/pg-install/bin
[[ -f $root/DISPOSABLE-RAFT-FIXTURE && ! -L $root/DISPOSABLE-RAFT-FIXTURE &&
   $(cat "$root/DISPOSABLE-RAFT-FIXTURE") == 'SHARDPG DISPOSABLE FAULT TEST ONLY' && ! -e $root/active ]] || {
    echo 'Refusing: missing fixture marker or active fault trigger.' >&2; exit 2;
}
gid=${FAULT_GROUP:-1952101}
[[ $gid =~ ^[1-9][0-9]{0,12}$ ]] || { echo 'Invalid fresh FAULT_GROUP.' >&2; exit 2; }
path=$root/node2/pg_raft_hardstate.$gid
[[ ! -e $path && ! -e $root/node2/pg_raft_seen.$gid ]] || {
    echo 'Refusing to reuse an existing group or its files.' >&2; exit 2;
}
q() {
    timeout 30 "$bin/psql" -X -w -h 127.0.0.1 -p 18533 -U postgres -d postgres \
        -v ON_ERROR_STOP=1 -qAt -c "$1"
}
[[ $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$gid") == 0 ]] || {
    echo 'Refusing an existing in-memory group.' >&2; exit 2;
}
[[ $(q "SELECT partdist.pg_raft_group_create_internal($gid,ARRAY[2,3])") == t ]] || {
    echo 'FAIL: could not create the isolated voter fixture.' >&2; exit 1;
}
[[ $(q "SELECT partdist.pg_raft_group_membership_change_supported($gid)") == f ]] || {
    echo 'FAIL: membership safety gate unexpectedly enabled.' >&2; exit 1;
}
before=$(q "SELECT current_term FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
[[ $before =~ ^[0-9]+$ ]] || { echo 'FAIL: invalid initial data-group term.' >&2; exit 1; }
before_sha=$(sha256sum "$path" | cut -d' ' -f1)
for probe in "$before" "$((before+10000))"; do
  for kind in PV RV; do
    response=$(q "SELECT partdist.pg_raft_rpc('$kind $probe 1 9223372036854775807 9223372036854775807 $gid')")
    [[ $response == "$before 0" ]] || { echo "FAIL: nonmember $kind at term $probe got $response, expected $before 0" >&2; exit 1; }
  done
done
after=$(q "SELECT current_term FROM partdist.pg_raft_group_status() WHERE group_id=$gid")
after_sha=$(sha256sum "$path" | cut -d' ' -f1)
[[ $before == "$after" && $before_sha == "$after_sha" ]] || {
    echo 'FAIL: nonmember request changed data-group term or hardstate.' >&2; exit 1;
}
echo "PASS: group=$gid nonmember PV/RV rejected without changing term or hardstate."

valid_term=$((before+100))
response=$(q "SELECT partdist.pg_raft_rpc('PV $valid_term 3 9223372036854775807 9223372036854775807 $gid')")
[[ $response == "$before 1" ]] || { echo "FAIL: eligible prevote got $response" >&2; exit 1; }
response=$(q "SELECT partdist.pg_raft_rpc('RV $valid_term 3 9223372036854775807 9223372036854775807 $gid')")
[[ $response == "$valid_term 1" ]] || { echo "FAIL: eligible voter got $response" >&2; exit 1; }
python3 - "$path" "$valid_term" <<'PY'
import pathlib, struct, sys
raw = pathlib.Path(sys.argv[1]).read_bytes()
if len(raw) != 56:
    raise SystemExit('FAIL: eligible vote did not persist a full v3 hardstate')
state = struct.unpack_from('=IIqi', raw)
if state != (0x52484654, 3, int(sys.argv[2]), 3):
    raise SystemExit(f'FAIL: unexpected eligible vote state: {state}')
print('PASS: eligible voter received a vote with matching persisted term and vote.')
PY
valid_sha=$(sha256sum "$path" | cut -d' ' -f1)
for probe in "$valid_term" "$((valid_term+10000))"; do
  for kind in PV RV; do
    response=$(q "SELECT partdist.pg_raft_rpc('$kind $probe 1 9223372036854775807 9223372036854775807 $gid')")
    [[ $response == "$valid_term 0" ]] || { echo "FAIL: nonmember after vote got $response" >&2; exit 1; }
  done
done
[[ $(sha256sum "$path" | cut -d' ' -f1) == "$valid_sha" ]] || {
    echo 'FAIL: nonmember changed the existing durable vote.' >&2; exit 1;
}
response=$(q "SELECT partdist.pg_raft_rpc('RV $valid_term 3 9223372036854775807 9223372036854775807 $gid')")
[[ $response == "$valid_term 1" ]] || { echo "FAIL: eligible voter could not repeat its vote: $response" >&2; exit 1; }
response=$(q "SELECT partdist.pg_raft_rpc('RV $((valid_term-1)) 3 9223372036854775807 9223372036854775807 $gid')")
[[ $response == "$valid_term 0" ]] || { echo "FAIL: lower-term eligible voter got $response" >&2; exit 1; }
echo 'PASS: nonmember requests before and after a valid vote left the term/vote unchanged.'

# A node retaining data from an old configuration must not vote even when the
# candidate is a current member. This second fixture excludes the local node.
other=$((gid+1))
other_path=$root/node2/pg_raft_hardstate.$other
[[ ! -e $other_path && ! -e $root/node2/pg_raft_seen.$other &&
   $(q "SELECT count(*) FROM partdist.pg_raft_group_status() WHERE group_id=$other") == 0 ]] || {
    echo 'Refusing to reuse the nonvoter fixture group.' >&2; exit 2;
}
[[ $(q "SELECT partdist.pg_raft_group_create_internal($other,ARRAY[3])") == t ]] || {
    echo 'FAIL: could not create the local-nonvoter fixture.' >&2; exit 1;
}
other_term=$(q "SELECT current_term FROM partdist.pg_raft_group_status() WHERE group_id=$other")
other_sha=$(sha256sum "$other_path" | cut -d' ' -f1)
for kind in PV RV; do
    response=$(q "SELECT partdist.pg_raft_rpc('$kind $((other_term+10000)) 3 9223372036854775807 9223372036854775807 $other')")
    [[ $response == "$other_term 0" ]] || { echo "FAIL: local nonvoter answered $kind with $response" >&2; exit 1; }
done
[[ $(q "SELECT current_term FROM partdist.pg_raft_group_status() WHERE group_id=$other") == "$other_term" &&
   $(sha256sum "$other_path" | cut -d' ' -f1) == "$other_sha" ]] || {
    echo 'FAIL: local nonvoter request changed term or hardstate.' >&2; exit 1;
}
echo 'PASS: a local node outside the current voter set denied PV/RV without changing hardstate.'

# A candidate missing from the peers list must not disrupt control-group term.
ctrl_before=$(q 'SELECT current_term FROM partdist.pg_raft_group_status() WHERE group_id=0')
[[ $ctrl_before =~ ^[0-9]+$ ]] || { echo 'FAIL: invalid initial control term.' >&2; exit 1; }
ctrl_probe=$((ctrl_before+10000))
for kind in PV RV; do
    response=$(q "SELECT partdist.pg_raft_rpc('$kind $ctrl_probe 99 9223372036854775807 9223372036854775807 0')")
    [[ $response == "$ctrl_before 0" ]] || {
        echo "FAIL: unknown control candidate $kind got $response, expected $ctrl_before 0" >&2; exit 1;
    }
done
ctrl_after=$(q 'SELECT current_term FROM partdist.pg_raft_group_status() WHERE group_id=0')
[[ $ctrl_before == "$ctrl_after" ]] || { echo 'FAIL: unknown control candidate changed term.' >&2; exit 1; }
echo 'PASS: unknown control-group candidate was rejected without changing term.'
