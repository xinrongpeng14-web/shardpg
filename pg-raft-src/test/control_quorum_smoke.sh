#!/usr/bin/env bash
# Real normal-path control-group proposal in fault_cluster's isolated 3 nodes.
# No membership is changed; success does not prove failure recovery.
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
q() {
  local port=$1 sql=$2
  timeout 20 "$bin/psql" -X -w -h 127.0.0.1 -p "$port" -U postgres -d postgres \
    -v ON_ERROR_STOP=1 -qAt -c "$sql"
}
leader_port=
for _ in {1..60}; do
  leaders=0
  for port in 18532 18533 18534; do
    state=$(q "$port" "SELECT state FROM partdist.pg_raft_group_status() WHERE group_id=0")
    [[ $state != hardstate_error ]] || { echo "FAIL: node $port is fenced by hardstate error." >&2; exit 1; }
    if [[ $state == leader ]]; then leaders=$((leaders+1)); leader_port=$port; fi
  done
  [[ $leaders == 1 ]] && break
  sleep 0.5
done
[[ $leaders == 1 ]] || { echo "FAIL: expected exactly one leader, observed $leaders." >&2; exit 1; }
index=$(q "$leader_port" "SELECT partdist.pg_raft_group_propose(0,'OP_NODE_STATUS','{\"node_id\":3,\"status\":\"active\"}')")
[[ $index =~ ^[1-9][0-9]*$ ]] || { echo "FAIL: control proposal did not commit: $index" >&2; exit 1; }
echo "leader_port=$leader_port proposed_index=$index"

for port in 18532 18533 18534; do
  ready=0
  for _ in {1..60}; do
    result=$(q "$port" "SELECT (commit_index >= $index AND last_applied >= $index)::int FROM partdist.pg_raft_group_status() WHERE group_id=0")
    if [[ $result == 1 ]]; then ready=1; break; fi
    sleep 0.5
  done
  [[ $ready == 1 ]] || { echo "FAIL: node $port did not apply committed index $index." >&2; exit 1; }
  status=$(q "$port" "SELECT state||':'||leader_node_id||':'||current_term||':'||commit_index||':'||last_applied FROM partdist.pg_raft_group_status() WHERE group_id=0")
  entry=$(q "$port" "SELECT count(*) FROM partdist.raft_log WHERE group_id=0 AND log_index=$index AND op_type='OP_NODE_STATUS'")
  node_status=$(q "$port" "SELECT status FROM partdist.node_map WHERE node_id=3")
  [[ $entry == 1 && $node_status == active ]] || {
    echo "FAIL: node $port has entry=$entry node3_status=$node_status." >&2; exit 1;
  }
  printf 'node=%s status=%s log_entry=%s node3=%s\n' "$port" "$status" "$entry" "$node_status"
done
echo 'PASS: control proposal committed and applied on all three isolated nodes.'
